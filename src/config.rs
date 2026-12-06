//! Configuration, schema/SQL migration definitions, and pool statistics for `laravel-tenanted`.

use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use laravel::db::AnyTransaction;
use laravel::db::schema::Blueprint;
use serde::Serialize;

use crate::error::{TenantedError, sanitize_tenant_id};

/// Boxed future returned by a transactional tenant migration closure.
pub type MigrationFuture<'a> = Pin<Box<dyn Future<Output = laravel::Result<()>> + Send + 'a>>;

/// Transactional migration callback taking `&mut laravel::db::AnyTransaction<'_>` so you can use
/// `tx.schema().create(...)`, `tx.schema().alter(...)`, or `tx.query(...)` with full Laravel
/// schema blueprints.
pub type MigrationFn =
    Arc<dyn for<'a, 'b> Fn(&'a mut AnyTransaction<'b>) -> MigrationFuture<'a> + Send + Sync>;

/// Custom hook that lists all provisioned tenant IDs (for `tenant:list` and `tenant:migrate --all`).
pub type TenantListerFn = Arc<dyn Fn() -> laravel::Result<Vec<String>> + Send + Sync>;

/// Custom hook that checks whether a tenant database already exists (used when `auto_create(false)`).
pub type TenantExistsFn = Arc<dyn Fn(&str) -> laravel::Result<bool> + Send + Sync>;

/// Custom hook that deletes a tenant's backing database (e.g., `DROP DATABASE` or `litebucket shred`).
pub type TenantDeleteFn = Arc<dyn Fn(&str) -> laravel::Result<()> + Send + Sync>;

/// One ordered migration applied idempotently to each tenant database and recorded in its
/// standard `migrations` table (`id`, `migration`, `batch`).
#[derive(Clone)]
pub struct TenantMigration {
    pub name: String,
    pub(crate) kind: MigrationKind,
}

#[derive(Clone)]
pub(crate) enum MigrationKind {
    Sql(Cow<'static, str>),
    Transaction(MigrationFn),
}

impl TenantMigration {
    /// Create a named migration backed by a compile-time-verified SQL statement (`&'static str`).
    pub fn sql(name: impl Into<String>, sql: &'static str) -> Self {
        Self {
            name: name.into(),
            kind: MigrationKind::Sql(Cow::Borrowed(sql)),
        }
    }

    /// Create a named migration backed by a transactional `laravel::db::AnyTransaction` closure —
    /// ideal for using native `tx.schema().create("invoices", |table| { ... }).await` blueprints.
    ///
    /// ```rust,ignore
    /// TenantMigration::schema("2026_01_01_000001_create_invoices_table", |tx| {
    ///     Box::pin(async move {
    ///         tx.schema().create("invoices", |table| {
    ///             table.id();
    ///             table.string("label");
    ///             table.big_integer("cents");
    ///             table.timestamps();
    ///         }).await
    ///     })
    /// })
    /// ```
    pub fn schema<F>(name: impl Into<String>, f: F) -> Self
    where
        F: for<'a, 'b> Fn(&'a mut AnyTransaction<'b>) -> MigrationFuture<'a> + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            kind: MigrationKind::Transaction(Arc::new(f)),
        }
    }
}

/// Ergonomic conversion so `.migration(...)` accepts either a [`TenantMigration`] (named schema or
/// SQL migration) or a plain `&'static str` SQL statement.
pub trait IntoTenantMigration {
    fn into_tenant_migration(self, index: usize) -> TenantMigration;
}

impl IntoTenantMigration for TenantMigration {
    fn into_tenant_migration(self, _index: usize) -> TenantMigration {
        self
    }
}

impl IntoTenantMigration for &'static str {
    fn into_tenant_migration(self, index: usize) -> TenantMigration {
        TenantMigration::sql(format!("tenanted_{:04}", index + 1), self)
    }
}

/// Configuration for [`crate::TenantManager`] — completely storage-agnostic!
#[derive(Clone)]
pub struct TenantConfig {
    /// Database URL template containing `{tenant}` (or `%{tenant}`), e.g.:
    /// - Plain SQLite: `"sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc"`
    /// - LiteBucket VFS: `laravel_litebucket::tenanted_database_url("tenants/{tenant}/main")`
    /// - Postgres: `"postgres://user:pass@localhost/tenant_{tenant}"`
    pub url_template: String,
    /// Prefix for dynamic `DatabaseManager` connection names (default `"tenant_"` -> `"tenant_acme"`).
    pub connection_prefix: String,
    /// Optional explicit central (shared) connection name used by `laravel_tenanted::without_tenant(...)`.
    /// When `None`, `TenantManager` captures the app's original default connection name at boot.
    pub landlord_connection: Option<String>,
    /// When `true`, `TenantManager` sets the default database connection to a fail-closed sentinel
    /// so any accidental query (`Model::query()`, `create!(...)`, `db::table(...)`) outside a
    /// tenant scope immediately errors instead of silently touching the central database.
    pub require_tenant: bool,
    /// When `true` (default on `TenantConfig::new`; `false` in production on `from_env()`), entering
    /// an unprovisioned tenant creates and migrates its database lazily on first access. When `false`,
    /// entering a non-existent tenant returns [`TenantedError::TenantNotFound`] until explicitly
    /// provisioned via `laravel_tenanted::create(...)`.
    pub auto_create: bool,
    /// Key written to `laravel::context` inside a tenant scope (default `"tenant"`).
    /// Automatically attaches `tenant=<id>` to structured logs and propagates to `laravel::queue` jobs.
    pub context_key: String,
    /// Maximum tenant connection pools kept open simultaneously (LRU evicted cleanly via `manager.purge`).
    pub max_open_tenants: usize,
    /// Maximum sqlx pool connections per open tenant (default `4`).
    pub max_connections_per_tenant: u32,
    /// Optional SQL statements run on every newly opened tenant connection (e.g. SQLite PRAGMAs).
    /// When empty, sane SQLite defaults are applied automatically for `sqlite://` URLs.
    pub init_sql: Vec<&'static str>,
    /// Ordered migrations applied idempotently once per tenant (recorded in `migrations` table).
    pub migrations: Vec<TenantMigration>,
    /// Automatically create missing parent directories for local `sqlite://` file paths (default `true`).
    pub create_local_dirs: bool,
    /// Prefix used by [`crate::TenantedStorage`] on `laravel::storage::Disk`s (default `"tenants"`
    /// → `tenants/{tenant_id}/...`).
    pub storage_prefix: String,
    /// Optional `laravel::storage` disk names whose tenant root (`{storage_prefix}/{tenant_id}`)
    /// should be automatically deleted when `TenantManager::delete(...)` runs.
    pub cleanup_storage_disks: Vec<String>,
    /// Optional custom tenant lister for `tenant:list` / `tenant:migrate --all` (falls back to
    /// scanning local SQLite directories + currently open tenants).
    pub(crate) lister: Option<TenantListerFn>,
    /// Optional custom existence checker for `exists(...)` / `auto_create(false)`.
    pub(crate) exists_fn: Option<TenantExistsFn>,
    /// Optional custom deleter for `delete(...)` / `tenant:delete` (defaults to removing local SQLite files).
    pub(crate) delete_fn: Option<TenantDeleteFn>,
}

impl TenantConfig {
    pub fn new(url_template: impl Into<String>) -> Self {
        Self {
            url_template: url_template.into(),
            connection_prefix: "tenant_".into(),
            landlord_connection: None,
            require_tenant: false,
            auto_create: true,
            context_key: "tenant".into(),
            max_open_tenants: 64,
            max_connections_per_tenant: 4,
            init_sql: Vec::new(),
            migrations: Vec::new(),
            create_local_dirs: true,
            storage_prefix: "tenants".into(),
            cleanup_storage_disks: Vec::new(),
            lister: None,
            exists_fn: None,
            delete_fn: None,
        }
    }

    /// Build a zero-config [`TenantConfig`] populated from environment variables with safe defaults:
    ///
    /// - `TENANT_DATABASE_URL` or `TENANT_DATABASE_URL_TEMPLATE`
    ///   (default: `"sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc"`)
    /// - `TENANT_REQUIRE` (default: `true` — fail-closed!)
    /// - `TENANT_AUTO_CREATE` (default: `false` when `APP_ENV=production`, `true` otherwise)
    /// - `TENANT_MAX_OPEN` (default: `64`)
    /// - `TENANT_MAX_CONNECTIONS` (default: `4`)
    /// - `TENANT_CONTEXT_KEY` (default: `"tenant"`)
    /// - `TENANT_CENTRAL_CONNECTION` (optional)
    pub fn from_env() -> Self {
        let url_template = std::env::var("TENANT_DATABASE_URL")
            .or_else(|_| std::env::var("TENANT_DATABASE_URL_TEMPLATE"))
            .unwrap_or_else(|_| "sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc".into());

        let is_prod = std::env::var("APP_ENV")
            .map(|v| v.eq_ignore_ascii_case("production") || v.eq_ignore_ascii_case("prod"))
            .unwrap_or(false);

        let require_tenant = env_bool("TENANT_REQUIRE").unwrap_or(true);
        let auto_create = env_bool("TENANT_AUTO_CREATE").unwrap_or(!is_prod);
        let max_open = std::env::var("TENANT_MAX_OPEN")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(64);
        let max_conns = std::env::var("TENANT_MAX_CONNECTIONS")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(4);
        let context_key =
            std::env::var("TENANT_CONTEXT_KEY").unwrap_or_else(|_| "tenant".into());

        let mut cfg = Self::new(url_template)
            .auto_create(auto_create)
            .max_open_tenants(max_open)
            .max_connections_per_tenant(max_conns)
            .context_key(context_key);
        cfg.require_tenant = require_tenant;

        if let Ok(central) = std::env::var("TENANT_CENTRAL_CONNECTION")
            && !central.trim().is_empty()
        {
            cfg = cfg.central_connection(central.trim().to_owned());
        }
        cfg
    }

    pub fn connection_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.connection_prefix = prefix.into();
        self
    }

    /// Set the central (shared / non-tenanted) connection name used by [`crate::without_tenant`].
    pub fn central_connection(mut self, name: impl Into<String>) -> Self {
        self.landlord_connection = Some(name.into());
        self
    }

    /// Alias for [`Self::central_connection`] familiar to `spatie/laravel-multitenancy` users.
    pub fn landlord_connection(self, name: impl Into<String>) -> Self {
        self.central_connection(name)
    }

    /// Enable fail-closed mode (equivalent to Rails' `ActiveRecord::Tenanted::NoTenantError`).
    ///
    /// Any query executed outside `laravel_tenanted::run(...)`, `ResolveTenantMiddleware`, or
    /// `laravel_tenanted::without_tenant(...)` fails immediately instead of silently writing to the
    /// default DB. Models marked `#[model(connection = "central")]` continue working everywhere.
    pub fn require_tenant(mut self) -> Self {
        self.require_tenant = true;
        self
    }

    /// Control whether entering an unknown tenant lazily creates its database (default `true`).
    /// Set to `false` to reject unknown tenants with `404` ([`TenantedError::TenantNotFound`]).
    pub fn auto_create(mut self, enabled: bool) -> Self {
        self.auto_create = enabled;
        self
    }

    /// Customize the `laravel::context` key used for structured logs and queue job propagation
    /// (default `"tenant"`).
    pub fn context_key(mut self, key: impl Into<String>) -> Self {
        self.context_key = key.into();
        self
    }

    pub fn max_open_tenants(mut self, max: usize) -> Self {
        self.max_open_tenants = max.max(1);
        self
    }

    pub fn max_connections_per_tenant(mut self, max: u32) -> Self {
        self.max_connections_per_tenant = max.max(1);
        self
    }

    pub fn init_sql(mut self, sql: &'static str) -> Self {
        self.init_sql.push(sql);
        self
    }

    /// Add one ordered tenant migration — accepts either a [`TenantMigration`] (schema blueprint
    /// or named SQL) or a static SQL string (`&'static str`).
    pub fn migration(mut self, migration: impl IntoTenantMigration) -> Self {
        let idx = self.migrations.len();
        self.migrations.push(migration.into_tenant_migration(idx));
        self
    }

    /// Add a named migration using a native `laravel::db::AnyTransaction` schema blueprint closure.
    pub fn schema_migration<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: for<'a, 'b> Fn(&'a mut AnyTransaction<'b>) -> MigrationFuture<'a> + Send + Sync + 'static,
    {
        self.migrations.push(TenantMigration::schema(name, f));
        self
    }

    /// Add a zero-boilerplate table-creation migration using Laravel's native [`Blueprint`] API —
    /// no `Box::pin(async move { ... })` needed!
    ///
    /// Auto-names the migration `create_<table>_table`. Use [`Self::create_table_named`] for a
    /// custom migration name.
    pub fn create_table<F>(self, table: impl Into<String>, define: F) -> Self
    where
        F: Fn(&mut Blueprint) + Send + Sync + 'static,
    {
        let table = table.into();
        let name = format!("create_{table}_table");
        self.create_table_named(name, table, define)
    }

    /// Add a named table-creation migration using Laravel's native [`Blueprint`] API.
    pub fn create_table_named<F>(
        self,
        migration_name: impl Into<String>,
        table: impl Into<String>,
        define: F,
    ) -> Self
    where
        F: Fn(&mut Blueprint) + Send + Sync + 'static,
    {
        let table = table.into();
        let define = Arc::new(define);
        self.schema_migration(migration_name, move |tx| {
            let table = table.clone();
            let define = Arc::clone(&define);
            Box::pin(async move { tx.schema().create(table, move |bp| define(bp)).await })
        })
    }

    /// Add a named table-alteration migration using Laravel's native [`Blueprint`] API —
    /// no `Box::pin(async move { ... })` needed!
    pub fn alter_table<F>(
        self,
        migration_name: impl Into<String>,
        table: impl Into<String>,
        define: F,
    ) -> Self
    where
        F: Fn(&mut Blueprint) + Send + Sync + 'static,
    {
        let table = table.into();
        let define = Arc::new(define);
        self.schema_migration(migration_name, move |tx| {
            let table = table.clone();
            let define = Arc::clone(&define);
            Box::pin(async move { tx.schema().alter(table, move |bp| define(bp)).await })
        })
    }

    /// Add a named raw SQL migration (`&'static str` for compile-time `SqlSafeStr` safety).
    pub fn sql_migration(mut self, name: impl Into<String>, sql: &'static str) -> Self {
        self.migrations.push(TenantMigration::sql(name, sql));
        self
    }

    /// Add an idempotent `CREATE INDEX IF NOT EXISTS` migration for declaring composite or
    /// covering indexes per tenant without hand-writing raw SQL boilerplate.
    ///
    /// ```rust,ignore
    /// config.create_index(
    ///     "2026_04_01_000001_idx_invoices_label_cents",
    ///     "idx_invoices_label_cents",
    ///     "invoices",
    ///     "label, cents",
    /// )
    /// ```
    pub fn create_index(
        mut self,
        migration_name: impl Into<String>,
        index_name: impl AsRef<str>,
        table: impl AsRef<str>,
        columns_sql: impl AsRef<str>,
    ) -> Self {
        let sql = format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} ({})",
            index_name.as_ref().trim(),
            table.as_ref().trim(),
            columns_sql.as_ref().trim(),
        );
        self.migrations.push(TenantMigration {
            name: migration_name.into(),
            kind: MigrationKind::Sql(Cow::Owned(sql)),
        });
        self
    }

    /// Add multiple ordered migrations.
    pub fn migrations<I, M>(mut self, list: I) -> Self
    where
        I: IntoIterator<Item = M>,
        M: IntoTenantMigration,
    {
        for item in list {
            let idx = self.migrations.len();
            self.migrations.push(item.into_tenant_migration(idx));
        }
        self
    }

    /// Set the prefix used by [`crate::TenantedStorage`] (default `"tenants"` → `tenants/{id}/...`).
    pub fn storage_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.storage_prefix = prefix.into();
        self
    }

    /// Automatically delete the tenant's storage folder (`{storage_prefix}/{id}`) on `disk_name`
    /// whenever `TenantManager::delete(...)` removes a tenant.
    pub fn cleanup_storage_disk(mut self, disk_name: impl Into<String>) -> Self {
        self.cleanup_storage_disks.push(disk_name.into());
        self
    }

    /// Provide a custom tenant discovery closure for `tenant:list` and `tenant:migrate --all`
    /// (e.g., querying your landlord `tenants` table or listing S3 prefixes).
    pub fn discover_tenants<F>(mut self, lister: F) -> Self
    where
        F: Fn() -> laravel::Result<Vec<String>> + Send + Sync + 'static,
    {
        self.lister = Some(Arc::new(lister));
        self
    }

    /// Provide a custom tenant existence check (used by `exists(...)` and `auto_create(false)`).
    pub fn check_exists<F>(mut self, exists: F) -> Self
    where
        F: Fn(&str) -> laravel::Result<bool> + Send + Sync + 'static,
    {
        self.exists_fn = Some(Arc::new(exists));
        self
    }

    /// Provide a custom deletion hook for `delete(...)` / `tenant:delete` (e.g., `DROP DATABASE`
    /// on Postgres/MySQL or `litebucket shred` on S3/R2). Local SQLite databases are deleted
    /// automatically (including `-wal` and `-shm` sidecar files) when unset.
    pub fn on_delete<F>(mut self, deleter: F) -> Self
    where
        F: Fn(&str) -> laravel::Result<()> + Send + Sync + 'static,
    {
        self.delete_fn = Some(Arc::new(deleter));
        self
    }

    /// Render the concrete database URL for a validated `tenant_id`.
    pub fn render_url(&self, tenant_id: &str) -> Result<String, TenantedError> {
        let clean = sanitize_tenant_id(tenant_id)?;
        if !self.url_template.contains("{tenant}") && !self.url_template.contains("%{tenant}") {
            return Err(TenantedError::InvalidUrlTemplate {
                template: self.url_template.clone(),
            });
        }
        Ok(self
            .url_template
            .replace("%{tenant}", &clean)
            .replace("{tenant}", &clean))
    }
}

/// Live connection-pool statistics for observability & `tenant:list`.
#[derive(Debug, Clone, Serialize)]
pub struct TenantPoolStats {
    pub open_tenants: usize,
    pub max_open_tenants: usize,
    pub total_evictions: u64,
    pub active_tenant_ids: Vec<String>,
}

fn env_bool(key: &str) -> Option<bool> {
    let raw = std::env::var(key).ok()?;
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}
