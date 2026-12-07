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
    /// Whether `laravel_tenanted::broadcast::public(...)` / `public_for(...)` is allowed (default
    /// `false` — fail-closed against unauthenticated public broadcast channels).
    pub allow_public_broadcast_channel: bool,
    /// Whether `POST /broadcasting/auth` allows unscoped (non-tenant-prefixed) broadcast channels
    /// globally (default `false` — fail-closed against accidental `ch.private("orders.{id}", ...)`
    /// or cross-tenant subscriptions).
    pub allow_unscoped_broadcast_channels: bool,
    /// Specific unscoped wire channel names or patterns explicitly allowlisted on
    /// `POST /broadcasting/auth` (e.g. `"private-system.announcements"`, `"private-system.{topic}"`,
    /// or `"private-system.*"`).
    pub allowed_unscoped_broadcast_channels: Vec<String>,
    /// Whether `laravel_tenanted::storage_disk("public")` (or any publicly-mounted local disk) is
    /// allowed for tenant files (default `false` — fail-closed against unauthenticated public file
    /// access).
    pub allow_public_disk: bool,
    /// When `true`, `TenantManager::delete(...)` automatically calls Reverb's HTTP API to
    /// terminate all presence connections for the deleted tenant when Reverb credentials are
    /// configured.
    pub terminate_reverb_on_delete: bool,
    /// Optional custom tenant lister for `tenant:list` / `tenant:migrate --all` (falls back to
    /// scanning local SQLite directories + currently open tenants).
    pub(crate) lister: Option<TenantListerFn>,
    /// Optional custom existence checker for `exists(...)` / `auto_create(false)`.
    pub(crate) exists_fn: Option<TenantExistsFn>,
    /// Optional custom deleter for `delete(...)` / `tenant:delete` (defaults to removing local SQLite files).
    pub(crate) delete_fn: Option<TenantDeleteFn>,
}

/// Returns `true` ONLY for explicit local/testing development environments (`local`, `testing`,
/// `dev`, `development`, case-insensitive).
///
/// Every other environment — including `production`, `Production`, `prod`, `staging`, `preview`,
/// or unset/empty — is treated as fail-closed!
pub(crate) fn is_dev_or_test_env(env_name: &str) -> bool {
    matches!(
        env_name.trim().to_ascii_lowercase().as_str(),
        "local" | "testing" | "dev" | "development"
    )
}

/// Returns `true` for every environment that must fail closed (everything except explicit
/// `local`, `testing`, `dev`, `development`).
pub(crate) fn is_production_like_env(env_name: &str) -> bool {
    !is_dev_or_test_env(env_name)
}

impl TenantConfig {
    /// Create a fail-closed [`TenantConfig`] (`require_tenant = true`, `auto_create = false`).
    ///
    /// Call `.auto_create(true)` for dev/sandbox lazy provisioning or `.allow_landlord_fallback()`
    /// to opt out of `require_tenant`.
    pub fn new(url_template: impl Into<String>) -> Self {
        Self {
            url_template: url_template.into(),
            connection_prefix: "tenant_".into(),
            landlord_connection: None,
            require_tenant: true,
            auto_create: false,
            context_key: "tenant".into(),
            max_open_tenants: 64,
            max_connections_per_tenant: 4,
            init_sql: Vec::new(),
            migrations: Vec::new(),
            create_local_dirs: true,
            storage_prefix: "tenants".into(),
            cleanup_storage_disks: Vec::new(),
            allow_public_broadcast_channel: false,
            allow_unscoped_broadcast_channels: false,
            allowed_unscoped_broadcast_channels: Vec::new(),
            allow_public_disk: false,
            terminate_reverb_on_delete: false,
            lister: None,
            exists_fn: None,
            delete_fn: None,
        }
    }

    /// Build a zero-config [`TenantConfig`] populated from a `laravel::config::Env` (which
    /// includes `.env` values and `.with_env(...)` / `.replace_env(...)` test overrides):
    ///
    /// - `TENANT_DATABASE_URL` or `TENANT_DATABASE_URL_TEMPLATE`
    ///   (default: `"sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc"`)
    /// - `TENANT_REQUIRE` (default: `true` — fail-closed!)
    /// - `TENANT_AUTO_CREATE` (default: `true` ONLY in explicit `local`/`testing`/`dev`/`development`,
    ///   `false` everywhere else including `production`, `staging`, `preview`, or unset `APP_ENV`)
    /// - `TENANT_MAX_OPEN` (default: `64`)
    /// - `TENANT_MAX_CONNECTIONS` (default: `4`)
    /// - `TENANT_CONTEXT_KEY` (default: `"tenant"`)
    /// - `TENANT_CENTRAL_CONNECTION` (optional)
    pub fn from_laravel_env(env: &laravel::config::Env) -> Self {
        let url_template = env
            .get::<String>("TENANT_DATABASE_URL")
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                env.get::<String>("TENANT_DATABASE_URL_TEMPLATE")
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| "sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc".into());

        // Match laravel-rust's `Environment::Production` default when APP_ENV is unset.
        let app_env = env
            .get::<String>("APP_ENV")
            .unwrap_or_else(|| "production".into());
        let is_dev = is_dev_or_test_env(&app_env);

        let require_tenant = env
            .get::<String>("TENANT_REQUIRE")
            .and_then(|v| parse_bool(&v))
            .unwrap_or(true);
        let auto_create = env
            .get::<String>("TENANT_AUTO_CREATE")
            .and_then(|v| parse_bool(&v))
            .unwrap_or(is_dev);
        let max_open = env.get::<usize>("TENANT_MAX_OPEN").unwrap_or(64);
        let max_conns = env.get::<u32>("TENANT_MAX_CONNECTIONS").unwrap_or(4);
        let context_key = env
            .get::<String>("TENANT_CONTEXT_KEY")
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "tenant".into());

        let mut cfg = Self::new(url_template)
            .auto_create(auto_create)
            .max_open_tenants(max_open)
            .max_connections_per_tenant(max_conns)
            .context_key(context_key);
        cfg.require_tenant = require_tenant;

        if let Some(central) = env
            .get::<String>("TENANT_CENTRAL_CONNECTION")
            .filter(|s| !s.trim().is_empty())
        {
            cfg = cfg.central_connection(central.trim().to_owned());
        }
        cfg
    }

    /// Build a zero-config [`TenantConfig`] populated from process environment variables with
    /// fail-closed defaults (unset `APP_ENV` defaults to `production`, matching `laravel-rust`).
    ///
    /// Note: when using [`crate::WithTenancy`] or [`crate::TenantedServiceProvider`], env vars are
    /// also resolved from `laravel::config::Env` (after `.env` loads) inside
    /// `ServiceProvider::config(...)`.
    pub fn from_env() -> Self {
        let url_template = std::env::var("TENANT_DATABASE_URL")
            .or_else(|_| std::env::var("TENANT_DATABASE_URL_TEMPLATE"))
            .unwrap_or_else(|_| "sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc".into());

        // Default unset APP_ENV to production (matching laravel-rust's Environment::Production).
        let app_env = std::env::var("APP_ENV").unwrap_or_else(|_| "production".into());
        let is_dev = is_dev_or_test_env(&app_env);

        let require_tenant = env_bool("TENANT_REQUIRE").unwrap_or(true);
        let auto_create = env_bool("TENANT_AUTO_CREATE").unwrap_or(is_dev);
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

    /// Enable fail-closed mode (default on [`TenantConfig::new`] and [`TenantConfig::from_env`];
    /// equivalent to Rails' `ActiveRecord::Tenanted::NoTenantError`).
    ///
    /// Any query executed outside `laravel_tenanted::run(...)`, `ResolveTenantMiddleware`, or
    /// `laravel_tenanted::without_tenant(...)` fails immediately instead of silently writing to the
    /// default DB. Models marked `#[model(connection = "central")]` continue working everywhere.
    pub fn require_tenant(mut self) -> Self {
        self.require_tenant = true;
        self
    }

    /// Explicitly opt out of fail-closed `require_tenant` mode so queries outside a tenant scope
    /// fall back to the central/landlord connection instead of failing with `NoTenant`.
    pub fn allow_landlord_fallback(mut self) -> Self {
        self.require_tenant = false;
        self
    }

    /// Control whether entering an unknown tenant lazily creates its database (default `false` —
    /// fail-closed!). Set to `true` to lazily create/migrate on first access.
    pub fn auto_create(mut self, enabled: bool) -> Self {
        self.auto_create = enabled;
        self
    }

    /// Explicitly allow `laravel_tenanted::broadcast::public(...)` (unauthenticated broadcast
    /// channels). Off by default.
    pub fn allow_public_broadcast_channel(mut self) -> Self {
        self.allow_public_broadcast_channel = true;
        self
    }

    /// Explicitly allowlist one unscoped (non-tenant-prefixed) broadcast channel name or pattern
    /// on `POST /broadcasting/auth` (for example `"private-system.announcements"`,
    /// `"private-system.{topic}"`, or `"private-system.*"`).
    pub fn allow_unscoped_broadcast_channel(mut self, pattern: impl Into<String>) -> Self {
        let pattern = pattern.into();
        if !pattern.trim().is_empty() {
            self.allowed_unscoped_broadcast_channels.push(pattern);
        }
        self
    }

    /// Explicitly opt out of the fail-closed unscoped broadcast channel gate on
    /// `POST /broadcasting/auth` for all channels. Prefer
    /// [`Self::allow_unscoped_broadcast_channel`] for specific shared channels.
    pub fn allow_unscoped_broadcast_channels(mut self) -> Self {
        self.allow_unscoped_broadcast_channels = true;
        self
    }

    /// Explicitly allow wrapping publicly-mounted storage disks (such as `"public"`) for tenant
    /// files. Off by default.
    pub fn allow_public_disk(mut self) -> Self {
        self.allow_public_disk = true;
        self
    }

    /// Automatically call Reverb's HTTP API on `TenantManager::delete(...)` to terminate all
    /// presence connections subscribed to the deleted tenant's channels.
    pub fn terminate_reverb_on_delete(mut self, enabled: bool) -> Self {
        self.terminate_reverb_on_delete = enabled;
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
    /// Strictly validates `index_name`, `table`, and `columns_sql` as safe SQL identifiers
    /// (`[A-Za-z_][A-Za-z0-9_]*`, optional `ASC`/`DESC` per column) to block SQL injection.
    ///
    /// # Panics
    ///
    /// Panics if `index_name`, `table`, or `columns_sql` contains invalid characters, quotes,
    /// comments, or semicolons. Use [`Self::try_create_index`] for fallible validation.
    #[track_caller]
    pub fn create_index(
        self,
        migration_name: impl Into<String>,
        index_name: impl AsRef<str>,
        table: impl AsRef<str>,
        columns_sql: impl AsRef<str>,
    ) -> Self {
        self.try_create_index(migration_name, index_name, table, columns_sql)
            .expect("invalid SQL identifier in TenantConfig::create_index")
    }

    /// Fallible variant of [`Self::create_index`] that validates `index_name`, `table`, and
    /// `columns_sql` and returns an error instead of panicking on unsafe SQL.
    pub fn try_create_index(
        mut self,
        migration_name: impl Into<String>,
        index_name: impl AsRef<str>,
        table: impl AsRef<str>,
        columns_sql: impl AsRef<str>,
    ) -> laravel::Result<Self> {
        let index = validate_sql_identifier(index_name.as_ref(), "index_name")?;
        let table_ident = validate_sql_identifier(table.as_ref(), "table")?;
        let columns = validate_index_columns(columns_sql.as_ref())?;
        let sql = format!("CREATE INDEX IF NOT EXISTS {index} ON {table_ident} ({columns})");
        self.migrations.push(TenantMigration {
            name: migration_name.into(),
            kind: MigrationKind::Sql(Cow::Owned(sql)),
        });
        Ok(self)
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

fn parse_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn env_bool(key: &str) -> Option<bool> {
    let raw = std::env::var(key).ok()?;
    parse_bool(&raw)
}

/// Strictly validate an unquoted SQL identifier (`[A-Za-z_][A-Za-z0-9_]*`, 1..=128 chars).
pub(crate) fn validate_sql_identifier<'a>(raw: &'a str, field: &str) -> laravel::Result<&'a str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(laravel::Error::msg(format!(
            "invalid SQL identifier for `{field}`: must be 1..=128 characters"
        )));
    }
    let bytes = trimmed.as_bytes();
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return Err(laravel::Error::msg(format!(
            "invalid SQL identifier `{trimmed}` for `{field}`: must start with an ASCII letter or `_`"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(laravel::Error::msg(format!(
            "invalid SQL identifier `{trimmed}` for `{field}`: only [A-Za-z0-9_] allowed"
        )));
    }
    Ok(trimmed)
}

/// Strictly validate a comma-separated list of index column specifications
/// (`col [ASC|DESC], ...`), blocking SQL injection (`;`, `--`, `/*`, quotes, expressions).
pub(crate) fn validate_index_columns(raw: &str) -> laravel::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(laravel::Error::msg(
            "invalid index columns: columns_sql cannot be empty",
        ));
    }
    if trimmed.contains(';')
        || trimmed.contains("--")
        || trimmed.contains("/*")
        || trimmed.contains("*/")
        || trimmed.contains('\'')
        || trimmed.contains('"')
        || trimmed.contains('`')
    {
        return Err(laravel::Error::msg(format!(
            "invalid index columns `{trimmed}`: unsafe SQL tokens are not allowed"
        )));
    }
    let mut normalized = Vec::new();
    for part in trimmed.split(',') {
        let tokens: Vec<&str> = part.split_whitespace().collect();
        match tokens.as_slice() {
            [col] => {
                let c = validate_sql_identifier(col, "column")?;
                normalized.push(c.to_owned());
            }
            [col, dir]
                if dir.eq_ignore_ascii_case("ASC") || dir.eq_ignore_ascii_case("DESC") =>
            {
                let c = validate_sql_identifier(col, "column")?;
                normalized.push(format!("{c} {}", dir.to_ascii_uppercase()));
            }
            _ => {
                return Err(laravel::Error::msg(format!(
                    "invalid index column spec `{}`: expected `<column>` or `<column> ASC|DESC`",
                    part.trim()
                )));
            }
        }
    }
    Ok(normalized.join(", "))
}
