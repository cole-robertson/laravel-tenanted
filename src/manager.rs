//! Core [`TenantManager`] built natively on `laravel::db::DatabaseManager`,
//! `DatabaseManager::using_connection`, `laravel::context`, and `laravel::event`.

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use laravel::config::database::ConnectionConfig;
use laravel::context::Context;
use laravel::db::{AnyConnection, Builder, DatabaseManager};

use crate::config::{MigrationKind, TenantConfig, TenantMigration, TenantPoolStats};
use crate::error::{NO_TENANT_CONNECTION, TenantedError, sanitize_tenant_id};
use crate::events::{
    TenantCreated, TenantDeleted, TenantEntered, TenantEvicted, TenantExited, TenantMigrated,
};

tokio::task_local! {
    /// Active tenant in the current Tokio task.
    /// `Some(tid)` means inside a tenant scope; `None` means explicitly inside `landlord(...)`.
    pub(crate) static CURRENT_TENANT: Option<String>;
}

static GLOBAL_MANAGER: OnceLock<Arc<TenantManager>> = OnceLock::new();

/// Install a fallback process-wide [`TenantManager`] for code running outside a `laravel::Application`
/// container scope. Inside a `laravel-rust` app using [`crate::TenantedServiceProvider`], the
/// manager is resolved automatically from the application's DI container (`Inject<TenantManager>`).
pub fn set_global_manager(manager: Arc<TenantManager>) {
    let _ = GLOBAL_MANAGER.set(manager);
}

/// Access the fallback globally installed [`TenantManager`], if set.
pub fn global_manager() -> Option<Arc<TenantManager>> {
    GLOBAL_MANAGER.get().cloned()
}

/// Resolve the active [`TenantManager`] from the current `laravel-rust` application container
/// (preferring per-app DI isolation so concurrent tests never collide), falling back to
/// [`global_manager`] when called outside an `Application::scope`.
pub async fn resolve_manager() -> Result<Arc<TenantManager>, TenantedError> {
    if Context::current().is_some()
        && let Ok(injected) = laravel::resolve::<TenantManager>().await
    {
        return Ok(injected.into());
    }
    global_manager().ok_or(TenantedError::NotConfigured)
}

/// Return the currently active tenant ID, if any.
///
/// Checks the task-local scope first (supporting nested `run(...)` and `landlord(...)` overrides),
/// then falls back to `laravel::context` so tasks spawned with `laravel::task::spawn` inherit the
/// active tenant seamlessly.
pub fn active_tenant(context_key: &str) -> Option<String> {
    if let Ok(scoped) = CURRENT_TENANT.try_with(|t| t.clone()) {
        return scoped;
    }
    if Context::current().is_some() {
        return laravel::context::get::<String>(context_key);
    }
    None
}

/// RAII guard that restores a `laravel::context` key when leaving a tenant or landlord scope
/// (even on early return, error, or panic/cancellation).
struct ContextRestoreGuard {
    key: String,
    previous: Option<serde_json::Value>,
    active: bool,
}

impl ContextRestoreGuard {
    fn set(key: &str, value: Option<&str>) -> Self {
        if Context::current().is_none() {
            return Self {
                key: String::new(),
                previous: None,
                active: false,
            };
        }
        let previous = laravel::context::get::<serde_json::Value>(key);
        match value {
            Some(v) => laravel::context::add(key, v),
            None => laravel::context::forget(key),
        }
        Self {
            key: key.to_owned(),
            previous,
            active: true,
        }
    }
}

impl Drop for ContextRestoreGuard {
    fn drop(&mut self) {
        if !self.active || Context::current().is_none() {
            return;
        }
        match &self.previous {
            Some(prev) => laravel::context::add(&self.key, prev),
            None => laravel::context::forget(&self.key),
        }
    }
}

struct PoolState {
    lru: VecDeque<String>,
    migrated: HashSet<String>,
    evictions: u64,
}

/// Storage-agnostic database-per-tenant manager built directly on `laravel::db::DatabaseManager`.
///
/// Inject directly into controllers, jobs, listeners, and Artisan commands as `Inject<TenantManager>`
/// when registered via [`crate::TenantedServiceProvider`].
pub struct TenantManager {
    db: Arc<DatabaseManager>,
    pub config: TenantConfig,
    landlord_connection: String,
    state: Mutex<PoolState>,
    migrate_lock: tokio::sync::Mutex<()>,
}

impl TenantManager {
    /// Wrap an explicit `DatabaseManager` (ideal for tests or custom app wiring).
    ///
    /// If `config.require_tenant` is enabled, immediately arms fail-closed mode on `db` so any
    /// query executed outside `run(...)` or `landlord(...)` fails closed.
    pub fn new(db: Arc<DatabaseManager>, config: TenantConfig) -> Self {
        let landlord_connection = config
            .landlord_connection
            .clone()
            .unwrap_or_else(|| db.default_connection_name());

        let mgr = Self {
            db,
            config,
            landlord_connection,
            state: Mutex::new(PoolState {
                lru: VecDeque::new(),
                migrated: HashSet::new(),
                evictions: 0,
            }),
            migrate_lock: tokio::sync::Mutex::new(()),
        };

        if mgr.config.require_tenant {
            mgr.arm_fail_closed();
        }
        mgr
    }

    /// Arm fail-closed mode on the underlying `DatabaseManager`.
    pub fn arm_fail_closed(&self) {
        self.db.set_default_connection(NO_TENANT_CONNECTION);
    }

    /// Name of the central (shared / non-tenanted) database connection.
    pub fn central_connection_name(&self) -> &str {
        &self.landlord_connection
    }

    /// Alias for [`Self::central_connection_name`].
    pub fn landlord_connection_name(&self) -> &str {
        self.central_connection_name()
    }

    /// Name of the `DatabaseManager` connection registered for `tenant_id` (e.g. `"tenant_acme"`).
    pub fn connection_name(&self, tenant_id: &str) -> Result<String, TenantedError> {
        let clean = sanitize_tenant_id(tenant_id)?;
        Ok(format!("{}{}", self.config.connection_prefix, clean))
    }

    /// Check whether `tenant_id` already exists (via custom hook, local SQLite file check, or active pool).
    pub fn exists(&self, tenant_id: &str) -> laravel::Result<bool> {
        let clean = sanitize_tenant_id(tenant_id)?;
        if let Some(ref f) = self.config.exists_fn {
            return f(&clean);
        }
        {
            let st = self.state.lock().unwrap();
            if st.lru.iter().any(|t| t == &clean) {
                return Ok(true);
            }
        }
        if let Some(path) = local_sqlite_file_path(&self.config.render_url(&clean)?) {
            return Ok(path.is_file());
        }
        Ok(false)
    }

    /// Run an async block strictly scoped to `tenant_id`.
    ///
    /// Inside `fut`:
    /// - `laravel::db::using_connection("tenant_<id>", ...)` is active, so **every native `#[model]`,
    ///   `create!(...)`, `db::table(...)`, `db::query!(...)`, `db::transaction(...)`, route model
    ///   binding, and DB validation rule automatically hits this tenant's database!**
    /// - Models with an explicit `#[model(connection = "landlord")]` continue hitting the landlord DB.
    /// - `laravel::context` carries `tenant = "<id>"`, automatically tagging structured logs AND
    ///   propagating the tenant into any dispatched `laravel::queue` jobs!
    /// - `TenantEntered` and `TenantExited` lifecycle events are dispatched automatically.
    pub async fn run<F, T>(&self, tenant_id: &str, fut: F) -> laravel::Result<T>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        let clean = sanitize_tenant_id(tenant_id)?;
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);

        // Enforce `auto_create(false)` before registering a new pool.
        if !self.config.auto_create && !self.exists(&clean)? {
            return Err(TenantedError::TenantNotFound { tenant: clean }.into());
        }

        // Ensure connection is registered in DatabaseManager and lazily migrated.
        let _conn = self.open_connection_inner(&clean, true).await?;

        let _ctx_guard = ContextRestoreGuard::set(&self.config.context_key, Some(&clean));

        if Context::current().is_some() {
            let _ = TenantEntered {
                tenant: clean.clone(),
                connection: conn_name.clone(),
            }
            .dispatch()
            .await;
        }

        let result = self
            .db
            .using_connection(
                conn_name,
                CURRENT_TENANT.scope(Some(clean.clone()), Box::pin(fut)),
            )
            .await;

        if Context::current().is_some() {
            let _ = TenantExited { tenant: clean }.dispatch().await;
        }

        result
    }

    /// Temporarily execute `fut` outside any tenant scope on the central (shared) database
    /// connection — exact sibling of `laravel::model::without_events` and Rails' `without_tenant`.
    /// Restores the outer tenant scope cleanly upon exit.
    pub async fn without_tenant<F, T>(&self, fut: F) -> laravel::Result<T>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        let _ctx_guard = ContextRestoreGuard::set(&self.config.context_key, None);
        self.db
            .using_connection(
                self.landlord_connection.clone(),
                CURRENT_TENANT.scope(None, Box::pin(fut)),
            )
            .await
    }

    /// Alias for [`Self::without_tenant`] familiar to `spatie/laravel-multitenancy` users.
    pub async fn landlord<F, T>(&self, fut: F) -> laravel::Result<T>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        self.without_tenant(fut).await
    }

    /// Explicitly provision and migrate a new tenant database.
    ///
    /// Returns [`TenantedError::TenantAlreadyExists`] if the tenant already exists.
    pub async fn create(&self, tenant_id: &str) -> laravel::Result<AnyConnection> {
        let clean = sanitize_tenant_id(tenant_id)?;
        if self.exists(&clean)? {
            return Err(TenantedError::TenantAlreadyExists { tenant: clean }.into());
        }
        let conn = self.open_connection_inner(&clean, true).await?;
        // Force SQLite file materialization even when there are zero migrations configured.
        if self.config.migrations.is_empty() {
            let _ = conn.query("SELECT 1").select().await?;
        }
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);
        if Context::current().is_some() {
            let _ = TenantCreated {
                tenant: clean,
                connection: conn_name,
            }
            .dispatch()
            .await;
        }
        Ok(conn)
    }

    /// Run all pending migrations on one tenant database and return the list of newly applied
    /// migration names.
    pub async fn migrate(&self, tenant_id: &str) -> laravel::Result<Vec<String>> {
        let clean = sanitize_tenant_id(tenant_id)?;
        let conn = self.open_connection_inner(&clean, false).await?;
        let _guard = self.migrate_lock.lock().await;
        let applied = run_migrations(&conn, &clean, &self.config.migrations).await?;
        self.state.lock().unwrap().migrated.insert(clean.clone());
        if !applied.is_empty() && Context::current().is_some() {
            let _ = TenantMigrated {
                tenant: clean,
                applied: applied.clone(),
            }
            .dispatch()
            .await;
        }
        Ok(applied)
    }

    /// Run pending migrations across all discovered tenants. Returns `(tenant_id, applied_migrations)`.
    pub async fn migrate_all(&self) -> laravel::Result<Vec<(String, Vec<String>)>> {
        let tenants = self.list_tenants()?;
        let mut results = Vec::with_capacity(tenants.len());
        for tid in tenants {
            let applied = self.migrate(&tid).await?;
            results.push((tid, applied));
        }
        Ok(results)
    }

    /// Discover all known tenants (combining custom lister, local SQLite template scan, and open LRU pools).
    pub fn list_tenants(&self) -> laravel::Result<Vec<String>> {
        let mut set = BTreeSet::new();
        if let Some(ref lister) = self.config.lister {
            for raw in lister()? {
                if let Ok(clean) = sanitize_tenant_id(&raw) {
                    set.insert(clean);
                }
            }
        } else if let Some(discovered) = scan_local_sqlite_tenants(&self.config.url_template) {
            for tid in discovered {
                set.insert(tid);
            }
        }
        {
            let st = self.state.lock().unwrap();
            for tid in &st.lru {
                set.insert(tid.clone());
            }
        }
        Ok(set.into_iter().collect())
    }

    /// Obtain a native `laravel::db::AnyConnection` for `tenant_id`.
    /// Registers the connection dynamically in `DatabaseManager` if not yet open, applies lazy
    /// migrations once, and evicts the least-recently-used tenant if `max_open_tenants` is exceeded.
    pub async fn connection(&self, tenant_id: &str) -> laravel::Result<AnyConnection> {
        let clean = sanitize_tenant_id(tenant_id)?;
        if !self.config.auto_create && !self.exists(&clean)? {
            return Err(TenantedError::TenantNotFound { tenant: clean }.into());
        }
        self.open_connection_inner(&clean, true).await
    }

    async fn open_connection_inner(
        &self,
        clean: &str,
        run_lazy: bool,
    ) -> laravel::Result<AnyConnection> {
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);

        let (already_open, needs_migration, to_evict) = {
            let mut st = self.state.lock().unwrap();
            let open = st.lru.iter().any(|t| t == clean);
            if open {
                st.lru.retain(|t| t != clean);
                st.lru.push_back(clean.to_owned());
                let nm = run_lazy
                    && !self.config.migrations.is_empty()
                    && !st.migrated.contains(clean);
                (true, nm, None)
            } else {
                let mut evict = None;
                if st.lru.len() >= self.config.max_open_tenants.max(1)
                    && let Some(oldest) = st.lru.pop_front()
                {
                    st.evictions += 1;
                    evict = Some(oldest);
                }
                st.lru.push_back(clean.to_owned());
                let nm = run_lazy
                    && !self.config.migrations.is_empty()
                    && !st.migrated.contains(clean);
                (false, nm, evict)
            }
        };

        if let Some(old_tid) = to_evict {
            let old_name = format!("{}{}", self.config.connection_prefix, old_tid);
            self.db.purge(&old_name);
            self.db.remove_connection(&old_name);
            if Context::current().is_some() {
                let _ = TenantEvicted { tenant: old_tid }.dispatch().await;
            }
        }

        if !already_open {
            let url = self.config.render_url(clean)?;
            if self.config.create_local_dirs {
                ensure_local_sqlite_parent_dir(&url);
            }
            let mut cc = ConnectionConfig::new(url.clone())
                .max_connections(self.config.max_connections_per_tenant);

            if !self.config.init_sql.is_empty() {
                for &sql in &self.config.init_sql {
                    cc = cc.initialize(sql);
                }
            } else if url.starts_with("sqlite:") {
                if url.contains("vfs=litevault") || url.contains("vfs=s3ltx") {
                    cc = cc
                        .initialize("PRAGMA busy_timeout = 15000")
                        .initialize("PRAGMA foreign_keys = ON");
                } else {
                    cc = cc
                        .initialize("PRAGMA journal_mode = WAL")
                        .initialize("PRAGMA synchronous = NORMAL")
                        .initialize("PRAGMA busy_timeout = 5000")
                        .initialize("PRAGMA foreign_keys = ON");
                }
            }
            self.db.add_connection(conn_name.clone(), cc);
        }

        let conn = self.db.connection(&conn_name)?;

        if needs_migration {
            let _guard = self.migrate_lock.lock().await;
            let still_needed = !self.state.lock().unwrap().migrated.contains(clean);
            if still_needed {
                let applied = run_migrations(&conn, clean, &self.config.migrations).await?;
                self.state.lock().unwrap().migrated.insert(clean.to_owned());
                if !applied.is_empty() && Context::current().is_some() {
                    let _ = TenantMigrated {
                        tenant: clean.to_owned(),
                        applied,
                    }
                    .dispatch()
                    .await;
                }
            }
        }

        Ok(conn)
    }

    /// Convenience helper returning a native `laravel::db::Builder` scoped to `tenant_id`.
    pub async fn table(
        &self,
        tenant_id: &str,
        table_name: impl Into<String>,
    ) -> laravel::Result<Builder> {
        let conn = self.connection(tenant_id).await?;
        Ok(conn.table(table_name.into()))
    }

    /// Evict and close one tenant's connection pool cleanly.
    pub fn evict(&self, tenant_id: &str) -> laravel::Result<()> {
        let clean = sanitize_tenant_id(tenant_id)?;
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);
        {
            let mut st = self.state.lock().unwrap();
            st.lru.retain(|t| t != &clean);
        }
        self.db.purge(&conn_name);
        self.db.remove_connection(&conn_name);
        Ok(())
    }

    /// Evict a tenant's connection pool and delete its backing database (via `TenantConfig::on_delete`
    /// if configured, or by removing the local SQLite database file + `-wal`/`-shm` sidecars).
    ///
    /// Returns [`TenantedError::TenantNotFound`] if the tenant does not exist.
    pub async fn delete(&self, tenant_id: &str) -> laravel::Result<()> {
        let clean = sanitize_tenant_id(tenant_id)?;
        if !self.exists(&clean)? {
            return Err(TenantedError::TenantNotFound { tenant: clean }.into());
        }
        self.evict(&clean)?;
        {
            let mut st = self.state.lock().unwrap();
            st.migrated.remove(&clean);
        }

        if let Some(ref deleter) = self.config.delete_fn {
            deleter(&clean)?;
        } else if let Some(path) = local_sqlite_file_path(&self.config.render_url(&clean)?) {
            for suffix in ["", "-wal", "-shm"] {
                let candidate = PathBuf::from(format!("{}{suffix}", path.display()));
                if candidate.is_file() {
                    std::fs::remove_file(&candidate).map_err(|e| {
                        laravel::Error::msg(format!(
                            "failed to remove `{}`: {e}",
                            candidate.display()
                        ))
                    })?;
                }
            }
            if let Some(parent) = path.parent()
                && parent.is_dir()
                && parent
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.eq_ignore_ascii_case(&clean))
            {
                let _ = std::fs::remove_dir(parent);
            }
        } else {
            return Err(laravel::Error::msg(format!(
                "cannot delete remote tenant `{clean}` without configuring TenantConfig::on_delete(...)"
            )));
        }

        if Context::current().is_some() {
            let _ = TenantDeleted { tenant: clean }.dispatch().await;
        }
        Ok(())
    }

    /// Evict and close all currently open tenant connection pools (useful on graceful shutdown).
    pub fn evict_all(&self) -> usize {
        let all: Vec<String> = {
            let mut st = self.state.lock().unwrap();
            st.lru.drain(..).collect()
        };
        let n = all.len();
        for tid in all {
            let conn_name = format!("{}{}", self.config.connection_prefix, tid);
            self.db.purge(&conn_name);
            self.db.remove_connection(&conn_name);
        }
        n
    }

    pub fn stats(&self) -> TenantPoolStats {
        let st = self.state.lock().unwrap();
        let mut active: Vec<String> = st.lru.iter().cloned().collect();
        active.sort();
        TenantPoolStats {
            open_tenants: st.lru.len(),
            max_open_tenants: self.config.max_open_tenants,
            total_evictions: st.evictions,
            active_tenant_ids: active,
        }
    }
}

fn local_sqlite_file_path(url: &str) -> Option<PathBuf> {
    if url.contains("vfs=litevault") || url.contains("vfs=s3ltx") || url.contains(":memory:") {
        return None;
    }
    let rest = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:"))?;
    let path_str = rest.split('?').next().unwrap_or(rest);
    if path_str.is_empty() || path_str.starts_with("file:") {
        return None;
    }
    Some(PathBuf::from(path_str))
}

fn ensure_local_sqlite_parent_dir(url: &str) {
    if let Some(path) = local_sqlite_file_path(url)
        && let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _ = std::fs::create_dir_all(parent);
    }
}

/// Automatically discover local SQLite tenant databases matching `sqlite://<dir>/{tenant}/<file>`
/// or `sqlite://<dir>/{tenant}.sqlite3`.
fn scan_local_sqlite_tenants(template: &str) -> Option<Vec<String>> {
    if template.contains("vfs=litevault")
        || template.contains("vfs=s3ltx")
        || template.contains(":memory:")
    {
        return None;
    }
    let rest = template
        .strip_prefix("sqlite://")
        .or_else(|| template.strip_prefix("sqlite:"))?;
    let path_tpl = rest.split('?').next().unwrap_or(rest);
    let placeholder = if path_tpl.contains("{tenant}") {
        "{tenant}"
    } else if path_tpl.contains("%{tenant}") {
        "%{tenant}"
    } else {
        return None;
    };
    let (prefix, suffix) = path_tpl.split_once(placeholder)?;
    let prefix_path = Path::new(prefix);
    let (scan_dir, file_prefix) = if prefix.ends_with('/') || prefix.ends_with('\\') {
        (prefix_path.to_path_buf(), "")
    } else {
        let parent = prefix_path.parent()?.to_path_buf();
        let fp = prefix_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("");
        (parent, fp)
    };

    let entries = std::fs::read_dir(&scan_dir).ok()?;
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let fname = entry.file_name();
        let Some(name_str) = fname.to_str() else {
            continue;
        };
        if !name_str.starts_with(file_prefix) {
            continue;
        }
        let after_prefix = &name_str[file_prefix.len()..];
        if suffix.starts_with('/') || suffix.starts_with('\\') {
            // Directory-per-tenant: `<scan_dir>/<tenant>/<rest>`
            let candidate_tid = after_prefix;
            if let Ok(clean) = sanitize_tenant_id(candidate_tid) {
                let expected = entry.path().join(suffix.trim_start_matches(['/', '\\']));
                if expected.is_file() {
                    found.push(clean);
                }
            }
        } else if let Some(candidate_tid) = after_prefix.strip_suffix(suffix) {
            // File-per-tenant: `<scan_dir>/<prefix><tenant><suffix>`
            if entry.path().is_file()
                && let Ok(clean) = sanitize_tenant_id(candidate_tid)
            {
                found.push(clean);
            }
        }
    }
    Some(found)
}

/// Apply pending tenant migrations inside transactions and record them in the standard Laravel
/// `migrations(id, migration, batch)` table.
async fn run_migrations(
    conn: &AnyConnection,
    tenant: &str,
    migrations: &[TenantMigration],
) -> laravel::Result<Vec<String>> {
    if migrations.is_empty() {
        return Ok(Vec::new());
    }

    if !conn.schema().has_table("migrations").await? {
        conn.schema()
            .create("migrations", |table| {
                table.increments("id");
                table.string("migration");
                table.integer("batch");
            })
            .await?;
    }

    let rows = conn
        .query("SELECT migration, batch FROM migrations ORDER BY batch, migration")
        .use_write_connection()
        .select()
        .await?;

    let mut ran = HashSet::new();
    let mut max_batch: i64 = 0;
    for row in &rows {
        let name: String = row.try_get("migration")?;
        let batch: i64 = row.try_get("batch")?;
        ran.insert(name);
        if batch > max_batch {
            max_batch = batch;
        }
    }

    let next_batch = max_batch + 1;
    let mut applied = Vec::new();

    for migration in migrations {
        if ran.contains(&migration.name) {
            continue;
        }
        let mig_name = migration.name.clone();
        let kind = migration.kind.clone();
        let res = conn
            .transaction(async move |tx| {
                match &kind {
                    MigrationKind::Sql(sql) => {
                        tx.query(*sql).statement().await?;
                    }
                    MigrationKind::Transaction(step) => {
                        step(tx).await?;
                    }
                }
                tx.query("INSERT INTO migrations (migration, batch) VALUES (?, ?)")
                    .bind(&mig_name)
                    .bind(next_batch)
                    .insert()
                    .await?;
                Ok(())
            })
            .await;

        if let Err(err) = res {
            return Err(TenantedError::MigrationFailed {
                tenant: tenant.to_owned(),
                name: migration.name.clone(),
                message: err.to_string(),
            }
            .into());
        }
        applied.push(migration.name.clone());
    }

    Ok(applied)
}
