//! Core [`TenantManager`] built natively on `laravel::db::DatabaseManager`,
//! `DatabaseManager::using_connection`, `laravel::context`, and `laravel::event`.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use laravel::config::database::ConnectionConfig;
use laravel::context::Context;
use laravel::db::{Connection, Builder, DatabaseManager};

use crate::cache::{DurableEpochStore, TenantCacheEpochs};
use crate::config::{MigrationKind, TenantConfig, TenantMigration, TenantPoolStats};
use crate::error::{NO_TENANT_CONNECTION, TenantedError, sanitize_tenant_id};
use crate::events::{
    TenantCreated, TenantDeleted, TenantEntered, TenantEvicted, TenantExited, TenantMigrated,
};
use crate::middleware::{TenantAuthDecision, TenantAuthPolicy};

tokio::task_local! {
    /// Active tenant in the current Tokio task.
    /// `Some(tid)` means inside a tenant scope; `None` means explicitly inside `without_tenant(...)`.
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

/// Return the currently active tenant ID, verifying that the task-local scope (`CURRENT_TENANT`)
/// and `laravel::context[context_key]` agree when both are in play.
///
/// Fails closed with [`TenantedError::TenantContextMismatch`] if `CURRENT_TENANT` and
/// `laravel::context[context_key]` disagree (for example, if application code manually mutated
/// `laravel::context["tenant"]` while inside a different tenant's DB scope), preventing
/// split-brain where DB queries hit Tenant A while cache/storage/broadcast hit Tenant B.
pub fn active_tenant_checked(context_key: &str) -> Result<Option<String>, TenantedError> {
    let ctx_present = Context::current().is_some();
    let ctx_val = if ctx_present {
        laravel::context::get::<String>(context_key)
    } else {
        None
    };

    if let Ok(scoped) = CURRENT_TENANT.try_with(|t| t.clone()) {
        if ctx_present && scoped != ctx_val {
            return Err(TenantedError::TenantContextMismatch {
                scoped,
                context: ctx_val,
            });
        }
        return Ok(scoped);
    }

    Ok(ctx_val)
}

/// Return the currently active tenant ID, if any.
///
/// Checks the task-local scope first (supporting nested `run(...)` and `without_tenant(...)` overrides),
/// verifies consistency with `laravel::context[context_key]` (failing closed to `None` with an
/// error log on mismatch), and falls back to `laravel::context` so tasks spawned with
/// `laravel::task::spawn` inherit the active tenant.
pub fn active_tenant(context_key: &str) -> Option<String> {
    match active_tenant_checked(context_key) {
        Ok(tid) => tid,
        Err(err) => {
            tracing::error!(error = %err, "laravel-tenanted: failing closed on tenant context mismatch");
            None
        }
    }
}

/// Per-`laravel::context::Context` active scope tracker so concurrent `tokio::join!` /
/// `tokio::select!` branches on the same request never corrupt or leak `laravel::context[key]`
/// when completing out of order, while preserving `laravel::task::spawn` inheritance across
/// `.await` points while a scope is live.
struct ContextScopeEntry {
    baseline: Option<serde_json::Value>,
    active: Vec<(u64, Option<String>)>,
}

static CONTEXT_SCOPES: OnceLock<Mutex<HashMap<(u64, String), ContextScopeEntry>>> = OnceLock::new();
static NEXT_SCOPE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
static NEXT_CTX_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
const HIDDEN_CTX_ID_KEY: &str = "__laravel_tenanted_ctx_id";

/// How long a connection to a LiteBucket tenant lives, instead of the framework's 30 minutes.
///
/// LiteBucket drops a database from memory when its last connection closes. Opening it again downloads
/// the whole database. And if the bucket can't be reached at that moment, commits that were answered but
/// not uploaded yet are gone. It is not unlimited because opening it again is also what compares this
/// process with the bucket.
///
/// **This relies on exactly one long-lived process that writes**, so no second server and no deploy where
/// the old and the new one overlap. With several, LiteBucket 0.3 can lose parts of a database in the bucket,
/// and a process that keeps it open for a day doesn't notice. Short commands beside the one server are fine.
const LITEBUCKET_MAX_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

/// How long an unused connection to a LiteBucket tenant stays open, instead of 10 minutes.
///
/// So that a quiet tenant outlasts a usual outage of the bucket too. Anything that visits every tenant more
/// often than this, such as an hourly job, keeps them all open until [`LITEBUCKET_MAX_LIFETIME`]. A
/// database that was written to renews its write lease for as long as it is open, about 5,900 requests an
/// hour. Keep both well below LiteBucket's retention (7 days): a database nobody has queried for longer than
/// that must not still be open.
const LITEBUCKET_IDLE_TIMEOUT: Duration = Duration::from_secs(4 * 60 * 60);

fn is_litebucket_url(url: &str) -> bool {
    url.contains("vfs=litebucket") || url.contains("vfs=s3ltx")
}

fn context_scopes() -> &'static Mutex<HashMap<(u64, String), ContextScopeEntry>> {
    CONTEXT_SCOPES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn current_context_id() -> Option<u64> {
    Context::current()?;
    if let Some(id) = laravel::context::get_hidden::<u64>(HIDDEN_CTX_ID_KEY) {
        return Some(id);
    }
    let id = NEXT_CTX_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    laravel::context::add_hidden(HIDDEN_CTX_ID_KEY, id);
    Some(id)
}

fn apply_context_value(key: &str, value: Option<&str>) {
    match value {
        Some(v) => laravel::context::add(key, v),
        None => laravel::context::forget(key),
    }
}

struct ContextSyncFuture<F> {
    ctx_id: Option<u64>,
    scope_id: u64,
    key: String,
    value: Option<String>,
    inner: Pin<Box<F>>,
}

impl<F> ContextSyncFuture<F> {
    fn new(key: impl Into<String>, value: Option<String>, fut: F) -> Self {
        let key = key.into();
        let scope_id = NEXT_SCOPE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ctx_id = current_context_id();
        if let Some(cid) = ctx_id {
            let mut map = context_scopes().lock().unwrap_or_else(|e| e.into_inner());
            let entry = map
                .entry((cid, key.clone()))
                .or_insert_with(|| ContextScopeEntry {
                    baseline: laravel::context::get::<serde_json::Value>(&key),
                    active: Vec::new(),
                });
            entry.active.push((scope_id, value.clone()));
            apply_context_value(&key, value.as_deref());
        }
        Self {
            ctx_id,
            scope_id,
            key,
            value,
            inner: Box::pin(fut),
        }
    }
}

impl<F> Drop for ContextSyncFuture<F> {
    fn drop(&mut self) {
        let Some(cid) = self.ctx_id else {
            return;
        };
        if Context::current().is_none() {
            let mut map = context_scopes().lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get_mut(&(cid, self.key.clone())) {
                entry.active.retain(|(id, _)| *id != self.scope_id);
                if entry.active.is_empty() {
                    map.remove(&(cid, self.key.clone()));
                }
            }
            return;
        }
        let restore_action: Result<Option<String>, Option<serde_json::Value>> = {
            let mut map = context_scopes().lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get_mut(&(cid, self.key.clone())) {
                entry.active.retain(|(id, _)| *id != self.scope_id);
                if let Some((_, top_val)) = entry.active.last() {
                    Ok(top_val.clone())
                } else {
                    let baseline = entry.baseline.clone();
                    map.remove(&(cid, self.key.clone()));
                    Err(baseline)
                }
            } else {
                Err(None)
            }
        };
        match restore_action {
            Ok(active_val) => apply_context_value(&self.key, active_val.as_deref()),
            Err(Some(prev)) => laravel::context::add(&self.key, prev),
            Err(None) => laravel::context::forget(&self.key),
        }
    }
}

impl<F: Future> Future for ContextSyncFuture<F> {
    type Output = F::Output;

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        if this.ctx_id.is_some() && Context::current().is_some() {
            apply_context_value(&this.key, this.value.as_deref());
        }
        this.inner.as_mut().poll(cx)
    }
}

struct PoolState {
    lru: VecDeque<String>,
    migrated: HashSet<String>,
    in_flight: HashMap<String, usize>,
    deleting: HashSet<String>,
    owned_connections: HashSet<String>,
    evictions: u64,
}

impl PoolState {
    fn touch_lru(&mut self, tid: &str) {
        self.lru.retain(|t| t != tid);
        self.lru.push_back(tid.to_owned());
    }

    fn pin(&mut self, tid: &str) {
        *self.in_flight.entry(tid.to_owned()).or_insert(0) += 1;
    }

    fn unpin(&mut self, tid: &str) {
        if let Some(count) = self.in_flight.get_mut(tid) {
            if *count <= 1 {
                self.in_flight.remove(tid);
            } else {
                *count -= 1;
            }
        }
    }

    /// Pop idle (`in_flight == 0`) tenants from the oldest end of the LRU until `lru.len() <= cap`
    /// or no idle tenants remain. Active in-flight tenants are NEVER evicted out from under running
    /// queries or transactions!
    fn pop_idle_evictions(&mut self, cap: usize) -> Vec<String> {
        let limit = cap.max(1);
        let mut evicted = Vec::new();
        while self.lru.len() > limit {
            let pos = self
                .lru
                .iter()
                .position(|tid| self.in_flight.get(tid).copied().unwrap_or(0) == 0);
            let Some(idx) = pos else {
                break;
            };
            if let Some(old_tid) = self.lru.remove(idx) {
                self.evictions += 1;
                evicted.push(old_tid);
            }
        }
        evicted
    }
}

/// RAII pin holding `in_flight[tenant] >= 1` for the entire duration of [`TenantManager::run`].
/// Prevents LRU eviction from purging a connection while queries are executing, and evicts any
/// excess idle pools cleanly on release (including on panic or future cancellation!).
struct InFlightGuard<'a> {
    manager: &'a TenantManager,
    tenant: String,
    active: bool,
}

impl<'a> InFlightGuard<'a> {
    fn new(manager: &'a TenantManager, tenant: String) -> Self {
        Self {
            manager,
            tenant,
            active: true,
        }
    }

    fn release(mut self) -> Vec<String> {
        self.active = false;
        self.manager.unpin_and_purge_excess(&self.tenant)
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let _ = self.manager.unpin_and_purge_excess(&self.tenant);
        }
    }
}

/// Owned RAII pin for spawned background tasks (`TenantManager::spawn_for_current` /
/// `laravel_tenanted::spawn`) keeping `in_flight[tenant] >= 1` until the spawned future finishes
/// or is cancelled/dropped.
struct OwnedInFlightGuard {
    manager: Arc<TenantManager>,
    tenant: String,
    active: bool,
}

impl OwnedInFlightGuard {
    fn new(manager: Arc<TenantManager>, tenant: String) -> Self {
        Self {
            manager,
            tenant,
            active: true,
        }
    }
}

impl Drop for OwnedInFlightGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let _ = self.manager.unpin_and_purge_excess(&self.tenant);
        }
    }
}

/// RAII guard that removes `tenant` from `PoolState::deleting` on drop (even on error or panic).
struct DeletingGuard<'a> {
    manager: &'a TenantManager,
    tenant: String,
}

impl Drop for DeletingGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.manager.state.lock().unwrap_or_else(|e| e.into_inner());
        st.deleting.remove(&self.tenant);
    }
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
    in_flight_notify: tokio::sync::Notify,
    tenant_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    cache_epochs: Arc<TenantCacheEpochs>,
    auth_policy: TenantAuthPolicy,
    scope_entries: std::sync::atomic::AtomicU64,
}

impl TenantManager {
    /// Wrap an explicit `DatabaseManager` (ideal for tests or custom app wiring).
    ///
    /// If `config.require_tenant` is enabled, immediately arms fail-closed mode on `db` so any
    /// query executed outside `run(...)` or `without_tenant(...)` fails closed.
    pub fn new(db: Arc<DatabaseManager>, config: TenantConfig) -> Self {
        Self::new_with_runtime(
            db,
            config,
            Arc::new(TenantCacheEpochs::new()),
            TenantAuthPolicy::default(),
        )
    }

    pub(crate) fn new_with_runtime(
        db: Arc<DatabaseManager>,
        config: TenantConfig,
        cache_epochs: Arc<TenantCacheEpochs>,
        auth_policy: TenantAuthPolicy,
    ) -> Self {
        let landlord_connection = config
            .landlord_connection
            .clone()
            .unwrap_or_else(|| db.default_connection_name());

        if !landlord_connection.is_empty() && landlord_connection != NO_TENANT_CONNECTION {
            cache_epochs.attach_durable_store(Arc::new(DurableEpochStore::new(
                Arc::clone(&db),
                landlord_connection.clone(),
            )));
        }

        let mgr = Self {
            db,
            config,
            landlord_connection,
            state: Mutex::new(PoolState {
                lru: VecDeque::new(),
                migrated: HashSet::new(),
                in_flight: HashMap::new(),
                deleting: HashSet::new(),
                owned_connections: HashSet::new(),
                evictions: 0,
            }),
            in_flight_notify: tokio::sync::Notify::new(),
            tenant_locks: Mutex::new(HashMap::new()),
            cache_epochs,
            auth_policy,
            scope_entries: std::sync::atomic::AtomicU64::new(0),
        };

        if mgr.config.require_tenant {
            mgr.arm_fail_closed();
        }
        mgr
    }

    /// Inspect the tenant authorization policy installed on this manager (shared by HTTP
    /// middleware, broadcast channel auth, and [`Self::authorize_request`]).
    pub fn auth_policy(&self) -> &TenantAuthPolicy {
        &self.auth_policy
    }

    /// Authorize an HTTP/WebSocket/SSE `request` to access `tenant` using the application's
    /// configured [`TenantAuthPolicy`], executing on the central/landlord connection BEFORE
    /// opening the target tenant's database.
    ///
    /// - Returns `Ok(None)` when authorized to proceed.
    /// - Returns `Ok(Some(response))` when the authorizer short-circuited with a custom response
    ///   (e.g. a redirect to `/login`).
    /// - Returns `Err(TenantedError::UnauthorizedTenant)` (`404`, indistinguishable from a missing
    ///   tenant) when denied (or when a `.trust_signed_session()` app receives a channel/request
    ///   targeting a different tenant than the active session).
    /// - Returns `Err(TenantedError::MissingTenantAuthorizer)` (`500`) when neither
    ///   `.authorize_tenant(...)`, `.allow_public_tenants()`, nor (for session resolvers)
    ///   `.trust_signed_session()` was configured.
    /// - Returns `Err(TenantedError::InvalidTenantId)` (`400`) when `tenant` fails validation.
    pub async fn authorize_request(
        &self,
        request: &laravel::http::Request,
        tenant: &str,
    ) -> laravel::Result<Option<laravel::http::Response>> {
        let tid = sanitize_tenant_id(tenant)?;
        if let Some(ref authorizer) = self.auth_policy.authorizer {
            let decision = self
                .without_tenant(authorizer.authorize(request, &tid))
                .await?;
            return match decision {
                TenantAuthDecision::Allow => Ok(None),
                TenantAuthDecision::Deny => {
                    Err(TenantedError::UnauthorizedTenant { tenant: tid }.into())
                }
                TenantAuthDecision::Respond(response) => Ok(Some(response)),
            };
        }

        if let Some(ref session_key) = self.auth_policy.signed_session_key
            && self.auth_policy.trust_signed_session
        {
            let session_tid = request
                .session()
                .ok()
                .and_then(|s| s.get::<String>(session_key))
                .and_then(|raw| sanitize_tenant_id(&raw).ok());
            if session_tid.as_deref() == Some(tid.as_str()) {
                return Ok(None);
            }
            return Err(TenantedError::UnauthorizedTenant { tenant: tid }.into());
        }

        if self.auth_policy.allow_public_tenants {
            return Ok(None);
        }

        Err(TenantedError::MissingTenantAuthorizer { tenant: tid }.into())
    }

    /// Number of times [`Self::run`] has been asked to enter a tenant scope (used by
    /// [`crate::testing::TenantIsolationAudit`] to tell an authorization `404` from a request that
    /// entered the tenant and then 404'd on a missing record).
    pub(crate) fn scope_entries(&self) -> u64 {
        self.scope_entries.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn cache_epochs(&self) -> Arc<TenantCacheEpochs> {
        Arc::clone(&self.cache_epochs)
    }

    async fn lock_tenant(&self, clean: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let mutex = {
            let mut map = self.tenant_locks.lock().unwrap();
            if map.len() > 2048 {
                map.retain(|_, v| Arc::strong_count(v) > 1);
            }
            Arc::clone(
                map.entry(clean.to_owned())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        mutex.lock_owned().await
    }

    fn unpin_and_purge_excess(&self, clean: &str) -> Vec<String> {
        let (evicted, now_idle) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.unpin(clean);
            let now_idle = st.in_flight.get(clean).copied().unwrap_or(0) == 0;
            let evicted = st.pop_idle_evictions(self.config.max_open_tenants);
            // Linearize `purge` + `remove_connection` with `state` so a concurrent re-open of
            // `old_tid` can never add a fresh connection before this eviction removes it!
            for old_tid in &evicted {
                let old_name = format!("{}{}", self.config.connection_prefix, old_tid);
                st.owned_connections.remove(&old_name);
                self.db.disconnect(&old_name);
                self.db.purge(&old_name);
                self.db.remove_connection(&old_name);
            }
            (evicted, now_idle)
        };
        if now_idle {
            self.in_flight_notify.notify_waiters();
        }
        evicted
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

    /// Non-blocking async variant of [`Self::exists`] that offloads custom `exists_fn` hooks
    /// (e.g. `laravel_litebucket::s3_tenant_exists`) onto Tokio's blocking thread pool so async
    /// worker threads are never stalled on S3/R2 network I/O.
    pub async fn exists_async(&self, tenant_id: &str) -> laravel::Result<bool> {
        let clean = sanitize_tenant_id(tenant_id)?;
        if let Some(ref f) = self.config.exists_fn {
            let f = Arc::clone(f);
            let tid = clean.clone();
            return tokio::task::spawn_blocking(move || f(&tid))
                .await
                .map_err(|e| {
                    laravel::Error::msg(format!("tenant exists hook task failed: {e}"))
                })?;
        }
        self.exists(&clean)
    }

    /// Run an async block strictly scoped to `tenant_id`.
    ///
    /// Inside `fut`:
    /// - `laravel::db::using_connection("tenant_<id>", ...)` is active, so **every native `#[model]`,
    ///   `create!(...)`, `db::table(...)`, `db::query!(...)`, `db::transaction(...)`, route model
    ///   binding, and DB validation rule automatically hits this tenant's database!**
    /// - Models with an explicit `#[model(connection = "central")]` continue hitting the central DB.
    /// - `laravel::context` carries `tenant = "<id>"`, automatically tagging structured logs AND
    ///   propagating the tenant into any dispatched `laravel::queue` jobs!
    /// - The tenant's connection pool is pinned in-flight for the duration of `fut` so LRU eviction
    ///   never interrupts active queries or transactions.
    /// - `TenantEntered` and `TenantExited` lifecycle events are dispatched automatically.
    pub fn run<F, T>(&self, tenant_id: &str, fut: F) -> impl Future<Output = laravel::Result<T>>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        let fut = Box::pin(fut);
        self.run_inner(tenant_id, self.config.auto_create, fut)
    }

    /// Run an async block strictly scoped to an **already existing** `tenant_id`, NEVER
    /// auto-creating or resurrecting a missing/deleted tenant database (even when
    /// `config.auto_create` is `true`).
    ///
    /// Used by [`crate::TenantQueueMiddleware`] so queued jobs for a deleted tenant fail cleanly
    /// instead of silently recreating the tenant's database.
    pub fn run_existing<F, T>(
        &self,
        tenant_id: &str,
        fut: F,
    ) -> impl Future<Output = laravel::Result<T>>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        let fut = Box::pin(fut);
        self.run_inner(tenant_id, false, fut)
    }

    async fn run_inner<F, T>(
        &self,
        tenant_id: &str,
        allow_auto_create: bool,
        fut: F,
    ) -> laravel::Result<T>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        let clean = sanitize_tenant_id(tenant_id)?;
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);
        self.scope_entries
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);

        // Ensure connection is open, migrated, and pinned in-flight before executing `fut`.
        // Boxed so deeply nested `run(...)` scopes keep a tiny stack frame even in debug builds.
        let pin = Box::pin(self.acquire_pinned_connection(&clean, allow_auto_create)).await?;

        let entered_tenant = clean.clone();
        let entered_conn = conn_name.clone();
        let ctx_key = self.config.context_key.clone();
        let ctx_tenant = clean.clone();
        let result = self
            .db
            .using_connection(
                conn_name,
                CURRENT_TENANT.scope(
                    Some(clean),
                    ContextSyncFuture::new(ctx_key, Some(ctx_tenant), async move {
                        if Context::current().is_some() {
                            let _ = TenantEntered {
                                tenant: entered_tenant.clone(),
                                connection: entered_conn,
                            }
                            .dispatch()
                            .await;
                        }

                        let outcome = fut.await;

                        if Context::current().is_some() {
                            let _ = TenantExited {
                                tenant: entered_tenant,
                            }
                            .dispatch()
                            .await;
                        }

                        outcome
                    }),
                ),
            )
            .await;

        let evicted = pin.release();
        for old_tid in evicted {
            if Context::current().is_some() {
                let _ = TenantEvicted { tenant: old_tid }.dispatch().await;
            }
        }

        result
    }

    /// Spawn a background Tokio task pinned to the currently active tenant.
    ///
    /// Unlike raw `tokio::spawn` or `laravel::task::spawn`, this captures `CURRENT_TENANT`,
    /// binds `db.using_connection` to the tenant's pool, AND holds an in-flight pin until the
    /// spawned task completes so LRU eviction and `TenantManager::delete` never yank the pool out
    /// from underneath the running task.
    ///
    /// Fails closed with [`TenantedError::NoTenant`] if no tenant is active,
    /// [`TenantedError::TenantContextMismatch`] on split-brain context, or
    /// [`TenantedError::TenantBusy`] if the tenant is currently being deleted.
    pub fn spawn_for_current<F, T>(
        self: &Arc<Self>,
        fut: F,
    ) -> laravel::Result<tokio::task::JoinHandle<T>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let raw =
            active_tenant_checked(&self.config.context_key)?.ok_or(TenantedError::NoTenant)?;
        self.spawn_for(&raw, fut)
    }

    /// Spawn a background Tokio task explicitly pinned to `tenant_id` (holding an in-flight pin
    /// until the spawned task completes).
    pub fn spawn_for<F, T>(
        self: &Arc<Self>,
        tenant_id: &str,
        fut: F,
    ) -> laravel::Result<tokio::task::JoinHandle<T>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let clean = sanitize_tenant_id(tenant_id)?;
        let pin = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.deleting.contains(&clean) {
                return Err(TenantedError::TenantBusy { tenant: clean }.into());
            }
            st.pin(&clean);
            OwnedInFlightGuard::new(Arc::clone(self), clean.clone())
        };

        let mgr = Arc::clone(self);
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);
        let ctx_key = self.config.context_key.clone();
        let scoped = async move {
            let _pin = pin;
            let _ = mgr.connection(&clean).await;
            mgr.db
                .using_connection(
                    conn_name,
                    CURRENT_TENANT.scope(
                        Some(clean.clone()),
                        ContextSyncFuture::new(ctx_key, Some(clean), fut),
                    ),
                )
                .await
        };

        let handle = if Context::current().is_some() {
            laravel::task::spawn(scoped)
        } else {
            tokio::spawn(scoped)
        };
        Ok(handle)
    }

    async fn acquire_pinned_connection(
        &self,
        clean: &str,
        allow_auto_create: bool,
    ) -> laravel::Result<InFlightGuard<'_>> {
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);

        // Lock-free async fast path: tenant is already open and migrated.
        let fast_hit = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.deleting.contains(clean) {
                return Err(TenantedError::TenantBusy {
                    tenant: clean.to_owned(),
                }
                .into());
            }
            let open = st.lru.iter().any(|t| t == clean);
            let migrated_ok = self.config.migrations.is_empty() || st.migrated.contains(clean);
            if open && migrated_ok {
                st.touch_lru(clean);
                st.pin(clean);
                true
            } else {
                false
            }
        };

        if fast_hit {
            if self.db.connection(&conn_name).is_ok() {
                return Ok(InFlightGuard::new(self, clean.to_owned()));
            }
            // Connection was explicitly evicted/deleted concurrently; drop pin and fall through.
            let _ = self.unpin_and_purge_excess(clean);
        }

        // Slow path: serialize cold-open / migration per tenant so concurrent requests never race
        // on `add_connection` or duplicate migrations.
        let _tlock = self.lock_tenant(clean).await;
        if self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .deleting
            .contains(clean)
        {
            return Err(TenantedError::TenantBusy {
                tenant: clean.to_owned(),
            }
            .into());
        }
        if !allow_auto_create && !self.exists_async(clean).await? {
            return Err(TenantedError::TenantNotFound {
                tenant: clean.to_owned(),
            }
            .into());
        }

        let (_conn, pin) = Box::pin(self.open_connection_locked(clean, true, true)).await?;
        Ok(pin.expect("pin=true always returns InFlightGuard"))
    }

    /// Temporarily execute `fut` outside any tenant scope on the central (shared) database
    /// connection — exact sibling of `laravel::model::without_events` and Rails' `without_tenant`.
    /// Restores the outer tenant scope cleanly upon exit.
    pub fn without_tenant<F, T>(&self, fut: F) -> impl Future<Output = laravel::Result<T>>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        let fut = Box::pin(fut);
        async move {
            let ctx_key = self.config.context_key.clone();
            self.db
                .using_connection(
                    self.landlord_connection.clone(),
                    CURRENT_TENANT.scope(None, ContextSyncFuture::new(ctx_key, None, fut)),
                )
                .await
        }
    }

    /// Alias for [`Self::without_tenant`] familiar to `spatie/laravel-multitenancy` users.
    pub fn landlord<F, T>(&self, fut: F) -> impl Future<Output = laravel::Result<T>>
    where
        F: Future<Output = laravel::Result<T>>,
    {
        self.without_tenant(fut)
    }

    /// Explicitly provision and migrate a new tenant database.
    ///
    /// Serialized per tenant so concurrent duplicate creations always return exactly one `Ok` and
    /// `TenantedError::TenantAlreadyExists` (`409`) for all losers.
    pub async fn create(&self, tenant_id: &str) -> laravel::Result<Connection> {
        let clean = sanitize_tenant_id(tenant_id)?;
        let _tlock = self.lock_tenant(&clean).await;

        if self.exists_async(&clean).await? {
            return Err(TenantedError::TenantAlreadyExists { tenant: clean }.into());
        }
        let (conn, _) = self.open_connection_locked(&clean, true, false).await?;
        // Force SQLite file materialization even when there are zero migrations configured.
        if self.config.migrations.is_empty() {
            let _ = conn.query("SELECT 1").select().await?;
        }
        drop(_tlock);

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
        let _tlock = self.lock_tenant(&clean).await;

        if !self.config.auto_create && !self.exists_async(&clean).await? {
            return Err(TenantedError::TenantNotFound { tenant: clean }.into());
        }

        let (conn, _) = self.open_connection_locked(&clean, false, false).await?;
        let applied = run_migrations(&conn, &clean, &self.config.migrations).await?;
        self.state.lock().unwrap().migrated.insert(clean.clone());
        drop(_tlock);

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
    ///
    /// Stops on the first tenant migration failure. For fleet rollouts that should continue past
    /// individual tenant failures and collect a per-tenant report, use [`Self::migrate_all_report`].
    pub async fn migrate_all(&self) -> laravel::Result<Vec<(String, Vec<String>)>> {
        let report = self.migrate_all_report(false).await?;
        let mut results = Vec::with_capacity(report.len());
        for (tid, outcome) in report {
            results.push((tid, outcome?));
        }
        Ok(results)
    }

    /// Run pending migrations across all discovered tenants, returning per-tenant outcomes.
    ///
    /// - Uses [`Self::list_tenants_async`] so custom S3/network tenant discovery hooks never block
    ///   Tokio worker threads.
    /// - When `continue_on_error` is `false`, stops immediately on the first failing tenant (which
    ///   is recorded as the final entry in the returned vector).
    /// - When `continue_on_error` is `true`, continues migrating all remaining tenants even if one
    ///   or more tenants fail, so a single broken tenant never halts a fleet rollout.
    ///
    /// Discovery errors fail the call itself; per-tenant migration errors are returned inline in
    /// the report vector.
    pub async fn migrate_all_report(
        &self,
        continue_on_error: bool,
    ) -> laravel::Result<Vec<(String, laravel::Result<Vec<String>>)>> {
        let tenants = self.list_tenants_async().await?;
        let mut results = Vec::with_capacity(tenants.len());
        for tid in tenants {
            let outcome = self.migrate(&tid).await;
            let failed = outcome.is_err();
            results.push((tid, outcome));
            if failed && !continue_on_error {
                break;
            }
        }
        Ok(results)
    }

    /// Discover all known tenants (combining custom lister, local SQLite template scan, and open LRU pools).
    ///
    /// For async contexts where a custom [`TenantConfig::discover_tenants`] hook performs blocking
    /// network or S3 I/O, prefer [`Self::list_tenants_async`].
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
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for tid in &st.lru {
                set.insert(tid.clone());
            }
        }
        Ok(set.into_iter().collect())
    }

    /// Non-blocking async variant of [`Self::list_tenants`] that offloads custom `discover_tenants`
    /// hooks (e.g. `laravel_litebucket::s3_discover_tenants`) onto Tokio's blocking thread pool so
    /// async worker threads are never stalled on S3/R2 network I/O.
    pub async fn list_tenants_async(&self) -> laravel::Result<Vec<String>> {
        if let Some(ref lister) = self.config.lister {
            let lister = Arc::clone(lister);
            let raw_tenants = tokio::task::spawn_blocking(move || lister())
                .await
                .map_err(|e| {
                    laravel::Error::msg(format!("tenant lister hook task failed: {e}"))
                })??;
            let mut set = BTreeSet::new();
            for raw in raw_tenants {
                if let Ok(clean) = sanitize_tenant_id(&raw) {
                    set.insert(clean);
                }
            }
            {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                for tid in &st.lru {
                    set.insert(tid.clone());
                }
            }
            return Ok(set.into_iter().collect());
        }
        self.list_tenants()
    }

    /// Obtain a native `laravel::db::Connection` for `tenant_id`.
    /// Registers the connection dynamically in `DatabaseManager` if not yet open, applies lazy
    /// migrations once, and evicts idle least-recently-used tenants if `max_open_tenants` is exceeded.
    pub async fn connection(&self, tenant_id: &str) -> laravel::Result<Connection> {
        let clean = sanitize_tenant_id(tenant_id)?;
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);

        // Fast path when already open and migrated.
        let fast_hit = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.deleting.contains(&clean) {
                return Err(TenantedError::TenantBusy { tenant: clean }.into());
            }
            let open = st.lru.iter().any(|t| t == &clean);
            let migrated_ok = self.config.migrations.is_empty() || st.migrated.contains(&clean);
            if open && migrated_ok {
                st.touch_lru(&clean);
                true
            } else {
                false
            }
        };
        if fast_hit && let Ok(conn) = self.db.connection(&conn_name) {
            return Ok(conn);
        }

        let _tlock = self.lock_tenant(&clean).await;
        if self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .deleting
            .contains(&clean)
        {
            return Err(TenantedError::TenantBusy { tenant: clean }.into());
        }
        if !self.config.auto_create && !self.exists_async(&clean).await? {
            return Err(TenantedError::TenantNotFound { tenant: clean }.into());
        }
        let (conn, _) = self.open_connection_locked(&clean, true, false).await?;
        Ok(conn)
    }

    /// Must be called while holding `self.lock_tenant(clean)`.
    ///
    /// Guarantees:
    /// - `self.db.add_connection` + `self.db.connection` succeed BEFORE `clean` enters `st.lru`
    ///   (so no concurrent reader ever sees an unregistered pool, and errors leave no ghost entry).
    /// - Automatic LRU eviction only evicts idle (`in_flight == 0`) pools.
    /// - If `pin` is `true`, returns an [`InFlightGuard`] that was pinned atomically with LRU update.
    async fn open_connection_locked(
        &self,
        clean: &str,
        run_lazy: bool,
        pin: bool,
    ) -> laravel::Result<(Connection, Option<InFlightGuard<'_>>)> {
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);
        if conn_name == self.landlord_connection {
            return Err(laravel::Error::msg(format!(
                "tenant connection name `{conn_name}` collides with central connection `{}`",
                self.landlord_connection
            )));
        }

        // Prepare connection config outside `self.state` lock (so directory creation never blocks
        // fast-path readers on other tenants).
        let prepared_cc = {
            let open_now = {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                st.lru.iter().any(|t| t == clean)
            };
            if open_now && self.db.connection(&conn_name).is_ok() {
                None
            } else {
                let url = self.config.render_url(clean)?;
                if self.config.create_local_dirs {
                    ensure_local_sqlite_parent_dir(&url);
                }
                let mut cc = ConnectionConfig::new(url.clone())
                    .max_connections(self.config.max_connections_per_tenant);
                if is_litebucket_url(&url) {
                    cc = cc
                        .max_lifetime(LITEBUCKET_MAX_LIFETIME)
                        .idle_timeout(LITEBUCKET_IDLE_TIMEOUT);
                }

                if !self.config.init_sql.is_empty() {
                    for &sql in &self.config.init_sql {
                        cc = cc.initialize(sql);
                    }
                } else if url.starts_with("sqlite:") {
                    if is_litebucket_url(&url) {
                        cc = cc
                            .initialize("PRAGMA busy_timeout = 15000")
                            .initialize("PRAGMA foreign_keys = ON");
                    } else {
                        // Set `busy_timeout` FIRST so `journal_mode = WAL` waits cleanly on busy locks!
                        cc = cc
                            .initialize("PRAGMA busy_timeout = 5000")
                            .initialize("PRAGMA journal_mode = WAL")
                            .initialize("PRAGMA synchronous = NORMAL")
                            .initialize("PRAGMA foreign_keys = ON");
                    }
                }
                Some(cc)
            }
        };

        // Atomically register (if needed), pin, touch LRU, and purge/remove any evicted idle pools
        // while holding `self.state` so eviction and re-open can NEVER race!
        let (conn, needs_migration, evicted, guard) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.deleting.contains(clean) {
                return Err(TenantedError::TenantBusy {
                    tenant: clean.to_owned(),
                }
                .into());
            }
            let already_open = st.lru.iter().any(|t| t == clean);
            let conn = if already_open && let Ok(existing) = self.db.connection(&conn_name) {
                existing
            } else {
                // Refuse to silently overwrite any pre-existing non-tenant connection registered
                // in `DatabaseManager` (e.g. a static connection named `tenant_billing`).
                if !st.owned_connections.contains(&conn_name)
                    && self
                        .db
                        .connection_names()
                        .iter()
                        .any(|existing_name| existing_name == &conn_name)
                {
                    return Err(laravel::Error::msg(format!(
                        "tenant connection name `{conn_name}` collides with an existing non-tenant database connection"
                    )));
                }
                let cc = match prepared_cc {
                    Some(cc) => cc,
                    None => {
                        let url = self.config.render_url(clean)?;
                        if self.config.create_local_dirs {
                            ensure_local_sqlite_parent_dir(&url);
                        }
                        let mut cc = ConnectionConfig::new(url.clone())
                            .max_connections(self.config.max_connections_per_tenant);
                        if is_litebucket_url(&url) {
                            cc = cc
                                .max_lifetime(LITEBUCKET_MAX_LIFETIME)
                                .idle_timeout(LITEBUCKET_IDLE_TIMEOUT);
                        }
                        if !self.config.init_sql.is_empty() {
                            for &sql in &self.config.init_sql {
                                cc = cc.initialize(sql);
                            }
                        } else if url.starts_with("sqlite:") {
                            if is_litebucket_url(&url) {
                                cc = cc
                                    .initialize("PRAGMA busy_timeout = 15000")
                                    .initialize("PRAGMA foreign_keys = ON");
                            } else {
                                cc = cc
                                    .initialize("PRAGMA busy_timeout = 5000")
                                    .initialize("PRAGMA journal_mode = WAL")
                                    .initialize("PRAGMA synchronous = NORMAL")
                                    .initialize("PRAGMA foreign_keys = ON");
                            }
                        }
                        cc
                    }
                };
                self.db.add_connection(conn_name.clone(), cc);
                match self.db.connection(&conn_name) {
                    Ok(c) => {
                        st.owned_connections.insert(conn_name.clone());
                        c
                    }
                    Err(e) => {
                        self.db.remove_connection(&conn_name);
                        return Err(e);
                    }
                }
            };

            st.touch_lru(clean);
            let guard = if pin {
                st.pin(clean);
                Some(InFlightGuard::new(self, clean.to_owned()))
            } else {
                None
            };
            let evicted = st.pop_idle_evictions(self.config.max_open_tenants);
            for old_tid in &evicted {
                let old_name = format!("{}{}", self.config.connection_prefix, old_tid);
                st.owned_connections.remove(&old_name);
                self.db.disconnect(&old_name);
                self.db.purge(&old_name);
                self.db.remove_connection(&old_name);
            }
            let nm = run_lazy && !self.config.migrations.is_empty() && !st.migrated.contains(clean);
            (conn, nm, evicted, guard)
        };

        for old_tid in evicted {
            if Context::current().is_some() {
                let _ = TenantEvicted { tenant: old_tid }.dispatch().await;
            }
        }

        if needs_migration {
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

        Ok((conn, guard))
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

    /// Return a tenant-scoped cache wrapper around the application's default cache store,
    /// sharing this manager's epoch invalidation table (so `delete()` invalidates cached keys).
    pub fn cache(&self) -> laravel::Result<crate::cache::TenantedCache> {
        let repo = laravel::cache::manager().default_store()?;
        crate::cache::TenantedCache::for_current_with_epochs(
            repo,
            &self.config.context_key,
            Arc::clone(&self.cache_epochs),
        )
    }

    /// Return a tenant-scoped cache wrapper around a named `laravel::cache` store (e.g. `"redis"`),
    /// sharing this manager's epoch invalidation table.
    pub fn cache_store(&self, store_name: &str) -> laravel::Result<crate::cache::TenantedCache> {
        let repo = laravel::cache::store(store_name)?;
        crate::cache::TenantedCache::for_current_with_epochs(
            repo,
            &self.config.context_key,
            Arc::clone(&self.cache_epochs),
        )
    }

    /// Return a tenant-scoped storage wrapper around the application's default `laravel::storage::Disk`
    /// (`{storage_prefix}/{tenant_id}/...`), failing closed if no tenant is active or if the disk
    /// is publicly mounted without `.allow_public_disk()`.
    pub fn storage(&self) -> laravel::Result<crate::storage::TenantedStorage> {
        let default_name = laravel::config().filesystems.default.clone();
        self.storage_disk(&default_name)
    }

    /// Return a tenant-scoped storage wrapper around a named `laravel::storage::Disk` (e.g. `"s3"`
    /// or `"local"`), failing closed if no tenant is active or if `"public"` / a publicly-mounted
    /// local disk is requested without `.allow_public_disk()`.
    pub fn storage_disk(
        &self,
        disk_name: &str,
    ) -> laravel::Result<crate::storage::TenantedStorage> {
        crate::storage::TenantedStorage::for_current_named_disk(
            disk_name,
            &self.config.context_key,
            self.config.storage_prefix.clone(),
            self.config.allow_public_disk,
        )
    }

    /// Evict and close one tenant's connection pool cleanly.
    ///
    /// Fails with [`TenantedError::TenantBusy`] (`409`) if requests are currently executing inside
    /// this tenant's scope, preventing mid-request connection/data races.
    pub fn evict(&self, tenant_id: &str) -> laravel::Result<()> {
        let clean = sanitize_tenant_id(tenant_id)?;
        let conn_name = format!("{}{}", self.config.connection_prefix, clean);
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.in_flight.get(&clean).copied().unwrap_or(0) > 0 {
            return Err(TenantedError::TenantBusy { tenant: clean }.into());
        }
        st.lru.retain(|t| t != &clean);
        st.owned_connections.remove(&conn_name);
        self.db.disconnect(&conn_name);
        self.db.purge(&conn_name);
        self.db.remove_connection(&conn_name);
        Ok(())
    }

    /// Evict a tenant's connection pool, invalidate its cache namespace, and delete its backing
    /// database (via `TenantConfig::on_delete` if configured, or by removing the local SQLite
    /// database file + `-wal`/`-shm` sidecars).
    ///
    /// Serialized per tenant so concurrent duplicate deletes return exactly one `Ok` and
    /// [`TenantedError::TenantNotFound`] (`404`) for all losers. Blocks new entries while draining
    /// any active in-flight requests (returning [`TenantedError::TenantBusy`] if still busy after
    /// the drain window) so an in-flight request can never bleed into a recreated tenant of the
    /// same slug.
    pub async fn delete(&self, tenant_id: &str) -> laravel::Result<()> {
        let clean = sanitize_tenant_id(tenant_id)?;
        let _tlock = self.lock_tenant(&clean).await;

        if !self.exists_async(&clean).await? {
            return Err(TenantedError::TenantNotFound { tenant: clean }.into());
        }

        // Fence out new entrants immediately and wait for any active in-flight requests on this
        // tenant to drain before purging pools, wiping storage, or deleting the database.
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.deleting.insert(clean.clone());
        }
        let _deleting_guard = DeletingGuard {
            manager: self,
            tenant: clean.clone(),
        };

        let drain_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let notified = self.in_flight_notify.notified();
            let active = self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .in_flight
                .get(&clean)
                .copied()
                .unwrap_or(0);
            if active == 0 {
                break;
            }
            if tokio::time::timeout_at(drain_deadline, notified)
                .await
                .is_err()
            {
                return Err(TenantedError::TenantBusy { tenant: clean }.into());
            }
        }

        let conn_name = format!("{}{}", self.config.connection_prefix, clean);
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.lru.retain(|t| t != &clean);
            st.migrated.remove(&clean);
            st.owned_connections.remove(&conn_name);
            self.db.disconnect(&conn_name);
            self.db.purge(&conn_name);
            self.db.remove_connection(&conn_name);
        }
        // Yield once so async pool teardown tasks finish closing SQLite file handles before we
        // unlink the database file and its `-wal`/`-shm` sidecars.
        tokio::task::yield_now().await;

        // Immediately invalidate all cached keys & locks for this tenant (including persisted
        // backing-store epochs) so recreating the same slug later can never resurrect stale data.
        self.cache_epochs.evict_all(&clean).await;

        // Terminate active Reverb presence connections for this tenant when Reverb is configured.
        if self.config.terminate_reverb_on_delete
            && Context::current().is_some()
            && let Err(err) = crate::broadcast::terminate_tenant_presence_connections(&clean).await
        {
            tracing::warn!(
                tenant = %clean,
                error = %err,
                "laravel-tenanted: failed to terminate Reverb presence connections during tenant delete"
            );
        }

        // Clean up tenant directories on any storage disks opted into automatic cleanup.
        // Propagate real cleanup errors (only ignoring `NotFound` when the tenant had no files).
        if Context::current().is_some() && !self.config.cleanup_storage_disks.is_empty() {
            for disk_name in &self.config.cleanup_storage_disks {
                let scoped = crate::storage::TenantedStorage::for_tenant_named_disk(
                    disk_name,
                    &clean,
                    self.config.storage_prefix.clone(),
                    true,
                )?;
                if let Err(err) = scoped.delete_tenant_root().await
                    && !err.is::<laravel::storage::NotFound>()
                {
                    return Err(err);
                }
            }
        }

        if let Some(ref deleter) = self.config.delete_fn {
            let deleter = Arc::clone(deleter);
            let tid = clean.clone();
            tokio::task::spawn_blocking(move || deleter(&tid))
                .await
                .map_err(|e| {
                    laravel::Error::msg(format!("tenant delete hook task failed: {e}"))
                })??;
        } else if let Some(path) = local_sqlite_file_path(&self.config.render_url(&clean)?) {
            let clean_for_fs = clean.clone();
            tokio::task::spawn_blocking(move || -> laravel::Result<()> {
                for suffix in ["", "-wal", "-shm", "-journal"] {
                    let candidate = PathBuf::from(format!("{}{suffix}", path.display()));
                    match std::fs::remove_file(&candidate) {
                        Ok(()) => {}
                        Err(e) if e.kind() == ErrorKind::NotFound => {}
                        Err(e) => {
                            return Err(laravel::Error::msg(format!(
                                "failed to remove `{}`: {e}",
                                candidate.display()
                            )));
                        }
                    }
                }
                if let Some(parent) = path.parent()
                    && parent.is_dir()
                    && parent
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.eq_ignore_ascii_case(&clean_for_fs))
                {
                    let _ = std::fs::remove_dir(parent);
                }
                Ok(())
            })
            .await
            .map_err(|e| laravel::Error::msg(format!("tenant file cleanup task failed: {e}")))??;
        } else {
            return Err(laravel::Error::msg(format!(
                "cannot delete remote tenant `{clean}` without configuring TenantConfig::on_delete(...)"
            )));
        }
        drop(_tlock);

        if Context::current().is_some() {
            let _ = TenantDeleted { tenant: clean }.dispatch().await;
        }
        Ok(())
    }

    /// Evict and close all currently idle tenant connection pools (useful on graceful shutdown).
    /// Active in-flight tenants are preserved so running queries are never interrupted.
    pub fn evict_all(&self) -> usize {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let all: Vec<String> = st.lru.drain(..).collect();
        let mut kept = VecDeque::new();
        let mut evicted = Vec::new();
        for tid in all {
            if st.in_flight.get(&tid).copied().unwrap_or(0) > 0 {
                kept.push_back(tid);
            } else {
                evicted.push(tid);
            }
        }
        st.lru = kept;
        let n = evicted.len();
        for tid in evicted {
            let conn_name = format!("{}{}", self.config.connection_prefix, tid);
            st.owned_connections.remove(&conn_name);
            self.db.disconnect(&conn_name);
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
    if url.contains("vfs=litebucket") || url.contains("vfs=s3ltx") || url.contains(":memory:") {
        return None;
    }
    let rest = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:"))?;
    let without_query = rest.split('?').next().unwrap_or(rest);
    let path_str = without_query.strip_prefix("file:").unwrap_or(without_query);
    if path_str.is_empty() || path_str == ":memory:" {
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
    if template.contains("vfs=litebucket")
        || template.contains("vfs=s3ltx")
        || template.contains(":memory:")
    {
        return None;
    }
    let rest = template
        .strip_prefix("sqlite://")
        .or_else(|| template.strip_prefix("sqlite:"))?;
    let without_query = rest.split('?').next().unwrap_or(rest);
    let path_tpl = without_query.strip_prefix("file:").unwrap_or(without_query);
    let placeholder = if path_tpl.contains("{tenant}") {
        "{tenant}"
    } else if path_tpl.contains("%{tenant}") {
        "%{tenant}"
    } else {
        return None;
    };
    let (prefix, suffix) = path_tpl.split_once(placeholder)?;
    let prefix_path = Path::new(prefix);
    let (scan_dir, file_prefix) = if prefix.is_empty() {
        (PathBuf::from("."), "")
    } else if prefix.ends_with('/') || prefix.ends_with('\\') {
        (prefix_path.to_path_buf(), "")
    } else {
        let parent = prefix_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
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
            // Directory-per-tenant: `<scan_dir>/<tenant>/<rest>` (supports repeated `{tenant}` in `<rest>`).
            let candidate_tid = after_prefix;
            if let Ok(clean) = sanitize_tenant_id(candidate_tid) {
                let rel = suffix
                    .trim_start_matches(['/', '\\'])
                    .replace(placeholder, &clean);
                let expected = entry.path().join(rel);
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
    conn: &Connection,
    tenant: &str,
    migrations: &[TenantMigration],
) -> laravel::Result<Vec<String>> {
    if migrations.is_empty() {
        return Ok(Vec::new());
    }

    if !conn.schema().has_table("migrations").await? {
        // Ignore a concurrent multi-process race where another replica created `migrations` first.
        if let Err(err) = conn
            .schema()
            .create("migrations", |table| {
                table.increments("id");
                table.string("migration").unique();
                table.integer("batch");
            })
            .await
            && !conn.schema().has_table("migrations").await.unwrap_or(false)
        {
            return Err(err);
        }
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
                    MigrationKind::Sql(std::borrow::Cow::Borrowed(sql)) => {
                        tx.query(*sql).statement().await?;
                    }
                    MigrationKind::Sql(std::borrow::Cow::Owned(sql)) => {
                        tx.query(laravel::db::AssertSqlSafe(sql.clone()))
                            .statement()
                            .await?;
                    }
                    MigrationKind::Transaction(step) => {
                        step(tx).await?;
                    }
                }
                // Uses `laravel::db::query!` so placeholders compile natively for SQLite/MySQL (`?`)
                // AND PostgreSQL (`$1`, `$2`).
                laravel::db::query!(
                    tx,
                    "INSERT INTO migrations (migration, batch) VALUES ({mig_name}, {next_batch})"
                )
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
