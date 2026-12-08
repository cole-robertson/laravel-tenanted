//! Storage-agnostic **database-per-tenant** support for `laravel-rust` — the idiomatic Rust
//! equivalent of Rails' `activerecord-tenanted`, with **zero dependency on LiteBucket**.
//!
//! Built natively on `laravel::db::DatabaseManager`, `DatabaseManager::using_connection`,
//! `laravel::context`, `laravel::queue::Middleware`, `laravel::cache::Store`, `laravel::storage`,
//! `laravel::event`, `laravel::errors::Status`, and Artisan commands so **completely ordinary
//! `laravel-rust` code** (`#[model]`, `create!(...)`, `db::table(...)`, `db::query!(...)`,
//! `db::transaction(...)`, Route Model Binding, DB validation, queues, cache, file storage, and
//! logs) is **automatically tenant-scoped** across:
//! - **Plain local SQLite** (`sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc`, default),
//! - **PostgreSQL / MySQL** (`postgres://user:pass@host/tenant_{tenant}`), or
//! - **LiteBucket S3/R2 SQLite VFS** (`laravel_litebucket::tenanted_database_url("tenants/{tenant}/main")`).
//!
//! # Quick Start
//!
//! Enable production-ready multi-tenancy in **1 line** on `Application::configure()` using a
//! native `#[laravel::auth::policy]` method:
//!
//! ```rust,ignore
//! use laravel_tenanted::WithTenancy;
//!
//! laravel::Application::configure()
//!     .with_auth(|auth, _| { auth.session::<laravel::model::Users<User>>(); })
//!     .with_tenancy_policy(TenantPolicy::access)
//!     .with_routing(...)
//!     .run()
//! ```
//!
//! // Or customize your session / path_prefix / subdomain / header resolver and tenant tables
//! // inline with `.with_tenancy_using(|t| ...)` (no `Box::pin`, no manual provider/cache wiring):
//!
//! ```rust,ignore
//! use laravel_tenanted::WithTenancy;
//!
//! laravel::Application::configure()
//!     .with_tenancy_using(|t| {
//!         t.path_prefix("/orgs") // or t.session("tenant"), t.subdomain("myapp.com"), t.header("X-Tenant-ID")
//!             .authorize_policy(TenantPolicy::access) // or .authorize_tenant(async |req, tenant| { ... })
//!             .create_table("invoices", |table| {
//!                 table.id();
//!                 table.string("label").unique();
//!                 table.big_integer("cents");
//!             });
//!     })
//!     .with_routing(...)
//!     .run()
//! ```

pub mod broadcast;
pub mod builder;
pub mod cache;
pub mod commands;
pub mod config;
pub mod error;
pub mod events;
pub mod extract;
pub mod manager;
pub mod middleware;
pub mod provider;
pub mod queue;
pub mod storage;
pub mod testing;

use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use laravel::context::Context;
use laravel::db::{AnyConnection, Builder};

pub use broadcast::{
    SseAccess, SseGuardConfig, TenantedBroadcastMiddleware, TenantedChannelsExt, TenantedSseGuard,
};
pub use builder::{TenancyBuilder, WithTenancy};
pub use cache::{TenantedCache, TenantedCacheSettings, TenantedCacheStore};
pub use commands::{
    TenantCreateCommand, TenantDeleteCommand, TenantEvictCommand, TenantListCommand,
    TenantMigrateCommand,
};
pub use config::{
    IntoTenantMigration, MigrationFn, MigrationFuture, TenantConfig, TenantDeleteFn,
    TenantExistsFn, TenantListerFn, TenantMigration, TenantPoolStats,
};
pub use error::{NO_TENANT_CONNECTION, RESERVED_TENANT_IDS, TenantedError, sanitize_tenant_id};
pub use events::{
    TenantCreated, TenantDeleted, TenantEntered, TenantEvicted, TenantExited, TenantMigrated,
};
pub use extract::Tenant;
pub use manager::{TenantManager, active_tenant_checked, global_manager, set_global_manager};
pub use middleware::{
    IntoTenantAuthorizer, RequestTenantResolver, ResolveTenantMiddleware, TenantAuthDecision,
    TenantAuthFuture, TenantAuthOutcome, TenantAuthPolicy, TenantAuthorizer, TenantAuthorizerFn,
    TenantResolverTrust, clear_tenant_session, clear_tenant_session_key, policy_authorizer,
    switch_tenant_session, switch_tenant_session_key,
};
pub use provider::TenantedServiceProvider;
pub use queue::{TenantQueueMiddleware, run_in_job_tenant, run_in_job_tenant_existing};
pub use storage::TenantedStorage;

fn runtime_handles() -> Option<provider::TenantedRuntimeHandles> {
    if Context::current().is_some() {
        laravel::config()
            .get::<provider::TenantedRuntimeHandles>()
            .cloned()
    } else {
        None
    }
}

fn resolved_context_key() -> String {
    if let Some(h) = runtime_handles() {
        return h.context_key;
    }
    global_manager()
        .map(|m| m.config.context_key.clone())
        .unwrap_or_else(|| "tenant".into())
}

fn resolved_connection_prefix() -> String {
    if let Some(h) = runtime_handles() {
        return h.connection_prefix;
    }
    global_manager()
        .map(|m| m.config.connection_prefix.clone())
        .unwrap_or_else(|| "tenant_".into())
}

fn resolved_storage_settings() -> (String, String, bool) {
    if let Some(h) = runtime_handles() {
        return (h.context_key, h.storage_prefix, h.allow_public_disk);
    }
    global_manager()
        .map(|m| {
            (
                m.config.context_key.clone(),
                m.config.storage_prefix.clone(),
                m.config.allow_public_disk,
            )
        })
        .unwrap_or_else(|| ("tenant".into(), "tenants".into(), false))
}

/// Resolve the active [`TenantManager`] from the current `laravel::Application` container (or
/// fallback global manager).
pub async fn manager() -> laravel::Result<Arc<TenantManager>> {
    Ok(manager::resolve_manager().await?)
}

/// Authorize an HTTP, WebSocket, or SSE `request` to access `tenant` using the application's
/// configured tenant authorization policy (`.authorize_policy(...)`, `.authorize_tenant(...)`,
/// `.allow_public_tenants()`, or `.session(...)` + `.trust_signed_session()`), executing on the
/// central/landlord connection BEFORE opening the target tenant's database.
pub async fn authorize_request(
    request: &laravel::http::Request,
    tenant: &str,
) -> laravel::Result<Option<laravel::http::Response>> {
    let mgr = manager::resolve_manager().await?;
    mgr.authorize_request(request, tenant).await
}

/// Return the validated tenant ID active in the current scope (or `None` when outside a tenant
/// scope, inside [`without_tenant`], or if `CURRENT_TENANT` and `laravel::context` disagree).
pub fn current() -> Option<String> {
    let key = resolved_context_key();
    manager::active_tenant(&key)
}

/// Backwards-compatible alias for [`current`].
pub fn current_tenant() -> Option<String> {
    current()
}

/// Return `true` when code is executing inside an active tenant scope.
pub fn is_active() -> bool {
    current().is_some()
}

/// Return the currently active tenant ID, or fail with [`TenantedError::NoTenant`] (or
/// [`TenantedError::TenantContextMismatch`] if task-local and `laravel::context` disagree).
pub fn require() -> laravel::Result<String> {
    let key = resolved_context_key();
    Ok(manager::active_tenant_checked(&key)?.ok_or(TenantedError::NoTenant)?)
}

/// Return the currently active tenant ID as a typed `Result<String, TenantedError>`.
pub fn id() -> Result<String, TenantedError> {
    let key = resolved_context_key();
    manager::active_tenant_checked(&key)?.ok_or(TenantedError::NoTenant)
}

/// Return the `DatabaseManager` connection name for the active tenant (e.g. `"tenant_acme"`).
pub fn connection_name() -> Option<String> {
    let tid = current()?;
    let prefix = resolved_connection_prefix();
    Some(format!("{prefix}{tid}"))
}

/// Backwards-compatible alias for [`connection_name`].
pub fn current_connection_name() -> Option<String> {
    connection_name()
}

/// Run an async block strictly scoped to one validated tenant — exact Rust equivalent of
/// Rails' `ApplicationRecord.with_tenant("acme") { ... }`.
pub fn run<F, T>(tenant_id: &str, fut: F) -> impl Future<Output = laravel::Result<T>>
where
    F: Future<Output = laravel::Result<T>>,
{
    let fut = Box::pin(fut);
    async move {
        let mgr = manager::resolve_manager().await?;
        mgr.run(tenant_id, fut).await
    }
}

/// Run an async block strictly scoped to an **already existing** tenant, NEVER auto-creating a
/// missing/deleted tenant database.
pub fn run_existing<F, T>(tenant_id: &str, fut: F) -> impl Future<Output = laravel::Result<T>>
where
    F: Future<Output = laravel::Result<T>>,
{
    let fut = Box::pin(fut);
    async move {
        let mgr = manager::resolve_manager().await?;
        mgr.run_existing(tenant_id, fut).await
    }
}

/// Alias for [`run`] matching Rails' `with_tenant`.
pub fn with_tenant<F, T>(tenant_id: &str, fut: F) -> impl Future<Output = laravel::Result<T>>
where
    F: Future<Output = laravel::Result<T>>,
{
    run(tenant_id, fut)
}

/// Alias for [`run`] matching `laravel::db::using_connection`.
pub fn using_tenant<F, T>(tenant_id: &str, fut: F) -> impl Future<Output = laravel::Result<T>>
where
    F: Future<Output = laravel::Result<T>>,
{
    run(tenant_id, fut)
}

/// Temporarily execute `fut` outside any tenant scope on the central (shared) database —
/// exact sibling of `laravel::model::without_events` and Rails' `without_tenant`.
pub fn without_tenant<F, T>(fut: F) -> impl Future<Output = laravel::Result<T>>
where
    F: Future<Output = laravel::Result<T>>,
{
    let fut = Box::pin(fut);
    async move {
        let mgr = manager::resolve_manager().await?;
        mgr.without_tenant(fut).await
    }
}

/// Alias for [`without_tenant`] familiar to `stancl/tenancy` users.
pub fn central<F, T>(fut: F) -> impl Future<Output = laravel::Result<T>>
where
    F: Future<Output = laravel::Result<T>>,
{
    without_tenant(fut)
}

/// Alias for [`without_tenant`] familiar to `spatie/laravel-multitenancy` users.
pub fn landlord<F, T>(fut: F) -> impl Future<Output = laravel::Result<T>>
where
    F: Future<Output = laravel::Result<T>>,
{
    without_tenant(fut)
}

/// Spawn a background Tokio task pinned to the currently active tenant, carrying `CURRENT_TENANT`,
/// `db.using_connection`, `laravel::context`, and an in-flight pin until the task completes so LRU
/// eviction and `delete()` never pull the pool out from underneath it.
pub async fn spawn<F, T>(fut: F) -> laravel::Result<tokio::task::JoinHandle<T>>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let mgr = manager::resolve_manager().await?;
    mgr.spawn_for_current(fut)
}

/// Tenant-scoped memoization helper wrapping `laravel::once_for`, keying each memo by the active
/// tenant ID (or `None` when outside a tenant scope) so switching tenants inside a single
/// `Context` (such as [`for_each`]) NEVER leaks Tenant A's memoized value into Tenant B.
///
/// > **Upstream `laravel-rust 0.2.0` note**: `Context::memos()` is `pub(crate)` in `laravel-rust`
/// > `0.2.0`, so raw `laravel::once()` and `laravel::cache::memo()` cannot be automatically
/// > cleared when switching tenants inside the same `Context`. Use `laravel_tenanted::once` /
/// > `laravel_tenanted::once_for` for any tenant-dependent memoized computation!
#[track_caller]
pub fn once<F, Fut, T>(compute: F) -> impl Future<Output = laravel::Result<T>>
where
    F: FnOnce() -> Fut + 'static,
    Fut: Future<Output = T> + Send + 'static,
    T: Clone + Send + Sync + 'static,
{
    const {
        assert!(
            size_of::<F>() == 0,
            "the closure given to `laravel_tenanted::once` cannot capture variables; pass them as `once_for`'s key"
        );
    };
    async move {
        let key = resolved_context_key();
        let tenant = manager::active_tenant_checked(&key)?;
        Ok(laravel::once_for(tenant, move |_tenant| compute()).await)
    }
}

/// Tenant-scoped keyed memoization helper wrapping `laravel::once_for`, keying each memo by
/// `(active_tenant, key)` so switching tenants inside one `Context` never leaks memoized values
/// across tenants.
#[track_caller]
pub fn once_for<K, F, Fut, T>(key: K, compute: F) -> impl Future<Output = laravel::Result<T>>
where
    K: Hash,
    F: FnOnce(K) -> Fut + 'static,
    Fut: Future<Output = T> + Send + 'static,
    T: Clone + Send + Sync + 'static,
{
    const {
        assert!(
            size_of::<F>() == 0,
            "the closure given to `laravel_tenanted::once_for` cannot capture variables; pass them in the key"
        );
    };
    async move {
        let ctx_key = resolved_context_key();
        let tenant = manager::active_tenant_checked(&ctx_key)?;
        Ok(laravel::once_for((tenant, key), move |(_tenant, k)| compute(k)).await)
    }
}

/// Obtain the native `laravel::db::AnyConnection` for the currently active tenant (or fail with
/// [`TenantedError::NoTenant`] / [`TenantedError::TenantContextMismatch`]).
pub async fn connection() -> laravel::Result<AnyConnection> {
    let mgr = manager::resolve_manager().await?;
    let tid =
        manager::active_tenant_checked(&mgr.config.context_key)?.ok_or(TenantedError::NoTenant)?;
    mgr.connection(&tid).await
}

/// Start a native `laravel::db::Builder` scoped to the currently active tenant's database.
pub async fn table(name: impl Into<String>) -> laravel::Result<Builder> {
    let conn = connection().await?;
    Ok(conn.table(name.into()))
}

/// Return a tenant-scoped cache wrapper around the application's default cache store, resolving
/// this `Application`'s epoch table and custom `context_key` even when `install_global` is `false`.
/// Fails closed with [`TenantedError::NoTenant`] if no tenant is active.
pub fn cache() -> laravel::Result<TenantedCache> {
    let repo = laravel::cache::manager().default_store()?;
    if let Some(h) = runtime_handles() {
        TenantedCache::for_current_with_epochs(repo, &h.context_key, h.cache_epochs)
    } else if let Some(mgr) = global_manager() {
        TenantedCache::for_current_with_epochs(repo, &mgr.config.context_key, mgr.cache_epochs())
    } else {
        TenantedCache::for_current(repo, "tenant")
    }
}

/// Return a tenant-scoped cache wrapper around a named `laravel::cache` store (e.g. `"redis"`),
/// resolving this `Application`'s epoch table and custom `context_key` even when `install_global`
/// is `false`.
pub fn cache_store(store_name: &str) -> laravel::Result<TenantedCache> {
    let repo = laravel::cache::store(store_name)?;
    if let Some(h) = runtime_handles() {
        TenantedCache::for_current_with_epochs(repo, &h.context_key, h.cache_epochs)
    } else if let Some(mgr) = global_manager() {
        TenantedCache::for_current_with_epochs(repo, &mgr.config.context_key, mgr.cache_epochs())
    } else {
        TenantedCache::for_current(repo, "tenant")
    }
}

/// Return a tenant-scoped storage wrapper around the application's default `laravel::storage::Disk`
/// (automatically prefixing all paths with `{storage_prefix}/{id}/`, enforcing local symlink
/// containment, and refusing publicly-mounted disks unless opted in).
pub fn storage() -> laravel::Result<TenantedStorage> {
    let default_name = laravel::config().filesystems.default.clone();
    storage_disk(&default_name)
}

/// Return a tenant-scoped storage wrapper around a named `laravel::storage::Disk` (e.g. `"s3"`,
/// `"local"`, or `"laravel_cloud"`), automatically prefixing all paths with
/// `{storage_prefix}/{id}/`, enforcing local symlink containment, and refusing `"public"` /
/// publicly-mounted local disks unless `.allow_public_disk()` was configured.
pub fn storage_disk(disk_name: &str) -> laravel::Result<TenantedStorage> {
    let (key, prefix, allow_public) = resolved_storage_settings();
    TenantedStorage::for_current_named_disk(disk_name, &key, prefix, allow_public)
}

/// Explicitly provision and migrate a new tenant database.
pub async fn create(tenant_id: &str) -> laravel::Result<AnyConnection> {
    let mgr = manager::resolve_manager().await?;
    mgr.create(tenant_id).await
}

/// Check whether `tenant_id` already exists.
pub async fn exists(tenant_id: &str) -> laravel::Result<bool> {
    let mgr = manager::resolve_manager().await?;
    mgr.exists_async(tenant_id).await
}

/// Run pending migrations on `tenant_id`.
pub async fn migrate(tenant_id: &str) -> laravel::Result<Vec<String>> {
    let mgr = manager::resolve_manager().await?;
    mgr.migrate(tenant_id).await
}

/// Run pending migrations across all discovered tenants, stopping on the first error.
pub async fn migrate_all() -> laravel::Result<Vec<(String, Vec<String>)>> {
    let mgr = manager::resolve_manager().await?;
    mgr.migrate_all().await
}

/// Run pending migrations across all discovered tenants and return per-tenant outcomes.
pub async fn migrate_all_report(
    continue_on_error: bool,
) -> laravel::Result<Vec<(String, laravel::Result<Vec<String>>)>> {
    let mgr = manager::resolve_manager().await?;
    mgr.migrate_all_report(continue_on_error).await
}

/// List all discovered and currently open tenants without blocking Tokio worker threads.
pub async fn list() -> laravel::Result<Vec<String>> {
    let mgr = manager::resolve_manager().await?;
    mgr.list_tenants_async().await
}

/// Evict one tenant's connection pool from the LRU cache.
pub async fn evict(tenant_id: &str) -> laravel::Result<()> {
    let mgr = manager::resolve_manager().await?;
    mgr.evict(tenant_id)
}

/// Evict and permanently delete a tenant database.
pub async fn delete(tenant_id: &str) -> laravel::Result<()> {
    let mgr = manager::resolve_manager().await?;
    mgr.delete(tenant_id).await
}

/// Iterate across all discovered tenants (or an explicit list via `for_each_in`), executing `f`
/// inside [`run`] for each tenant.
pub async fn for_each<F, Fut>(mut f: F) -> laravel::Result<()>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = laravel::Result<()>>,
{
    let mgr = manager::resolve_manager().await?;
    let tenants = mgr.list_tenants_async().await?;
    for tid in tenants {
        let tid_for_cb = tid.clone();
        mgr.run(&tid, f(tid_for_cb)).await?;
    }
    Ok(())
}

/// Iterate across an explicit list of tenant IDs, executing `f` inside [`run`] for each.
pub async fn for_each_in<I, S, F, Fut>(tenants: I, mut f: F) -> laravel::Result<()>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
    F: FnMut(String) -> Fut,
    Fut: Future<Output = laravel::Result<()>>,
{
    let mgr = manager::resolve_manager().await?;
    for raw in tenants {
        let clean = sanitize_tenant_id(raw.as_ref())?;
        let tid_for_cb = clean.clone();
        mgr.run(&clean, f(tid_for_cb)).await?;
    }
    Ok(())
}
