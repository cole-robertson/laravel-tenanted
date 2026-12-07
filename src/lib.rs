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
//! Enable multi-tenancy in **1 line** on `Application::configure()`:
//!
//! ```rust,ignore
//! use laravel_tenanted::WithTenancy;
//!
//! laravel::Application::configure()
//!     .with_tenancy()
//!     .with_routing(|routing, _| {
//!         routing.routes(|route| {
//!             route.get("/invoices", list_invoices);
//!         });
//!     })
//!     .run()
//! ```
//!
//! Or customize your subdomain / session resolver and tenant tables inline with
//! `.with_tenancy_using(|t| ...)` (no `Box::pin`, no manual provider/cache wiring):
//!
//! ```rust,ignore
//! use laravel_tenanted::WithTenancy;
//!
//! laravel::Application::configure()
//!     .with_tenancy_using(|t| {
//!         t.subdomain("myapp.com") // or t.session("active_org") for Inertia apps
//!             .create_table("invoices", |table| {
//!                 table.id();
//!                 table.string("label").unique();
//!                 table.big_integer("cents");
//!             });
//!     })
//!     .with_routing(|routing, _| {
//!         routing.routes(|route| {
//!             route.get("/invoices", list_invoices);
//!         });
//!     })
//!     .run()
//! ```
//!
//! Inside any route, job, or [`using_tenant`] scope, write completely normal `laravel-rust` code:
//!
//! ```rust,ignore
//! use laravel::http::Json;
//! use laravel::model::model;
//! use laravel_tenanted::Tenant;
//!
//! #[model]
//! pub struct Invoice { pub id: i64, pub label: String, pub cents: i64 }
//!
//! async fn list_invoices(_tenant: Tenant) -> laravel::Result<Json<Vec<Invoice>>> {
//!     Ok(Json(Invoice::query().get().await?))
//! }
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
use std::sync::Arc;

use laravel::db::{AnyConnection, Builder};

pub use broadcast::TenantedChannelsExt;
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
pub use error::{NO_TENANT_CONNECTION, TenantedError, sanitize_tenant_id};
pub use events::{
    TenantCreated, TenantDeleted, TenantEntered, TenantEvicted, TenantExited, TenantMigrated,
};
pub use extract::Tenant;
pub use manager::{TenantManager, global_manager, set_global_manager};
pub use middleware::{
    IntoTenantAuthorizer, RequestTenantResolver, ResolveTenantMiddleware, TenantAuthDecision,
    TenantAuthFuture, TenantAuthOutcome, TenantAuthPolicy, TenantAuthorizer, TenantAuthorizerFn,
    TenantResolverTrust,
};
pub use provider::TenantedServiceProvider;
pub use queue::TenantQueueMiddleware;
pub use storage::TenantedStorage;

/// Resolve the active [`TenantManager`] from the current `laravel::Application` container (or
/// fallback global manager).
pub async fn manager() -> laravel::Result<Arc<TenantManager>> {
    Ok(manager::resolve_manager().await?)
}

/// Authorize an HTTP, WebSocket, or SSE `request` to access `tenant` using the application's
/// configured tenant authorization policy (`.authorize_tenant(...)`, `.allow_public_tenants()`,
/// or `.session(...)` + `.trust_signed_session()`), executing on the central/landlord connection
/// BEFORE opening the target tenant's database.
///
/// - Returns `Ok(None)` when authorized.
/// - Returns `Ok(Some(response))` when the authorizer short-circuited with a custom response.
/// - Returns `Err(TenantedError::UnauthorizedTenant)` (`404`) when denied.
/// - Returns `Err(TenantedError::MissingTenantAuthorizer)` (`500`) when no authorizer,
///   `allow_public_tenants()`, or trusted signed session was configured (fail-closed).
pub async fn authorize_request(
    request: &laravel::http::Request,
    tenant: &str,
) -> laravel::Result<Option<laravel::http::Response>> {
    let mgr = manager::resolve_manager().await?;
    mgr.authorize_request(request, tenant).await
}

/// Return the validated tenant ID active in the current scope (or `None` when outside a tenant
/// scope or inside [`without_tenant`]).
pub fn current() -> Option<String> {
    let key = global_manager()
        .map(|m| m.config.context_key.clone())
        .unwrap_or_else(|| "tenant".into());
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

/// Return the currently active tenant ID, or fail with [`TenantedError::NoTenant`].
pub fn require() -> laravel::Result<String> {
    current().ok_or_else(|| TenantedError::NoTenant.into())
}

/// Return the currently active tenant ID as a typed `Result<String, TenantedError>`.
pub fn id() -> Result<String, TenantedError> {
    current().ok_or(TenantedError::NoTenant)
}

/// Return the `DatabaseManager` connection name for the active tenant (e.g. `"tenant_acme"`).
pub fn connection_name() -> Option<String> {
    let tid = current()?;
    let prefix = global_manager()
        .map(|m| m.config.connection_prefix.clone())
        .unwrap_or_else(|| "tenant_".into());
    Some(format!("{prefix}{tid}"))
}

/// Backwards-compatible alias for [`connection_name`].
pub fn current_connection_name() -> Option<String> {
    connection_name()
}

/// Run an async block strictly scoped to one validated tenant — exact Rust equivalent of
/// Rails' `ApplicationRecord.with_tenant("acme") { ... }`.
///
/// Inside `fut`, `laravel::db::using_connection`, `laravel::context`, and lifecycle events are
/// all automatically configured so vanilla `Model::query()`, `create!(...)`, `db::table(...)`,
/// `db::query!(...)`, `db::transaction(...)`, `laravel::cache`, and `laravel::queue` all target
/// `tenant_id`.
///
/// When you need a direct `laravel::db::AnyConnection` handle inside `fut` (for example, for raw
/// SQL or schema inspection), call [`connection`] (`laravel_tenanted::connection().await?`) rather
/// than `laravel::db::connection("tenant")`, because tenant pools are registered dynamically under
/// `tenant_<id>` rather than a static `"tenant"` connection name.
pub async fn run<F, T>(tenant_id: &str, fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    let mgr = manager::resolve_manager().await?;
    mgr.run(tenant_id, fut).await
}

/// Alias for [`run`] matching Rails' `with_tenant`.
pub async fn with_tenant<F, T>(tenant_id: &str, fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    run(tenant_id, fut).await
}

/// Alias for [`run`] matching `laravel::db::using_connection`.
///
/// Inside the block, use normal `#[model]` / `laravel::db::table(...)` / `laravel::db::query!(...)`
/// calls, or call [`connection`] (`laravel_tenanted::connection().await?`) whenever you need an
/// explicit `AnyConnection` handle (do not call `laravel::db::connection("tenant")`).
pub async fn using_tenant<F, T>(tenant_id: &str, fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    run(tenant_id, fut).await
}

/// Temporarily execute `fut` outside any tenant scope on the central (shared) database —
/// exact sibling of `laravel::model::without_events` and Rails' `without_tenant`.
/// Restores the surrounding tenant scope cleanly on exit.
pub async fn without_tenant<F, T>(fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    let mgr = manager::resolve_manager().await?;
    mgr.without_tenant(fut).await
}

/// Alias for [`without_tenant`] familiar to `stancl/tenancy` users.
pub async fn central<F, T>(fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    without_tenant(fut).await
}

/// Alias for [`without_tenant`] familiar to `spatie/laravel-multitenancy` users.
pub async fn landlord<F, T>(fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    without_tenant(fut).await
}

/// Obtain the native `laravel::db::AnyConnection` for the currently active tenant (or fail with
/// [`TenantedError::NoTenant`]).
///
/// Prefer this over `laravel::db::connection("tenant")` inside [`using_tenant`] / [`run`] blocks
/// or tenant HTTP handlers, since each tenant's pool is registered dynamically as `tenant_<id>`.
pub async fn connection() -> laravel::Result<AnyConnection> {
    let mgr = manager::resolve_manager().await?;
    let tid = manager::active_tenant(&mgr.config.context_key).ok_or(TenantedError::NoTenant)?;
    mgr.connection(&tid).await
}

/// Start a native `laravel::db::Builder` scoped to the currently active tenant's database.
pub async fn table(name: impl Into<String>) -> laravel::Result<Builder> {
    let conn = connection().await?;
    Ok(conn.table(name.into()))
}

/// Return a tenant-scoped cache wrapper around the application's default cache store.
/// Fails closed with [`TenantedError::NoTenant`] if no tenant is active.
pub fn cache() -> laravel::Result<TenantedCache> {
    let repo = laravel::cache::manager().default_store()?;
    if let Some(mgr) = global_manager() {
        TenantedCache::for_current_with_epochs(repo, &mgr.config.context_key, mgr.cache_epochs())
    } else {
        TenantedCache::for_current(repo, "tenant")
    }
}

/// Return a tenant-scoped cache wrapper around a named `laravel::cache` store (e.g. `"redis"`).
pub fn cache_store(store_name: &str) -> laravel::Result<TenantedCache> {
    let repo = laravel::cache::store(store_name)?;
    if let Some(mgr) = global_manager() {
        TenantedCache::for_current_with_epochs(repo, &mgr.config.context_key, mgr.cache_epochs())
    } else {
        TenantedCache::for_current(repo, "tenant")
    }
}

/// Return a tenant-scoped storage wrapper around the application's default `laravel::storage::Disk`
/// (automatically prefixing all paths with `{storage_prefix}/{id}/` and rejecting path traversal).
/// Fails closed with [`TenantedError::NoTenant`] if no tenant is active.
pub fn storage() -> laravel::Result<TenantedStorage> {
    let disk = laravel::storage::default_disk()?;
    let (key, prefix) = global_manager()
        .map(|m| {
            (
                m.config.context_key.clone(),
                m.config.storage_prefix.clone(),
            )
        })
        .unwrap_or_else(|| ("tenant".into(), "tenants".into()));
    TenantedStorage::for_current(disk, &key, &prefix)
}

/// Return a tenant-scoped storage wrapper around a named `laravel::storage::Disk` (e.g. `"s3"`,
/// `"public"`, `"local"`, or `"laravel_cloud"`), automatically prefixing all paths with
/// `{storage_prefix}/{id}/` and rejecting path traversal.
pub fn storage_disk(disk_name: &str) -> laravel::Result<TenantedStorage> {
    let disk = laravel::storage::disk(disk_name)?;
    let (key, prefix) = global_manager()
        .map(|m| {
            (
                m.config.context_key.clone(),
                m.config.storage_prefix.clone(),
            )
        })
        .unwrap_or_else(|| ("tenant".into(), "tenants".into()));
    TenantedStorage::for_current(disk, &key, &prefix)
}

/// Explicitly provision and migrate a new tenant database.
pub async fn create(tenant_id: &str) -> laravel::Result<AnyConnection> {
    let mgr = manager::resolve_manager().await?;
    mgr.create(tenant_id).await
}

/// Check whether `tenant_id` already exists.
pub async fn exists(tenant_id: &str) -> laravel::Result<bool> {
    let mgr = manager::resolve_manager().await?;
    mgr.exists(tenant_id)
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
/// Pass `continue_on_error = true` so one broken tenant never halts a fleet rollout.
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
