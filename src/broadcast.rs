//! Fail-closed, tenant-scoped broadcasting, WebSocket/Reverb channels, and SSE/pubsub topic
//! helpers.
//!
//! Prevents cross-tenant realtime leaks (such as `live-volume.1` colliding between Tenant A and
//! Tenant B, or an authenticated user in Tenant A subscribing to Tenant B's private channel on
//! `POST /broadcasting/auth`) by:
//!
//! 1. Prefixing every channel/topic with `tenant.<tenant_id>.` and failing closed with
//!    [`crate::TenantedError::NoTenant`] if called outside an active tenant scope.
//! 2. Extending `laravel::broadcast::Channels` with [`TenantedChannelsExt::tenanted_private`] and
//!    [`TenantedChannelsExt::tenanted_presence`], which automatically:
//!    - register `tenant.{_tenanted_id}.<pattern>`,
//!    - extract & sanitize `<tenant_id>` from the incoming channel name,
//!    - run the application's configured tenant authorizer (`t.authorize_tenant(...)`, or the
//!      signed-session match when `.trust_signed_session()` is set) BEFORE opening the target
//!      tenant's database or running your channel handler, failing closed with `403` / `500` on
//!      unauthorized or missing authorizer, and
//!    - run your channel handler inside `TenantManager::run(&tenant, ...)` so `Tenant`, models,
//!      and Route Model Binding automatically query THAT tenant's database.

use std::marker::PhantomData;

use futures_util::future::BoxFuture;
use laravel::axum::response::IntoResponse;
use laravel::broadcast::{Channel, ChannelHandler, Channels, Member};
use laravel::routing::CurrentRoute;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::resolve_manager;

/// Reserved channel capture name used by [`TenantedChannelsExt::tenanted_private`] and
/// [`TenantedChannelsExt::tenanted_presence`].
pub const TENANT_CHANNEL_PARAM: &str = "_tenanted_id";

/// Build a fail-closed, tenant-prefixed channel name (`tenant.<current_tenant>.<name>`).
///
/// Fails closed with [`TenantedError::NoTenant`] when called outside an active tenant scope.
pub fn channel_name(name: &str) -> laravel::Result<String> {
    let tid = crate::require()?;
    channel_name_for(&tid, name)
}

/// Build a fail-closed, tenant-prefixed pubsub / SSE topic (`tenant.<current_tenant>.<name>`),
/// ensuring numeric IDs like `live-volume.1` in Tenant A can never collide with Tenant B.
///
/// Fails closed with [`TenantedError::NoTenant`] when called outside an active tenant scope.
pub fn topic(name: &str) -> laravel::Result<String> {
    channel_name(name)
}

/// Build a fail-closed, tenant-prefixed private `laravel::broadcast::Channel`
/// (`private-tenant.<current_tenant>.<name>`).
///
/// Fails closed with [`TenantedError::NoTenant`] when called outside an active tenant scope.
pub fn private(name: &str) -> laravel::Result<Channel> {
    Channel::private(channel_name(name)?)
}

/// Build a fail-closed, tenant-prefixed presence `laravel::broadcast::Channel`
/// (`presence-tenant.<current_tenant>.<name>`).
///
/// Fails closed with [`TenantedError::NoTenant`] when called outside an active tenant scope.
pub fn presence(name: &str) -> laravel::Result<Channel> {
    Channel::presence(channel_name(name)?)
}

/// Build a tenant-prefixed channel name (`tenant.<tenant>.<name>`) for an explicit tenant slug,
/// validating `tenant` via [`sanitize_tenant_id`].
///
/// Ideal for background workers, webhooks, or edge-ingest pipelines that know the tenant explicitly.
pub fn channel_name_for(tenant: &str, name: &str) -> laravel::Result<String> {
    let tid = sanitize_tenant_id(tenant)?;
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.starts_with('.') || trimmed.ends_with('.') {
        return Err(laravel::Error::msg(
            "broadcast channel/topic name must be non-empty and cannot start or end with `.`",
        ));
    }
    Ok(format!("tenant.{tid}.{trimmed}"))
}

/// Build a tenant-prefixed pubsub / SSE topic (`tenant.<tenant>.<name>`) for an explicit tenant
/// slug, validating `tenant` via [`sanitize_tenant_id`].
pub fn topic_for(tenant: &str, name: &str) -> laravel::Result<String> {
    channel_name_for(tenant, name)
}

/// Build a tenant-prefixed private `laravel::broadcast::Channel` (`private-tenant.<tenant>.<name>`)
/// for an explicit tenant slug, validating `tenant` via [`sanitize_tenant_id`].
pub fn private_for(tenant: &str, name: &str) -> laravel::Result<Channel> {
    Channel::private(channel_name_for(tenant, name)?)
}

/// Build a tenant-prefixed presence `laravel::broadcast::Channel`
/// (`presence-tenant.<tenant>.<name>`) for an explicit tenant slug, validating `tenant` via
/// [`sanitize_tenant_id`].
pub fn presence_for(tenant: &str, name: &str) -> laravel::Result<Channel> {
    Channel::presence(channel_name_for(tenant, name)?)
}

#[doc(hidden)]
pub struct TenantedChannelMarker;

struct TenantedChannelHandler<H, T, D> {
    inner: H,
    _marker: PhantomData<fn(T) -> D>,
}

impl<H: Clone, T, D> Clone for TenantedChannelHandler<H, T, D> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _marker: PhantomData,
        }
    }
}

impl<H, T, D> ChannelHandler<(TenantedChannelMarker, T), D> for TenantedChannelHandler<H, T, D>
where
    H: ChannelHandler<T, D>,
    T: 'static,
    D: Send + 'static,
{
    fn call(
        self,
        raw: laravel::axum::extract::Request,
    ) -> BoxFuture<'static, Result<D, laravel::axum::response::Response>> {
        Box::pin(async move {
            // 1. Extract and strictly validate the tenant slug captured from `tenant.{_tenanted_id}.*`.
            let raw_tenant = raw
                .extensions()
                .get::<CurrentRoute>()
                .and_then(|route| route.param(TENANT_CHANNEL_PARAM))
                .map(str::to_owned)
                .ok_or_else(|| laravel::Error::from(TenantedError::MissingTenant).into_response())?;
            let tid =
                sanitize_tenant_id(&raw_tenant).map_err(|e| laravel::Error::from(e).into_response())?;

            // 2. Enforce the app's configured TenantAuthorizer / authorization policy on the
            //    central connection BEFORE opening the target tenant's DB or calling the handler!
            let manager = resolve_manager()
                .await
                .map_err(|e| laravel::Error::from(e).into_response())?;
            let request = laravel::http::Request::from_http(raw);
            match manager.authorize_request(&request, &tid).await {
                Ok(None) => {}
                Ok(Some(early_response)) => return Err(early_response.into_http()),
                // `laravel::broadcast` answers every denied subscription with `403` (it even maps
                // extractor `404`s to `403`), so a tenant denial keeps that status here rather
                // than the `404` it renders as on HTTP routes.
                Err(err)
                    if matches!(
                        err.downcast_ref::<TenantedError>(),
                        Some(TenantedError::UnauthorizedTenant { .. })
                    ) =>
                {
                    return Err(laravel::abort(403).into_response());
                }
                Err(err) => return Err(err.into_response()),
            }
            let raw = request.into_http();

            // 3. Only AFTER tenant authorization succeeds, enter `manager.run(&tid, ...)` and
            //    execute the user's channel handler so models, Route Model Binding, and `Tenant`
            //    extractors automatically target THAT tenant's database.
            let inner = self.inner;
            manager
                .run(&tid, async move { Ok(inner.call(raw).await) })
                .await
                .map_err(IntoResponse::into_response)?
        })
    }
}

/// Extension trait adding automatic tenant-prefixed, fail-closed channel authorization directly onto
/// `laravel::broadcast::Channels`.
///
/// Inside a `tenanted_private` or `tenanted_presence` handler, you can extract:
/// - `tenant: laravel_tenanted::Tenant` (the authorized tenant slug),
/// - Route Model Binding (e.g. `invoice: Invoice` — automatically queries that tenant's DB!),
/// - `Params<MyStruct>` (e.g. `#[derive(Deserialize)] struct SiteParams { site_id: u64 }`),
///   `Params<HashMap<String, String>>`, or `Params<(String, u64)>` (first element is `_tenanted_id`),
/// - `laravel::http::Request`, `Inject<T>`, session, etc.
pub trait TenantedChannelsExt {
    /// Register a tenant-scoped private channel under `tenant.{_tenanted_id}.<pattern>`.
    ///
    /// On `POST /broadcasting/auth`, automatically validates and authorizes `<tenant>` via the
    /// app's configured tenant authorization policy BEFORE opening the tenant database or invoking
    /// `handler`, then runs `handler` inside `TenantManager::run(&tenant, ...)`.
    #[track_caller]
    fn tenanted_private<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, bool>,
        T: 'static;

    /// Register a tenant-scoped presence channel under `tenant.{_tenanted_id}.<pattern>`.
    ///
    /// On `POST /broadcasting/auth`, automatically validates and authorizes `<tenant>` via the
    /// app's configured tenant authorization policy BEFORE opening the tenant database or invoking
    /// `handler`, then runs `handler` inside `TenantManager::run(&tenant, ...)`.
    #[track_caller]
    fn tenanted_presence<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, Option<Member>>,
        T: 'static;
}

impl TenantedChannelsExt for Channels {
    #[track_caller]
    fn tenanted_private<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, bool>,
        T: 'static,
    {
        let prefixed = format!("tenant.{{{TENANT_CHANNEL_PARAM}}}.{pattern}");
        self.private(
            &prefixed,
            TenantedChannelHandler::<H, T, bool> {
                inner: handler,
                _marker: PhantomData,
            },
        )
    }

    #[track_caller]
    fn tenanted_presence<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, Option<Member>>,
        T: 'static,
    {
        let prefixed = format!("tenant.{{{TENANT_CHANNEL_PARAM}}}.{pattern}");
        self.presence(
            &prefixed,
            TenantedChannelHandler::<H, T, Option<Member>> {
                inner: handler,
                _marker: PhantomData,
            },
        )
    }
}
