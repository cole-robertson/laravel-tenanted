//! First-class `laravel-rust` HTTP route extractor for the active tenant, mirroring
//! `laravel::auth::Authenticated` and `laravel::http::RequestId`.
//!
//! ```rust,ignore
//! use laravel::http::Json;
//! use laravel_tenanted::Tenant;
//!
//! // Fails with `400 Bad Request` (`TenantedError::MissingTenant`) if no tenant is active:
//! async fn show(tenant: Tenant) -> laravel::Result<Json<Vec<Invoice>>> {
//!     tracing::info!(tenant = %tenant, "listing invoices");
//!     Ok(Json(Invoice::query().get().await?))
//! }
//!
//! // Works on both tenant and non-tenant routes (e.g. with `ResolveTenantMiddleware::optional()`):
//! async fn home(tenant: Option<Tenant>) -> Json<serde_json::Value> {
//!     Json(serde_json::json!({ "tenant": tenant.map(|t| t.into_inner()) }))
//! }
//! ```

use std::convert::Infallible;
use std::fmt;
use std::ops::Deref;

use laravel::axum::extract::{FromRequestParts, OptionalFromRequestParts};
use laravel::axum::http::request::Parts;
use serde::Serialize;

use crate::error::TenantedError;
use crate::manager::{active_tenant, resolve_manager};

/// Verified active tenant extracted into any `laravel-rust` route handler.
///
/// - As `tenant: Tenant` — requires an active tenant (returns `400 Bad Request` /
///   [`TenantedError::MissingTenant`] if none is active).
/// - As `tenant: Option<Tenant>` — succeeds with `None` on untenanted routes (e.g. marketing,
///   health, or signup routes when using [`crate::ResolveTenantMiddleware::optional`]).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct Tenant(String);

impl Tenant {
    /// Wrap a tenant identifier (for tests or manual construction).
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Return the validated tenant identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.0
    }

    /// Return the validated tenant identifier as a `&str`.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consume the extractor and return the inner `String`.
    #[must_use]
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl Deref for Tenant {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for Tenant {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Tenant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

async fn current_tenant_for_request() -> Option<String> {
    let key = resolve_manager()
        .await
        .map(|m| m.config.context_key.clone())
        .unwrap_or_else(|_| "tenant".into());
    active_tenant(&key)
}

impl<S: Send + Sync> FromRequestParts<S> for Tenant {
    type Rejection = laravel::Error;

    async fn from_request_parts(_parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        current_tenant_for_request()
            .await
            .map(Self)
            .ok_or_else(|| TenantedError::MissingTenant.into())
    }
}

impl<S: Send + Sync> OptionalFromRequestParts<S> for Tenant {
    type Rejection = Infallible;

    async fn from_request_parts(
        _parts: &mut Parts,
        _state: &S,
    ) -> Result<Option<Self>, Self::Rejection> {
        Ok(current_tenant_for_request().await.map(Self))
    }
}
