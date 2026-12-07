//! Typed error hierarchy for `laravel-tenanted`, modeled after Rails'
//! `ActiveRecord::Tenanted` errors and `laravel-rust`'s native `#[derive(Status)]`.

use std::fmt;

/// Sentinel connection name installed on `DatabaseManager` when [`crate::TenantConfig::require_tenant`]
/// is enabled. Any accidental query (`Model::query()`, `create!(...)`, `db::table(...)`,
/// `db::query!(...)`) executed outside a tenant scope fails closed with an unmistakable message.
pub const NO_TENANT_CONNECTION: &str =
    "no_active_tenant (wrap with ResolveTenantMiddleware or laravel_tenanted::run)";

/// Typed tenancy errors with native `laravel-rust` HTTP status mapping.
///
/// Returning any variant as a `laravel::Error` (via `?`) automatically renders the appropriate
/// HTTP status code (`400`, `403`, `404`, `409`, or `500`) in JSON or HTML responses.
#[derive(Debug, Clone, PartialEq, Eq, laravel::errors::Status)]
pub enum TenantedError {
    /// Code requiring an active tenant ran outside a tenant scope (`laravel_tenanted::run` / middleware).
    #[status(500)]
    NoTenant,

    /// A tenant HTTP request arrived without any tenant identifier (header, subdomain, or custom resolver).
    #[status(400)]
    MissingTenant,

    /// A tenant identifier failed strict InfoSec validation (`[a-z0-9_-]`, 1..=63 chars, no traversal).
    #[status(400)]
    InvalidTenantId { raw: String, reason: String },

    /// The request was not authorized to access the resolved tenant.
    ///
    /// Renders as `404 Not Found` with the same message as [`TenantedError::TenantNotFound`], so
    /// a caller who is not a member cannot tell a tenant they may not enter from one that does not
    /// exist. (Broadcast channel auth answers `403`, as `laravel::broadcast` does for every denied
    /// subscription.)
    #[status(404)]
    UnauthorizedTenant { tenant: String },

    /// An untrusted HTTP tenant resolver (subdomain, header, or custom resolver) resolved a tenant
    /// without `.authorize_policy(...)` / `.authorize_tenant(...)` or explicit
    /// `.allow_public_tenants()` configured. Fails closed before opening the tenant database to
    /// prevent accidental cross-tenant access.
    #[status(500)]
    MissingTenantAuthorizer { tenant: String },

    /// `TenantedServiceProvider` refused to boot with `APP_ENV=production` (laravel-rust's default
    /// when `APP_ENV` is unset): its `ResolveTenantMiddleware` picks the tenant from
    /// client-controlled input (or a session without `.trust_signed_session()`) and neither
    /// `.authorize_policy(...)` / `.authorize_tenant(...)` nor `.allow_public_tenants()` is
    /// configured.
    #[status(500)]
    TenantAuthorizationNotConfigured { resolver: String },

    /// A tenant database does not exist and `auto_create(false)` prevented implicit provisioning.
    #[status(404)]
    TenantNotFound { tenant: String },

    /// `laravel_tenanted::create(...)` / `tenant:create` was called for a tenant that already exists.
    #[status(409)]
    TenantAlreadyExists { tenant: String },

    /// A destructive lifecycle operation (e.g. `delete` or `evict`) was attempted while requests
    /// are still executing inside this tenant's scope.
    #[status(409)]
    TenantBusy { tenant: String },

    /// `TenantManager` was not registered in the container or global fallback.
    #[status(500)]
    NotConfigured,

    /// `TenantConfig::url_template` did not include a `{tenant}` or `%{tenant}` placeholder.
    #[status(500)]
    InvalidUrlTemplate { template: String },

    /// A tenant database migration failed.
    #[status(500)]
    MigrationFailed {
        tenant: String,
        name: String,
        message: String,
    },

    /// `TenantedServiceProvider` refused to boot because Reverb is configured insecurely for a
    /// multi-tenant deployment (for example, `ClientEvents::All` or wildcard `allowed_origins: ["*"]`
    /// in a non-local/non-testing environment without explicit opt-in).
    #[status(500)]
    UnsafeReverbConfig { reason: String },

    /// An attempt was made to broadcast on a public (unauthenticated) channel without opting in
    /// via `.allow_public_broadcast_channel()`.
    #[status(500)]
    PublicBroadcastChannelDisallowed { channel: String },

    /// An attempt was made to wrap a publicly-mounted storage disk (such as `"public"`) for
    /// tenant data without opting in via `.allow_public_disk()`.
    #[status(500)]
    PublicStorageDiskDisallowed { disk: String },

    /// The task-local tenant scope (`CURRENT_TENANT`) disagreed with `laravel::context[context_key]`.
    /// Fails closed to prevent reading Tenant A's database while writing Tenant B's cache/storage.
    #[status(500)]
    TenantContextMismatch {
        scoped: Option<String>,
        context: Option<String>,
    },
}

impl TenantedError {
    /// Returns `true` if `error` represents a missing active tenant — either [`TenantedError::NoTenant`]
    /// or the fail-closed sentinel error raised by `laravel::db` when `require_tenant()` is active.
    pub fn is_no_tenant(error: &laravel::Error) -> bool {
        if matches!(error.downcast_ref::<Self>(), Some(Self::NoTenant)) {
            return true;
        }
        error.to_string().contains(NO_TENANT_CONNECTION)
    }
}

impl fmt::Display for TenantedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoTenant => write!(
                f,
                "no active tenant in scope — wrap with ResolveTenantMiddleware or laravel_tenanted::run(...)"
            ),
            Self::MissingTenant => write!(
                f,
                "missing tenant identifier (set X-Tenant-ID header or tenant subdomain)"
            ),
            Self::InvalidTenantId { raw, reason } => {
                write!(f, "invalid tenant_id {raw:?}: {reason}")
            }
            // Deliberately identical to `TenantNotFound`: see the variant docs.
            Self::UnauthorizedTenant { tenant } => {
                write!(f, "tenant `{tenant}` does not exist")
            }
            Self::MissingTenantAuthorizer { tenant } => write!(
                f,
                "refusing to open tenant `{tenant}` without a tenant authorizer — configure `.with_tenancy_policy(...)` / `.authorize_policy(...)` / `.authorize_tenant(...)`, `.trust_signed_session()` (for session resolvers), or explicitly opt in with `.allow_public_tenants()`"
            ),
            Self::TenantAuthorizationNotConfigured { resolver } => write!(
                f,
                "refusing to boot with APP_ENV=production: tenants are resolved from {resolver} but nothing checks that the request may enter the tenant — configure `.with_tenancy_policy(...)` / `.authorize_policy(...)` / `.authorize_tenant(...)`, or opt out explicitly with `.allow_public_tenants()` (public multi-tenant apps) or `.trust_signed_session()` (session resolvers)"
            ),
            Self::TenantNotFound { tenant } => {
                write!(f, "tenant `{tenant}` does not exist")
            }
            Self::TenantAlreadyExists { tenant } => {
                write!(f, "tenant `{tenant}` already exists")
            }
            Self::TenantBusy { tenant } => {
                write!(f, "tenant `{tenant}` has active in-flight operations")
            }
            Self::NotConfigured => write!(
                f,
                "TenantManager is not registered — call .with_tenancy() on Application::configure() (or register TenantedServiceProvider / set_global_manager)"
            ),
            Self::InvalidUrlTemplate { template } => write!(
                f,
                "TenantConfig::url_template {template:?} must contain `{{tenant}}` (or `%{{tenant}}`) placeholder"
            ),
            Self::MigrationFailed {
                tenant,
                name,
                message,
            } => write!(
                f,
                "migration `{name}` failed for tenant `{tenant}`: {message}"
            ),
            Self::UnsafeReverbConfig { reason } => write!(
                f,
                "refusing to boot with unsafe multi-tenant Reverb configuration: {reason}"
            ),
            Self::PublicBroadcastChannelDisallowed { channel } => write!(
                f,
                "refusing to broadcast on public (unauthenticated) channel `{channel}` in a multi-tenant app — use `laravel_tenanted::broadcast::private(...)` or `presence(...)`, or explicitly opt in with `.allow_public_broadcast_channel()`"
            ),
            Self::PublicStorageDiskDisallowed { disk } => write!(
                f,
                "refusing to store tenant files on publicly-mounted disk `{disk}` without explicit opt-in — use a private disk (such as `local` or `s3`) with `temporary_url(...)`, or explicitly opt in with `.allow_public_disk()`"
            ),
            Self::TenantContextMismatch { scoped, context } => write!(
                f,
                "tenant scope mismatch: task-local tenant {scoped:?} disagrees with laravel::context tenant {context:?} — failing closed to prevent cross-tenant data leakage"
            ),
        }
    }
}

impl std::error::Error for TenantedError {}

/// Reserved or ambiguous tenant identifiers rejected by [`sanitize_tenant_id`].
///
/// Includes central/landlord names, common utility subdomains, and Windows reserved device names
/// (which cannot be created as SQLite directories on Windows filesystems).
pub const RESERVED_TENANT_IDS: &[&str] = &[
    "central", "landlord", "default", "admin", "api", "www", "main", "con", "nul", "prn", "aux",
];

/// Strict InfoSec tenant identifier validation:
/// - `1..=63` characters
/// - ASCII lowercase alphanumeric, `-`, or `_`, starting with alphanumeric
/// - Blocks reserved/ambiguous identifiers ([`RESERVED_TENANT_IDS`])
/// - Blocks path traversal (`..`, `/`, `\`), whitespace, null bytes, and control characters.
pub fn sanitize_tenant_id(raw: &str) -> Result<String, TenantedError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 63 {
        return Err(TenantedError::InvalidTenantId {
            raw: raw.to_owned(),
            reason: "must be 1..=63 characters".into(),
        });
    }
    let lowered = trimmed.to_ascii_lowercase();
    let bytes = lowered.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(TenantedError::InvalidTenantId {
            raw: raw.to_owned(),
            reason: "must start with ASCII alphanumeric".into(),
        });
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
    {
        return Err(TenantedError::InvalidTenantId {
            raw: raw.to_owned(),
            reason: "only [a-z0-9_-] allowed (no slashes, dots, or spaces)".into(),
        });
    }
    if RESERVED_TENANT_IDS.contains(&lowered.as_str()) {
        return Err(TenantedError::InvalidTenantId {
            raw: raw.to_owned(),
            reason: format!("`{lowered}` is a reserved tenant identifier"),
        });
    }
    Ok(lowered)
}
