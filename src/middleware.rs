//! First-class `laravel::http::Middleware` resolving and authorizing a customer's tenant per HTTP
//! request BEFORE entering [`crate::TenantManager::run`].
//!
//! Every tenant resolver (`session`, `path_prefix`, `subdomain`, `header`, `custom` /
//! `resolve_tenant`, and `from_env`) **fails closed** with [`TenantedError::MissingTenantAuthorizer`] (`500`) until you
//! either:
//! - configure `.authorize_policy(TenantPolicy::access)` (native `laravel::auth::#[policy]`
//!   method) or `.authorize_tenant(...)` (runs on the central/landlord connection BEFORE opening
//!   the target tenant's database, on every request — including session-resolved ones, so a
//!   revoked membership takes effect on the next request),
//! - explicitly opt in to unauthenticated/public multi-tenant access with `.allow_public_tenants()`,
//!   or
//! - for session resolvers only, explicitly trust the session value with `.trust_signed_session()`.
//!
//! With `APP_ENV=production` (laravel-rust's default when `APP_ENV` is unset),
//! [`crate::TenantedServiceProvider`] refuses to boot in that state instead
//! ([`TenantedError::TenantAuthorizationNotConfigured`]).
//!
//! A denied request gets `404 Not Found` ([`TenantedError::UnauthorizedTenant`]), the same status
//! and message as a tenant that does not exist.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::resolve_manager;

/// Custom tenant resolver callback inspecting an incoming `laravel::http::Request`.
pub type RequestTenantResolver = Arc<dyn Fn(&laravel::http::Request) -> Option<String> + Send + Sync>;

/// Boxed future returned by [`TenantAuthorizer::authorize`].
pub type TenantAuthFuture<'a> =
    Pin<Box<dyn Future<Output = laravel::Result<TenantAuthDecision>> + Send + 'a>>;

/// Trust classification of the source used to resolve a tenant identifier from an HTTP request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantResolverTrust {
    /// Tenant identifier originates from untrusted client-controlled HTTP input (`Host` subdomain,
    /// HTTP header, URL path, query string, or arbitrary custom resolver).
    ///
    /// Fails closed with [`TenantedError::MissingTenantAuthorizer`] unless either
    /// [`ResolveTenantMiddleware::authorize_tenant`] or
    /// [`ResolveTenantMiddleware::allow_public_tenants`] is explicitly configured.
    UntrustedHttp,

    /// Tenant identifier originates from a server-signed / encrypted Laravel session cookie
    /// (created via [`ResolveTenantMiddleware::from_session`] / `t.session(...)`).
    ///
    /// Clients cannot forge the value, but it was written when the user switched org and stays
    /// valid after their membership is revoked. So, like untrusted input, it requires
    /// `.authorize_tenant(...)` (re-checked on every request) unless you explicitly opt out with
    /// [`ResolveTenantMiddleware::trust_signed_session`] or
    /// [`ResolveTenantMiddleware::allow_public_tenants`].
    SignedSession,
}

/// Decision produced by a [`TenantAuthorizer`] before the tenant database is opened.
pub enum TenantAuthDecision {
    /// Authorization succeeded; proceed to open the tenant database and run downstream handlers.
    Allow,
    /// Authorization failed; reject immediately with [`TenantedError::UnauthorizedTenant`] (`404`,
    /// indistinguishable from a missing tenant) without opening or hydrating the target tenant's
    /// database.
    Deny,
    /// Short-circuit the request immediately with a custom HTTP response (for example,
    /// `Redirect::to("/login").into_response()`) without opening the target tenant's database.
    Respond(laravel::http::Response),
}

impl std::fmt::Debug for TenantAuthDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Allow => f.write_str("TenantAuthDecision::Allow"),
            Self::Deny => f.write_str("TenantAuthDecision::Deny"),
            Self::Respond(_) => f.write_str("TenantAuthDecision::Respond(..)"),
        }
    }
}

/// Flexible return type accepted from [`ResolveTenantMiddleware::authorize_tenant`] hooks.
///
/// Implemented for:
/// - `()` → allow (pair with `laravel::abort_unless(..., 404)?` or `Err(...)` to deny)
/// - `bool` → `true` allows, `false` denies with [`TenantedError::UnauthorizedTenant`] (`404`)
/// - `Option<laravel::http::Response>` → `None` allows, `Some(response)` short-circuits immediately
///   (e.g. `Ok(Some(Redirect::to("/login").into_response()))`)
/// - [`TenantAuthDecision`] → explicit `Allow` / `Deny` / `Respond(response)`
pub trait TenantAuthOutcome: Send + 'static {
    fn into_decision(self) -> TenantAuthDecision;
}

impl TenantAuthOutcome for () {
    fn into_decision(self) -> TenantAuthDecision {
        TenantAuthDecision::Allow
    }
}

impl TenantAuthOutcome for bool {
    fn into_decision(self) -> TenantAuthDecision {
        if self {
            TenantAuthDecision::Allow
        } else {
            TenantAuthDecision::Deny
        }
    }
}

impl TenantAuthOutcome for Option<laravel::http::Response> {
    fn into_decision(self) -> TenantAuthDecision {
        match self {
            Some(response) => TenantAuthDecision::Respond(response),
            None => TenantAuthDecision::Allow,
        }
    }
}

impl TenantAuthOutcome for TenantAuthDecision {
    fn into_decision(self) -> TenantAuthDecision {
        self
    }
}

/// Middleware-level tenant authorizer invoked BEFORE `TenantManager::run` opens the target
/// tenant's database pool.
///
/// Executes inside `TenantManager::without_tenant(...)` (on the central/landlord connection and
/// outside any tenant scope) so central auth, membership, and API token models can be queried
/// directly without triggering fail-closed `NoTenant` errors.
pub trait TenantAuthorizer: Send + Sync + 'static {
    fn authorize<'a>(
        &'a self,
        request: &'a laravel::http::Request,
        tenant: &'a str,
    ) -> TenantAuthFuture<'a>;
}

/// Higher-ranked async closure adapter powering ergonomic `.authorize_tenant(...)` calls for both
/// inline Rust 2024 `async |req: &Request, tenant: &str| { ... }` closures and named `async fn`
/// functions without HRTB boilerplate.
pub trait TenantAuthorizerFn<'a, O>: Send + Sync + 'static {
    fn call_boxed(
        &'a self,
        request: &'a laravel::http::Request,
        tenant: &'a str,
    ) -> TenantAuthFuture<'a>;
}

impl<'a, F, Fut, O> TenantAuthorizerFn<'a, O> for F
where
    F: Fn(&'a laravel::http::Request, &'a str) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = laravel::Result<O>> + Send + 'a,
    O: TenantAuthOutcome,
{
    fn call_boxed(
        &'a self,
        request: &'a laravel::http::Request,
        tenant: &'a str,
    ) -> TenantAuthFuture<'a> {
        let fut = (self)(request, tenant);
        Box::pin(async move { Ok(fut.await?.into_decision()) })
    }
}

struct FnTenantAuthorizer<F, O> {
    func: F,
    _outcome: PhantomData<fn() -> O>,
}

impl<F, O> TenantAuthorizer for FnTenantAuthorizer<F, O>
where
    F: for<'a> TenantAuthorizerFn<'a, O>,
    O: TenantAuthOutcome,
{
    fn authorize<'a>(
        &'a self,
        request: &'a laravel::http::Request,
        tenant: &'a str,
    ) -> TenantAuthFuture<'a> {
        self.func.call_boxed(request, tenant)
    }
}

#[doc(hidden)]
pub struct AuthorizerStructMarker;

#[doc(hidden)]
pub struct AuthorizerArcMarker;

#[doc(hidden)]
pub struct AuthorizerFnMarker<O>(PhantomData<fn() -> O>);

/// Conversion trait allowing `.authorize_tenant(...)` to accept inline async closures, named
/// `async fn` functions, custom [`TenantAuthorizer`] structs, or `Arc<dyn TenantAuthorizer>`.
pub trait IntoTenantAuthorizer<Marker> {
    fn into_tenant_authorizer(self) -> Arc<dyn TenantAuthorizer>;
}

impl<T: TenantAuthorizer> IntoTenantAuthorizer<AuthorizerStructMarker> for T {
    fn into_tenant_authorizer(self) -> Arc<dyn TenantAuthorizer> {
        Arc::new(self)
    }
}

impl IntoTenantAuthorizer<AuthorizerArcMarker> for Arc<dyn TenantAuthorizer> {
    fn into_tenant_authorizer(self) -> Arc<dyn TenantAuthorizer> {
        self
    }
}

impl<F, O> IntoTenantAuthorizer<AuthorizerFnMarker<O>> for F
where
    F: for<'a> TenantAuthorizerFn<'a, O>,
    O: TenantAuthOutcome,
{
    fn into_tenant_authorizer(self) -> Arc<dyn TenantAuthorizer> {
        Arc::new(FnTenantAuthorizer {
            func: self,
            _outcome: PhantomData,
        })
    }
}

struct PolicyTenantAuthorizer<A, U, M> {
    ability: A,
    _marker: PhantomData<fn(&U, M)>,
}

impl<A, U, M> TenantAuthorizer for PolicyTenantAuthorizer<A, U, M>
where
    U: laravel::auth::Authenticatable,
    M: 'static,
    A: for<'a> laravel::auth::Ability<U, &'a str, M> + 'static,
{
    fn authorize<'a>(
        &'a self,
        request: &'a laravel::http::Request,
        tenant: &'a str,
    ) -> TenantAuthFuture<'a> {
        let ability = self.ability;
        Box::pin(async move {
            let allowed = request.can(ability, tenant).await?;
            Ok(if allowed {
                TenantAuthDecision::Allow
            } else {
                TenantAuthDecision::Deny
            })
        })
    }
}

/// Build a [`TenantAuthorizer`] from any native `laravel::auth::#[policy]` method taking
/// `(&User, &str)` or `(Option<&User>, &str)` (sync or async, returning `bool`,
/// `laravel::auth::Access`, or `laravel::Result` of either).
///
/// Calls `request.can(ability, tenant)` on the central/landlord connection BEFORE opening the
/// target tenant's database. A denied decision (`Ok(false)`, including guests on a `(&User, &str)`
/// policy and any `Access::deny*` variant) maps to [`TenantAuthDecision::Deny`] (`404 Not Found`,
/// anti-enumeration).
pub fn policy_authorizer<U, M, A>(ability: A) -> Arc<dyn TenantAuthorizer>
where
    U: laravel::auth::Authenticatable,
    M: 'static,
    A: for<'a> laravel::auth::Ability<U, &'a str, M> + 'static,
{
    Arc::new(PolicyTenantAuthorizer {
        ability,
        _marker: PhantomData,
    })
}

/// Shared tenant authorization policy stored on [`crate::TenantManager`] so HTTP middleware,
/// WebSocket/Reverb broadcast channel auth (`POST /broadcasting/auth`), and SSE endpoints all
/// enforce the exact same authorizer and fail-closed rules.
#[derive(Clone, Default)]
pub struct TenantAuthPolicy {
    pub authorizer: Option<Arc<dyn TenantAuthorizer>>,
    pub signed_session_key: Option<String>,
    pub allow_public_tenants: bool,
    /// Explicit `.trust_signed_session()` opt-out: a session resolver without an authorizer lets
    /// the session's tenant through (and nothing else).
    pub trust_signed_session: bool,
}

impl std::fmt::Debug for TenantAuthPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantAuthPolicy")
            .field("has_authorizer", &self.authorizer.is_some())
            .field("signed_session_key", &self.signed_session_key)
            .field("allow_public_tenants", &self.allow_public_tenants)
            .field("trust_signed_session", &self.trust_signed_session)
            .finish()
    }
}

/// Native `laravel::http::Middleware` that resolves the active tenant from a signed session,
/// URL path prefix, subdomain, request header, or custom closure, validates and authorizes it
/// BEFORE opening the tenant database, and executes downstream handlers inside
/// `TenantManager::run` (so `Model::query()`, `create!(...)`, `db::table(...)`, `db::query!(...)`,
/// `laravel::cache`, `laravel::queue`, and structured logs are all automatically tenant-scoped).
#[derive(Clone)]
pub struct ResolveTenantMiddleware {
    pub header_name: Option<String>,
    pub base_domain: Option<String>,
    pub path_prefix: Option<String>,
    pub ignored_subdomains: Vec<String>,
    pub required: bool,
    custom_resolver: Option<RequestTenantResolver>,
    trust: TenantResolverTrust,
    signed_session_key: Option<String>,
    authorizer: Option<Arc<dyn TenantAuthorizer>>,
    allow_public_tenants: bool,
    trust_signed_session: bool,
}

impl std::fmt::Debug for ResolveTenantMiddleware {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolveTenantMiddleware")
            .field("header_name", &self.header_name)
            .field("base_domain", &self.base_domain)
            .field("path_prefix", &self.path_prefix)
            .field("ignored_subdomains", &self.ignored_subdomains)
            .field("required", &self.required)
            .field("has_custom_resolver", &self.custom_resolver.is_some())
            .field("trust", &self.trust)
            .field("signed_session_key", &self.signed_session_key)
            .field("has_authorizer", &self.authorizer.is_some())
            .field("allow_public_tenants", &self.allow_public_tenants)
            .field("trust_signed_session", &self.trust_signed_session)
            .finish()
    }
}

impl Default for ResolveTenantMiddleware {
    fn default() -> Self {
        Self {
            header_name: Some("x-tenant-id".into()),
            base_domain: None,
            path_prefix: None,
            ignored_subdomains: vec!["www".into()],
            required: true,
            custom_resolver: None,
            trust: TenantResolverTrust::UntrustedHttp,
            signed_session_key: None,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
        }
    }
}

impl ResolveTenantMiddleware {
    /// Resolve tenant strictly from `<tenant>.<base_domain>` subdomain (fail-closed against
    /// `X-Tenant-ID` header spoofing on apex or ignored subdomains).
    ///
    /// Because the `Host` header is untrusted client input, chain
    /// [`.authorize_tenant(...)`](Self::authorize_tenant) (or
    /// [`.allow_public_tenants()`](Self::allow_public_tenants) for public multi-tenant apps).
    ///
    /// Call [`.with_header_fallback("x-tenant-id")`](Self::with_header_fallback) if you
    /// explicitly want a header fallback on non-subdomain hosts (e.g. local dev or trusted API gateways).
    pub fn with_subdomain(base_domain: impl Into<String>) -> Self {
        Self {
            header_name: None,
            base_domain: Some(base_domain.into().to_ascii_lowercase()),
            ..Self::default()
        }
    }

    /// Opt in to an HTTP header fallback (e.g. `"x-tenant-id"`) when subdomain resolution does not
    /// match (e.g. on apex/local hosts). Subdomain still takes precedence when matched.
    pub fn with_header_fallback(mut self, header_name: impl Into<String>) -> Self {
        self.header_name = Some(header_name.into().to_ascii_lowercase());
        self.trust = TenantResolverTrust::UntrustedHttp;
        self
    }

    /// Resolve tenant exclusively from a specific HTTP header (e.g. `"x-workspace-id"`).
    ///
    /// Because HTTP headers are untrusted client input, chain
    /// [`.authorize_tenant(...)`](Self::authorize_tenant) (or
    /// [`.allow_public_tenants()`](Self::allow_public_tenants)).
    pub fn with_header(header_name: impl Into<String>) -> Self {
        Self {
            header_name: Some(header_name.into().to_ascii_lowercase()),
            base_domain: None,
            ..Self::default()
        }
    }

    /// Resolve tenant from a server-signed / encrypted Laravel session key (e.g. `"active_org"`).
    ///
    /// Marks this resolver as [`TenantResolverTrust::SignedSession`] and `.optional()` so public
    /// routes (`/login`, `/register`) pass through cleanly when no tenant is selected in the
    /// session. Chain [`.authorize_tenant(...)`](Self::authorize_tenant) so membership is
    /// re-checked on every request (a revoked member is refused on their next request), or opt out
    /// explicitly with [`.trust_signed_session()`](Self::trust_signed_session).
    pub fn from_session(session_key: impl Into<String>) -> Self {
        let key = session_key.into();
        let key_for_closure = key.clone();
        Self {
            header_name: None,
            base_domain: None,
            path_prefix: None,
            ignored_subdomains: Vec::new(),
            required: false,
            custom_resolver: Some(Arc::new(move |req| {
                req.session().ok()?.get::<String>(&key_for_closure)
            })),
            trust: TenantResolverTrust::SignedSession,
            signed_session_key: Some(key),
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
        }
    }

    /// Resolve tenant from a URL path prefix (e.g. `"/orgs"` → `/orgs/{slug}` and
    /// `/orgs/{slug}/...`).
    ///
    /// Normalizes leading and trailing slashes (`"/orgs"`, `"orgs"`, and `"/orgs/"` are
    /// equivalent), leaves non-matching paths (such as `/login`, `/orgs`, or `/orgsettings/...`)
    /// untenanted via `.optional()`, rejects empty slugs (`/orgs/`, `/orgs//dashboard`) with
    /// `400 Bad Request`, and validates `{slug}` via [`sanitize_tenant_id`].
    ///
    /// Marked [`TenantResolverTrust::UntrustedHttp`] — chain
    /// [`.authorize_policy(...)`](Self::authorize_policy) or
    /// [`.authorize_tenant(...)`](Self::authorize_tenant) (or
    /// [`.allow_public_tenants()`](Self::allow_public_tenants) for public multi-tenant apps).
    pub fn from_path_prefix(prefix: impl Into<String>) -> Self {
        Self {
            header_name: None,
            base_domain: None,
            path_prefix: Some(normalize_path_prefix(&prefix.into())),
            ignored_subdomains: Vec::new(),
            required: false,
            custom_resolver: None,
            trust: TenantResolverTrust::UntrustedHttp,
            signed_session_key: None,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
        }
    }

    /// Resolve tenant using a custom closure (e.g. path prefix, authenticated user, or host map).
    ///
    /// Marked [`TenantResolverTrust::UntrustedHttp`] by default — chain
    /// [`.authorize_tenant(...)`](Self::authorize_tenant) (or
    /// [`.allow_public_tenants()`](Self::allow_public_tenants)).
    pub fn custom<F>(resolver: F) -> Self
    where
        F: Fn(&laravel::http::Request) -> Option<String> + Send + Sync + 'static,
    {
        Self {
            header_name: None,
            base_domain: None,
            path_prefix: None,
            ignored_subdomains: Vec::new(),
            required: true,
            custom_resolver: Some(Arc::new(resolver)),
            trust: TenantResolverTrust::UntrustedHttp,
            signed_session_key: None,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
        }
    }

    /// Register a middleware-level tenant authorizer that executes on the central/landlord
    /// connection AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database.
    ///
    /// Accepts:
    /// - an inline Rust 2024 async closure (`async |req: &Request, tenant: &str| { ... }`),
    /// - a named `async fn(&Request, &str) -> laravel::Result<O>`, or
    /// - any [`TenantAuthorizer`] implementation.
    ///
    /// The return outcome `O` may be `()` (allow / error to deny), `bool` (`false` -> `404`
    /// [`TenantedError::UnauthorizedTenant`]), `Option<laravel::http::Response>` (`Some(resp)`
    /// short-circuits immediately), or [`TenantAuthDecision`].
    ///
    /// Runs for every resolver, including [`from_session`](Self::from_session).
    pub fn authorize_tenant<M>(mut self, authorizer: impl IntoTenantAuthorizer<M>) -> Self {
        self.authorizer = Some(authorizer.into_tenant_authorizer());
        self
    }

    /// Register a native `laravel::auth::#[policy]` method as the middleware-level tenant
    /// authorizer, executing `request.can(ability, tenant)` on the central/landlord connection
    /// AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database.
    ///
    /// Accepts any sync or async `#[policy]` method taking `(&User, &str)` or `(Option<&User>, &str)`
    /// and returning `bool`, [`laravel::auth::Access`], or a `laravel::Result` of either — with
    /// zero turbofish at the call site:
    ///
    /// ```rust,ignore
    /// ResolveTenantMiddleware::with_subdomain("myapp.com")
    ///     .authorize_policy(TenantPolicy::access)
    /// ```
    ///
    /// A denied decision (`Ok(false)`, including guests on a `(&User, &str)` policy and any
    /// `Access::deny*` variant) maps to [`TenantAuthDecision::Deny`] (`404 Not Found`,
    /// indistinguishable from a missing tenant) BEFORE opening the tenant DB.
    pub fn authorize_policy<U, M, A>(mut self, ability: A) -> Self
    where
        U: laravel::auth::Authenticatable,
        M: 'static,
        A: for<'a> laravel::auth::Ability<U, &'a str, M> + 'static,
    {
        self.authorizer = Some(policy_authorizer(ability));
        self
    }

    /// Explicitly opt in to allowing untrusted HTTP tenant resolution without an authorizer
    /// (for intentionally public multi-tenant apps such as marketing storefronts, public docs, or
    /// single-tenant edge deployments).
    pub fn allow_public_tenants(mut self) -> Self {
        self.allow_public_tenants = true;
        self
    }

    /// Explicitly trust a signed-session tenant without re-checking membership on each request.
    ///
    /// Only affects [`from_session`](Self::from_session) resolvers: the tenant stored in the
    /// session is entered as-is, so revoking a user's membership has no effect until their
    /// session changes. Prefer [`.authorize_tenant(...)`](Self::authorize_tenant).
    pub fn trust_signed_session(mut self) -> Self {
        self.trust_signed_session = true;
        self
    }

    /// Return the trust classification of this middleware's tenant resolver.
    pub fn trust(&self) -> TenantResolverTrust {
        self.trust
    }

    /// Return `true` if a middleware-level tenant authorizer is configured.
    pub fn has_authorizer(&self) -> bool {
        self.authorizer.is_some()
    }

    /// Return `true` if public (unauthenticated) multi-tenant access was explicitly opted into.
    pub fn allows_public_tenants(&self) -> bool {
        self.allow_public_tenants
    }

    /// Return `true` when this middleware has neither `.authorize_tenant(...)` nor
    /// `.allow_public_tenants()` configured (nor `.trust_signed_session()` on a session
    /// resolver) — causing tenant HTTP requests to fail closed with
    /// [`TenantedError::MissingTenantAuthorizer`] (`500`), and `TenantedServiceProvider` to
    /// refuse to boot when `APP_ENV=production`.
    pub fn requires_authorizer(&self) -> bool {
        let trusted_session =
            self.trust == TenantResolverTrust::SignedSession && self.trust_signed_session;
        self.authorizer.is_none() && !self.allow_public_tenants && !trusted_session
    }

    /// Human-readable description of where this middleware reads the tenant from (used in boot
    /// errors and warnings).
    pub fn resolver_description(&self) -> String {
        if let Some(ref key) = self.signed_session_key {
            return format!("the session key `{key}`");
        }
        if let Some(ref prefix) = self.path_prefix {
            let display = if prefix == "/" {
                "/{tenant}".to_owned()
            } else {
                format!("{prefix}/{{tenant}}")
            };
            return format!("the `{display}` path prefix");
        }
        if self.custom_resolver.is_some() {
            return "a custom resolver (request path/headers)".into();
        }
        match (&self.base_domain, &self.header_name) {
            (Some(base), Some(h)) => format!("the `*.{base}` subdomain and the `{h}` header"),
            (Some(base), None) => format!("the `*.{base}` subdomain"),
            (None, Some(h)) => format!("the `{h}` header"),
            (None, None) => "the request".into(),
        }
    }

    /// Extract the [`TenantAuthPolicy`] represented by this middleware so [`crate::TenantManager`]
    /// can enforce the exact same policy for broadcast channel auth (`POST /broadcasting/auth`)
    /// and [`crate::authorize_request`].
    pub fn auth_policy(&self) -> TenantAuthPolicy {
        TenantAuthPolicy {
            authorizer: self.authorizer.clone(),
            signed_session_key: self.signed_session_key.clone(),
            allow_public_tenants: self.allow_public_tenants,
            trust_signed_session: self.trust_signed_session,
        }
    }

    /// Disable header fallback when using subdomain resolution.
    pub fn subdomain_only(mut self) -> Self {
        self.header_name = None;
        self
    }

    /// Ignore apex/utility subdomains (e.g. `["www", "api", "admin"]`) so they are treated as
    /// having no tenant (ideal for marketing/landlord routes).
    pub fn ignore_subdomains<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.ignored_subdomains = names
            .into_iter()
            .map(|s| s.into().to_ascii_lowercase())
            .collect();
        self
    }

    /// Allow requests without a tenant identifier to continue without entering a tenant scope
    /// (ideal when serving public/marketing/health routes alongside tenant routes, relying on
    /// [`crate::Tenant`] extractors or `require_tenant()` to fail closed on tenant routes).
    pub fn optional(mut self) -> Self {
        self.required = false;
        self
    }

    /// Require every request handled by this middleware to resolve a tenant identifier (returns
    /// `400 Bad Request` / [`TenantedError::MissingTenant`] when absent).
    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }

    /// Pure header/host extraction helper (also convenient for unit testing).
    ///
    /// Precedence (security-first):
    /// 1. `<tenant>.<base_domain>` subdomain (when `base_domain` is configured and matches a
    ///    non-ignored single-label subdomain) — prevents `X-Tenant-ID` header spoofing when
    ///    serving requests on tenant subdomains.
    /// 2. Multi-label subdomains of `base_domain` (e.g. `a.b.myapp.com`) do **not** fall through
    ///    to header fallback.
    /// 3. Configured HTTP header fallback (e.g. `X-Tenant-ID`), used when hitting the apex
    ///    domain, an ignored subdomain (`api.*`), `localhost`, or a non-subdomain host.
    pub fn resolve_from_headers(&self, host: Option<&str>, header_val: Option<&str>) -> Option<String> {
        if let (Some(base), Some(raw_host)) = (&self.base_domain, host) {
            match classify_subdomain_host(raw_host, base, &self.ignored_subdomains) {
                SubdomainMatch::Tenant(sub) => return Some(sub),
                SubdomainMatch::MultiLabelOrMalformed => return None,
                SubdomainMatch::ApexOrIgnored | SubdomainMatch::Unrelated => {}
            }
        }
        if let Some(h) = header_val.map(str::trim).filter(|s| !s.is_empty()) {
            return Some(h.to_string());
        }
        None
    }

    /// Resolve the tenant identifier directly from a `laravel::http::Request`, enforcing
    /// anti-smuggling checks (rejecting duplicate or non-ASCII `Host`/`X-Forwarded-Host`/tenant
    /// headers, conflicting `Host` vs `X-Forwarded-Host` tenant hosts, comma-separated
    /// `X-Forwarded-Host` spoofing, and multi-label `a.b.<base_domain>` bypasses) and staying
    /// canonical with `laravel::http::Request::host()` / `TrustProxies` / `TrustHosts`.
    pub fn resolve_request(
        &self,
        request: &laravel::http::Request,
    ) -> Result<Option<String>, TenantedError> {
        if let Some(ref custom) = self.custom_resolver {
            return Ok(custom(request).filter(|s| !s.trim().is_empty()));
        }

        if let Some(ref prefix) = self.path_prefix {
            return extract_path_prefix_tenant(request.uri().path(), prefix);
        }

        // 1. Extract `Host` safely (reject duplicate or non-ASCII `Host` headers; reject
        //    Host/URI-authority mismatches to block host-smuggling attacks; fall back to HTTP/2
        //    `:authority` on the request URI when no `Host` header is present).
        let host_header = extract_single_header(request, "host")?;
        let uri_authority = request.uri().authority().map(|a| a.as_str());
        if let (Some(h), Some(a)) = (host_header, uri_authority)
            && normalize_authority(h) != normalize_authority(a)
        {
            return Err(TenantedError::InvalidTenantId {
                raw: h.to_owned(),
                reason: "Host header does not match request URI authority".into(),
            });
        }
        let direct_host = host_header.or(uri_authority);

        // 2. Extract `X-Forwarded-Host` safely (laravel-rust's `TrustProxies` already strips this
        //    header from untrusted peers, so any remaining value comes from a trusted proxy and is
        //    what `request.host()` / `TrustHosts` use). Reject duplicate headers or conflicting
        //    comma-separated hosts.
        let forwarded_host = extract_forwarded_host(request)?;

        // 3. Reject conflicting `Host` and `X-Forwarded-Host` when either resolves against our
        //    tenant `base_domain` (prevents `TrustHosts`/authorizers from seeing Tenant A while
        //    the middleware resolves Tenant B).
        if let (Some(xfh), Some(dh), Some(base)) = (forwarded_host.as_deref(), direct_host, &self.base_domain) {
            let xfh_host = strip_port_and_trailing_dot(xfh);
            let dh_host = strip_port_and_trailing_dot(dh);
            if xfh_host != dh_host {
                let xfh_match = classify_subdomain_host(xfh, base, &self.ignored_subdomains);
                let dh_match = classify_subdomain_host(dh, base, &self.ignored_subdomains);
                let dh_is_under_base = !matches!(dh_match, SubdomainMatch::Unrelated);
                let xfh_is_under_base = !matches!(xfh_match, SubdomainMatch::Unrelated);
                // Allow a trusted reverse proxy that forwards an internal upstream Host (e.g.
                // `127.0.0.1:8080` or `app.internal`) alongside `X-Forwarded-Host: acme.app.com`,
                // while REJECTING any conflict where `Host` itself targets `base_domain` (e.g.
                // `Host: victim.app.com` vs `X-Forwarded-Host: attacker.app.com` or `evil.com`).
                if dh_is_under_base || (xfh_is_under_base && matches!(dh_match, SubdomainMatch::MultiLabelOrMalformed)) {
                    return Err(TenantedError::InvalidTenantId {
                        raw: format!("Host={dh}, X-Forwarded-Host={xfh}"),
                        reason: "conflicting Host and X-Forwarded-Host tenant hosts".into(),
                    });
                }
            }
        }

        // Canonical host matching `laravel::http::Request::host()` / `TrustHosts`.
        let canonical_host = forwarded_host.as_deref().or(direct_host);

        if let (Some(base), Some(raw_host)) = (&self.base_domain, canonical_host) {
            match classify_subdomain_host(raw_host, base, &self.ignored_subdomains) {
                SubdomainMatch::Tenant(sub) => return Ok(Some(sub)),
                SubdomainMatch::MultiLabelOrMalformed => {
                    return Err(TenantedError::InvalidTenantId {
                        raw: raw_host.to_owned(),
                        reason: format!(
                            "multi-label or malformed subdomain under `{base}` is not allowed"
                        ),
                    });
                }
                SubdomainMatch::ApexOrIgnored | SubdomainMatch::Unrelated => {}
            }
        }

        // Extract tenant header safely (reject duplicate header smuggling & non-ASCII values).
        let header_val = match self.header_name.as_deref() {
            Some(name) => extract_single_header(request, name)?,
            None => None,
        };

        Ok(header_val
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned))
    }
}

fn normalize_path_prefix(raw: &str) -> String {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        "/".to_owned()
    } else {
        format!("/{trimmed}")
    }
}

fn extract_path_prefix_tenant(
    path: &str,
    normalized_prefix: &str,
) -> Result<Option<String>, TenantedError> {
    if normalized_prefix == "/" {
        if path == "/" {
            return Ok(None);
        }
        let Some(rest) = path.strip_prefix('/') else {
            return Ok(None);
        };
        let slug = rest.split('/').next().unwrap_or("");
        if slug.trim().is_empty() {
            return Err(TenantedError::InvalidTenantId {
                raw: slug.to_owned(),
                reason: "empty tenant slug in path prefix".into(),
            });
        }
        return Ok(Some(slug.to_owned()));
    }

    let Some(after_prefix) = path.strip_prefix(normalized_prefix) else {
        return Ok(None);
    };
    let Some(rest) = after_prefix.strip_prefix('/') else {
        return Ok(None);
    };
    let slug = rest.split('/').next().unwrap_or("");
    if slug.trim().is_empty() {
        return Err(TenantedError::InvalidTenantId {
            raw: slug.to_owned(),
            reason: "empty tenant slug in path prefix".into(),
        });
    }
    Ok(Some(slug.to_owned()))
}

#[derive(Debug, PartialEq, Eq)]
enum SubdomainMatch {
    Tenant(String),
    ApexOrIgnored,
    MultiLabelOrMalformed,
    Unrelated,
}

fn strip_port_and_trailing_dot(raw_host: &str) -> String {
    let trimmed = raw_host.trim();
    let without_port = if trimmed.starts_with('[') {
        trimmed
    } else {
        trimmed.split(':').next().unwrap_or(trimmed)
    };
    without_port
        .strip_suffix('.')
        .unwrap_or(without_port)
        .to_ascii_lowercase()
}

fn classify_subdomain_host(
    raw_host: &str,
    base_domain: &str,
    ignored_subdomains: &[String],
) -> SubdomainMatch {
    let trimmed = raw_host.trim();
    if trimmed.is_empty() || trimmed.starts_with('[') {
        return SubdomainMatch::Unrelated;
    }
    let without_port = trimmed.split(':').next().unwrap_or(trimmed);
    // Reject double trailing dots (`acme.app.com..`) or empty interior labels (`acme..app.com`).
    let single_dot_stripped = without_port.strip_suffix('.').unwrap_or(without_port);
    let host_only = single_dot_stripped.to_ascii_lowercase();
    let base_clean = base_domain
        .trim()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if host_only == base_clean {
        return SubdomainMatch::ApexOrIgnored;
    }
    let suffix = format!(".{base_clean}");
    if let Some(sub) = host_only.strip_suffix(&suffix) {
        if single_dot_stripped.ends_with('.') || host_only.contains("..") || sub.is_empty() || sub.contains('.') {
            return SubdomainMatch::MultiLabelOrMalformed;
        }
        if ignored_subdomains.iter().any(|ig| ig == sub) {
            return SubdomainMatch::ApexOrIgnored;
        }
        return SubdomainMatch::Tenant(sub.to_owned());
    }
    SubdomainMatch::Unrelated
}

fn extract_forwarded_host(
    request: &laravel::http::Request,
) -> Result<Option<String>, TenantedError> {
    let Some(raw) = extract_single_header(request, "x-forwarded-host")? else {
        return Ok(None);
    };
    let entries: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if entries.is_empty() {
        return Ok(None);
    }
    let first_norm = normalize_authority(entries[0]);
    for other in &entries[1..] {
        if normalize_authority(other) != first_norm {
            return Err(TenantedError::InvalidTenantId {
                raw: raw.to_owned(),
                reason: "conflicting comma-separated values in X-Forwarded-Host".into(),
            });
        }
    }
    Ok(Some(entries[0].to_owned()))
}

/// Safely switch the active tenant stored in a Laravel session, **regenerating the session ID and
/// CSRF token** (`session.regenerate()`) to prevent session fixation and cross-tab tenant
/// confusion.
///
/// Uses the session key configured on [`crate::TenantManager`] via `.session(key)` /
/// `.resolve_from_session(key)`. For an explicit session key, use [`switch_tenant_session_key`].
pub async fn switch_tenant_session(
    request: &laravel::http::Request,
    tenant_id: &str,
) -> laravel::Result<String> {
    let manager = resolve_manager().await?;
    let key = manager
        .auth_policy()
        .signed_session_key
        .as_deref()
        .ok_or_else(|| {
            laravel::Error::msg(
                "switch_tenant_session requires a session tenant resolver (configure `.session(key)` or call `switch_tenant_session_key`)",
            )
        })?;
    switch_tenant_session_key(request, key, tenant_id)
}

/// Safely switch the active tenant stored under `session_key` in `request`'s Laravel session,
/// validating `tenant_id` via [`sanitize_tenant_id`] and calling `session.regenerate()` to rotate
/// the session ID and CSRF token.
pub fn switch_tenant_session_key(
    request: &laravel::http::Request,
    session_key: &str,
    tenant_id: &str,
) -> laravel::Result<String> {
    let clean = sanitize_tenant_id(tenant_id)?;
    let session = request.session()?;
    session.regenerate()?;
    session.put(session_key, &clean);
    Ok(clean)
}

/// Clear the active tenant from `request`'s Laravel session and regenerate the session ID and CSRF
/// token.
pub async fn clear_tenant_session(request: &laravel::http::Request) -> laravel::Result<()> {
    let manager = resolve_manager().await?;
    let key = manager
        .auth_policy()
        .signed_session_key
        .as_deref()
        .ok_or_else(|| {
            laravel::Error::msg(
                "clear_tenant_session requires a session tenant resolver (configure `.session(key)` or call `clear_tenant_session_key`)",
            )
        })?;
    clear_tenant_session_key(request, key)
}

/// Clear `session_key` from `request`'s Laravel session and regenerate the session ID and CSRF
/// token.
pub fn clear_tenant_session_key(
    request: &laravel::http::Request,
    session_key: &str,
) -> laravel::Result<()> {
    let session = request.session()?;
    session.regenerate()?;
    session.forget(session_key);
    Ok(())
}

/// Normalize an HTTP `Host` header or `:authority` value for anti-smuggling comparison:
/// strips optional trailing FQDN dot(s) from the host portion (BEFORE `:port`, while preserving
/// bracketed IPv6 literals like `[::1]:443`) and lowercases the host.
fn normalize_authority(raw: &str) -> String {
    let s = raw.trim();
    if let Some(rest) = s.strip_prefix('[') {
        if let Some((ip, tail)) = rest.split_once(']') {
            return format!("[{}]{tail}", ip.to_ascii_lowercase());
        }
        return s.to_ascii_lowercase();
    }
    match s.rsplit_once(':') {
        Some((host, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => {
            format!("{}:{port}", host.trim_end_matches('.').to_ascii_lowercase())
        }
        _ => s.trim_end_matches('.').to_ascii_lowercase(),
    }
}

fn extract_single_header<'a>(
    request: &'a laravel::http::Request,
    name: &str,
) -> Result<Option<&'a str>, TenantedError> {
    let mut values = request.headers().get_all(name).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(TenantedError::InvalidTenantId {
            raw: name.to_owned(),
            reason: "duplicate header values are not allowed".into(),
        });
    }
    let text = first.to_str().map_err(|_| TenantedError::InvalidTenantId {
        raw: name.to_owned(),
        reason: "header value must be valid ASCII".into(),
    })?;
    Ok(Some(text))
}

impl laravel::http::Middleware for ResolveTenantMiddleware {
    async fn handle(
        &self,
        request: laravel::http::Request,
        next: laravel::http::Next,
    ) -> laravel::Result<laravel::http::Response> {
        let raw = self.resolve_request(&request)?;
        match raw {
            Some(raw_tid) => {
                // 1. Validate tenant identifier strictly before authorization or DB access.
                let tid = sanitize_tenant_id(&raw_tid)?;

                // 2. Fail closed when no authorizer and no explicit opt-out is configured, BEFORE
                //    opening/hydrating the tenant DB.
                if self.requires_authorizer() {
                    return Err(TenantedError::MissingTenantAuthorizer { tenant: tid }.into());
                }

                let manager = resolve_manager().await?;

                // 3. Execute middleware-level tenant authorization on the central/landlord
                //    connection BEFORE entering `manager.run(&tid, ...)` so unauthorized callers
                //    NEVER open or hydrate the target tenant's database pool.
                if let Some(ref authorizer) = self.authorizer {
                    let decision = manager
                        .without_tenant(authorizer.authorize(&request, &tid))
                        .await?;
                    match decision {
                        TenantAuthDecision::Allow => {}
                        TenantAuthDecision::Deny => {
                            return Err(TenantedError::UnauthorizedTenant { tenant: tid }.into());
                        }
                        TenantAuthDecision::Respond(response) => {
                            return Ok(response);
                        }
                    }
                }

                manager
                    .run(&tid, async move { Ok(next.run(request).await) })
                    .await
            }
            None if self.required => Err(TenantedError::MissingTenant.into()),
            None => Ok(next.run(request).await),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_authority_handles_trailing_dot_before_port_and_ipv6() {
        assert_eq!(
            normalize_authority("Acme.App.Com.:443"),
            normalize_authority("acme.app.com:443")
        );
        assert_eq!(
            normalize_authority("acme.app.com."),
            normalize_authority("acme.app.com")
        );
        assert_eq!(
            normalize_authority("[::1]:8080"),
            "[::1]:8080"
        );
        assert_ne!(
            normalize_authority("evil.app.com.:443"),
            normalize_authority("acme.app.com:443")
        );
    }

    #[test]
    fn path_prefix_normalizes_and_extracts_or_rejects_empty_slugs() {
        assert_eq!(normalize_path_prefix("/orgs"), "/orgs");
        assert_eq!(normalize_path_prefix("orgs"), "/orgs");
        assert_eq!(normalize_path_prefix("/orgs/"), "/orgs");
        assert_eq!(normalize_path_prefix(" /api/v1/orgs/ "), "/api/v1/orgs");
        assert_eq!(normalize_path_prefix("/"), "/");
        assert_eq!(normalize_path_prefix(""), "/");

        // Matches `/orgs/{slug}` and `/orgs/{slug}/...`
        assert_eq!(
            extract_path_prefix_tenant("/orgs/acme", "/orgs").unwrap(),
            Some("acme".into())
        );
        assert_eq!(
            extract_path_prefix_tenant("/orgs/acme/", "/orgs").unwrap(),
            Some("acme".into())
        );
        assert_eq!(
            extract_path_prefix_tenant("/orgs/acme/dashboard", "/orgs").unwrap(),
            Some("acme".into())
        );

        // Ignores non-matching paths and exact prefix without trailing slash
        assert_eq!(extract_path_prefix_tenant("/login", "/orgs").unwrap(), None);
        assert_eq!(extract_path_prefix_tenant("/orgs", "/orgs").unwrap(), None);
        assert_eq!(
            extract_path_prefix_tenant("/orgsettings/acme", "/orgs").unwrap(),
            None
        );

        // Rejects empty slugs
        assert!(matches!(
            extract_path_prefix_tenant("/orgs/", "/orgs"),
            Err(TenantedError::InvalidTenantId { .. })
        ));
        assert!(matches!(
            extract_path_prefix_tenant("/orgs//dashboard", "/orgs"),
            Err(TenantedError::InvalidTenantId { .. })
        ));

        // Returns raw traversal segment so `sanitize_tenant_id` rejects it with 400
        assert_eq!(
            extract_path_prefix_tenant("/orgs/../secret", "/orgs").unwrap(),
            Some("..".into())
        );
        assert_eq!(
            extract_path_prefix_tenant("/orgs/%2e%2e/secret", "/orgs").unwrap(),
            Some("%2e%2e".into())
        );

        // Middleware constructor sets UntrustedHttp and optional
        let mw = ResolveTenantMiddleware::from_path_prefix("orgs/");
        assert_eq!(mw.path_prefix.as_deref(), Some("/orgs"));
        assert_eq!(mw.trust(), TenantResolverTrust::UntrustedHttp);
        assert!(!mw.required);
        assert!(mw.requires_authorizer());
        assert_eq!(mw.resolver_description(), "the `/orgs/{tenant}` path prefix");
    }
}
