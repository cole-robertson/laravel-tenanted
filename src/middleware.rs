//! First-class `laravel::http::Middleware` resolving a customer's tenant per HTTP request,
//! authorizing the request's principal for that tenant, and running the entire request inside
//! [`crate::TenantManager::run`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::{TenantManager, resolve_manager};

/// Custom tenant resolver callback inspecting an incoming `laravel::http::Request`.
pub type RequestTenantResolver = Arc<dyn Fn(&laravel::http::Request) -> Option<String> + Send + Sync>;

/// Boxed future returned by a [`TenantAuthorizer`] (`Ok(true)` = allow, `Ok(false)` = deny).
pub type AuthorizeFuture<'a> = Pin<Box<dyn Future<Output = laravel::Result<bool>> + Send + 'a>>;

/// Async tenant authorization callback: given the incoming request and the resolved, sanitized
/// tenant ID, decide whether the request's principal may enter that tenant.
///
/// Runs **after** tenant resolution and **before** the tenant database is opened (or lazily
/// created), on the central connection (inside [`TenantManager::without_tenant`]), so membership
/// lookups against central models work with plain `Model::query()`.
pub type TenantAuthorizer =
    Arc<dyn for<'a> Fn(&'a laravel::http::Request, &'a str) -> AuthorizeFuture<'a> + Send + Sync>;

/// How [`ResolveTenantMiddleware`] authorizes a resolved tenant.
#[derive(Clone, Default)]
pub(crate) enum TenantAuthorization {
    /// Nothing configured: refused at boot / per request in production, warned about elsewhere.
    #[default]
    Unconfigured,
    /// Explicit opt-out via `allow_unauthorized_tenants()`.
    AllowAll,
    /// Every resolved tenant must pass this callback.
    Authorizer(TenantAuthorizer),
}

impl TenantAuthorization {
    pub(crate) fn is_configured(&self) -> bool {
        !matches!(self, Self::Unconfigured)
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Unconfigured => "unconfigured",
            Self::AllowAll => "allow_unauthorized_tenants",
            Self::Authorizer(_) => "authorizer",
        }
    }
}

/// `true` for the environment names this crate treats as production (`production`, `prod`).
/// `laravel-rust` defaults `APP_ENV` to `production` when unset.
pub(crate) fn is_production_env(env_name: &str) -> bool {
    matches!(env_name, "production" | "prod")
}

/// Native `laravel::http::Middleware` that resolves the active tenant from a request header,
/// subdomain, or custom closure, validates it strictly, authorizes the request for it, and
/// executes downstream handlers inside `TenantManager::run` (so `Model::query()`, `create!(...)`,
/// `db::table(...)`, `laravel::cache`, `laravel::queue`, and structured logs are all
/// automatically tenant-scoped).
///
/// Every resolution source (subdomain, header, path, session) is client-controlled, so the
/// middleware **fails closed** unless you either register an [`authorize`](Self::authorize)
/// callback or explicitly opt out with
/// [`allow_unauthorized_tenants`](Self::allow_unauthorized_tenants): in production
/// (`APP_ENV=production`, laravel-rust's default) such a request is refused with
/// [`TenantedError::AuthorizationNotConfigured`] (`500`), and `TenantedServiceProvider` refuses to
/// boot.
#[derive(Clone)]
pub struct ResolveTenantMiddleware {
    pub header_name: Option<String>,
    pub base_domain: Option<String>,
    pub ignored_subdomains: Vec<String>,
    pub required: bool,
    custom_resolver: Option<RequestTenantResolver>,
    pub(crate) authorization: TenantAuthorization,
}

impl std::fmt::Debug for ResolveTenantMiddleware {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolveTenantMiddleware")
            .field("header_name", &self.header_name)
            .field("base_domain", &self.base_domain)
            .field("ignored_subdomains", &self.ignored_subdomains)
            .field("required", &self.required)
            .field("has_custom_resolver", &self.custom_resolver.is_some())
            .field("authorization", &self.authorization.label())
            .finish()
    }
}

impl Default for ResolveTenantMiddleware {
    fn default() -> Self {
        Self {
            header_name: Some("x-tenant-id".into()),
            base_domain: None,
            ignored_subdomains: vec!["www".into()],
            required: true,
            custom_resolver: None,
            authorization: TenantAuthorization::Unconfigured,
        }
    }
}

impl ResolveTenantMiddleware {
    /// Resolve tenant strictly from `<tenant>.<base_domain>` subdomain (fail-closed against
    /// `X-Tenant-ID` header spoofing on apex or ignored subdomains).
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
        self
    }

    /// Resolve tenant exclusively from a specific HTTP header (e.g. `"x-workspace-id"`).
    pub fn with_header(header_name: impl Into<String>) -> Self {
        Self {
            header_name: Some(header_name.into().to_ascii_lowercase()),
            base_domain: None,
            ..Self::default()
        }
    }

    /// Resolve tenant using a custom closure (e.g. path prefix, authenticated user, or host map).
    pub fn custom<F>(resolver: F) -> Self
    where
        F: Fn(&laravel::http::Request) -> Option<String> + Send + Sync + 'static,
    {
        Self {
            header_name: None,
            base_domain: None,
            ignored_subdomains: Vec::new(),
            required: true,
            custom_resolver: Some(Arc::new(resolver)),
            authorization: TenantAuthorization::Unconfigured,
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

    /// Authorize every resolved tenant before the request enters it.
    ///
    /// `authorizer` receives the request and the sanitized tenant ID and returns `Ok(true)` to
    /// allow or `Ok(false)` to deny. A denied request gets `404 Not Found`
    /// ([`TenantedError::TenantNotFound`], indistinguishable from a tenant that doesn't exist),
    /// never reaches the handler, and never opens — or with `auto_create(true)`, creates — the
    /// tenant database. Errors propagate unchanged (return an authentication error yourself if
    /// guests should be redirected to a login page instead of getting `404`).
    ///
    /// The callback runs on the central connection, outside any tenant scope. If it reads the
    /// session-authenticated user, attach the middleware to the `web` group (after
    /// `StartSession`) — `TenancyBuilder::on_web_middleware()` / `session(...)`.
    ///
    /// ```rust,ignore
    /// ResolveTenantMiddleware::with_subdomain("myapp.com").authorize(|request, tenant| {
    ///     Box::pin(async move {
    ///         let Some(user) = request.user::<User>().await? else { return Ok(false) };
    ///         Membership::exists_for(user.id, tenant).await
    ///     })
    /// })
    /// ```
    pub fn authorize<F>(mut self, authorizer: F) -> Self
    where
        F: for<'a> Fn(&'a laravel::http::Request, &'a str) -> AuthorizeFuture<'a>
            + Send
            + Sync
            + 'static,
    {
        self.authorization = TenantAuthorization::Authorizer(Arc::new(authorizer));
        self
    }

    /// Explicitly opt out of tenant authorization: any client that names a tenant (via subdomain,
    /// header, path, or session) enters it.
    ///
    /// Only for apps where that is intended — e.g. public per-tenant sites, single-tenant /
    /// on-prem deployments, or apps that authorize every tenant route themselves and accept the
    /// risk of one handler forgetting. Prefer [`authorize`](Self::authorize).
    pub fn allow_unauthorized_tenants(mut self) -> Self {
        self.authorization = TenantAuthorization::AllowAll;
        self
    }

    /// `true` when an authorizer or the explicit `allow_unauthorized_tenants()` opt-out is set.
    pub fn has_authorization(&self) -> bool {
        self.authorization.is_configured()
    }

    async fn authorize_tenant(
        &self,
        manager: &TenantManager,
        request: &laravel::http::Request,
        tenant: &str,
    ) -> laravel::Result<()> {
        match &self.authorization {
            TenantAuthorization::AllowAll => Ok(()),
            TenantAuthorization::Authorizer(authorizer) => {
                if manager.without_tenant(authorizer(request, tenant)).await? {
                    Ok(())
                } else {
                    Err(TenantedError::TenantNotFound {
                        tenant: tenant.to_owned(),
                    }
                    .into())
                }
            }
            TenantAuthorization::Unconfigured => {
                if is_production_env(laravel::config().app.env.as_str()) {
                    Err(TenantedError::AuthorizationNotConfigured.into())
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Pure header/host extraction helper (also convenient for unit testing).
    ///
    /// Precedence (security-first):
    /// 1. `<tenant>.<base_domain>` subdomain (when `base_domain` is configured and matches a
    ///    non-ignored single-label subdomain) — prevents `X-Tenant-ID` header spoofing when
    ///    serving requests on tenant subdomains.
    /// 2. Configured HTTP header fallback (e.g. `X-Tenant-ID`), used when hitting the apex
    ///    domain, an ignored subdomain (`api.*`), `localhost`, or a non-subdomain host.
    pub fn resolve_from_headers(&self, host: Option<&str>, header_val: Option<&str>) -> Option<String> {
        if let (Some(base), Some(raw_host)) = (&self.base_domain, host) {
            let trimmed_host = raw_host.trim();
            // Strip `:port` without mangling bracketed IPv6 literals like `[::1]:8080`.
            let without_port = if trimmed_host.starts_with('[') {
                trimmed_host
            } else {
                trimmed_host.split(':').next().unwrap_or(trimmed_host)
            };
            // Normalize case and strip optional trailing FQDN dot (`acme.myapp.com.`).
            let host_only = without_port.trim_end_matches('.').to_ascii_lowercase();
            let base_clean = base.trim_end_matches('.').to_ascii_lowercase();
            let suffix = format!(".{base_clean}");
            if let Some(sub) = host_only.strip_suffix(&suffix)
                && !sub.is_empty()
                && !sub.contains('.')
                && !self.ignored_subdomains.iter().any(|ig| ig == sub)
            {
                return Some(sub.to_string());
            }
        }
        if let Some(h) = header_val.map(str::trim).filter(|s| !s.is_empty()) {
            return Some(h.to_string());
        }
        None
    }

    /// Resolve the tenant identifier directly from a `laravel::http::Request`, enforcing
    /// anti-smuggling checks (rejecting duplicate or non-ASCII `Host`/tenant headers) and
    /// falling back to HTTP/2 `:authority` when no `Host` header is present.
    pub fn resolve_request(
        &self,
        request: &laravel::http::Request,
    ) -> Result<Option<String>, TenantedError> {
        if let Some(ref custom) = self.custom_resolver {
            return Ok(custom(request).filter(|s| !s.trim().is_empty()));
        }

        // Extract `Host` safely (reject duplicate or non-UTF-8 `Host` headers; reject
        // Host/URI-authority mismatches to block host-smuggling attacks; fall back to HTTP/2
        // `:authority` on the request URI when no `Host` header is present).
        let host_header = extract_single_header(request, "host")?;
        let uri_authority = request.uri().authority().map(|a| a.as_str());
        if let (Some(h), Some(a)) = (host_header, uri_authority) {
            let h_norm = h.trim().trim_end_matches('.');
            let a_norm = a.trim().trim_end_matches('.');
            if !h_norm.eq_ignore_ascii_case(a_norm) {
                return Err(TenantedError::InvalidTenantId {
                    raw: h.to_owned(),
                    reason: "Host header does not match request URI authority".into(),
                });
            }
        }
        let host = host_header.or(uri_authority);

        // Extract tenant header safely (reject duplicate header smuggling & non-UTF-8 values).
        let header_val = match self.header_name.as_deref() {
            Some(name) => extract_single_header(request, name)?,
            None => None,
        };

        Ok(self.resolve_from_headers(host, header_val))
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
            Some(tid) => {
                let tenant = sanitize_tenant_id(&tid)?;
                let manager = resolve_manager().await?;
                // Authorize BEFORE `run` so a denied request never opens or creates the tenant DB.
                self.authorize_tenant(&manager, &request, &tenant).await?;
                manager
                    .run(&tenant, async move { Ok(next.run(request).await) })
                    .await
            }
            None if self.required => Err(TenantedError::MissingTenant.into()),
            None => Ok(next.run(request).await),
        }
    }
}
