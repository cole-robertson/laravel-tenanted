//! First-class `laravel::http::Middleware` resolving a customer's tenant per HTTP request and
//! running the entire request inside [`crate::TenantManager::run`].

use std::sync::Arc;

use crate::error::TenantedError;
use crate::manager::resolve_manager;

/// Custom tenant resolver callback inspecting an incoming `laravel::http::Request`.
pub type RequestTenantResolver = Arc<dyn Fn(&laravel::http::Request) -> Option<String> + Send + Sync>;

/// Native `laravel::http::Middleware` that resolves the active tenant from a request header,
/// subdomain, or custom closure, validates it strictly, and executes downstream handlers inside
/// `TenantManager::run` (so `Model::query()`, `create!(...)`, `db::table(...)`, `laravel::cache`,
/// `laravel::queue`, and structured logs are all automatically tenant-scoped).
#[derive(Clone)]
pub struct ResolveTenantMiddleware {
    pub header_name: Option<String>,
    pub base_domain: Option<String>,
    pub ignored_subdomains: Vec<String>,
    pub required: bool,
    custom_resolver: Option<RequestTenantResolver>,
}

impl std::fmt::Debug for ResolveTenantMiddleware {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolveTenantMiddleware")
            .field("header_name", &self.header_name)
            .field("base_domain", &self.base_domain)
            .field("ignored_subdomains", &self.ignored_subdomains)
            .field("required", &self.required)
            .field("has_custom_resolver", &self.custom_resolver.is_some())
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
                let manager = resolve_manager().await?;
                manager.run(&tid, async move { Ok(next.run(request).await) }).await
            }
            None if self.required => Err(TenantedError::MissingTenant.into()),
            None => Ok(next.run(request).await),
        }
    }
}
