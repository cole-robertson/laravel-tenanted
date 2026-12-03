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
    /// Resolve tenant from `<tenant>.<base_domain>` subdomain (with `X-Tenant-ID` header fallback).
    pub fn with_subdomain(base_domain: impl Into<String>) -> Self {
        Self {
            base_domain: Some(base_domain.into().to_ascii_lowercase()),
            ..Self::default()
        }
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
    pub fn resolve_from_headers(&self, host: Option<&str>, header_val: Option<&str>) -> Option<String> {
        if let Some(h) = header_val.map(str::trim).filter(|s| !s.is_empty()) {
            return Some(h.to_string());
        }
        if let (Some(base), Some(raw_host)) = (&self.base_domain, host) {
            let host_only = raw_host
                .split(':')
                .next()
                .unwrap_or(raw_host)
                .to_ascii_lowercase();
            let suffix = format!(".{base}");
            if let Some(sub) = host_only.strip_suffix(&suffix)
                && !sub.is_empty()
                && !sub.contains('.')
                && !self.ignored_subdomains.iter().any(|ig| ig == sub)
            {
                return Some(sub.to_string());
            }
        }
        None
    }

    fn resolve_request(&self, request: &laravel::http::Request) -> Option<String> {
        if let Some(ref custom) = self.custom_resolver
            && let Some(tid) = custom(request).filter(|s| !s.trim().is_empty())
        {
            return Some(tid);
        }
        let header_val = self
            .header_name
            .as_deref()
            .and_then(|name| request.header(name));
        self.resolve_from_headers(request.header("host"), header_val)
    }
}

impl laravel::http::Middleware for ResolveTenantMiddleware {
    async fn handle(
        &self,
        request: laravel::http::Request,
        next: laravel::http::Next,
    ) -> laravel::Result<laravel::http::Response> {
        let raw = self.resolve_request(&request);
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
