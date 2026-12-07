//! Drop-in `laravel-rust` [`TenantedServiceProvider`] that wires database-per-tenant support
//! into the application's DI container, HTTP middleware pipeline, cache drivers, and Artisan CLI.

use std::sync::Arc;

use laravel::container::{Container, Registrar};
use laravel::db::DatabaseManager;
use laravel::foundation::ServiceProvider;

use crate::cache::{TenantCacheEpochs, TenantedCacheSettings, TenantedCacheStore};
use crate::commands;
use crate::config::TenantConfig;
use crate::manager::{TenantManager, set_global_manager};
use crate::error::TenantedError;
use crate::middleware::{
    AuthorizeFuture, ResolveTenantMiddleware, TenantAuthorization, is_production_env,
};

/// First-party-style `laravel-rust` ServiceProvider for database-per-tenant applications.
///
/// Registers:
/// - `TenantManager` as a container singleton (`Inject<TenantManager>` works in controllers, jobs,
///   listeners, and commands — with complete per-`Application` isolation in tests!)
/// - `ResolveTenantMiddleware` (when configured via `.resolve_from_subdomain(...)`,
///   `.resolve_from_header(...)`, or `.with_middleware(...)`)
/// - The `"tenanted"` `laravel::cache` driver (`app.cache().extend("tenanted", ...)`)
/// - Native Artisan commands (`tenant:create`, `tenant:migrate`, `tenant:list`, `tenant:evict`, `tenant:delete`)
/// - Fail-closed `require_tenant` guard at boot time when enabled on [`TenantConfig`]
/// - Fail-closed tenant **authorization** check at boot: when HTTP tenant resolution is configured
///   but neither [`authorize`](Self::authorize) nor
///   [`allow_unauthorized_tenants`](Self::allow_unauthorized_tenants) is set, booting fails with
///   [`TenantedError::AuthorizationNotConfigured`] in production (`APP_ENV=production`, the
///   laravel-rust default) and logs a warning in every other environment.
pub struct TenantedServiceProvider {
    config: TenantConfig,
    middleware: Option<ResolveTenantMiddleware>,
    authorization: TenantAuthorization,
    web_middleware_group: bool,
    register_commands: bool,
    register_cache_driver: bool,
    trust_subdomain_hosts: bool,
    install_global: bool,
}

impl TenantedServiceProvider {
    pub fn new(config: TenantConfig) -> Self {
        Self {
            config,
            middleware: None,
            authorization: TenantAuthorization::Unconfigured,
            web_middleware_group: false,
            register_commands: true,
            register_cache_driver: true,
            trust_subdomain_hosts: true,
            install_global: false,
        }
    }

    /// Attach a pre-configured [`ResolveTenantMiddleware`] to the global HTTP middleware stack.
    pub fn with_middleware(mut self, mw: ResolveTenantMiddleware) -> Self {
        self.middleware = Some(mw);
        self
    }

    /// Resolve tenants from `<tenant>.<base_domain>` subdomains (with `X-Tenant-ID` header fallback).
    pub fn with_subdomain(mut self, base_domain: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::with_subdomain(base_domain));
        self
    }

    /// Alias for [`Self::with_subdomain`] reading cleanly in `Application::configure()`.
    pub fn resolve_from_subdomain(self, base_domain: impl Into<String>) -> Self {
        self.with_subdomain(base_domain)
    }

    /// Resolve tenants from a specific HTTP header (e.g. `"x-tenant-id"`).
    pub fn resolve_from_header(mut self, header_name: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::with_header(header_name));
        self
    }

    /// Resolve tenants using a custom closure (exact Rust equivalent of `activerecord-tenanted`'s
    /// `tenant_resolver = ->(request) { ... }`). Returns `None` for non-tenant routes (which pass
    /// through untenanted so public/health/signup routes work while tenant routes fail closed).
    pub fn resolve_tenant<F>(mut self, resolver: F) -> Self
    where
        F: Fn(&laravel::http::Request) -> Option<String> + Send + Sync + 'static,
    {
        self.middleware = Some(ResolveTenantMiddleware::custom(resolver).optional());
        self
    }

    /// Resolve tenants from a signed Laravel session key (e.g. `"active_org"`), automatically
    /// attaching the middleware to the `web` middleware group so it runs AFTER `StartSession`
    /// (ideal for Inertia / web org switchers and super-admin workspace switching).
    pub fn resolve_from_session(mut self, session_key: impl Into<String>) -> Self {
        let key = session_key.into();
        self.middleware = Some(
            ResolveTenantMiddleware::custom(move |req| {
                req.session().ok()?.get::<String>(&key)
            })
            .optional(),
        );
        self.web_middleware_group = true;
        self
    }

    /// Attach `ResolveTenantMiddleware` to the `web` middleware group (running after `StartSession`
    /// and cookie encryption) instead of the global middleware stack.
    pub fn on_web_middleware(mut self) -> Self {
        self.web_middleware_group = true;
        self
    }

    /// Authorize every resolved tenant before the request enters it (see
    /// [`ResolveTenantMiddleware::authorize`]). Applies to whichever resolver is configured,
    /// regardless of call order, and overrides an authorizer set on the middleware itself.
    ///
    /// Denied requests get `404 Not Found` and never open or create the tenant database.
    pub fn authorize<F>(mut self, authorizer: F) -> Self
    where
        F: for<'a> Fn(&'a laravel::http::Request, &'a str) -> AuthorizeFuture<'a>
            + Send
            + Sync
            + 'static,
    {
        self.authorization = TenantAuthorization::Authorizer(std::sync::Arc::new(authorizer));
        self
    }

    /// Explicitly opt out of tenant authorization (see
    /// [`ResolveTenantMiddleware::allow_unauthorized_tenants`]). Only for public per-tenant sites
    /// or single-tenant deployments.
    pub fn allow_unauthorized_tenants(mut self) -> Self {
        self.authorization = TenantAuthorization::AllowAll;
        self
    }

    pub(crate) fn with_authorization(mut self, authorization: TenantAuthorization) -> Self {
        self.authorization = authorization;
        self
    }

    /// The HTTP middleware as it will be registered, with any provider-level authorization applied.
    fn effective_middleware(&self) -> Option<ResolveTenantMiddleware> {
        let mut mw = self.middleware.clone()?;
        if self.authorization.is_configured() {
            mw.authorization = self.authorization.clone();
        }
        Some(mw)
    }

    /// Disable automatic registration of the `tenant:*` Artisan commands.
    pub fn without_commands(mut self) -> Self {
        self.register_commands = false;
        self
    }

    /// Disable automatic registration of the `"tenanted"` cache driver.
    pub fn without_cache_driver(mut self) -> Self {
        self.register_cache_driver = false;
        self
    }

    /// Disable automatic `TrustHosts` registration for `<base_domain>` and `*.<base_domain>` when
    /// subdomain resolution is configured.
    pub fn without_auto_trust_hosts(mut self) -> Self {
        self.trust_subdomain_hosts = false;
        self
    }

    /// Also install the booted `TenantManager` as the process-wide fallback for code running
    /// outside an `Application::scope`. Leave off (default) for clean multi-app test isolation.
    pub fn install_global(mut self) -> Self {
        self.install_global = true;
        self
    }
}

impl ServiceProvider for TenantedServiceProvider {
    fn register(&self, app: &mut Registrar) {
        if let Some(ref mw) = self.effective_middleware() {
            if self.trust_subdomain_hosts
                && let Some(ref base) = mw.base_domain
            {
                let mut hosts = vec![base.clone(), format!("*.{base}")];
                let env_name = app.config().app.env.as_str();
                if !matches!(env_name, "production" | "prod") {
                    hosts.push("localhost".into());
                    hosts.push("127.0.0.1".into());
                }
                if let Some(app_host) = extract_url_host(&app.config().app.url)
                    && !hosts.iter().any(|h| h.eq_ignore_ascii_case(&app_host))
                {
                    hosts.push(app_host);
                }
                app.middleware().trust_hosts(hosts);
            }
            if self.web_middleware_group {
                let mw_clone = mw.clone();
                app.middleware().web(move |web| {
                    web.append(mw_clone);
                });
            } else {
                app.middleware().append(mw.clone());
            }
        }

        if self.register_commands {
            commands::register(app.commands());
        }

        let cache_epochs = Arc::new(TenantCacheEpochs::new());

        if self.register_cache_driver {
            let default_ctx_key = self.config.context_key.clone();
            let driver_epochs = Arc::clone(&cache_epochs);
            app.cache().extend("tenanted", move |_app, definition| {
                let ctx_key = default_ctx_key.clone();
                let epochs = Arc::clone(&driver_epochs);
                async move {
                    let mut store = TenantedCacheStore::memory()
                        .with_epochs(epochs)
                        .context_key(ctx_key);
                    if let Ok(settings) = definition.settings::<TenantedCacheSettings>() {
                        store = store.context_key(settings.context_key.clone());
                        if settings.allow_landlord {
                            store = store.allow_landlord();
                        }
                    }
                    Ok(store)
                }
            });
        }

        let cfg = self.config.clone();
        app.singleton(move |container: Container| {
            let cfg = cfg.clone();
            let epochs = Arc::clone(&cache_epochs);
            async move {
                let db: Arc<DatabaseManager> = container.resolve::<DatabaseManager>().await?;
                Ok(TenantManager::new_with_cache_epochs(db, cfg, epochs))
            }
        });
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        // Fail closed when tenants come from client-controlled input but nothing authorizes them.
        if let Some(mw) = self.effective_middleware()
            && !mw.has_authorization()
        {
            if is_production_env(app.config().app.env.as_str()) {
                return Err(TenantedError::AuthorizationNotConfigured.into());
            }
            tracing::warn!(
                "laravel-tenanted: ResolveTenantMiddleware has no tenant authorizer — any client that \
                 names a tenant can enter it. Add `authorize(...)` or `allow_unauthorized_tenants()`; \
                 this refuses to boot when APP_ENV=production."
            );
        }

        // Eagerly resolve the singleton so `require_tenant` fail-closed mode is armed before the
        // first request, job, or console command executes.
        let mgr: Arc<TenantManager> = app.resolve::<TenantManager>().await?;
        if self.install_global {
            set_global_manager(mgr);
        }
        Ok(())
    }
}

fn extract_url_host(raw_url: &str) -> Option<String> {
    let after_scheme = raw_url
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(raw_url);
    let authority = after_scheme.split(['/', '?', '#']).next()?.trim();
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    if host_port.starts_with('[') {
        let end = host_port.find(']')?;
        let ipv6 = &host_port[1..end];
        return (!ipv6.is_empty()).then(|| ipv6.to_ascii_lowercase());
    }
    let host = host_port.split(':').next()?.trim().trim_end_matches('.');
    if host.is_empty() {
        None
    } else {
        Some(host.to_ascii_lowercase())
    }
}
