//! Drop-in `laravel-rust` [`TenantedServiceProvider`] that wires database-per-tenant support
//! into the application's DI container, HTTP middleware pipeline, cache drivers, and Artisan CLI.

use std::sync::Arc;

use laravel::container::{Container, Registrar};
use laravel::db::DatabaseManager;
use laravel::foundation::ServiceProvider;

use crate::cache::{TenantCacheEpochs, TenantedCacheSettings, TenantedCacheStore};
use crate::commands;
use crate::config::TenantConfig;
use crate::error::TenantedError;
use crate::manager::{TenantManager, set_global_manager};
use crate::middleware::{
    IntoTenantAuthorizer, ResolveTenantMiddleware, TenantAuthPolicy, TenantAuthorizer,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum MiddlewareTarget {
    #[default]
    Global,
    Web,
    Api,
    WebAndApi,
}

impl MiddlewareTarget {
    pub(crate) fn add_web(self) -> Self {
        match self {
            Self::Api | Self::WebAndApi => Self::WebAndApi,
            Self::Global | Self::Web => Self::Web,
        }
    }

    pub(crate) fn add_api(self) -> Self {
        match self {
            Self::Web | Self::WebAndApi => Self::WebAndApi,
            Self::Global | Self::Api => Self::Api,
        }
    }
}

/// First-party-style `laravel-rust` ServiceProvider for database-per-tenant applications.
///
/// Registers:
/// - `TenantManager` as a container singleton (`Inject<TenantManager>` works in controllers, jobs,
///   listeners, and commands — with complete per-`Application` isolation in tests!)
/// - `ResolveTenantMiddleware` (when configured via `.resolve_from_subdomain(...)`,
///   `.resolve_from_header(...)`, `.resolve_from_session(...)`, `.resolve_tenant(...)`, or
///   `.with_middleware(...)`)
/// - The `"tenanted"` `laravel::cache` driver (`app.cache().extend("tenanted", ...)`)
/// - Native Artisan commands (`tenant:create`, `tenant:migrate`, `tenant:list`, `tenant:evict`, `tenant:delete`)
/// - Fail-closed `require_tenant` guard at boot time when enabled on [`TenantConfig`]
/// - Fail-closed tenant **authorization** check at boot: when a `ResolveTenantMiddleware` is
///   configured without [`.authorize_tenant(...)`](Self::authorize_tenant) or an explicit opt-out
///   ([`.allow_public_tenants()`](Self::allow_public_tenants), or
///   [`.trust_signed_session()`](Self::trust_signed_session) for session resolvers), booting fails
///   with [`TenantedError::TenantAuthorizationNotConfigured`] when `APP_ENV=production`
///   (laravel-rust's default when unset). Other environments log a warning and refuse each tenant
///   request with `500 MissingTenantAuthorizer`.
pub struct TenantedServiceProvider {
    config: TenantConfig,
    middleware: Option<ResolveTenantMiddleware>,
    middleware_target: MiddlewareTarget,
    authorizer: Option<Arc<dyn TenantAuthorizer>>,
    allow_public_tenants: bool,
    trust_signed_session: bool,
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
            middleware_target: MiddlewareTarget::Global,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
            register_commands: true,
            register_cache_driver: true,
            trust_subdomain_hosts: true,
            install_global: false,
        }
    }

    /// Attach a pre-configured [`ResolveTenantMiddleware`] to the HTTP middleware stack.
    pub fn with_middleware(mut self, mw: ResolveTenantMiddleware) -> Self {
        self.middleware = Some(mw);
        self
    }

    /// Resolve tenants strictly from `<tenant>.<base_domain>` subdomains.
    ///
    /// Pair with [`.authorize_tenant(...)`](Self::authorize_tenant) (or
    /// [`.allow_public_tenants()`](Self::allow_public_tenants) for public multi-tenant apps),
    /// otherwise tenant HTTP requests fail closed with `500 MissingTenantAuthorizer`.
    pub fn with_subdomain(mut self, base_domain: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::with_subdomain(base_domain));
        self
    }

    /// Alias for [`Self::with_subdomain`] reading cleanly in `Application::configure()`.
    pub fn resolve_from_subdomain(self, base_domain: impl Into<String>) -> Self {
        self.with_subdomain(base_domain)
    }

    /// Resolve tenants from a specific HTTP header (e.g. `"x-tenant-id"`).
    ///
    /// Pair with [`.authorize_tenant(...)`](Self::authorize_tenant) (or
    /// [`.allow_public_tenants()`](Self::allow_public_tenants)), otherwise tenant HTTP requests
    /// fail closed with `500 MissingTenantAuthorizer`.
    pub fn resolve_from_header(mut self, header_name: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::with_header(header_name));
        self
    }

    /// Resolve tenants using a custom closure (exact Rust equivalent of `activerecord-tenanted`'s
    /// `tenant_resolver = ->(request) { ... }`). Returns `None` for non-tenant routes (which pass
    /// through untenanted so public/health/signup routes work while tenant routes fail closed).
    ///
    /// Pair with [`.authorize_tenant(...)`](Self::authorize_tenant) (or
    /// [`.allow_public_tenants()`](Self::allow_public_tenants)), otherwise tenant HTTP requests
    /// fail closed with `500 MissingTenantAuthorizer`.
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
    ///
    /// Pair with [`.authorize_tenant(...)`](Self::authorize_tenant) so membership is re-checked on
    /// every request (revocation takes effect on the next request), or opt out explicitly with
    /// [`.trust_signed_session()`](Self::trust_signed_session).
    pub fn resolve_from_session(mut self, session_key: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::from_session(session_key));
        self.middleware_target = self.middleware_target.add_web();
        self
    }

    /// Register a middleware-level tenant authorizer that runs on the central/landlord connection
    /// AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database pool, for every
    /// resolver (including signed sessions). Denials render `404 Not Found`.
    pub fn authorize_tenant<M>(mut self, authorizer: impl IntoTenantAuthorizer<M>) -> Self {
        self.authorizer = Some(authorizer.into_tenant_authorizer());
        self
    }

    /// Explicitly opt in to allowing untrusted HTTP tenant resolution without a tenant authorizer
    /// (for public multi-tenant apps such as marketing storefronts, public docs, or edge demos).
    pub fn allow_public_tenants(mut self) -> Self {
        self.allow_public_tenants = true;
        self
    }

    /// Explicitly trust the tenant stored in a signed session without re-checking membership on
    /// each request (see [`ResolveTenantMiddleware::trust_signed_session`]). Revoking a user's
    /// membership then has no effect until their session changes; prefer
    /// [`.authorize_tenant(...)`](Self::authorize_tenant).
    pub fn trust_signed_session(mut self) -> Self {
        self.trust_signed_session = true;
        self
    }

    /// Attach `ResolveTenantMiddleware` to the `web` middleware group (running after `StartSession`
    /// and cookie encryption) instead of the global middleware stack.
    ///
    /// If your app also serves `/api/...` routes, prefer
    /// [`.on_web_and_api_middleware()`](Self::on_web_and_api_middleware) so API routes are covered
    /// by the same tenant middleware and authorizer.
    pub fn on_web_middleware(mut self) -> Self {
        self.middleware_target = self.middleware_target.add_web();
        self
    }

    /// Attach `ResolveTenantMiddleware` to the `api` middleware group instead of the global
    /// middleware stack.
    pub fn on_api_middleware(mut self) -> Self {
        self.middleware_target = self.middleware_target.add_api();
        self
    }

    /// Attach `ResolveTenantMiddleware` (with the same `authorize_tenant` hook) to BOTH the `web`
    /// and `api` middleware groups — ensuring Inertia/session web routes AND Bearer-token API
    /// routes are both automatically tenant-scoped and authorized.
    pub fn on_web_and_api_middleware(mut self) -> Self {
        self.middleware_target = MiddlewareTarget::WebAndApi;
        self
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

    fn effective_middleware(&self) -> Option<ResolveTenantMiddleware> {
        let mut mw = self.middleware.clone()?;
        if let Some(ref auth) = self.authorizer {
            mw = mw.authorize_tenant(Arc::clone(auth));
        }
        if self.allow_public_tenants {
            mw = mw.allow_public_tenants();
        }
        if self.trust_signed_session {
            mw = mw.trust_signed_session();
        }
        Some(mw)
    }

    fn effective_auth_policy(&self) -> TenantAuthPolicy {
        if let Some(mw) = self.effective_middleware() {
            return mw.auth_policy();
        }
        TenantAuthPolicy {
            authorizer: self.authorizer.clone(),
            signed_session_key: None,
            allow_public_tenants: self.allow_public_tenants,
            trust_signed_session: false,
        }
    }
}

impl ServiceProvider for TenantedServiceProvider {
    fn register(&self, app: &mut Registrar) {
        if let Some(mw) = self.effective_middleware() {
            if self.trust_subdomain_hosts
                && let Some(ref base) = mw.base_domain
            {
                let mut hosts = vec![base.clone(), format!("*.{base}")];
                if !is_production_env(app.config().app.env.as_str()) {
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
            match self.middleware_target {
                MiddlewareTarget::Global => {
                    app.middleware().append(mw);
                }
                MiddlewareTarget::Web => {
                    app.middleware().web(move |web| {
                        web.append(mw);
                    });
                }
                MiddlewareTarget::Api => {
                    app.middleware().api(move |api| {
                        api.append(mw);
                    });
                }
                MiddlewareTarget::WebAndApi => {
                    let mw_web = mw.clone();
                    app.middleware()
                        .web(move |web| {
                            web.append(mw_web);
                        })
                        .api(move |api| {
                            api.append(mw);
                        });
                }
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
        let auth_policy = self.effective_auth_policy();
        app.singleton(move |container: Container| {
            let cfg = cfg.clone();
            let epochs = Arc::clone(&cache_epochs);
            let auth_policy = auth_policy.clone();
            async move {
                let db: Arc<DatabaseManager> = container.resolve::<DatabaseManager>().await?;
                Ok(TenantManager::new_with_runtime(
                    db,
                    cfg,
                    epochs,
                    auth_policy,
                ))
            }
        });
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        if let Some(mw) = self.effective_middleware()
            && mw.requires_authorizer()
        {
            let resolver = mw.resolver_description();
            if is_production_env(app.config().app.env.as_str()) {
                return Err(TenantedError::TenantAuthorizationNotConfigured { resolver }.into());
            }
            tracing::warn!(
                resolver = %resolver,
                "laravel-tenanted: ResolveTenantMiddleware has no `.authorize_tenant(...)` (or explicit `.allow_public_tenants()` / `.trust_signed_session()`). Tenant HTTP requests will fail closed with 500 MissingTenantAuthorizer, and the app will refuse to boot with APP_ENV=production."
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

/// `true` for the environment names this crate treats as production (`production`, `prod`).
/// laravel-rust defaults `APP_ENV` to `production` when it is unset.
pub(crate) fn is_production_env(env_name: &str) -> bool {
    matches!(env_name, "production" | "prod")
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
