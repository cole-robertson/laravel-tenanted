//! Drop-in `laravel-rust` [`TenantedServiceProvider`] that wires database-per-tenant support
//! into the application's configuration, DI container, HTTP middleware pipeline, cache drivers,
//! Reverb hardening, and Artisan CLI.

use std::collections::HashSet;
use std::sync::Arc;

use laravel::cache::{CacheManager, MemoryStore};
use laravel::config::cache::StoreConfig;
use laravel::config::reverb::ClientEvents;
use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::db::DatabaseManager;
use laravel::foundation::ServiceProvider;

use crate::broadcast::TenantedBroadcastMiddleware;
use crate::cache::{
    AnyBackingStore, RepositoryBackingStore, TenantCacheEpochs, TenantedCacheSettings,
    TenantedCacheStore,
};
use crate::commands;
use crate::config::{TenantConfig, is_dev_or_test_env, is_production_like_env};
use crate::error::{NO_TENANT_CONNECTION, TenantedError};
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

/// Tracks which fields were explicitly configured on [`crate::TenancyBuilder`] so unset fields
/// resolve cleanly from `env: &Env` inside [`TenantedServiceProvider::config`] (after `.env` and
/// test `.with_env()` / `.replace_env()` overrides have loaded).
#[derive(Clone, Default)]
pub(crate) struct EnvFieldOverrides {
    pub url_template: bool,
    pub auto_create: bool,
    pub require_tenant: bool,
    pub max_open_tenants: bool,
    pub max_connections_per_tenant: bool,
    pub context_key: bool,
    pub landlord_connection: bool,
    pub middleware: bool,
    pub header_fallback: Option<Option<String>>,
    pub ignored_subdomains: Option<Vec<String>>,
    pub require_http_tenant: bool,
}

/// Per-`Application` runtime metadata stored inside `laravel::config::Config` so synchronous
/// helpers (`current()`, `cache()`, `storage()`, `broadcast::public()`, `TenantIsolationAudit`)
/// always see this application's exact settings and cache epochs without relying on a process-wide
/// global manager.
#[derive(Clone)]
pub(crate) struct TenantedRuntimeHandles {
    pub context_key: String,
    pub connection_prefix: String,
    pub storage_prefix: String,
    pub allow_public_broadcast_channel: bool,
    pub allow_public_disk: bool,
    pub cache_epochs: Arc<TenantCacheEpochs>,
    pub wrapped_cache_stores: HashSet<String>,
    pub middleware_target: MiddlewareTarget,
    pub has_middleware: bool,
}

#[derive(Clone)]
struct ResolvedTenancyState {
    config: TenantConfig,
    middleware: Option<ResolveTenantMiddleware>,
    auth_policy: TenantAuthPolicy,
}

/// First-party-style `laravel-rust` ServiceProvider for database-per-tenant applications.
///
/// Automatically configures and validates:
/// - **Env-aware defaults** in `config(&mut Config, &Env)` (reading `.env` and `.with_env()` /
///   `.replace_env()` overrides properly instead of stale early `std::env::var` calls)
/// - **Central DB pinning** for `config.queue` (`database` connections, `failed_jobs`,
///   `job_batches`), `config.session` (`SESSION_DRIVER=database`), and `config.cache` (`database`
///   stores) so `require_tenant = true` and `manager.run()` never misroute framework tables into
///   tenant DBs
/// - **Reverb hardening** (`client_events` tightened from `Members` to `None` by default,
///   `allowed_origins` narrowed from `["*"]` to `[base_domain, *.base_domain]`, and boot-time
///   refusal in production/staging if `ClientEvents::All` or un-opted-in wildcard origins remain)
/// - **Tenant-scoped caching** (`"tenanted"` driver wrapping either memory or the configured
///   external backing store like Redis/Database with backing-store-persisted epochs, plus
///   non-tenanted `"central"` and `"landlord"` stores)
/// - **Tenant presence Member ID prefixing** via [`TenantedBroadcastMiddleware`]
/// - `TenantManager` as a container singleton (`Inject<TenantManager>`)
/// - `ResolveTenantMiddleware` + `TrustHosts` + fail-closed boot authorization checks
/// - Native Artisan commands (`tenant:create`, `tenant:migrate`, `tenant:list`, `tenant:evict`, `tenant:delete`)
pub struct TenantedServiceProvider {
    config: TenantConfig,
    use_env_defaults: bool,
    env_overrides: EnvFieldOverrides,
    middleware: Option<ResolveTenantMiddleware>,
    middleware_target: MiddlewareTarget,
    authorizer: Option<Arc<dyn TenantAuthorizer>>,
    allow_public_tenants: bool,
    trust_signed_session: bool,
    reverb_client_events: Option<ClientEvents>,
    allow_wildcard_reverb_origins: bool,
    register_commands: bool,
    register_cache_driver: bool,
    set_default_cache: bool,
    allow_untenanted_cache: bool,
    trust_subdomain_hosts: bool,
    install_global: bool,
    cache_epochs: Arc<TenantCacheEpochs>,
}

impl TenantedServiceProvider {
    pub fn new(config: TenantConfig) -> Self {
        Self {
            config,
            use_env_defaults: false,
            env_overrides: EnvFieldOverrides::default(),
            middleware: None,
            middleware_target: MiddlewareTarget::Global,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
            reverb_client_events: None,
            allow_wildcard_reverb_origins: false,
            register_commands: true,
            register_cache_driver: true,
            set_default_cache: false,
            allow_untenanted_cache: false,
            trust_subdomain_hosts: true,
            install_global: false,
            cache_epochs: Arc::new(TenantCacheEpochs::new()),
        }
    }

    pub(crate) fn from_builder(
        config: TenantConfig,
        env_overrides: EnvFieldOverrides,
    ) -> Self {
        Self {
            config,
            use_env_defaults: true,
            env_overrides,
            middleware: None,
            middleware_target: MiddlewareTarget::Global,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
            reverb_client_events: None,
            allow_wildcard_reverb_origins: false,
            register_commands: true,
            register_cache_driver: true,
            set_default_cache: true,
            allow_untenanted_cache: false,
            trust_subdomain_hosts: true,
            install_global: false,
            cache_epochs: Arc::new(TenantCacheEpochs::new()),
        }
    }

    /// Attach a pre-configured [`ResolveTenantMiddleware`] to the HTTP middleware stack.
    pub fn with_middleware(mut self, mw: ResolveTenantMiddleware) -> Self {
        self.middleware = Some(mw);
        self.env_overrides.middleware = true;
        self
    }

    /// Resolve tenants strictly from `<tenant>.<base_domain>` subdomains.
    pub fn with_subdomain(mut self, base_domain: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::with_subdomain(base_domain));
        self.env_overrides.middleware = true;
        self
    }

    /// Alias for [`Self::with_subdomain`] reading cleanly in `Application::configure()`.
    pub fn resolve_from_subdomain(self, base_domain: impl Into<String>) -> Self {
        self.with_subdomain(base_domain)
    }

    /// Resolve tenants from a specific HTTP header (e.g. `"x-tenant-id"`).
    pub fn resolve_from_header(mut self, header_name: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::with_header(header_name));
        self.env_overrides.middleware = true;
        self
    }

    /// Resolve tenants using a custom closure (exact Rust equivalent of `activerecord-tenanted`'s
    /// `tenant_resolver = ->(request) { ... }`).
    pub fn resolve_tenant<F>(mut self, resolver: F) -> Self
    where
        F: Fn(&laravel::http::Request) -> Option<String> + Send + Sync + 'static,
    {
        self.middleware = Some(ResolveTenantMiddleware::custom(resolver).optional());
        self.env_overrides.middleware = true;
        self
    }

    /// Resolve tenants from a signed Laravel session key (e.g. `"active_org"`), attaching to BOTH
    /// `web` (after `StartSession`) and `api` middleware groups so `/api/*` routes are not left
    /// unprotected.
    pub fn resolve_from_session(mut self, session_key: impl Into<String>) -> Self {
        self.middleware = Some(ResolveTenantMiddleware::from_session(session_key));
        self.middleware_target = MiddlewareTarget::WebAndApi;
        self.env_overrides.middleware = true;
        self
    }

    /// Register a middleware-level tenant authorizer that runs on the central/landlord connection
    /// AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database pool.
    pub fn authorize_tenant<M>(mut self, authorizer: impl IntoTenantAuthorizer<M>) -> Self {
        self.authorizer = Some(authorizer.into_tenant_authorizer());
        self
    }

    /// Explicitly opt in to allowing untrusted HTTP tenant resolution without a tenant authorizer.
    pub fn allow_public_tenants(mut self) -> Self {
        self.allow_public_tenants = true;
        self
    }

    /// Explicitly trust the tenant stored in a signed session without re-checking membership on
    /// each request.
    pub fn trust_signed_session(mut self) -> Self {
        self.trust_signed_session = true;
        self
    }

    /// Override the hardened default (`ClientEvents::None`) for Reverb client events (whispers).
    /// Note: `ClientEvents::All` is still refused at boot in production/staging environments!
    pub fn allow_reverb_client_events(mut self, mode: ClientEvents) -> Self {
        self.reverb_client_events = Some(mode);
        self
    }

    /// Explicitly opt in to keeping wildcard Reverb origins (`allowed_origins: ["*"]`) in
    /// non-local/production environments.
    pub fn allow_wildcard_reverb_origins(mut self) -> Self {
        self.allow_wildcard_reverb_origins = true;
        self
    }

    /// Attach `ResolveTenantMiddleware` to the `web` middleware group (running after `StartSession`
    /// and cookie encryption) instead of the global middleware stack.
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

    /// Attach `ResolveTenantMiddleware` to BOTH the `web` and `api` middleware groups.
    pub fn on_web_and_api_middleware(mut self) -> Self {
        self.middleware_target = MiddlewareTarget::WebAndApi;
        self
    }

    /// Set `"tenanted"` as the default cache store automatically.
    pub fn set_default_cache(mut self, enabled: bool) -> Self {
        self.set_default_cache = enabled;
        self
    }

    /// Allow `"tenanted"` cache calls outside a tenant scope under a `central:` prefix.
    pub fn allow_untenanted_cache(mut self) -> Self {
        self.allow_untenanted_cache = true;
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
        self.set_default_cache = false;
        self
    }

    /// Disable automatic `TrustHosts` registration for `<base_domain>` and `*.<base_domain>`.
    pub fn without_auto_trust_hosts(mut self) -> Self {
        self.trust_subdomain_hosts = false;
        self
    }

    /// Also install the booted `TenantManager` as the process-wide fallback for code running
    /// outside an `Application::scope`.
    pub fn install_global(mut self) -> Self {
        self.install_global = true;
        self
    }

    fn apply_auth_modifiers(&self, mut mw: ResolveTenantMiddleware) -> ResolveTenantMiddleware {
        if let Some(ref auth) = self.authorizer {
            mw = mw.authorize_tenant(Arc::clone(auth));
        }
        if self.allow_public_tenants {
            mw = mw.allow_public_tenants();
        }
        if self.trust_signed_session {
            mw = mw.trust_signed_session();
        }
        mw
    }

    fn effective_middleware(&self) -> Option<ResolveTenantMiddleware> {
        let mw = self.middleware.clone()?;
        Some(self.apply_auth_modifiers(mw))
    }

    fn resolve_middleware_from_env(&self, config: &Config, env: &Env) -> Option<ResolveTenantMiddleware> {
        if !self.use_env_defaults || self.env_overrides.middleware {
            return self.effective_middleware();
        }
        let explicit_header = env.get::<String>("TENANT_HEADER").map(|val| {
            let trimmed = val.trim().to_ascii_lowercase();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            }
        });
        let base_domain = env
            .get::<String>("TENANT_BASE_DOMAIN")
            .filter(|s| !s.trim().is_empty())
            .or_else(|| infer_base_domain_from_url(&config.app.url));

        let mut mw = match base_domain {
            Some(domain) => {
                let mut m = ResolveTenantMiddleware::with_subdomain(domain)
                    .ignore_subdomains(["www", "api", "admin"])
                    .optional();
                if let Some(opt_h) = explicit_header {
                    m.header_name = opt_h;
                }
                m
            }
            None => match explicit_header.unwrap_or_else(|| Some("x-tenant-id".into())) {
                Some(h) => ResolveTenantMiddleware::with_header(h).optional(),
                None => ResolveTenantMiddleware::default().subdomain_only().optional(),
            },
        };

        if let Some(ref hf) = self.env_overrides.header_fallback {
            mw.header_name = hf.clone();
        }
        if let Some(ref ignored) = self.env_overrides.ignored_subdomains {
            mw = mw.ignore_subdomains(ignored.clone());
        }
        if self.env_overrides.require_http_tenant {
            mw = mw.required();
        }

        Some(self.apply_auth_modifiers(mw))
    }

    fn resolve_config_from_env(&self, env: &Env) -> TenantConfig {
        if !self.use_env_defaults {
            return self.config.clone();
        }
        let env_cfg = TenantConfig::from_laravel_env(env);
        let mut cfg = self.config.clone();
        if !self.env_overrides.url_template {
            cfg.url_template = env_cfg.url_template;
        }
        if !self.env_overrides.auto_create {
            cfg.auto_create = env_cfg.auto_create;
        }
        if !self.env_overrides.require_tenant {
            cfg.require_tenant = env_cfg.require_tenant;
        }
        if !self.env_overrides.max_open_tenants {
            cfg.max_open_tenants = env_cfg.max_open_tenants;
        }
        if !self.env_overrides.max_connections_per_tenant {
            cfg.max_connections_per_tenant = env_cfg.max_connections_per_tenant;
        }
        if !self.env_overrides.context_key {
            cfg.context_key = env_cfg.context_key;
        }
        if !self.env_overrides.landlord_connection && cfg.landlord_connection.is_none() {
            cfg.landlord_connection = env_cfg.landlord_connection;
        }
        cfg
    }

    fn auth_policy_for(&self, mw: Option<&ResolveTenantMiddleware>) -> TenantAuthPolicy {
        if let Some(mw) = mw {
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

/// Pin central/landlord DB connection on `config.queue`, `config.session`, and `config.cache`
/// database drivers when their `connection` is `None`, so fail-closed `require_tenant = true` and
/// `TenantManager::run` never break `queue:work` or `SESSION_DRIVER=database` or write framework
/// rows into tenant databases.
pub(crate) fn pin_central_framework_connections(config: &mut Config, central_conn: &str) {
    if central_conn.is_empty() || central_conn == NO_TENANT_CONNECTION {
        return;
    }
    for conn in config.queue.connections.values_mut() {
        if let laravel::config::queue::ConnectionConfig::Database(db_q) = conn
            && db_q.connection.is_none()
        {
            db_q.connection = Some(central_conn.to_owned());
        }
    }
    if let laravel::config::queue::FailedJobs::Database(failed) = &mut config.queue.failed
        && failed.connection.is_none()
    {
        failed.connection = Some(central_conn.to_owned());
    }
    if config.queue.batches.connection.is_none() {
        config.queue.batches.connection = Some(central_conn.to_owned());
    }

    if config.session.driver == laravel::config::session::Driver::Database
        && config.session.connection.is_none()
    {
        config.session.connection = Some(central_conn.to_owned());
    }

    for store in config.cache.stores.values_mut() {
        if let StoreConfig::Database(db_c) = store {
            if db_c.connection.is_none() {
                db_c.connection = Some(central_conn.to_owned());
            }
            if db_c.lock_connection.is_none() {
                db_c.lock_connection = Some(central_conn.to_owned());
            }
        }
    }
}

/// Auto-harden `config.reverb.apps` for multi-tenant safety:
/// - Tightens `ClientEvents::Members` -> `ClientEvents::None` unless explicitly opted in
///   (`ClientEvents::All` is preserved so `boot()` refuses it in production/staging).
/// - Narrows wildcard `allowed_origins: ["*"]` to `[base_domain, *.base_domain]` (+ `localhost`/
///   `127.0.0.1` ONLY in explicit dev/test envs) when a base domain or `APP_URL` host is known.
pub(crate) fn harden_reverb_config(
    config: &mut Config,
    base_domain: Option<&str>,
    explicit_client_events: Option<ClientEvents>,
    allow_wildcard_origins: bool,
) {
    let is_dev = is_dev_or_test_env(config.app.env.as_str());
    let app_host = extract_url_host(&config.app.url);

    for app in &mut config.reverb.apps {
        if let Some(mode) = explicit_client_events {
            app.client_events = mode;
        } else if app.client_events == ClientEvents::Members {
            app.client_events = ClientEvents::None;
        }

        let is_wildcard =
            app.allowed_origins.len() == 1 && app.allowed_origins[0].trim() == "*";
        if !allow_wildcard_origins && is_wildcard {
            if let Some(base) = base_domain {
                let base_clean = base.trim().trim_end_matches('.').to_ascii_lowercase();
                let mut origins = vec![base_clean.clone(), format!("*.{base_clean}")];
                if is_dev {
                    origins.push("localhost".into());
                    origins.push("127.0.0.1".into());
                }
                if let Some(ref host) = app_host {
                    let is_loopback =
                        host == "localhost" || host == "127.0.0.1" || host == "::1";
                    if (is_dev || !is_loopback)
                        && !origins.iter().any(|o| o.eq_ignore_ascii_case(host))
                    {
                        origins.push(host.clone());
                    }
                }
                app.allowed_origins = origins;
            } else if let Some(ref host) = app_host {
                let is_loopback = host == "localhost" || host == "127.0.0.1" || host == "::1";
                if !is_loopback {
                    let mut origins = vec![host.clone(), format!("*.{host}")];
                    if is_dev {
                        origins.push("localhost".into());
                        origins.push("127.0.0.1".into());
                    }
                    app.allowed_origins = origins;
                }
            }
        }
    }
}

/// Configure `"central"`, `"landlord"`, and `"tenanted"` cache stores, wrapping the app's
/// configured external backing store (`database`, `redis`, `failover`, or custom) when present.
pub(crate) fn configure_tenanted_cache(
    config: &mut Config,
    context_key: &str,
    allow_untenanted: bool,
    set_default: bool,
) -> HashSet<String> {
    let orig_default = config.cache.default.clone();
    let orig_cfg = if orig_default != "tenanted" {
        config.cache.stores.get(&orig_default).cloned()
    } else {
        None
    };

    // Always provide non-tenanted `"central"` and `"landlord"` stores for shared application data.
    let central_store_cfg = orig_cfg.clone().unwrap_or(StoreConfig::Memory);
    config
        .cache
        .stores
        .entry("central".into())
        .or_insert_with(|| central_store_cfg.clone());
    config
        .cache
        .stores
        .entry("landlord".into())
        .or_insert(central_store_cfg);

    // If the app configured an external store as default (e.g. `database`, `redis`, `failover`),
    // register it under `"__tenanted_backing"` so `"tenanted"` wraps that REAL store instead of
    // silently falling back to in-memory storage!
    let backing_store = match &orig_cfg {
        Some(StoreConfig::Memory) | Some(StoreConfig::Discard) | None => None,
        Some(StoreConfig::Custom(c)) if c.driver.eq_ignore_ascii_case("tenanted") => None,
        Some(external) => {
            config
                .cache
                .stores
                .insert("__tenanted_backing".into(), external.clone());
            Some("__tenanted_backing".to_owned())
        }
    };

    let mut settings = TenantedCacheSettings::default().context_key(context_key.to_owned());
    if allow_untenanted {
        settings = settings.allow_untenanted();
    }
    if let Some(backing) = backing_store {
        settings = settings.backing_store(backing);
    }

    let should_replace_tenanted = !config.cache.stores.contains_key("tenanted")
        || orig_default != "tenanted";
    if should_replace_tenanted {
        config
            .cache
            .stores
            .insert("tenanted".into(), StoreConfig::custom("tenanted").settings(settings).into());
    }

    if set_default {
        config.cache.default = "tenanted".into();
    }

    let mut wrapped = HashSet::new();
    for (name, store) in &config.cache.stores {
        if store.driver().eq_ignore_ascii_case("tenanted") {
            wrapped.insert(name.clone());
        }
    }
    wrapped
}

impl ServiceProvider for TenantedServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        let resolved_cfg = self.resolve_config_from_env(env);
        let resolved_mw = self.resolve_middleware_from_env(config, env);
        let auth_policy = self.auth_policy_for(resolved_mw.as_ref());

        // 1. Auto-pin central/landlord DB connection on queue, session, and database cache configs.
        let central_conn = resolved_cfg
            .landlord_connection
            .clone()
            .unwrap_or_else(|| config.database.default.clone());
        pin_central_framework_connections(config, &central_conn);

        // 2. Auto-harden Reverb config (`client_events` + `allowed_origins`).
        let base_domain = resolved_mw
            .as_ref()
            .and_then(|m| m.base_domain.clone())
            .or_else(|| {
                env.get::<String>("TENANT_BASE_DOMAIN")
                    .filter(|s| !s.trim().is_empty())
            })
            .or_else(|| infer_base_domain_from_url(&config.app.url));
        harden_reverb_config(
            config,
            base_domain.as_deref(),
            self.reverb_client_events,
            self.allow_wildcard_reverb_origins,
        );

        // 3. Configure `"central"`, `"landlord"`, and `"tenanted"` cache stores.
        let wrapped_cache_stores = if self.register_cache_driver {
            configure_tenanted_cache(
                config,
                &resolved_cfg.context_key,
                self.allow_untenanted_cache,
                self.set_default_cache,
            )
        } else {
            HashSet::new()
        };

        // 4. Publish per-Application runtime handles & resolved state into `Config`.
        config.set(TenantedRuntimeHandles {
            context_key: resolved_cfg.context_key.clone(),
            connection_prefix: resolved_cfg.connection_prefix.clone(),
            storage_prefix: resolved_cfg.storage_prefix.clone(),
            allow_public_broadcast_channel: resolved_cfg.allow_public_broadcast_channel,
            allow_public_disk: resolved_cfg.allow_public_disk,
            cache_epochs: Arc::clone(&self.cache_epochs),
            wrapped_cache_stores,
            middleware_target: self.middleware_target,
            has_middleware: resolved_mw.is_some(),
        });

        config.set(ResolvedTenancyState {
            config: resolved_cfg,
            middleware: resolved_mw,
            auth_policy,
        });
    }

    fn register(&self, app: &mut Registrar) {
        let resolved = app
            .config()
            .get::<ResolvedTenancyState>()
            .cloned()
            .unwrap_or_else(|| {
                let mw = self.effective_middleware();
                let auth_policy = self.auth_policy_for(mw.as_ref());
                ResolvedTenancyState {
                    config: self.config.clone(),
                    middleware: mw,
                    auth_policy,
                }
            });

        // Always register `TenantedBroadcastMiddleware` globally so `tenanted_presence` responses
        // automatically prefix `user_id` with `"{tenant}:{raw_id}"` and re-sign.
        app.middleware().append(TenantedBroadcastMiddleware);

        if let Some(mw) = resolved.middleware {
            if self.trust_subdomain_hosts
                && let Some(ref base) = mw.base_domain
            {
                let is_dev = is_dev_or_test_env(app.config().app.env.as_str());
                let base_clean = base.trim().trim_end_matches('.').to_ascii_lowercase();
                let mut hosts = vec![base_clean.clone(), format!("*.{base_clean}")];
                if is_dev {
                    hosts.push("localhost".into());
                    hosts.push("127.0.0.1".into());
                }
                if let Some(app_host) = extract_url_host(&app.config().app.url) {
                    let is_loopback =
                        app_host == "localhost" || app_host == "127.0.0.1" || app_host == "::1";
                    if (is_dev || !is_loopback)
                        && !hosts.iter().any(|h| h.eq_ignore_ascii_case(&app_host))
                    {
                        hosts.push(app_host);
                    }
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

        let cache_epochs = Arc::clone(&self.cache_epochs);

        if self.register_cache_driver {
            let default_ctx_key = resolved.config.context_key.clone();
            let driver_epochs = Arc::clone(&cache_epochs);
            app.cache().extend("tenanted", move |container, definition| {
                let ctx_key = default_ctx_key.clone();
                let epochs = Arc::clone(&driver_epochs);
                async move {
                    let settings = definition.settings::<TenantedCacheSettings>().ok().cloned();
                    let backing = match settings.as_ref().and_then(|s| s.backing_store.as_deref()) {
                        Some(backing_name) => {
                            let cache_mgr: Arc<CacheManager> =
                                container.resolve::<CacheManager>().await?;
                            AnyBackingStore::Repository(RepositoryBackingStore::new(
                                cache_mgr,
                                backing_name,
                            ))
                        }
                        None => AnyBackingStore::Memory(MemoryStore::default()),
                    };

                    let mut store = TenantedCacheStore::new(backing)
                        .with_epochs(epochs)
                        .context_key(ctx_key);
                    if let Some(settings) = settings {
                        store = store.context_key(settings.context_key);
                        if settings.allow_landlord {
                            store = store.allow_landlord();
                        }
                    }
                    Ok(store)
                }
            });
        }

        let cfg = resolved.config;
        let auth_policy = resolved.auth_policy;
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
        let env_str = app.config().app.env.as_str();
        let is_prod_like = is_production_like_env(env_str);

        // 1. Validate Reverb config fail-closed in all non-dev/non-test environments!
        for reverb_app in &app.config().reverb.apps {
            if reverb_app.client_events == ClientEvents::All && is_prod_like {
                return Err(TenantedError::UnsafeReverbConfig {
                    reason: format!(
                        "Reverb app `{}` has `client_events = ClientEvents::All` in APP_ENV={env_str}, which allows unauthenticated cross-tenant whisper injection. Use `ClientEvents::None` (default) or `.allow_reverb_client_events(ClientEvents::Members)`.",
                        reverb_app.id
                    ),
                }
                .into());
            }
            let has_wildcard = reverb_app
                .allowed_origins
                .iter()
                .any(|o| o.trim() == "*");
            if has_wildcard && !self.allow_wildcard_reverb_origins {
                if is_prod_like {
                    return Err(TenantedError::UnsafeReverbConfig {
                        reason: format!(
                            "Reverb app `{}` has wildcard `allowed_origins: [\"*\"]` in APP_ENV={env_str}. Configure `TENANT_BASE_DOMAIN` / `APP_URL`, set `REVERB_APP_ALLOWED_ORIGINS`, or opt in explicitly with `.allow_wildcard_reverb_origins()`.",
                            reverb_app.id
                        ),
                    }
                    .into());
                }
                tracing::warn!(
                    reverb_app = %reverb_app.id,
                    "laravel-tenanted: Reverb app has wildcard `allowed_origins: [\"*\"]` — this will refuse to boot in production/staging unless narrowed or `.allow_wildcard_reverb_origins()` is set."
                );
            }
        }

        // 2. Validate tenant HTTP authorization fail-closed in all non-dev/non-test environments!
        let resolved_mw = app
            .config()
            .get::<ResolvedTenancyState>()
            .and_then(|s| s.middleware.clone())
            .or_else(|| self.effective_middleware());

        if let Some(mw) = resolved_mw
            && mw.requires_authorizer()
        {
            let resolver = mw.resolver_description();
            if is_prod_like {
                return Err(TenantedError::TenantAuthorizationNotConfigured { resolver }.into());
            }
            tracing::warn!(
                resolver = %resolver,
                "laravel-tenanted: ResolveTenantMiddleware has no `.authorize_tenant(...)` (or explicit `.allow_public_tenants()` / `.trust_signed_session()`). Tenant HTTP requests will fail closed with 500 MissingTenantAuthorizer, and the app will refuse to boot in production/staging."
            );
        }

        // 3. Eagerly resolve the singleton so `require_tenant` fail-closed mode is armed before the
        //    first request, job, or console command executes.
        let mgr: Arc<TenantManager> = app.resolve::<TenantManager>().await?;
        if self.install_global {
            set_global_manager(mgr);
        }
        Ok(())
    }
}

/// `true` for every environment that must fail closed (everything except explicit `local`,
/// `testing`, `dev`, `development`, case-insensitive).
#[allow(dead_code)]
pub(crate) fn is_production_env(env_name: &str) -> bool {
    is_production_like_env(env_name)
}

pub(crate) fn infer_base_domain_from_url(raw: &str) -> Option<String> {
    let host = extract_url_host(raw)?;
    if host.is_empty()
        || host == "localhost"
        || host.parse::<std::net::IpAddr>().is_ok()
    {
        None
    } else {
        Some(host)
    }
}

pub(crate) fn extract_url_host(raw_url: &str) -> Option<String> {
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
