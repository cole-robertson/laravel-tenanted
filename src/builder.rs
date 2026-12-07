//! One-line, Taylor-Otwell-style automagic registration on `laravel::foundation::ApplicationBuilder`.
//!
//! ```rust,ignore
//! use laravel_tenanted::WithTenancy;
//!
//! // Zero-config (1 line!): reads env vars / APP_URL, enables fail-closed `require_tenant()`,
//! // registers `ResolveTenantMiddleware` + `TrustHosts`, sets up `"tenanted"` cache, and
//! // registers all 5 `tenant:*` Artisan commands:
//! laravel::Application::configure()
//!     .with_tenancy()
//!     .with_routing(...)
//!     .run();
//!
//! // Or customize cleanly in a closure (exact sibling of `with_routing` / `with_middleware`):
//! laravel::Application::configure()
//!     .with_tenancy_using(|t| {
//!         t.subdomain("myapp.com")
//!             .auto_create(false)
//!             .create_table("invoices", |table| {
//!                 table.id();
//!                 table.string("label").unique();
//!                 table.big_integer("cents");
//!             });
//!     })
//!     .with_routing(...)
//!     .run();
//! ```

use std::sync::Arc;

use laravel::config::cache::StoreConfig;
use laravel::db::AnyTransaction;
use laravel::db::schema::Blueprint;
use laravel::foundation::ApplicationBuilder;

use crate::cache::TenantedCacheSettings;
use crate::config::{IntoTenantMigration, MigrationFuture, TenantConfig};
use crate::middleware::{IntoTenantAuthorizer, ResolveTenantMiddleware, TenantAuthorizer};
use crate::provider::{MiddlewareTarget, TenantedServiceProvider};

/// Ergonomic fluent builder passed to [`WithTenancy::with_tenancy_using`].
///
/// Starts pre-populated with safe env-driven defaults (`TenantConfig::from_env()`):
/// - `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc` (or `TENANT_DATABASE_URL`)
/// - Fail-closed `require_tenant()` enabled by default
/// - `ResolveTenantMiddleware` auto-wired (subdomain from `TENANT_BASE_DOMAIN` / `APP_URL` +
///   `X-Tenant-ID` header fallback, ignoring `www`/`api`/`admin`, optional so public routes work)
/// - `"tenanted"` cache store auto-registered and set as default cache store
/// - All 5 `tenant:*` Artisan commands auto-registered
pub struct TenancyBuilder {
    config: TenantConfig,
    middleware: Option<ResolveTenantMiddleware>,
    middleware_target: MiddlewareTarget,
    authorizer: Option<Arc<dyn TenantAuthorizer>>,
    allow_public_tenants: bool,
    trust_signed_session: bool,
    auto_cache: bool,
    set_default_cache: bool,
    allow_untenanted_cache: bool,
    register_commands: bool,
    trust_subdomain_hosts: bool,
    install_global: bool,
}

impl Default for TenancyBuilder {
    fn default() -> Self {
        Self::from_env()
    }
}

impl TenancyBuilder {
    /// Start with env-driven defaults (`TenantConfig::from_env()`).
    pub fn from_env() -> Self {
        let config = TenantConfig::from_env();
        // `TENANT_HEADER` explicitly set -> use it (empty `""` disables header resolution).
        // When `TENANT_BASE_DOMAIN` (or `APP_URL`) provides subdomain resolution, default to
        // subdomain-only (`header_name = None`) unless `TENANT_HEADER` is explicitly opted in,
        // preventing untrusted `X-Tenant-ID` spoofing on apex or ignored subdomains.
        let explicit_header = std::env::var("TENANT_HEADER").ok().map(|val| {
            let trimmed = val.trim().to_ascii_lowercase();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            }
        });
        let base_domain = std::env::var("TENANT_BASE_DOMAIN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(infer_base_domain_from_app_url);

        let mw = match base_domain {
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

        Self {
            config,
            middleware: Some(mw),
            middleware_target: MiddlewareTarget::Global,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
            auto_cache: true,
            set_default_cache: true,
            allow_untenanted_cache: false,
            register_commands: true,
            trust_subdomain_hosts: true,
            install_global: false,
        }
    }

    /// Override the database URL template (must contain `{tenant}` or `%{tenant}`).
    pub fn database(&mut self, url_template: impl Into<String>) -> &mut Self {
        self.config.url_template = url_template.into();
        self
    }

    /// Alias for [`Self::database`].
    pub fn url_template(&mut self, url_template: impl Into<String>) -> &mut Self {
        self.database(url_template)
    }

    /// Set the central (shared / non-tenanted) database connection name.
    pub fn central_connection(&mut self, name: impl Into<String>) -> &mut Self {
        self.config.landlord_connection = Some(name.into());
        self
    }

    /// Enable or disable fail-closed mode (enabled by default).
    pub fn require_tenant(&mut self, enabled: bool) -> &mut Self {
        self.config.require_tenant = enabled;
        self
    }

    /// Control whether unknown tenants are created lazily (`true`) or rejected with `404` (`false`).
    pub fn auto_create(&mut self, enabled: bool) -> &mut Self {
        self.config.auto_create = enabled;
        self
    }

    /// Set the maximum number of open tenant connection pools kept in the LRU cache (default `64`).
    pub fn max_open_tenants(&mut self, max: usize) -> &mut Self {
        self.config.max_open_tenants = max.max(1);
        self
    }

    /// Set the maximum sqlx connections per open tenant pool (default `4`).
    pub fn max_connections_per_tenant(&mut self, max: u32) -> &mut Self {
        self.config.max_connections_per_tenant = max.max(1);
        self
    }

    /// Resolve tenants strictly from `<tenant>.<base_domain>` (ignoring `www`/`api`/`admin`,
    /// with automatic `TrustHosts` allowlisting and no `X-Tenant-ID` header fallback by default).
    pub fn subdomain(&mut self, base_domain: impl Into<String>) -> &mut Self {
        self.middleware = Some(
            ResolveTenantMiddleware::with_subdomain(base_domain)
                .ignore_subdomains(["www", "api", "admin"])
                .optional(),
        );
        self
    }

    /// Explicitly opt in to an HTTP header fallback (e.g. `"x-tenant-id"`) alongside subdomain
    /// resolution (e.g. for local dev or trusted internal API gateways).
    pub fn with_header_fallback(&mut self, header_name: impl Into<String>) -> &mut Self {
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.with_header_fallback(header_name));
        }
        self
    }

    /// Disable `X-Tenant-ID` header fallback when using subdomain resolution (recommended in
    /// production so untrusted clients cannot spoof a tenant header on the apex domain).
    pub fn subdomain_only(&mut self) -> &mut Self {
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.subdomain_only());
        }
        self
    }

    /// Resolve tenants from a specific HTTP header (e.g. `"x-tenant-id"` or `"x-workspace-id"`).
    pub fn header(&mut self, header_name: impl Into<String>) -> &mut Self {
        self.middleware = Some(ResolveTenantMiddleware::with_header(header_name).optional());
        self
    }

    /// Resolve tenants from a signed Laravel session key (e.g. `"active_org"`), automatically
    /// attaching to the `web` middleware group (after `StartSession`) — ideal for Inertia / React
    /// org & account switchers and super-admin workspace switching!
    ///
    /// Pair with [`.authorize_tenant(...)`](Self::authorize_tenant) so membership is re-checked on
    /// every request (revocation takes effect on the next request), or opt out explicitly with
    /// [`.trust_signed_session()`](Self::trust_signed_session).
    pub fn session(&mut self, session_key: impl Into<String>) -> &mut Self {
        self.middleware = Some(ResolveTenantMiddleware::from_session(session_key));
        self.middleware_target = self.middleware_target.add_web();
        self
    }

    /// Register a middleware-level tenant authorizer that runs on the central/landlord connection
    /// AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database pool.
    ///
    /// Required for every resolver (`subdomain`, `header`, `resolve_tenant`, `from_env`, and
    /// `session`) unless you explicitly opt out with
    /// [`.allow_public_tenants()`](Self::allow_public_tenants) (or
    /// [`.trust_signed_session()`](Self::trust_signed_session) for `session`). Without one, the app
    /// refuses to boot when `APP_ENV=production`. Denials render `404 Not Found`.
    pub fn authorize_tenant<M>(&mut self, authorizer: impl IntoTenantAuthorizer<M>) -> &mut Self {
        self.authorizer = Some(authorizer.into_tenant_authorizer());
        self
    }

    /// Explicitly opt in to allowing untrusted HTTP tenant resolution without a tenant authorizer
    /// (for intentionally public multi-tenant apps such as marketing storefronts, public docs, or
    /// single-tenant edge demos).
    pub fn allow_public_tenants(&mut self) -> &mut Self {
        self.allow_public_tenants = true;
        self
    }

    /// Explicitly trust the tenant stored in the signed session (see [`Self::session`]) without
    /// re-checking membership on each request. Revoking a user's membership then has no effect
    /// until their session changes; prefer [`.authorize_tenant(...)`](Self::authorize_tenant).
    pub fn trust_signed_session(&mut self) -> &mut Self {
        self.trust_signed_session = true;
        self
    }

    /// Attach `ResolveTenantMiddleware` to the `web` middleware group (running after `StartSession`)
    /// instead of the global middleware stack.
    ///
    /// If your app also defines `/api/...` routes, prefer
    /// [`.on_web_and_api_middleware()`](Self::on_web_and_api_middleware) so API routes receive the
    /// exact same tenant scoping and authorization.
    pub fn on_web_middleware(&mut self) -> &mut Self {
        self.middleware_target = self.middleware_target.add_web();
        self
    }

    /// Attach `ResolveTenantMiddleware` to the `api` middleware group instead of the global
    /// middleware stack.
    pub fn on_api_middleware(&mut self) -> &mut Self {
        self.middleware_target = self.middleware_target.add_api();
        self
    }

    /// Attach `ResolveTenantMiddleware` (with the same `authorize_tenant` hook) to BOTH the `web`
    /// and `api` middleware groups so Inertia/session web routes AND Bearer-token API routes are
    /// both automatically tenant-scoped and authorized in one call.
    pub fn on_web_and_api_middleware(&mut self) -> &mut Self {
        self.middleware_target = MiddlewareTarget::WebAndApi;
        self
    }

    /// Resolve tenants with a custom closure (exact mirror of `activerecord-tenanted`'s
    /// `tenant_resolver`). Returning `None` lets public routes pass through untenanted.
    pub fn resolve_tenant<F>(&mut self, resolver: F) -> &mut Self
    where
        F: Fn(&laravel::http::Request) -> Option<String> + Send + Sync + 'static,
    {
        self.middleware = Some(ResolveTenantMiddleware::custom(resolver).optional());
        self
    }

    /// Ignore utility subdomains (e.g. `["www", "api", "admin"]`) when using subdomain resolution.
    pub fn ignore_subdomains<I, S>(&mut self, names: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.ignore_subdomains(names));
        }
        self
    }

    /// Reject every HTTP request that has no resolved tenant with `400 Bad Request` at the
    /// middleware layer (default is optional middleware + fail-closed `Tenant` / `require_tenant`).
    pub fn require_http_tenant(&mut self) -> &mut Self {
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.required());
        }
        self
    }

    /// Replace the HTTP resolution middleware completely.
    pub fn middleware(&mut self, mw: ResolveTenantMiddleware) -> &mut Self {
        self.middleware = Some(mw);
        self
    }

    /// Disable automatic HTTP middleware registration (e.g. for queue-only or CLI-only workers).
    pub fn without_http_middleware(&mut self) -> &mut Self {
        self.middleware = None;
        self
    }

    /// Add a zero-boilerplate table-creation migration using Laravel's native [`Blueprint`] API.
    pub fn create_table<F>(&mut self, table: impl Into<String>, define: F) -> &mut Self
    where
        F: Fn(&mut Blueprint) + Send + Sync + 'static,
    {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.create_table(table, define);
        self
    }

    /// Add a named table-creation migration using Laravel's native [`Blueprint`] API.
    pub fn create_table_named<F>(
        &mut self,
        migration_name: impl Into<String>,
        table: impl Into<String>,
        define: F,
    ) -> &mut Self
    where
        F: Fn(&mut Blueprint) + Send + Sync + 'static,
    {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.create_table_named(migration_name, table, define);
        self
    }

    /// Add a named table-alteration migration using Laravel's native [`Blueprint`] API.
    pub fn alter_table<F>(
        &mut self,
        migration_name: impl Into<String>,
        table: impl Into<String>,
        define: F,
    ) -> &mut Self
    where
        F: Fn(&mut Blueprint) + Send + Sync + 'static,
    {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.alter_table(migration_name, table, define);
        self
    }

    /// Add a transactional migration closure taking `&mut AnyTransaction<'_>`.
    pub fn schema_migration<F>(&mut self, name: impl Into<String>, f: F) -> &mut Self
    where
        F: for<'a, 'b> Fn(&'a mut AnyTransaction<'b>) -> MigrationFuture<'a> + Send + Sync + 'static,
    {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.schema_migration(name, f);
        self
    }

    /// Add a compile-time-safe SQL migration (`&'static str`).
    pub fn sql_migration(&mut self, name: impl Into<String>, sql: &'static str) -> &mut Self {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.sql_migration(name, sql);
        self
    }

    /// Add an idempotent `CREATE INDEX IF NOT EXISTS` migration for declaring composite or
    /// covering indexes per tenant.
    ///
    /// ```rust,ignore
    /// t.create_index(
    ///     "2026_04_01_000001_idx_invoices_label_cents",
    ///     "idx_invoices_label_cents",
    ///     "invoices",
    ///     "label, cents",
    /// );
    /// ```
    pub fn create_index(
        &mut self,
        migration_name: impl Into<String>,
        index_name: impl AsRef<str>,
        table: impl AsRef<str>,
        columns_sql: impl AsRef<str>,
    ) -> &mut Self {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.create_index(migration_name, index_name, table, columns_sql);
        self
    }

    /// Add one ordered migration (accepts [`crate::TenantMigration`] or `&'static str`).
    pub fn migration(&mut self, migration: impl IntoTenantMigration) -> &mut Self {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.migration(migration);
        self
    }

    /// Provide a custom tenant lister for Postgres/MySQL/S3 backends.
    pub fn discover_tenants<F>(&mut self, lister: F) -> &mut Self
    where
        F: Fn() -> laravel::Result<Vec<String>> + Send + Sync + 'static,
    {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.discover_tenants(lister);
        self
    }

    /// Provide a custom existence check hook for `auto_create(false)`.
    pub fn check_exists<F>(&mut self, exists: F) -> &mut Self
    where
        F: Fn(&str) -> laravel::Result<bool> + Send + Sync + 'static,
    {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.check_exists(exists);
        self
    }

    /// Provide a custom deletion hook for `delete(...)` / `tenant:delete`.
    pub fn on_delete<F>(&mut self, deleter: F) -> &mut Self
    where
        F: Fn(&str) -> laravel::Result<()> + Send + Sync + 'static,
    {
        let cfg = std::mem::replace(&mut self.config, TenantConfig::new(""));
        self.config = cfg.on_delete(deleter);
        self
    }

    /// Register the `"tenanted"` cache driver, but do NOT override the app's default cache store.
    pub fn keep_default_cache(&mut self) -> &mut Self {
        self.set_default_cache = false;
        self
    }

    /// Allow `"tenanted"` cache calls outside a tenant scope under a `central:` prefix.
    pub fn allow_untenanted_cache(&mut self) -> &mut Self {
        self.allow_untenanted_cache = true;
        self
    }

    /// Disable automatic `"tenanted"` cache store configuration.
    pub fn without_tenanted_cache(&mut self) -> &mut Self {
        self.auto_cache = false;
        self.set_default_cache = false;
        self
    }

    /// Disable automatic registration of the 5 `tenant:*` Artisan commands.
    pub fn without_commands(&mut self) -> &mut Self {
        self.register_commands = false;
        self
    }

    /// Disable automatic `TrustHosts` allowlisting for subdomain hosts.
    pub fn without_auto_trust_hosts(&mut self) -> &mut Self {
        self.trust_subdomain_hosts = false;
        self
    }

    /// Also install the booted `TenantManager` as the process-wide fallback manager.
    pub fn install_global(&mut self) -> &mut Self {
        self.install_global = true;
        self
    }

    /// Set the prefix used by [`crate::TenantedStorage`] (default `"tenants"` → `tenants/{id}/...`).
    pub fn storage_prefix(&mut self, prefix: impl Into<String>) -> &mut Self {
        self.config.storage_prefix = prefix.into();
        self
    }

    /// Automatically delete a tenant's storage directory (`{storage_prefix}/{id}`) on `disk_name`
    /// whenever `TenantManager::delete(...)` removes a tenant.
    pub fn cleanup_storage_disk(&mut self, disk_name: impl Into<String>) -> &mut Self {
        self.config.cleanup_storage_disks.push(disk_name.into());
        self
    }

    /// Direct mutable access to the underlying [`TenantConfig`] for advanced customization.
    pub fn config_mut(&mut self) -> &mut TenantConfig {
        &mut self.config
    }

    fn apply(self, app: ApplicationBuilder) -> ApplicationBuilder {
        let auto_cache = self.auto_cache;
        let set_default_cache = self.set_default_cache;
        let allow_untenanted_cache = self.allow_untenanted_cache;
        let ctx_key = self.config.context_key.clone();

        let mut provider = TenantedServiceProvider::new(self.config);
        if let Some(mw) = self.middleware {
            provider = provider.with_middleware(mw);
        }
        if let Some(auth) = self.authorizer {
            provider = provider.authorize_tenant(auth);
        }
        if self.allow_public_tenants {
            provider = provider.allow_public_tenants();
        }
        if self.trust_signed_session {
            provider = provider.trust_signed_session();
        }
        provider = match self.middleware_target {
            MiddlewareTarget::Global => provider,
            MiddlewareTarget::Web => provider.on_web_middleware(),
            MiddlewareTarget::Api => provider.on_api_middleware(),
            MiddlewareTarget::WebAndApi => provider.on_web_and_api_middleware(),
        };
        if !self.register_commands {
            provider = provider.without_commands();
        }
        if !auto_cache {
            provider = provider.without_cache_driver();
        }
        if !self.trust_subdomain_hosts {
            provider = provider.without_auto_trust_hosts();
        }
        if self.install_global {
            provider = provider.install_global();
        }

        let app = if auto_cache {
            app.with_config(move |cfg, _env| {
                let mut settings = TenantedCacheSettings::default().context_key(ctx_key.clone());
                if allow_untenanted_cache {
                    settings = settings.allow_untenanted();
                }
                cfg.cache.stores.entry("tenanted".into()).or_insert_with(|| {
                    StoreConfig::custom("tenanted").settings(settings).into()
                });
                if set_default_cache {
                    cfg.cache.default = "tenanted".into();
                }
            })
        } else {
            app
        };

        app.with_providers(move |providers| {
            providers.add(provider);
        })
    }
}

/// Extension trait adding `.with_tenancy()` and `.with_tenancy_using(|t| ...)` directly onto
/// `laravel::Application::configure()`!
pub trait WithTenancy {
    /// Enable zero-config database-per-tenant support from environment variables & safe defaults:
    /// - Local SQLite (`sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc` or `TENANT_DATABASE_URL`)
    /// - Fail-closed `require_tenant()` enabled
    /// - `ResolveTenantMiddleware` + `TrustHosts` auto-configured
    /// - `"tenanted"` cache driver registered and set as default
    /// - All 5 `tenant:*` Artisan commands registered
    fn with_tenancy(self) -> Self;

    /// Enable database-per-tenant support with fluent customization in a closure — exact sibling
    /// of `with_routing`, `with_middleware`, and `with_events`.
    fn with_tenancy_using(self, configure: impl FnOnce(&mut TenancyBuilder)) -> Self;
}

impl WithTenancy for ApplicationBuilder {
    fn with_tenancy(self) -> Self {
        TenancyBuilder::from_env().apply(self)
    }

    fn with_tenancy_using(self, configure: impl FnOnce(&mut TenancyBuilder)) -> Self {
        let mut builder = TenancyBuilder::from_env();
        configure(&mut builder);
        builder.apply(self)
    }
}

fn infer_base_domain_from_app_url() -> Option<String> {
    let raw = std::env::var("APP_URL").ok()?;
    let after_scheme = raw.split_once("://").map(|(_, r)| r).unwrap_or(&raw);
    let authority = after_scheme.split(['/', '?', '#']).next()?.trim();
    // Strip optional `user:pass@` userinfo.
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    // Reject bracketed IPv6 literals (`[::1]:8000`).
    if host_port.starts_with('[') {
        return None;
    }
    let host = host_port
        .split(':')
        .next()?
        .trim()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if host.is_empty()
        || host == "localhost"
        || host.parse::<std::net::IpAddr>().is_ok()
    {
        None
    } else {
        Some(host)
    }
}
