//! One-line, Taylor-Otwell-style automagic registration on `laravel::foundation::ApplicationBuilder`.
//!
//! ```rust,ignore
//! use laravel_tenanted::WithTenancy;
//!
//! // Production-ready in 1 line using a native `#[laravel::auth::policy]` method
//! // (defaults to signed session `"tenant"`, zero `.env` or wildcard DNS required):
//! laravel::Application::configure()
//!     .with_auth(|auth, _| { auth.session::<laravel::model::Users<User>>(); })
//!     .with_tenancy_policy(TenantPolicy::access)
//!     .with_routing(...)
//!     .run();
//!
//! // Zero-config (local dev): defaults to signed session `"tenant"` (or `TENANT_BASE_DOMAIN` /
//! // `TENANT_HEADER` if set), enables fail-closed `require_tenant()`, hardens Reverb, pins
//! // central DB for queue/session/cache, sets up `"tenanted"` cache, and registers all 5
//! // `tenant:*` Artisan commands:
//! laravel::Application::configure()
//!     .with_tenancy()
//!     .with_routing(...)
//!     .run();
//!
//! // Or customize cleanly in a closure (exact sibling of `with_routing` / `with_middleware`):
//! laravel::Application::configure()
//!     .with_tenancy_using(|t| {
//!         t.path_prefix("/orgs") // or t.session("tenant"), t.subdomain("myapp.com"), t.header("X-Tenant-ID")
//!             .authorize_policy(TenantPolicy::access) // or .authorize_tenant(async |req, tenant| { ... })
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
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::config::reverb::ClientEvents;
use laravel::db::AnyTransaction;
use laravel::db::schema::Blueprint;
use laravel::foundation::ApplicationBuilder;

use crate::config::{IntoTenantMigration, MigrationFuture, TenantConfig};
use crate::middleware::{
    IntoTenantAuthorizer, ResolveTenantMiddleware, TenantAuthorizer, policy_authorizer,
};
use crate::provider::{
    EnvFieldOverrides, MiddlewareTarget, TenantedRuntimeHandles, TenantedServiceProvider,
    configure_tenanted_cache, harden_reverb_config, infer_base_domain_from_url,
    pin_central_framework_connections,
};

/// Ergonomic fluent builder passed to [`WithTenancy::with_tenancy_using`].
///
/// Unset options resolve lazily from `laravel::config::Env` inside
/// `TenantedServiceProvider::config` (after `.env` and test `.with_env()` / `.replace_env()`
/// overrides have loaded):
/// - `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc` (or `TENANT_DATABASE_URL`)
/// - Fail-closed `require_tenant()` enabled by default (`auto_create = false` in all non-dev envs)
/// - `ResolveTenantMiddleware` auto-wired (signed session `"tenant"` by default on `web` + `api`,
///   or `TENANT_BASE_DOMAIN` subdomain / `TENANT_HEADER` header when configured in `.env`)
/// - Reverb hardened (`ClientEvents::None` + narrowed `allowed_origins`)
/// - Central DB auto-pinned for `config.queue`, `config.session`, and `config.cache` DB drivers
/// - `"tenanted"` cache store auto-registered (wrapping any configured external store) and set as
///   default, alongside non-tenanted `"central"` / `"landlord"` stores
/// - All 5 `tenant:*` Artisan commands auto-registered
pub struct TenancyBuilder {
    config: TenantConfig,
    env_overrides: EnvFieldOverrides,
    middleware: Option<ResolveTenantMiddleware>,
    middleware_target: MiddlewareTarget,
    authorizer: Option<Arc<dyn TenantAuthorizer>>,
    allow_public_tenants: bool,
    trust_signed_session: bool,
    reverb_client_events: Option<ClientEvents>,
    allow_wildcard_reverb_origins: bool,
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
    /// Start with env-driven defaults resolved inside `TenantedServiceProvider::config` from
    /// `laravel::config::Env` (so `.env` and `.with_env()` / `.replace_env()` are honored).
    pub fn from_env() -> Self {
        let config = TenantConfig::from_env();
        Self {
            config,
            env_overrides: EnvFieldOverrides::default(),
            middleware: None,
            middleware_target: MiddlewareTarget::Global,
            authorizer: None,
            allow_public_tenants: false,
            trust_signed_session: false,
            reverb_client_events: None,
            allow_wildcard_reverb_origins: false,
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
        self.env_overrides.url_template = true;
        self
    }

    /// Alias for [`Self::database`].
    pub fn url_template(&mut self, url_template: impl Into<String>) -> &mut Self {
        self.database(url_template)
    }

    /// Set the central (shared / non-tenanted) database connection name.
    pub fn central_connection(&mut self, name: impl Into<String>) -> &mut Self {
        self.config.landlord_connection = Some(name.into());
        self.env_overrides.landlord_connection = true;
        self
    }

    /// Enable or disable fail-closed mode (enabled by default).
    pub fn require_tenant(&mut self, enabled: bool) -> &mut Self {
        self.config.require_tenant = enabled;
        self.env_overrides.require_tenant = true;
        self
    }

    /// Explicitly opt out of fail-closed default DB connection mode so queries outside a tenant
    /// scope fall back to the central/landlord database.
    pub fn allow_landlord_fallback(&mut self) -> &mut Self {
        self.require_tenant(false)
    }

    /// Control whether unknown tenants are created lazily (`true`) or rejected with `404` (`false`).
    pub fn auto_create(&mut self, enabled: bool) -> &mut Self {
        self.config.auto_create = enabled;
        self.env_overrides.auto_create = true;
        self
    }

    /// Set the maximum number of open tenant connection pools kept in the LRU cache (default `64`).
    pub fn max_open_tenants(&mut self, max: usize) -> &mut Self {
        self.config.max_open_tenants = max.max(1);
        self.env_overrides.max_open_tenants = true;
        self
    }

    /// Set the maximum sqlx connections per open tenant pool (default `4`).
    pub fn max_connections_per_tenant(&mut self, max: u32) -> &mut Self {
        self.config.max_connections_per_tenant = max.max(1);
        self.env_overrides.max_connections_per_tenant = true;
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
        self.env_overrides.middleware = true;
        self
    }

    /// Explicitly opt in to an HTTP header fallback (e.g. `"x-tenant-id"`) alongside subdomain
    /// resolution (e.g. for local dev or trusted internal API gateways).
    pub fn with_header_fallback(&mut self, header_name: impl Into<String>) -> &mut Self {
        let header = header_name.into();
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.with_header_fallback(header));
        } else {
            self.env_overrides.header_fallback = Some(Some(header.to_ascii_lowercase()));
        }
        self
    }

    /// Disable `X-Tenant-ID` header fallback when using subdomain resolution (recommended in
    /// production so untrusted clients cannot spoof a tenant header on the apex domain).
    pub fn subdomain_only(&mut self) -> &mut Self {
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.subdomain_only());
        } else {
            self.env_overrides.header_fallback = Some(None);
        }
        self
    }

    /// Resolve tenants from a specific HTTP header (e.g. `"x-tenant-id"` or `"x-workspace-id"`).
    pub fn header(&mut self, header_name: impl Into<String>) -> &mut Self {
        self.middleware = Some(ResolveTenantMiddleware::with_header(header_name).optional());
        self.env_overrides.middleware = true;
        self
    }

    /// Resolve tenants from a signed Laravel session key (e.g. `"tenant"` or `"active_org"`),
    /// automatically attaching to BOTH the `web` (after `StartSession`) and `api` middleware
    /// groups so `/api/*` routes are not left unprotected!
    ///
    /// Pair with [`.authorize_policy(...)`](Self::authorize_policy) or
    /// [`.authorize_tenant(...)`](Self::authorize_tenant) so membership is re-checked on every
    /// request (revocation takes effect on the next request), or opt out explicitly with
    /// [`.trust_signed_session()`](Self::trust_signed_session).
    pub fn session(&mut self, session_key: impl Into<String>) -> &mut Self {
        self.middleware = Some(ResolveTenantMiddleware::from_session(session_key));
        self.middleware_target = MiddlewareTarget::WebAndApi;
        self.env_overrides.middleware = true;
        self
    }

    /// Resolve tenants from a URL path prefix (e.g. `"/orgs"` → `/orgs/{slug}` and
    /// `/orgs/{slug}/...`), automatically attaching to BOTH the `web` (after `StartSession`) and
    /// `api` middleware groups when still on the default global stack so session auth and API
    /// guards run before `.authorize_policy(...)` / `.authorize_tenant(...)`.
    ///
    /// Normalizes leading and trailing slashes (`"/orgs"`, `"orgs"`, `"/orgs/"`), ignores
    /// non-matching paths (e.g. `/login`, `/orgs`), rejects empty slugs with `400 Bad Request`,
    /// and validates `{slug}` via [`crate::sanitize_tenant_id`].
    pub fn path_prefix(&mut self, prefix: impl Into<String>) -> &mut Self {
        self.middleware = Some(ResolveTenantMiddleware::from_path_prefix(prefix));
        if self.middleware_target == MiddlewareTarget::Global {
            self.middleware_target = MiddlewareTarget::WebAndApi;
        }
        self.env_overrides.middleware = true;
        self
    }

    /// Register a middleware-level tenant authorizer that runs on the central/landlord connection
    /// AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database pool.
    ///
    /// Required for every resolver (`session`, `path_prefix`, `subdomain`, `header`,
    /// `resolve_tenant`, and `from_env`) unless you explicitly opt out with
    /// [`.allow_public_tenants()`](Self::allow_public_tenants) (or
    /// [`.trust_signed_session()`](Self::trust_signed_session) for `session`). Without one, the app
    /// refuses to boot in production/staging environments. Denials render `404 Not Found`.
    pub fn authorize_tenant<M>(&mut self, authorizer: impl IntoTenantAuthorizer<M>) -> &mut Self {
        self.authorizer = Some(authorizer.into_tenant_authorizer());
        self
    }

    /// Register a native `laravel::auth::#[policy]` method as the middleware-level tenant
    /// authorizer, executing `request.can(ability, tenant)` on the central/landlord connection
    /// AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database pool.
    ///
    /// Accepts any sync or async `#[policy]` method taking `(&User, &str)` or `(Option<&User>, &str)`
    /// and returning `bool`, [`laravel::auth::Access`], or a `laravel::Result` of either — with
    /// zero turbofish at the call site.
    ///
    /// Because `laravel::auth` session guards require `StartSession` (in the `web` middleware
    /// group), calling `.authorize_policy(...)` automatically attaches `ResolveTenantMiddleware`
    /// to BOTH the `web` and `api` middleware groups (when still on the default global stack) so
    /// browser sessions and API guards both work out of the box. Denials (including guests on
    /// `(&User, &str)` policies) render `404 Not Found` without opening the tenant DB.
    pub fn authorize_policy<U, M, A>(&mut self, ability: A) -> &mut Self
    where
        U: laravel::auth::Authenticatable,
        M: 'static,
        A: for<'a> laravel::auth::Ability<U, &'a str, M> + 'static,
    {
        self.authorizer = Some(policy_authorizer(ability));
        if self.middleware_target == MiddlewareTarget::Global {
            self.middleware_target = MiddlewareTarget::WebAndApi;
        }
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

    /// Override the hardened default (`ClientEvents::None`) for Reverb client events (whispers).
    /// Note: `ClientEvents::All` is still refused at boot in production/staging environments.
    pub fn allow_reverb_client_events(&mut self, mode: ClientEvents) -> &mut Self {
        self.reverb_client_events = Some(mode);
        self
    }

    /// Explicitly opt in to keeping wildcard Reverb origins (`allowed_origins: ["*"]`) in
    /// production/staging environments.
    pub fn allow_wildcard_reverb_origins(&mut self) -> &mut Self {
        self.allow_wildcard_reverb_origins = true;
        self
    }

    /// Explicitly opt in to allowing unauthenticated public broadcast channels via
    /// [`crate::broadcast::public`] / [`crate::broadcast::public_for`] /
    /// [`crate::broadcast::guard_channel`].
    pub fn allow_public_broadcast_channel(&mut self) -> &mut Self {
        self.config.allow_public_broadcast_channel = true;
        self
    }

    /// Explicitly allowlist one unscoped (non-tenant-prefixed) broadcast channel name or pattern
    /// on `POST /broadcasting/auth` (for example `"private-system.announcements"`,
    /// `"private-system.{topic}"`, or `"private-system.*"`).
    pub fn allow_unscoped_broadcast_channel(&mut self, pattern: impl Into<String>) -> &mut Self {
        let pattern = pattern.into();
        if !pattern.trim().is_empty() {
            self.config.allowed_unscoped_broadcast_channels.push(pattern);
        }
        self
    }

    /// Explicitly opt out of the fail-closed unscoped broadcast channel gate on
    /// `POST /broadcasting/auth` for all channels. Prefer
    /// [`Self::allow_unscoped_broadcast_channel`] for specific shared channels.
    pub fn allow_unscoped_broadcast_channels(&mut self) -> &mut Self {
        self.config.allow_unscoped_broadcast_channels = true;
        self
    }

    /// Explicitly opt in to wrapping `"public"` or publicly-mounted local storage disks with
    /// [`crate::TenantedStorage`].
    pub fn allow_public_disk(&mut self) -> &mut Self {
        self.config.allow_public_disk = true;
        self
    }

    /// Control whether `TenantManager::delete` invokes Reverb's HTTP API to terminate active
    /// presence connections for the deleted tenant when Reverb is configured (default `true`).
    pub fn terminate_reverb_on_delete(&mut self, enabled: bool) -> &mut Self {
        self.config.terminate_reverb_on_delete = enabled;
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
        self.env_overrides.middleware = true;
        self
    }

    /// Ignore utility subdomains (e.g. `["www", "api", "admin"]`) when using subdomain resolution.
    pub fn ignore_subdomains<I, S>(&mut self, names: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let list: Vec<String> = names.into_iter().map(Into::into).collect();
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.ignore_subdomains(list));
        } else {
            self.env_overrides.ignored_subdomains = Some(list);
        }
        self
    }

    /// Reject every HTTP request that has no resolved tenant with `400 Bad Request` at the
    /// middleware layer (default is optional middleware + fail-closed `Tenant` / `require_tenant`).
    pub fn require_http_tenant(&mut self) -> &mut Self {
        if let Some(mw) = self.middleware.take() {
            self.middleware = Some(mw.required());
        } else {
            self.env_overrides.require_http_tenant = true;
        }
        self
    }

    /// Replace the HTTP resolution middleware completely.
    pub fn middleware(&mut self, mw: ResolveTenantMiddleware) -> &mut Self {
        self.middleware = Some(mw);
        self.env_overrides.middleware = true;
        self
    }

    /// Disable automatic HTTP middleware registration (e.g. for queue-only or CLI-only workers).
    pub fn without_http_middleware(&mut self) -> &mut Self {
        self.middleware = None;
        self.env_overrides.middleware = true;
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
    ///
    /// Marks config fields as explicitly overridden so `TenantedServiceProvider::config` does not
    /// overwrite direct mutations with env defaults.
    pub fn config_mut(&mut self) -> &mut TenantConfig {
        self.env_overrides.url_template = true;
        self.env_overrides.auto_create = true;
        self.env_overrides.require_tenant = true;
        self.env_overrides.max_open_tenants = true;
        self.env_overrides.max_connections_per_tenant = true;
        self.env_overrides.context_key = true;
        self.env_overrides.landlord_connection = true;
        &mut self.config
    }

    fn apply(self, app: ApplicationBuilder) -> ApplicationBuilder {
        let auto_cache = self.auto_cache;
        let set_default_cache = self.set_default_cache;
        let allow_untenanted_cache = self.allow_untenanted_cache;
        let reverb_client_events = self.reverb_client_events;
        let allow_wildcard_reverb_origins = self.allow_wildcard_reverb_origins;
        let explicit_base_domain = self.middleware.as_ref().and_then(|m| m.base_domain.clone());
        let explicit_landlord = self.config.landlord_connection.clone();

        let trust_proxies_all = Arc::new(AtomicBool::new(false));
        let mut provider = TenantedServiceProvider::from_builder(self.config, self.env_overrides)
            .with_trust_proxies_flag(Arc::clone(&trust_proxies_all));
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
        if let Some(mode) = reverb_client_events {
            provider = provider.allow_reverb_client_events(mode);
        }
        if allow_wildcard_reverb_origins {
            provider = provider.allow_wildcard_reverb_origins();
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
        } else {
            provider = provider.set_default_cache(set_default_cache);
            if allow_untenanted_cache {
                provider = provider.allow_untenanted_cache();
            }
        }
        if !self.trust_subdomain_hosts {
            provider = provider.without_auto_trust_hosts();
        }
        if self.install_global {
            provider = provider.install_global();
        }

        // Re-apply central DB pinning, Reverb hardening, and tenanted cache wrapping in a
        // `with_config` pass so any user `.with_config(...)` registered BEFORE `.with_tenancy*()`
        // is also hardened and wrapped cleanly!
        let app = app.with_config(move |cfg, env| {
            let central_conn = explicit_landlord
                .clone()
                .or_else(|| env.get::<String>("TENANT_LANDLORD_CONNECTION").filter(|s| !s.trim().is_empty()))
                .unwrap_or_else(|| cfg.database.default.clone());
            pin_central_framework_connections(cfg, &central_conn);

            let base_domain = explicit_base_domain
                .clone()
                .or_else(|| {
                    env.get::<String>("TENANT_BASE_DOMAIN")
                        .filter(|s| !s.trim().is_empty())
                })
                .or_else(|| infer_base_domain_from_url(&cfg.app.url));
            harden_reverb_config(
                cfg,
                base_domain.as_deref(),
                reverb_client_events,
                allow_wildcard_reverb_origins,
            );

            if auto_cache {
                let (ctx_key, auto_central, auto_landlord) = cfg
                    .get::<TenantedRuntimeHandles>()
                    .map(|h| {
                        (
                            h.context_key.clone(),
                            h.auto_central_cache_store,
                            h.auto_landlord_cache_store,
                        )
                    })
                    .unwrap_or_else(|| ("tenant".into(), true, true));
                let wrapped = configure_tenanted_cache(
                    cfg,
                    &ctx_key,
                    allow_untenanted_cache,
                    set_default_cache,
                    auto_central,
                    auto_landlord,
                );
                if let Some(mut handles) = cfg.get::<TenantedRuntimeHandles>().cloned() {
                    handles.wrapped_cache_stores = wrapped;
                    cfg.set(handles);
                }
            }
        })
        .with_middleware(move |mw, _| {
            if format!("{:?}", mw.proxies) == "All" {
                trust_proxies_all.store(true, Ordering::Relaxed);
            }
        });

        app.with_providers(move |providers| {
            providers.add(provider);
        })
    }
}

/// Extension trait adding `.with_tenancy()`, `.with_tenancy_policy(...)`, and
/// `.with_tenancy_using(|t| ...)` directly onto `laravel::Application::configure()`!
pub trait WithTenancy {
    /// Enable zero-config database-per-tenant support from environment variables & safe defaults:
    /// - Local SQLite (`sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc` or `TENANT_DATABASE_URL`)
    /// - Fail-closed `require_tenant()` enabled
    /// - Reverb hardened (`ClientEvents::None` + narrowed `allowed_origins`)
    /// - Central DB auto-pinned on `config.queue`, `config.session`, and `config.cache` DB drivers
    /// - `ResolveTenantMiddleware` + `TrustHosts` auto-configured
    /// - `"tenanted"` cache driver registered and set as default
    /// - All 5 `tenant:*` Artisan commands registered
    fn with_tenancy(self) -> Self;

    /// Enable production-ready database-per-tenant support in **1 line** using a native
    /// `laravel::auth::#[policy]` method for tenant authorization!
    ///
    /// Equivalent to `.with_tenancy_using(|t| { t.authorize_policy(ability); })`:
    /// - Resolves tenants from the signed Laravel session key `"tenant"` by default (no `.env`
    ///   config or wildcard DNS required; switches automatically to subdomain or header resolution
    ///   when `TENANT_BASE_DOMAIN` or `TENANT_HEADER` is set in `.env`)
    /// - Authorizes every tenant request via `request.can(ability, tenant)` on the central DB
    ///   BEFORE opening the tenant DB (denials & guests return `404 Not Found`)
    /// - Attaches `ResolveTenantMiddleware` to BOTH `web` (after `StartSession`) and `api`
    ///   middleware groups automatically
    /// - Boots cleanly in `APP_ENV=production`
    fn with_tenancy_policy<U, M, A>(self, ability: A) -> Self
    where
        U: laravel::auth::Authenticatable,
        M: 'static,
        A: for<'a> laravel::auth::Ability<U, &'a str, M> + 'static;

    /// Enable database-per-tenant support with fluent customization in a closure — exact sibling
    /// of `with_routing`, `with_middleware`, and `with_events`.
    fn with_tenancy_using(self, configure: impl FnOnce(&mut TenancyBuilder)) -> Self;
}

impl WithTenancy for ApplicationBuilder {
    fn with_tenancy(self) -> Self {
        TenancyBuilder::from_env().apply(self)
    }

    fn with_tenancy_policy<U, M, A>(self, ability: A) -> Self
    where
        U: laravel::auth::Authenticatable,
        M: 'static,
        A: for<'a> laravel::auth::Ability<U, &'a str, M> + 'static,
    {
        let mut builder = TenancyBuilder::from_env();
        builder.authorize_policy(ability);
        builder.apply(self)
    }

    fn with_tenancy_using(self, configure: impl FnOnce(&mut TenancyBuilder)) -> Self {
        let mut builder = TenancyBuilder::from_env();
        configure(&mut builder);
        builder.apply(self)
    }
}
