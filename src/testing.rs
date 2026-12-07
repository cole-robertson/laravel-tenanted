//! Ergonomic test helpers for isolated multi-tenant `laravel-rust` tests, including
//! [`TempTenants`] and the reusable [`TenantIsolationAudit`] cross-tenant authorization harness.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use laravel::axum::http::Method;
use laravel::foundation::Application;
use laravel::routing::RouteInfo;
use laravel::testing::{MakesHttpRequests, TestRequest};

use crate::config::TenantConfig;
use crate::manager::TenantManager;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// RAII temporary tenant storage directory for fast, isolated multi-tenant tests.
/// Automatically removes its temporary directory on drop.
///
/// ```rust,ignore
/// let env = laravel_tenanted::testing::TempTenants::new();
/// let config = env.config()
///     .require_tenant()
///     .create_table("invoices", |t| {
///         t.id();
///         t.string("label");
///     });
/// ```
pub struct TempTenants {
    root: PathBuf,
}

impl TempTenants {
    pub fn new() -> Self {
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "laravel-tenanted-{}-{}-{seq}",
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&root).expect("failed to create temp tenant root dir");
        Self { root }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Return the local SQLite file path for a specific tenant.
    pub fn tenant_db_path(&self, tenant_id: &str) -> PathBuf {
        self.root.join(tenant_id).join("main.sqlite3")
    }

    /// Return a ready-to-use `TenantConfig` pointing at `sqlite://<temp>/{tenant}/main.sqlite3?mode=rwc`.
    pub fn config(&self) -> TenantConfig {
        let template = format!(
            "sqlite://{}/{{tenant}}/main.sqlite3?mode=rwc",
            self.root.display()
        );
        TenantConfig::new(template)
    }
}

impl Default for TempTenants {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TempTenants {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Inspect `app.routes()` and return every registered route whose URI contains `{<param_name>}`
/// (for example `param_name = "tenant"` matches `/t/{tenant}/invoices` and `/api/{tenant}/items`).
pub fn tenant_parameterized_routes(app: &Application, param_name: &str) -> Vec<RouteInfo> {
    let needle = format!("{{{param_name}}}");
    app.routes()
        .iter()
        .filter(|r| r.uri.contains(&needle))
        .cloned()
        .collect()
}

/// Inspect `app.routes()` and return every `{<param_name>}` route whose route/group middleware
/// stack does **not** contain `ResolveTenantMiddleware`.
///
/// Useful for catching regressions where `.on_web_middleware()` was configured instead of
/// `.on_web_and_api_middleware()`, leaving `/api/...` routes unscoped.
///
/// Note: `laravel::routing::RouteInfo::middleware` reports `web`/`api` group middleware and
/// per-route middleware (not global middleware).
pub fn routes_missing_tenant_middleware(app: &Application, param_name: &str) -> Vec<RouteInfo> {
    tenant_parameterized_routes(app, param_name)
        .into_iter()
        .filter(|r| !route_has_tenant_middleware(r))
        .collect()
}

fn route_has_tenant_middleware(route: &RouteInfo) -> bool {
    route.middleware.iter().any(|m| {
        m == "ResolveTenantMiddleware"
            || m.ends_with("::ResolveTenantMiddleware")
            || m.contains("ResolveTenantMiddleware")
    })
}

/// Outcome of probing a single `(method, uri)` pair during a [`TenantIsolationAudit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantRouteProbe {
    pub method: Method,
    pub uri: String,
    pub route_pattern: String,
    pub status: u16,
    /// `true` when the probe made the app enter a tenant scope (`TenantManager::run`), i.e. it got
    /// past tenant authorization. A rejected probe never enters the tenant.
    pub entered_tenant: bool,
    pub rejected: bool,
}

/// Summary report returned by [`TenantIsolationAudit::run`].
#[derive(Debug, Clone)]
pub struct TenantAuditReport {
    pub probes: Vec<TenantRouteProbe>,
    pub missing_middleware_routes: Vec<String>,
    pub allowed_rejection_statuses: Vec<u16>,
}

impl TenantAuditReport {
    /// Returns `true` when every probed route was rejected with an allowed status code.
    pub fn passed(&self) -> bool {
        self.probes.iter().all(|p| p.rejected)
    }

    /// Return all probes that were NOT rejected with an allowed status code (potential leaks!).
    pub fn failures(&self) -> Vec<&TenantRouteProbe> {
        self.probes.iter().filter(|p| !p.rejected).collect()
    }

    /// Assert that at least one route was probed AND every probed route was rejected with one of
    /// `allowed_rejection_statuses` (defaults to `[401, 403, 404]`) without entering the tenant.
    ///
    /// # Panics
    ///
    /// Panics with a detailed per-route breakdown if any route was not rejected, or if zero probes
    /// were configured/discovered.
    #[track_caller]
    pub fn assert_all_rejected(&self) {
        assert!(
            !self.probes.is_empty(),
            "TenantAuditReport ran 0 probes — check your discover_param_routes(...) or probe(...) calls"
        );
        let failures = self.failures();
        if !failures.is_empty() {
            let mut msg = format!(
                "Cross-tenant isolation audit FAILED ({} of {} route probe(s) were not rejected with {:?}):\n",
                failures.len(),
                self.probes.len(),
                self.allowed_rejection_statuses
            );
            for f in failures {
                let entered = if f.entered_tenant {
                    " after entering the tenant"
                } else {
                    ""
                };
                msg.push_str(&format!(
                    "  - {} {} (pattern `{}`) -> HTTP {}{entered}\n",
                    f.method, f.uri, f.route_pattern, f.status
                ));
            }
            panic!("{msg}");
        }
    }

    /// Assert that every discovered `{tenant}` route has `ResolveTenantMiddleware` attached in its
    /// `web`/`api` group or route middleware stack.
    ///
    /// # Panics
    ///
    /// Panics listing every tenant-parameterized route missing `ResolveTenantMiddleware`.
    #[track_caller]
    pub fn assert_middleware_attached(&self) {
        if !self.missing_middleware_routes.is_empty() {
            let list = self.missing_middleware_routes.join("\n  - ");
            panic!(
                "Cross-tenant middleware coverage audit FAILED — the following routes do not have ResolveTenantMiddleware attached in their group/route middleware:\n  - {list}"
            );
        }
    }
}

type RequestConfigurator<'a> = Box<dyn Fn(TestRequest) -> TestRequest + 'a>;

/// Reusable cross-tenant isolation test harness that verifies unauthorized callers are rejected
/// across every tenant route in your `laravel-rust` application.
///
/// Works with both:
/// - **Path-parameterized routes** via [`Self::discover_param_routes`] (automatically introspects
///   `app.routes()` for `{tenant}` / `{org}` routes across both `web` and `api` groups), and
/// - **Subdomain / header / explicit routes** via [`Self::probe`] and [`Self::probes`].
///
/// ```rust,ignore
/// use laravel_tenanted::testing::TenantIsolationAudit;
///
/// let report = TenantIsolationAudit::new(&app)
///     .discover_param_routes("tenant", "victim-org")
///     .configure_request(|req| req.token(&attacker_token).header("accept", "application/json"))
///     .run()
///     .await;
/// report.assert_middleware_attached();
/// report.assert_all_rejected();
/// ```
pub struct TenantIsolationAudit<'a> {
    app: &'a Application,
    discovered_param: Option<(String, String)>,
    explicit_probes: Vec<(Method, String)>,
    param_overrides: HashMap<String, String>,
    skip_prefixes: Vec<String>,
    allowed_statuses: Vec<u16>,
    request_configurator: Option<RequestConfigurator<'a>>,
}

impl<'a> TenantIsolationAudit<'a> {
    /// Start a cross-tenant isolation audit against `app`.
    ///
    /// Defaults to expecting HTTP `401`, `403`, or `404` on every cross-tenant probe. Because a
    /// denied tenant renders `404` (like a missing tenant), a probe also counts as a leak whenever
    /// it entered the tenant scope — so a handler that 404s on a missing record after the request
    /// got past authorization still fails the audit.
    pub fn new(app: &'a Application) -> Self {
        Self {
            app,
            discovered_param: None,
            explicit_probes: Vec::new(),
            param_overrides: HashMap::new(),
            skip_prefixes: Vec::new(),
            allowed_statuses: vec![401, 403, 404],
            request_configurator: None,
        }
    }

    /// Automatically discover all routes in `app.routes()` containing `{<param_name>}` and probe
    /// each route with `<param_name>` substituted by `victim_tenant`.
    pub fn discover_param_routes(
        mut self,
        param_name: impl Into<String>,
        victim_tenant: impl Into<String>,
    ) -> Self {
        self.discovered_param = Some((param_name.into(), victim_tenant.into()));
        self
    }

    /// Add an explicit `(Method, uri)` probe (ideal for subdomain or header-based tenant apps).
    pub fn probe(mut self, method: Method, uri: impl Into<String>) -> Self {
        self.explicit_probes.push((method, uri.into()));
        self
    }

    /// Add multiple explicit `(Method, uri)` probes at once.
    pub fn probes<I, S>(mut self, items: I) -> Self
    where
        I: IntoIterator<Item = (Method, S)>,
        S: Into<String>,
    {
        for (method, uri) in items {
            self.explicit_probes.push((method, uri.into()));
        }
        self
    }

    /// Override the dummy value substituted for a non-tenant path parameter (defaults to `"1"`).
    pub fn param(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.param_overrides.insert(name.into(), value.into());
        self
    }

    /// Skip discovered routes whose URI starts with `prefix` (for intentionally public routes).
    pub fn skip_path_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.skip_prefixes.push(prefix.into());
        self
    }

    /// Override the HTTP status codes considered a valid cross-tenant rejection (default
    /// `[401, 403, 404]`). A probe that entered the tenant scope is never a valid rejection.
    /// For example, include `302` if unauthenticated web routes redirect to `/login`.
    pub fn expect_statuses<I>(mut self, statuses: I) -> Self
    where
        I: IntoIterator<Item = u16>,
    {
        self.allowed_statuses = statuses.into_iter().collect();
        self
    }

    /// Attach attacker credentials, headers, cookies, or session state to every probe request.
    pub fn configure_request<F>(mut self, configurator: F) -> Self
    where
        F: Fn(TestRequest) -> TestRequest + 'a,
    {
        self.request_configurator = Some(Box::new(configurator));
        self
    }

    /// Execute all discovered and explicit probes against the application and return a
    /// [`TenantAuditReport`].
    pub async fn run(self) -> TenantAuditReport {
        let mut plan: Vec<(Method, String, String)> = Vec::new();
        let mut missing_middleware_routes = Vec::new();

        if let Some((ref param_name, ref victim)) = self.discovered_param {
            for route in tenant_parameterized_routes(self.app, param_name) {
                if self
                    .skip_prefixes
                    .iter()
                    .any(|prefix| route.uri.starts_with(prefix))
                {
                    continue;
                }
                if !route_has_tenant_middleware(&route) {
                    missing_middleware_routes.push(format!(
                        "{} {}",
                        route.methods.join("|"),
                        route.uri
                    ));
                }
                let resolved_uri =
                    substitute_route_params(&route.uri, param_name, victim, &self.param_overrides);
                let has_get = route.methods.iter().any(|m| m.eq_ignore_ascii_case("GET"));
                for raw_method in &route.methods {
                    if raw_method.eq_ignore_ascii_case("HEAD") && has_get {
                        continue;
                    }
                    if raw_method.eq_ignore_ascii_case("ANY") {
                        plan.push((Method::GET, resolved_uri.clone(), route.uri.clone()));
                        plan.push((Method::POST, resolved_uri.clone(), route.uri.clone()));
                        continue;
                    }
                    if let Ok(method) = Method::from_bytes(raw_method.as_bytes()) {
                        plan.push((method, resolved_uri.clone(), route.uri.clone()));
                    }
                }
            }
        }

        for (method, uri) in self.explicit_probes {
            plan.push((method, uri.clone(), uri));
        }

        let manager = self.app.resolve::<TenantManager>().await;
        let mut probes = Vec::with_capacity(plan.len());
        for (method, uri, pattern) in plan {
            let mut req = self.app.request(method.clone(), &uri);
            if let Some(ref configure) = self.request_configurator {
                req = configure(req);
            }
            let entries_before = manager.scope_entries();
            let response = req.await;
            let entered_tenant = manager.scope_entries() != entries_before;
            let status = response.status().as_u16();
            let rejected = !entered_tenant && self.allowed_statuses.contains(&status);
            probes.push(TenantRouteProbe {
                method,
                uri,
                route_pattern: pattern,
                status,
                entered_tenant,
                rejected,
            });
        }

        TenantAuditReport {
            probes,
            missing_middleware_routes,
            allowed_rejection_statuses: self.allowed_statuses,
        }
    }
}

fn substitute_route_params(
    pattern: &str,
    tenant_param: &str,
    victim_tenant: &str,
    overrides: &HashMap<String, String>,
) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut rest = pattern;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let after_brace = &rest[start + 1..];
        let Some(end) = after_brace.find('}') else {
            out.push('{');
            rest = after_brace;
            break;
        };
        let raw_name = &after_brace[..end];
        let clean_name = raw_name.trim_end_matches('?');
        if clean_name == tenant_param {
            out.push_str(victim_tenant);
        } else if let Some(custom) = overrides.get(clean_name) {
            out.push_str(custom);
        } else {
            out.push('1');
        }
        rest = &after_brace[end + 1..];
    }
    out.push_str(rest);
    out
}
