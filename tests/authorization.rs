//! Fail-closed tenant authorization: a tenant picked from client-controlled input (subdomain,
//! header, path, session) must never be entered unless the request is authorized for it.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use laravel::config::Env;
use laravel::http::Json;
use laravel::testing::MakesHttpRequests;
use laravel_tenanted::testing::TempTenants;
use laravel_tenanted::{ResolveTenantMiddleware, Tenant, TenantedServiceProvider, WithTenancy};

/// Test principal: `x-user: alice` may enter `acme` only.
fn alice_may_enter_acme_only(request: &laravel::http::Request, tenant: &str) -> bool {
    matches!((request.header("x-user"), tenant), (Some("alice"), "acme"))
}

/// App (production env by default — laravel-rust's `APP_ENV` default) resolving the tenant from
/// `x-tenant-id`, with `auto_create(true)` so an unauthorized request COULD create a tenant DB if
/// the authorizer ran too late. `hits` counts handler invocations.
fn header_app(temp: &TempTenants, hits: Arc<AtomicUsize>) -> laravel::Application {
    let tpl = temp.config().url_template;
    laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .header("x-tenant-id")
                .auto_create(true)
                .authorize(|request, tenant| {
                    Box::pin(async move {
                        // Runs outside any tenant scope, before the tenant DB is touched.
                        assert_eq!(laravel_tenanted::current(), None);
                        Ok(alice_may_enter_acme_only(request, tenant))
                    })
                })
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label");
                });
        })
        .with_routing(move |routing, _| {
            routing.routes(move |r| {
                let hits = Arc::clone(&hits);
                r.get("/whoami", move |tenant: Tenant| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        Json(serde_json::json!({ "tenant": tenant }))
                    }
                });
                r.get("/health", |tenant: Option<Tenant>| async move {
                    Json(serde_json::json!({ "ok": true, "tenant": tenant }))
                });
            });
        })
        .create()
}

#[tokio::test]
async fn unauthorized_tenant_is_404_never_reaches_handler_and_never_creates_tenant_db() {
    let temp = TempTenants::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let app = header_app(&temp, Arc::clone(&hits));

    // Signed-in principal, wrong tenant -> 404 (indistinguishable from a missing tenant).
    app.get("/whoami")
        .header("x-tenant-id", "globex")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    // Guest naming a tenant -> 404.
    app.get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    // Public route also refuses to enter an unauthorized tenant.
    app.get("/health")
        .header("x-tenant-id", "globex")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    assert_eq!(hits.load(Ordering::SeqCst), 0, "handler must never run");
    // `auto_create(true)` would have created these on entry; authorization runs first.
    assert!(!temp.tenant_db_path("globex").exists(), "globex DB created");
    assert!(!temp.tenant_db_path("acme").exists(), "acme DB created");
    app.scope(async || {
        let stats = laravel_tenanted::manager().await.unwrap().stats();
        assert_eq!(stats.open_tenants, 0, "no tenant pool opened: {stats:?}");
    })
    .await;
}

#[tokio::test]
async fn unauthorized_request_never_opens_an_existing_tenant_db() {
    let temp = TempTenants::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let app = header_app(&temp, Arc::clone(&hits));

    app.scope(async || -> laravel::Result<()> {
        let mgr = laravel_tenanted::manager().await?;
        mgr.create("globex").await?;
        mgr.evict("globex")?;
        assert_eq!(mgr.stats().open_tenants, 0);
        Ok(())
    })
    .await
    .unwrap();

    app.get("/whoami")
        .header("x-tenant-id", "globex")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    assert_eq!(hits.load(Ordering::SeqCst), 0);
    app.scope(async || {
        let stats = laravel_tenanted::manager().await.unwrap().stats();
        assert!(
            !stats.active_tenant_ids.iter().any(|t| t == "globex"),
            "globex pool opened for an unauthorized request: {stats:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn authorized_request_enters_its_tenant() {
    let temp = TempTenants::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let app = header_app(&temp, Arc::clone(&hits));

    app.get("/whoami")
        .header("x-tenant-id", "acme")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");

    // No tenant named -> untenanted public route still works, authorizer not involved.
    app.get("/health")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", serde_json::Value::Null);

    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(temp.tenant_db_path("acme").is_file());
}

#[tokio::test]
async fn authorizer_errors_propagate_and_fail_closed() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let hits = Arc::new(AtomicUsize::new(0));
    let route_hits = Arc::clone(&hits);
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(move |p| {
            p.add(
                // Provider-level `authorize` before the resolver: order must not matter.
                TenantedServiceProvider::new(laravel_tenanted::TenantConfig::new(tpl.clone()))
                    .authorize(|_request, _tenant| {
                        Box::pin(async { Err(laravel::Error::msg("membership lookup failed")) })
                    })
                    .resolve_from_header("x-tenant-id"),
            );
        })
        .with_routing(move |routing, _| {
            routing.routes(move |r| {
                let hits = Arc::clone(&route_hits);
                r.get("/whoami", move |_tenant: Tenant| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        "entered"
                    }
                });
            });
        })
        .create();

    let res = app
        .get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await;
    res.assert_status(500);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(!temp.tenant_db_path("acme").exists());
}

#[tokio::test]
async fn production_refuses_to_boot_without_an_authorizer() {
    let temp = TempTenants::new();

    // `with_tenancy_using` + header resolution, no authorizer, APP_ENV unset (= production).
    let tpl = temp.config().url_template;
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl).header("x-tenant-id");
        })
        .create();
    let err = app.boot().await.unwrap_err();
    assert!(
        format!("{err:#}").contains("tenant authorization is not configured"),
        "unexpected boot error: {err:#}"
    );

    // Zero-config `.with_tenancy()` resolves from `X-Tenant-ID`, so it is refused too.
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "production")]))
        .with_tenancy()
        .create();
    let err = app.boot().await.unwrap_err();
    assert!(
        format!("{err:#}").contains("allow_unauthorized_tenants"),
        "{err:#}"
    );

    // Plain provider + session resolver, no authorizer.
    let tpl = temp.config().url_template;
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(move |p| {
            p.add(
                TenantedServiceProvider::new(laravel_tenanted::TenantConfig::new(tpl.clone()))
                    .resolve_from_session("active_org"),
            );
        })
        .create();
    assert!(app.boot().await.is_err());

    // Queue/CLI-only apps without HTTP resolution are unaffected.
    let tpl = temp.config().url_template;
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl).without_http_middleware();
        })
        .create();
    app.boot().await.unwrap();
}

#[tokio::test]
async fn non_production_boots_without_an_authorizer() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "local")]))
        .with_tenancy_using(move |t| {
            t.database(tpl).header("x-tenant-id");
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/whoami", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();
    app.boot().await.unwrap();

    app.get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
}

#[tokio::test]
async fn explicit_opt_out_boots_and_serves_in_production() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .header("x-tenant-id")
                .allow_unauthorized_tenants();
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/whoami", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();
    app.boot().await.unwrap();

    app.get("/whoami")
        .header("x-tenant-id", "globex")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "globex");
}

#[tokio::test]
async fn hand_registered_middleware_without_authorizer_refuses_requests_in_production() {
    // Bypasses the provider's boot check by appending the middleware directly: the per-request
    // guard must still refuse to enter the tenant.
    let temp = TempTenants::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let route_hits = Arc::clone(&hits);
    let cfg = temp.config();
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(move |p| {
            p.add(TenantedServiceProvider::new(cfg.clone()));
        })
        .with_middleware(|m, _| {
            m.append(ResolveTenantMiddleware::with_header("x-tenant-id").optional());
        })
        .with_routing(move |routing, _| {
            routing.routes(move |r| {
                let hits = Arc::clone(&route_hits);
                r.get("/whoami", move |_tenant: Tenant| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        "entered"
                    }
                });
            });
        })
        .create();

    let res = app
        .get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await;
    res.assert_status(500);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(!temp.tenant_db_path("acme").exists());
}
