//! Hardening on top of `.authorize_tenant(...)` / `.allow_public_tenants()`:
//! - `APP_ENV=production` (laravel-rust's default) refuses to boot when a tenant can be resolved
//!   from the request but nothing authorizes it.
//! - Denied tenants render `404`, indistinguishable from a tenant that does not exist.
//! - Session-resolved tenants run the authorizer on every request (revocation is immediate), and
//!   skipping it needs an explicit `.trust_signed_session()`.
//! - `TenantIsolationAudit` accepts `404` only when the probe never entered the tenant.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use laravel::config::Env;
use laravel::http::{Json, Request};
use laravel::model::{create, model};
use laravel::routing::Params;
use laravel::testing::MakesHttpRequests;
use laravel_tenanted::testing::{TempTenants, TenantIsolationAudit};
use laravel_tenanted::{
    ResolveTenantMiddleware, Tenant, TenantConfig, TenantedError, TenantedServiceProvider,
    WithTenancy,
};

const APP_KEY: &str = "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

#[model]
pub struct Note {
    pub id: i64,
    pub title: String,
}

fn env(app_env: Option<&str>) -> Env {
    match app_env {
        Some(name) => Env::from_iter([("APP_ENV", name)]),
        None => Env::default(),
    }
}

/// Builds an app from `configure` and returns its boot result.
async fn boot_with(
    app_env: Option<&str>,
    configure: impl FnOnce(&mut laravel_tenanted::TenancyBuilder) + Send + 'static,
) -> laravel::Result<()> {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let configure = Mutex::new(Some(configure));
    let app = laravel::Application::configure()
        .replace_env(env(app_env))
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_tenancy_using(move |t| {
            t.database(tpl.clone());
            if let Some(configure) = configure.lock().unwrap().take() {
                configure(t);
            }
        })
        .create();
    app.boot().await
}

fn assert_boot_refused(result: laravel::Result<()>, resolver: &str) {
    let err = result.expect_err("expected the app to refuse to boot");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("refusing to boot with APP_ENV=production") && msg.contains(resolver),
        "unexpected boot error for {resolver}: {msg}"
    );
}

#[tokio::test]
async fn production_refuses_to_boot_when_any_resolver_lacks_authorization() {
    // `APP_ENV` unset is production in laravel-rust; check both spellings plus explicit `prod`.
    for app_env in [None, Some("production"), Some("prod")] {
        assert_boot_refused(
            boot_with(app_env, |t| {
                t.header("x-tenant-id");
            })
            .await,
            "`x-tenant-id` header",
        );
        assert_boot_refused(
            boot_with(app_env, |t| {
                t.subdomain("myapp.test");
            })
            .await,
            "`*.myapp.test` subdomain",
        );
        assert_boot_refused(
            boot_with(app_env, |t| {
                t.resolve_tenant(|req| {
                    req.path()
                        .strip_prefix("/orgs/")
                        .and_then(|rest| rest.split('/').next())
                        .map(str::to_owned)
                });
            })
            .await,
            "custom resolver",
        );
        assert_boot_refused(
            boot_with(app_env, |t| {
                t.path_prefix("/orgs");
            })
            .await,
            "`/orgs/{tenant}` path prefix",
        );
        // Signed sessions are not exempt: the stored org outlives a revoked membership.
        assert_boot_refused(
            boot_with(app_env, |t| {
                t.session("active_org");
            })
            .await,
            "session key `active_org`",
        );
    }

    // Zero-config `.with_tenancy()` resolves from the signed session key `"tenant"` by default.
    let err = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy()
        .create()
        .boot()
        .await
        .expect_err("zero-config `.with_tenancy()` must not boot in production unauthorized");
    assert!(
        err.chain().any(|cause| matches!(
            cause.downcast_ref::<TenantedError>(),
            Some(TenantedError::TenantAuthorizationNotConfigured { .. })
        )),
        "{err:#}"
    );
    assert!(
        format!("{err:#}").contains("session key `tenant`"),
        "expected default session key `tenant` in error: {err:#}"
    );

    // A plain `TenantedServiceProvider` is checked too (not just the `with_tenancy` builder).
    let temp = TempTenants::new();
    let cfg = temp.config();
    let err = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(move |p| {
            p.add(TenantedServiceProvider::new(cfg.clone()).resolve_from_header("x-tenant-id"));
        })
        .create()
        .boot()
        .await
        .expect_err("provider without authorizer must not boot in production");
    assert!(format!("{err:#}").contains("refusing to boot"), "{err:#}");
}

#[tokio::test]
async fn production_boots_once_authorization_or_an_explicit_opt_out_is_configured() {
    boot_with(None, |t| {
        t.header("x-tenant-id")
            .authorize_tenant(async |_req: &Request, _tenant: &str| Ok(true));
    })
    .await
    .expect("authorize_tenant boots");
    boot_with(None, |t| {
        t.subdomain("myapp.test").allow_public_tenants();
    })
    .await
    .expect("allow_public_tenants boots");
    boot_with(None, |t| {
        t.session("active_org")
            .authorize_tenant(async |_req: &Request, _tenant: &str| Ok(true));
    })
    .await
    .expect("session + authorize_tenant boots");
    boot_with(None, |t| {
        t.session("active_org").trust_signed_session();
    })
    .await
    .expect("session + trust_signed_session boots");
    boot_with(None, |t| {
        t.path_prefix("/orgs").allow_public_tenants();
    })
    .await
    .expect("path_prefix + allow_public_tenants boots");
    // Queue/CLI-only apps resolve no tenant from requests, so there is nothing to authorize.
    boot_with(None, |t| {
        t.without_http_middleware();
    })
    .await
    .expect("without_http_middleware boots");
    // `trust_signed_session` only exempts session resolvers, never client-controlled input.
    assert_boot_refused(
        boot_with(None, |t| {
            t.header("x-tenant-id").trust_signed_session();
        })
        .await,
        "`x-tenant-id` header",
    );
    assert_boot_refused(
        boot_with(None, |t| {
            t.path_prefix("/orgs").trust_signed_session();
        })
        .await,
        "`/orgs/{tenant}` path prefix",
    );
}

#[tokio::test]
async fn other_environments_boot_and_refuse_each_unauthorized_tenant_request() {
    // Only explicit dev/test environments (`local`, `testing`, `dev`, `development`) boot with a
    // warning while failing closed per request; `staging`, `preview`, `Production`, and unset
    // `APP_ENV` refuse to boot outright!
    for non_dev_env in ["staging", "preview", "Production"] {
        assert_boot_refused(
            boot_with(Some(non_dev_env), |t| {
                t.header("x-tenant-id");
            })
            .await,
            "`x-tenant-id` header",
        );
    }

    for app_env in ["local", "testing", "dev", "development"] {
        let temp = TempTenants::new();
        let tpl = temp.config().url_template;
        let hits = Arc::new(AtomicUsize::new(0));
        let route_hits = Arc::clone(&hits);
        let app = laravel::Application::configure()
            .replace_env(env(Some(app_env)))
            .with_tenancy_using(move |t| {
                t.database(tpl.clone())
                    .header("x-tenant-id")
                    .auto_create(true);
            })
            .with_routing(move |routing, _| {
                routing.routes(move |r| {
                    let hits = Arc::clone(&route_hits);
                    r.get("/whoami", move |tenant: Tenant| {
                        let hits = Arc::clone(&hits);
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            Json(serde_json::json!({ "tenant": tenant }))
                        }
                    });
                });
            })
            .create();
        app.boot()
            .await
            .unwrap_or_else(|e| panic!("{app_env} must boot: {e:#}"));

        app.get("/whoami")
            .header("x-tenant-id", "acme")
            .header("accept", "application/json")
            .await
            .assert_status(500);
        assert_eq!(hits.load(Ordering::SeqCst), 0, "{app_env}: handler ran");
        assert!(
            !temp.tenant_db_path("acme").exists(),
            "{app_env}: tenant DB opened"
        );
    }
}

/// Header-resolved app with `auto_create(false)`: `alice` may enter `acme` and the never-created
/// `ghost`; nobody may enter `globex`.
fn not_found_app(temp: &TempTenants, hits: Arc<AtomicUsize>) -> laravel::Application {
    let tpl = temp.config().url_template;
    laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl.clone())
                .header("x-tenant-id")
                .auto_create(false)
                .authorize_tenant(async |req: &Request, tenant: &str| {
                    Ok(req.header("x-user") == Some("alice") && matches!(tenant, "acme" | "ghost"))
                })
                .create_table("notes", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(move |routing, _| {
            routing.routes(move |r| {
                let hits = Arc::clone(&hits);
                r.get("/notes", move |_tenant: Tenant| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let notes = Note::query().get().await?;
                        Ok::<_, laravel::Error>(Json(notes))
                    }
                });
            });
        })
        .create()
}

#[tokio::test]
async fn denied_tenant_is_404_and_indistinguishable_from_a_missing_tenant() {
    let temp = TempTenants::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let app = not_found_app(&temp, Arc::clone(&hits));

    app.scope(async || -> laravel::Result<()> {
        let mgr = laravel_tenanted::manager().await?;
        for tenant in ["acme", "globex"] {
            mgr.create(tenant).await?;
            laravel_tenanted::using_tenant(tenant, async {
                create!(Note { title: "secret" }).await?;
                Ok(())
            })
            .await?;
        }
        Ok(())
    })
    .await
    .unwrap();

    app.get("/notes")
        .header("x-tenant-id", "acme")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_count(1);

    // `globex` exists but alice is not a member; `ghost` she may enter but it does not exist.
    let denied = app
        .get("/notes")
        .header("x-tenant-id", "globex")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await;
    let missing = app
        .get("/notes")
        .header("x-tenant-id", "ghost")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await;
    denied.assert_status(404);
    missing.assert_status(404);
    assert_eq!(denied.json()["message"], "tenant `globex` does not exist");
    assert_eq!(missing.json()["message"], "tenant `ghost` does not exist");

    // HTML responses do not leak a "Forbidden" page either.
    let denied_html = app
        .get("/notes")
        .header("x-tenant-id", "globex")
        .header("x-user", "alice")
        .await;
    let missing_html = app
        .get("/notes")
        .header("x-tenant-id", "ghost")
        .header("x-user", "alice")
        .await;
    denied_html.assert_status(404);
    assert_eq!(denied_html.text(), missing_html.text());

    // A guest is refused the same way, for a real tenant.
    app.get("/notes")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "only alice's acme request may reach the handler"
    );
}

#[tokio::test]
async fn session_tenant_is_reauthorized_on_every_request_so_revocation_is_immediate() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let members: Arc<Mutex<HashSet<(String, String)>>> = Arc::new(Mutex::new(HashSet::from([(
        "alice".to_owned(),
        "acme".to_owned(),
    )])));
    let checks = Arc::new(AtomicUsize::new(0));
    let (auth_members, auth_checks) = (Arc::clone(&members), Arc::clone(&checks));

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_tenancy_using(move |t| {
            let members = Arc::clone(&auth_members);
            let checks = Arc::clone(&auth_checks);
            t.database(tpl.clone())
                .auto_create(true)
                .session("active_org")
                .authorize_tenant(move |req: &Request, tenant: &str| {
                    checks.fetch_add(1, Ordering::SeqCst);
                    let user = req
                        .session()
                        .ok()
                        .and_then(|s| s.get::<String>("user_id"))
                        .unwrap_or_default();
                    let ok = members.lock().unwrap().contains(&(user, tenant.to_owned()));
                    async move { Ok::<_, laravel::Error>(ok) }
                });
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/csrf", |session: laravel::session::Session| async move {
                    Json(serde_json::json!({ "token": session.token() }))
                });
                r.post(
                    "/login/{user}/{org}",
                    |Params(p): Params<HashMap<String, String>>,
                     session: laravel::session::Session| async move {
                        session.put("user_id", p.get("user").cloned().unwrap_or_default());
                        session.put("active_org", p.get("org").cloned().unwrap_or_default());
                        Json(serde_json::json!({ "ok": true }))
                    },
                );
                r.get("/dashboard", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();

    let cookie = login(&app, "alice", "acme").await;
    app.get("/dashboard")
        .header("cookie", &cookie)
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
    assert_eq!(checks.load(Ordering::SeqCst), 1);

    members
        .lock()
        .unwrap()
        .remove(&("alice".to_owned(), "acme".to_owned()));

    // Same signed cookie, very next request: refused (404) without reaching the handler.
    app.get("/dashboard")
        .header("cookie", &cookie)
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert_eq!(checks.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn session_without_authorizer_is_refused_unless_explicitly_trusted() {
    for trusted in [false, true] {
        let temp = TempTenants::new();
        let tpl = temp.config().url_template;
        let app = laravel::Application::configure()
            .replace_env(env(Some("local")))
            .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
            .with_tenancy_using(move |t| {
                t.database(tpl.clone()).session("active_org");
                if trusted {
                    t.trust_signed_session();
                }
            })
            .with_routing(|routing, _| {
                routing.web(|r| {
                    r.get("/csrf", |session: laravel::session::Session| async move {
                        Json(serde_json::json!({ "token": session.token() }))
                    });
                    r.post(
                        "/login/{user}/{org}",
                        |Params(p): Params<HashMap<String, String>>,
                         session: laravel::session::Session| async move {
                            session.put("user_id", p.get("user").cloned().unwrap_or_default());
                            session.put("active_org", p.get("org").cloned().unwrap_or_default());
                            Json(serde_json::json!({ "ok": true }))
                        },
                    );
                    r.get("/dashboard", |tenant: Tenant| async move {
                        Json(serde_json::json!({ "tenant": tenant }))
                    });
                    // SSE/WebSocket-style endpoint using the shared policy directly.
                    r.get(
                        "/stream/{tenant}",
                        |Params(tenant): Params<String>, req: Request| async move {
                            laravel_tenanted::authorize_request(&req, &tenant).await?;
                            Ok::<_, laravel::Error>(Json(serde_json::json!({ "ok": true })))
                        },
                    );
                });
            })
            .create();

        let cookie = login(&app, "alice", "acme").await;
        if trusted {
            // `authorize_request` admits only the tenant stored in the session.
            for (tenant, status) in [("acme", 200), ("globex", 404)] {
                app.get(format!("/stream/{tenant}"))
                    .header("cookie", &cookie)
                    .header("accept", "application/json")
                    .await
                    .assert_status(status);
            }
        } else {
            // Fresh session with no org selected, so the middleware passes through and `authorize_request` decides:
            // an untrusted session is not an authorization policy, so it fails closed (500), not
            // a session-mismatch 404.
            app.get("/stream/acme")
                .header("accept", "application/json")
                .await
                .assert_status(500);
        }

        let res = app
            .get("/dashboard")
            .header("cookie", &cookie)
            .header("accept", "application/json")
            .await;
        if trusted {
            res.assert_ok().assert_json_path("tenant", "acme");
        } else {
            res.assert_status(500);
            assert!(!temp.tenant_db_path("acme").exists());
        }
    }
}

#[tokio::test]
async fn isolation_audit_flags_a_404_that_entered_the_tenant() {
    // Public tenants: every probe gets into the tenant, and Route Model Binding then 404s on the
    // missing record. Before denials became 404 the audit rejected 404s outright; now it must
    // still flag these probes because they entered the tenant.
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let leaky = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_tenancy_using(move |t| {
            t.database(tpl.clone())
                .resolve_tenant(path_tenant)
                .allow_public_tenants()
                .on_web_middleware()
                .create_table("notes", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/t/{tenant}/notes/{note}", |note: Note| async move {
                    Json(note)
                });
            });
        })
        .create();
    let report = TenantIsolationAudit::new(&leaky)
        .discover_param_routes("tenant", "victim")
        .param("note", "999")
        .configure_request(|req| req.header("accept", "application/json"))
        .run()
        .await;
    assert_eq!(report.probes.len(), 1);
    assert_eq!(report.probes[0].status, 404);
    assert!(report.probes[0].entered_tenant);
    assert!(
        !report.passed(),
        "a 404 from inside the tenant is a leak: {report:?}"
    );

    // Same route behind an authorizer: 404 without entering the tenant passes.
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let guarded = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_tenancy_using(move |t| {
            t.database(tpl.clone())
                .resolve_tenant(path_tenant)
                .authorize_tenant(async |_req: &Request, _tenant: &str| Ok(false))
                .on_web_middleware()
                .create_table("notes", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/t/{tenant}/notes/{note}", |note: Note| async move {
                    Json(note)
                });
            });
        })
        .create();
    let report = TenantIsolationAudit::new(&guarded)
        .discover_param_routes("tenant", "victim")
        .param("note", "999")
        .configure_request(|req| req.header("accept", "application/json"))
        .run()
        .await;
    assert_eq!(report.probes[0].status, 404);
    assert!(!report.probes[0].entered_tenant);
    report.assert_all_rejected();
}

#[tokio::test]
async fn hand_registered_middleware_without_authorizer_still_refuses_each_request() {
    // Appending the middleware directly skips the provider's boot check; the per-request guard
    // must still refuse to enter the tenant.
    let temp = TempTenants::new();
    let cfg: TenantConfig = temp.config();
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(move |p| {
            p.add(TenantedServiceProvider::new(cfg.clone()));
        })
        .with_middleware(|m, _| {
            m.append(ResolveTenantMiddleware::with_header("x-tenant-id").optional());
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/whoami", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();

    app.get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await
        .assert_status(500);
    assert!(!temp.tenant_db_path("acme").exists());
}

#[tokio::test]
async fn delete_evicts_physical_cache_keys_and_concurrent_join_does_not_corrupt_context() {
    let temp = TempTenants::new();
    let cfg: TenantConfig = temp.config();
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(cfg.url_template.clone())
                .without_http_middleware()
                .auto_create(true);
        })
        .create();
    app.boot().await.unwrap();

    app.scope(async || {
        let mgr = laravel_tenanted::manager().await.unwrap();
        mgr.create("acme").await.unwrap();
        mgr.create("beta").await.unwrap();

        // 1. Concurrent tokio::join! of run("acme", ...) and run("beta", ...) must keep each
        //    branch's `laravel::context["tenant"]` isolated and restore `None` cleanly on exit!
        assert_eq!(laravel::context::get::<String>("tenant"), None);
        let (a_res, b_res) = tokio::join!(
            mgr.run("acme", async {
                assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("acme"));
                tokio::task::yield_now().await;
                assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("acme"));
                tokio::task::yield_now().await;
                Ok::<_, laravel::Error>(laravel::context::get::<String>("tenant"))
            }),
            mgr.run("beta", async {
                assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("beta"));
                tokio::task::yield_now().await;
                assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("beta"));
                tokio::task::yield_now().await;
                Ok::<_, laravel::Error>(laravel::context::get::<String>("tenant"))
            }),
        );
        assert_eq!(a_res.unwrap().as_deref(), Some("acme"));
        assert_eq!(b_res.unwrap().as_deref(), Some("beta"));
        assert_eq!(
            laravel::context::get::<String>("tenant"),
            None,
            "concurrent join must not leak a tenant into outer laravel::context"
        );

        // Also verify nested without_tenant interleaved with run() restores outer tenant cleanly.
        mgr.run("acme", async {
            let (inner_none, inner_beta) = tokio::join!(
                mgr.without_tenant(async {
                    assert_eq!(laravel::context::get::<String>("tenant"), None);
                    tokio::task::yield_now().await;
                    assert_eq!(laravel::context::get::<String>("tenant"), None);
                    Ok::<_, laravel::Error>(())
                }),
                mgr.run("beta", async {
                    assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("beta"));
                    tokio::task::yield_now().await;
                    assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("beta"));
                    Ok::<_, laravel::Error>(())
                }),
            );
            inner_none.unwrap();
            inner_beta.unwrap();
            assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("acme"));
            Ok::<_, laravel::Error>(())
        })
        .await
        .unwrap();
        assert_eq!(laravel::context::get::<String>("tenant"), None);

        // 2. Deleting a tenant eagerly evicts physical keys from TenantedCacheStore (even when
        //    called outside any tenant scope with fail-closed default cache!) without touching beta.
        mgr.run("acme", async {
            laravel::cache::put("secret", "acme-val", std::time::Duration::from_secs(300)).await?;
            Ok::<_, laravel::Error>(())
        })
        .await
        .unwrap();
        mgr.run("beta", async {
            laravel::cache::put("secret", "beta-val", std::time::Duration::from_secs(300)).await?;
            Ok::<_, laravel::Error>(())
        })
        .await
        .unwrap();

        // Call delete() outside any tenant scope!
        mgr.delete("acme").await.unwrap();
        mgr.create("acme").await.unwrap();

        let acme_after: Option<String> = mgr
            .run("acme", async { laravel::cache::get::<String>("secret").await })
            .await
            .unwrap();
        let beta_after: Option<String> = mgr
            .run("beta", async { laravel::cache::get::<String>("secret").await })
            .await
            .unwrap();
        assert_eq!(acme_after, None, "deleted tenant cache must not survive recreate");
        assert_eq!(beta_after.as_deref(), Some("beta-val"), "sibling tenant cache must remain intact");
    })
    .await;
}

fn path_tenant(req: &Request) -> Option<String> {
    let mut parts = req.path().trim_start_matches('/').split('/');
    (parts.next() == Some("t"))
        .then(|| parts.next().map(str::to_owned))
        .flatten()
}

async fn login(app: &laravel::Application, user: &str, org: &str) -> String {
    let csrf = app.get("/csrf").header("accept", "application/json").await;
    csrf.assert_ok();
    let token = csrf.json()["token"].as_str().unwrap().to_owned();
    let cookie0 = cookies(csrf.headers());
    let login = app
        .post(format!("/login/{user}/{org}"))
        .header("cookie", &cookie0)
        .header("x-csrf-token", &token)
        .header("accept", "application/json")
        .await;
    login.assert_ok();
    let cookie1 = cookies(login.headers());
    if cookie1.is_empty() { cookie0 } else { cookie1 }
}

fn cookies(headers: &laravel::axum::http::HeaderMap) -> String {
    headers
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s))
        .collect::<Vec<_>>()
        .join("; ")
}

#[derive(Clone, laravel::auth::Authenticatable)]
struct PolicyUser {
    id: i64,
    allowed_tenant: String,
    is_admin: bool,
    password: Option<laravel::hash::PasswordHash>,
    remember_token: Option<laravel::auth::RememberToken>,
}

impl PolicyUser {
    fn new(id: i64, allowed_tenant: &str, is_admin: bool) -> Self {
        Self {
            id,
            allowed_tenant: allowed_tenant.to_owned(),
            is_admin,
            password: None,
            remember_token: None,
        }
    }
}

struct PolicyUsers;

impl laravel::auth::UserProvider for PolicyUsers {
    type User = PolicyUser;

    async fn find(&self, id: &i64) -> laravel::Result<Option<PolicyUser>> {
        Ok(match *id {
            1 => Some(PolicyUser::new(1, "acme", false)),
            2 => Some(PolicyUser::new(2, "beta", false)),
            99 => Some(PolicyUser::new(99, "", true)),
            _ => None,
        })
    }

    async fn find_for_login(&self, _login: &str) -> laravel::Result<Option<PolicyUser>> {
        Ok(None)
    }

    async fn update_password(
        &self,
        _user: &PolicyUser,
        _password: &laravel::hash::PasswordHash,
    ) -> laravel::Result<()> {
        Ok(())
    }

    async fn update_remember_token(
        &self,
        _user: &PolicyUser,
        _token: &str,
    ) -> laravel::Result<()> {
        Ok(())
    }
}

struct PolicyUsersProvider;

impl laravel::foundation::ServiceProvider for PolicyUsersProvider {
    fn register(&self, app: &mut laravel::container::Registrar) {
        app.singleton(|_| async { Ok(PolicyUsers) });
    }
}

struct TenantPolicy;

#[laravel::auth::policy]
impl TenantPolicy {
    fn before(user: &PolicyUser) -> Option<bool> {
        user.is_admin.then_some(true)
    }

    pub fn access(user: &PolicyUser, tenant: &str) -> bool {
        user.allowed_tenant == tenant
    }

    pub async fn access_async(user: &PolicyUser, tenant: &str) -> bool {
        tokio::task::yield_now().await;
        user.allowed_tenant == tenant
    }

    pub async fn access_async_result(user: &PolicyUser, tenant: &str) -> laravel::Result<bool> {
        // Must execute outside any tenant scope (on the central/landlord connection).
        assert_eq!(laravel_tenanted::current(), None);
        tokio::task::yield_now().await;
        Ok(user.allowed_tenant == tenant)
    }

    pub fn access_deny_with_403(user: &PolicyUser, tenant: &str) -> laravel::auth::Access {
        if user.allowed_tenant == tenant {
            laravel::auth::Access::allow()
        } else {
            // Even if a policy explicitly returns 403, tenant middleware maps any denial to 404
            // (anti-enumeration) before opening the tenant DB!
            laravel::auth::Access::deny_with_status(403)
        }
    }

    pub fn access_guest_sync(user: Option<&PolicyUser>, tenant: &str) -> bool {
        tenant == "public-demo" || user.is_some_and(|u| u.allowed_tenant == tenant)
    }

    pub async fn access_guest_async_result(
        user: Option<&PolicyUser>,
        tenant: &str,
    ) -> laravel::Result<bool> {
        tokio::task::yield_now().await;
        Ok(tenant == "public-demo" || user.is_some_and(|u| u.allowed_tenant == tenant))
    }
}

#[tokio::test]
async fn with_tenancy_policy_defaults_to_signed_session_in_production_without_env_config() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let hits = Arc::new(AtomicUsize::new(0));
    let route_hits = Arc::clone(&hits);

    // True 1-line `.with_tenancy_policy(TenantPolicy::access)` in APP_ENV=production with
    // NO `TENANT_BASE_DOMAIN`, NO `TENANT_HEADER`, and NO `t.session(...)` — even when
    // `APP_URL=https://app.example.com` is set!
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("APP_URL", "https://app.example.com"),
            ("TENANT_DATABASE_URL", tpl.as_str()),
            ("TENANT_AUTO_CREATE", "true"),
        ]))
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_providers(|p| {
            p.add(PolicyUsersProvider);
        })
        .with_auth(|auth, _| {
            auth.session::<PolicyUsers>();
        })
        .with_tenancy_policy(TenantPolicy::access)
        .with_routing(move |routing, _| {
            let hits = Arc::clone(&route_hits);
            routing.web(move |r| {
                r.get("/csrf", |session: laravel::session::Session| async move {
                    Json(serde_json::json!({ "token": session.token() }))
                });
                r.post("/login-alice", |auth: laravel::auth::Auth<PolicyUser>| async move {
                    auth.login(&PolicyUser::new(1, "acme", false)).await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "ok": true })))
                });
                r.post("/login-bob", |auth: laravel::auth::Auth<PolicyUser>| async move {
                    auth.login(&PolicyUser::new(2, "beta", false)).await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "ok": true })))
                });
                r.post("/switch/{org}", |Params(org): Params<String>, req: Request| async move {
                    let clean = laravel_tenanted::switch_tenant_session(&req, &org).await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "switched": clean })))
                });
                r.get("/whoami", move |tenant: Tenant| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let conn = laravel_tenanted::connection().await?;
                        let _ = conn.table("sqlite_master").count().await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({ "tenant": tenant })))
                    }
                });
            });
        })
        .create();

    app.boot()
        .await
        .expect("with_tenancy_policy must boot cleanly in APP_ENV=production with default session");

    // Helper: fetch CSRF token + cookie jar, optionally login, and set `"tenant"` in the signed session.
    let setup_session = |login_path: Option<&'static str>, org: &'static str| {
        let app = &app;
        async move {
            let csrf = app
                .get("/csrf")
                .header("accept", "application/json")
                .await;
            csrf.assert_ok();
            let mut token = csrf.json()["token"].as_str().unwrap().to_owned();
            let mut jar = cookies(csrf.headers());

            if let Some(path) = login_path {
                let login = app
                    .post(path)
                    .header("cookie", &jar)
                    .header("x-csrf-token", &token)
                    .header("accept", "application/json")
                    .await;
                login.assert_ok();
                let next_jar = cookies(login.headers());
                if !next_jar.is_empty() {
                    jar = next_jar;
                }
                let csrf2 = app
                    .get("/csrf")
                    .header("cookie", &jar)
                    .header("accept", "application/json")
                    .await;
                csrf2.assert_ok();
                token = csrf2.json()["token"].as_str().unwrap().to_owned();
                let next_jar2 = cookies(csrf2.headers());
                if !next_jar2.is_empty() {
                    jar = next_jar2;
                }
            }

            let sw = app
                .post(format!("/switch/{org}"))
                .header("cookie", &jar)
                .header("x-csrf-token", &token)
                .header("accept", "application/json")
                .await;
            sw.assert_ok();
            let switched_jar = cookies(sw.headers());
            if !switched_jar.is_empty() {
                jar = switched_jar;
            }
            jar
        }
    };

    // 1. Subdomain on APP_URL is NOT silently treated as a tenant resolver (no session -> 400 MissingTenant).
    app.get("/whoami")
        .header("host", "acme.app.example.com")
        .header("accept", "application/json")
        .await
        .assert_status(400);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(!temp.tenant_db_path("acme").exists());

    // 2. Guest with `"tenant" = "acme"` in signed session -> denied with 404 without opening DB.
    let guest_jar = setup_session(None, "acme").await;
    app.get("/whoami")
        .header("cookie", &guest_jar)
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(
        !temp.tenant_db_path("acme").exists(),
        "guest request must never open/create tenant DB"
    );

    // 3. Authenticated unauthorized member (bob, allowed=beta) with `"tenant" = "acme"` -> 404 without opening DB.
    let bob_jar = setup_session(Some("/login-bob"), "acme").await;
    app.get("/whoami")
        .header("cookie", &bob_jar)
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(
        !temp.tenant_db_path("acme").exists(),
        "unauthorized member must never open/create tenant DB"
    );

    // 4. Authenticated authorized member (alice, allowed=acme) with `"tenant" = "acme"` -> 200 and opens DB.
    let alice_jar = setup_session(Some("/login-alice"), "acme").await;
    app.get("/whoami")
        .header("cookie", &alice_jar)
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(
        temp.tenant_db_path("acme").exists(),
        "authorized member should open tenant DB"
    );
}

#[tokio::test]
async fn env_vars_tenant_base_domain_and_tenant_header_override_default_session_resolver() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let hits = Arc::new(AtomicUsize::new(0));
    let route_hits = Arc::clone(&hits);

    // 1. `TENANT_BASE_DOMAIN=app.example.com` auto-enables subdomain resolution + TrustHosts.
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("APP_URL", "https://app.example.com"),
            ("TENANT_BASE_DOMAIN", "app.example.com"),
            ("TENANT_DATABASE_URL", tpl.as_str()),
            ("TENANT_AUTO_CREATE", "true"),
        ]))
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_providers(|p| {
            p.add(PolicyUsersProvider);
        })
        .with_auth(|auth, _| {
            auth.session::<PolicyUsers>();
        })
        .with_tenancy_policy(TenantPolicy::access)
        .with_routing(move |routing, _| {
            let hits = Arc::clone(&route_hits);
            routing.web(move |r| {
                r.get("/csrf", |session: laravel::session::Session| async move {
                    Json(serde_json::json!({ "token": session.token() }))
                });
                r.post("/session-login", |auth: laravel::auth::Auth<PolicyUser>| async move {
                    auth.login(&PolicyUser::new(1, "acme", false)).await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "ok": true })))
                });
                r.get("/whoami", move |tenant: Tenant| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let conn = laravel_tenanted::connection().await?;
                        let _ = conn.table("sqlite_master").count().await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({ "tenant": tenant })))
                    }
                });
            });
        })
        .create();

    app.boot()
        .await
        .expect("with_tenancy_policy must boot cleanly in APP_ENV=production with TENANT_BASE_DOMAIN");

    let alice = PolicyUser::new(1, "acme", false);
    let bob = PolicyUser::new(2, "beta", false);
    let admin = PolicyUser::new(99, "", true);

    // Guest -> 404 without opening DB.
    app.get("/whoami")
        .header("host", "acme.app.example.com")
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(!temp.tenant_db_path("acme").exists());

    // Unauthorized user -> 404 without opening DB.
    app.get("/whoami")
        .header("host", "acme.app.example.com")
        .header("accept", "application/json")
        .acting_as(&bob)
        .await
        .assert_status(404);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(!temp.tenant_db_path("acme").exists());

    // Authorized user -> 200 and enters tenant DB.
    app.get("/whoami")
        .header("host", "acme.app.example.com")
        .header("accept", "application/json")
        .acting_as(&alice)
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(temp.tenant_db_path("acme").exists());

    // Policy `before` super-admin hook works transparently too.
    app.get("/whoami")
        .header("host", "gamma.app.example.com")
        .header("accept", "application/json")
        .acting_as(&admin)
        .await
        .assert_ok()
        .assert_json_path("tenant", "gamma");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert!(temp.tenant_db_path("gamma").exists());

    // Real cookie-backed session login works on subdomain too.
    let csrf = app
        .get("/csrf")
        .header("host", "app.example.com")
        .header("accept", "application/json")
        .await;
    csrf.assert_ok();
    let token = csrf.json()["token"].as_str().unwrap().to_owned();
    let cookie0 = cookies(csrf.headers());
    let login_res = app
        .post("/session-login")
        .header("host", "app.example.com")
        .header("cookie", &cookie0)
        .header("x-csrf-token", &token)
        .header("accept", "application/json")
        .await;
    login_res.assert_ok();
    let cookie1 = cookies(login_res.headers());
    let session_cookie = if cookie1.is_empty() { cookie0 } else { cookie1 };

    app.get("/whoami")
        .header("host", "acme.app.example.com")
        .header("cookie", &session_cookie)
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
    assert_eq!(hits.load(Ordering::SeqCst), 3);

    app.get("/whoami")
        .header("host", "secret.app.example.com")
        .header("cookie", &session_cookie)
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    assert!(!temp.tenant_db_path("secret").exists());

    // 2. `TENANT_HEADER=X-Tenant-ID` (with no `TENANT_BASE_DOMAIN`) auto-enables header resolution.
    let temp_hdr = TempTenants::new();
    let tpl_hdr = temp_hdr.config().url_template;
    let hdr_app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("TENANT_HEADER", "X-Tenant-ID"),
            ("TENANT_DATABASE_URL", tpl_hdr.as_str()),
            ("TENANT_AUTO_CREATE", "true"),
        ]))
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_providers(|p| {
            p.add(PolicyUsersProvider);
        })
        .with_auth(|auth, _| {
            auth.session::<PolicyUsers>();
        })
        .with_tenancy_policy(TenantPolicy::access)
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/whoami", |tenant: Tenant| async move {
                    let conn = laravel_tenanted::connection().await?;
                    let _ = conn.table("sqlite_master").count().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "tenant": tenant })))
                });
            });
        })
        .create();

    hdr_app
        .boot()
        .await
        .expect("TENANT_HEADER app boots in production");

    hdr_app
        .get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert!(!temp_hdr.tenant_db_path("acme").exists());

    hdr_app
        .get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .acting_as(&bob)
        .await
        .assert_status(404);
    assert!(!temp_hdr.tenant_db_path("acme").exists());

    hdr_app
        .get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .acting_as(&alice)
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
    assert!(temp_hdr.tenant_db_path("acme").exists());
}

#[tokio::test]
async fn path_prefix_resolver_enforces_policy_ignores_non_matching_and_rejects_traversal() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let hits = Arc::new(AtomicUsize::new(0));
    let route_hits = Arc::clone(&hits);

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "production")]))
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_providers(|p| {
            p.add(PolicyUsersProvider);
        })
        .with_auth(|auth, _| {
            auth.session::<PolicyUsers>();
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .path_prefix("/orgs")
                .authorize_policy(TenantPolicy::access);
        })
        .with_routing(move |routing, _| {
            let hits = Arc::clone(&route_hits);
            routing.web(move |r| {
                r.get("/login", || async {
                    Json(serde_json::json!({ "page": "login", "tenant": laravel_tenanted::current() }))
                });
                r.get("/orgs", || async {
                    Json(serde_json::json!({ "page": "orgs-index", "tenant": laravel_tenanted::current() }))
                });
                let hits_exact = Arc::clone(&hits);
                r.get("/orgs/{org}", move |tenant: Tenant| {
                    let hits = Arc::clone(&hits_exact);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        Json(serde_json::json!({ "tenant": tenant }))
                    }
                });
                r.get("/orgs/{org}/dashboard", move |tenant: Tenant| {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let conn = laravel_tenanted::connection().await?;
                        let _ = conn.table("sqlite_master").count().await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({ "tenant": tenant })))
                    }
                });
            });
        })
        .create();

    app.boot()
        .await
        .expect("path_prefix + authorize_policy must boot cleanly in production");

    let alice = PolicyUser::new(1, "acme", false);
    let bob = PolicyUser::new(2, "beta", false);

    // 1. Non-matching routes (`/login`, `/orgs`) pass through untenanted.
    app.get("/login")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("page", "login");
    app.get("/orgs")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("page", "orgs-index");

    // 2. Guest on `/orgs/acme/dashboard` -> 404 without opening DB.
    app.get("/orgs/acme/dashboard")
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(!temp.tenant_db_path("acme").exists());

    // 3. Unauthorized member (bob) on `/orgs/acme/dashboard` -> 404 without opening DB.
    app.get("/orgs/acme/dashboard")
        .header("accept", "application/json")
        .acting_as(&bob)
        .await
        .assert_status(404);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(!temp.tenant_db_path("acme").exists());

    // 4. Authorized member (alice) on `/orgs/acme/dashboard` and `/orgs/acme` -> 200.
    app.get("/orgs/acme/dashboard")
        .header("accept", "application/json")
        .acting_as(&alice)
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(temp.tenant_db_path("acme").exists());

    app.get("/orgs/acme")
        .header("accept", "application/json")
        .acting_as(&alice)
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
    assert_eq!(hits.load(Ordering::SeqCst), 2);

    // 5. Path traversal, encoded traversal, and reserved slugs hitting a tenant route -> 400 Bad Request
    //    before entering the handler or opening any tenant DB.
    for bad_path in [
        "/orgs/../dashboard",
        "/orgs/%2e%2e/dashboard",
        "/orgs/..%2fsecret/dashboard",
        "/orgs/acme..beta/dashboard",
        "/orgs/admin/dashboard",
    ] {
        app.get(bad_path)
            .header("accept", "application/json")
            .acting_as(&alice)
            .await
            .assert_status(400);
    }
    // Unmatched empty-slug paths (`/orgs/`, `/orgs//dashboard`) fail closed (404 from router or 400
    // if matched by a fallback/global middleware) and never reach tenant handlers.
    for empty_slug_path in ["/orgs/", "/orgs//dashboard"] {
        let res = app
            .get(empty_slug_path)
            .header("accept", "application/json")
            .acting_as(&alice)
            .await;
        assert!(
            res.status() == 400 || res.status() == 404,
            "expected 400 or 404 for {empty_slug_path}, got {}",
            res.status()
        );
    }
    assert_eq!(hits.load(Ordering::SeqCst), 2);

    // 6. Parity: `TenantedServiceProvider::resolve_from_path_prefix("orgs/")` normalizes & boots.
    let temp2 = TempTenants::new();
    let cfg2 = temp2.config().auto_create(true);
    let provider_app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "production")]))
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_providers(move |p| {
            p.add(PolicyUsersProvider);
            p.add(
                TenantedServiceProvider::new(cfg2.clone())
                    .resolve_from_path_prefix("orgs/")
                    .authorize_policy(TenantPolicy::access),
            );
        })
        .with_auth(|auth, _| {
            auth.session::<PolicyUsers>();
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/orgs/{org}/dashboard", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();
    provider_app
        .boot()
        .await
        .expect("TenantedServiceProvider::resolve_from_path_prefix boots in production");
    provider_app
        .get("/orgs/acme/dashboard")
        .header("accept", "application/json")
        .acting_as(&alice)
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
}

#[tokio::test]
async fn authorize_policy_supports_sync_async_result_access_and_guest_policies_without_turbofish() {
    let alice = PolicyUser::new(1, "acme", false);
    let bob = PolicyUser::new(2, "beta", false);

    // Exercise `ResolveTenantMiddleware::authorize_policy` directly (compile + runtime check, zero turbofish).
    let _mw_sync = ResolveTenantMiddleware::with_header("x-tenant-id")
        .authorize_policy(TenantPolicy::access);
    let _mw_async = ResolveTenantMiddleware::with_header("x-tenant-id")
        .authorize_policy(TenantPolicy::access_async);
    let _mw_result = ResolveTenantMiddleware::with_header("x-tenant-id")
        .authorize_policy(TenantPolicy::access_async_result);
    let _mw_guest = ResolveTenantMiddleware::with_header("x-tenant-id")
        .authorize_policy(TenantPolicy::access_guest_async_result);

    // Helper to build a `with_tenancy_using` app with any policy configured via `t.authorize_policy(...)`.
    async fn run_standard_checks(
        configure: impl FnOnce(&mut laravel_tenanted::TenancyBuilder) + Send + 'static,
        alice: &PolicyUser,
        bob: &PolicyUser,
        expect_guest_public_demo_allowed: bool,
    ) {
        let temp = TempTenants::new();
        let tpl = temp.config().url_template;
        let configure = Mutex::new(Some(configure));
        let app = laravel::Application::configure()
            .replace_env(Env::from_iter([("APP_ENV", "production")]))
            .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
            .with_providers(|p| {
                p.add(PolicyUsersProvider);
            })
            .with_auth(|auth, _| {
                auth.session::<PolicyUsers>();
            })
            .with_tenancy_using(move |t| {
                t.database(tpl.clone())
                    .header("x-tenant-id")
                    .auto_create(true)
                    .create_table("notes", |table| {
                        table.id();
                        table.string("title");
                    });
                if let Some(f) = configure.lock().unwrap().take() {
                    f(t);
                }
            })
            .with_routing(|routing, _| {
                routing.web(|r| {
                    r.get("/notes", |tenant: Tenant| async move {
                        let note = create!(Note {
                            title: format!("note-in-{tenant}"),
                        })
                        .await?;
                        Ok::<_, laravel::Error>(Json(note))
                    });
                });
            })
            .create();

        app.boot().await.expect("must boot in production");

        // Guest on "acme" -> 404 without opening DB.
        app.get("/notes")
            .header("x-tenant-id", "acme")
            .header("accept", "application/json")
            .await
            .assert_status(404);
        assert!(!temp.tenant_db_path("acme").exists());

        // Unauthorized user (bob) on "acme" -> 404 without opening DB.
        app.get("/notes")
            .header("x-tenant-id", "acme")
            .header("accept", "application/json")
            .acting_as(bob)
            .await
            .assert_status(404);
        assert!(!temp.tenant_db_path("acme").exists());

        // Authorized user (alice) on "acme" -> 200 and writes to tenant DB.
        app.get("/notes")
            .header("x-tenant-id", "acme")
            .header("accept", "application/json")
            .acting_as(alice)
            .await
            .assert_ok()
            .assert_json_path("title", "note-in-acme");
        assert!(temp.tenant_db_path("acme").exists());

        // Guest on "public-demo": allowed iff the policy accepts `Option<&PolicyUser>`.
        let guest_public = app
            .get("/notes")
            .header("x-tenant-id", "public-demo")
            .header("accept", "application/json")
            .await;
        if expect_guest_public_demo_allowed {
            guest_public
                .assert_ok()
                .assert_json_path("title", "note-in-public-demo");
            assert!(temp.tenant_db_path("public-demo").exists());
        } else {
            guest_public.assert_status(404);
            assert!(!temp.tenant_db_path("public-demo").exists());
        }
    }

    // 1. Sync `(&PolicyUser, &str) -> bool`
    run_standard_checks(
        |t| {
            t.authorize_policy(TenantPolicy::access);
        },
        &alice,
        &bob,
        false,
    )
    .await;

    // 2. Async `(&PolicyUser, &str) -> bool`
    run_standard_checks(
        |t| {
            t.authorize_policy(TenantPolicy::access_async);
        },
        &alice,
        &bob,
        false,
    )
    .await;

    // 3. Async `(&PolicyUser, &str) -> laravel::Result<bool>`
    run_standard_checks(
        |t| {
            t.authorize_policy(TenantPolicy::access_async_result);
        },
        &alice,
        &bob,
        false,
    )
    .await;

    // 4. Sync `(&PolicyUser, &str) -> laravel::auth::Access` returning `deny_with_status(403)`
    //    (still maps to 404 anti-enumeration!)
    run_standard_checks(
        |t| {
            t.authorize_policy(TenantPolicy::access_deny_with_403);
        },
        &alice,
        &bob,
        false,
    )
    .await;

    // 5. Sync `(Option<&PolicyUser>, &str) -> bool`
    run_standard_checks(
        |t| {
            t.authorize_policy(TenantPolicy::access_guest_sync);
        },
        &alice,
        &bob,
        true,
    )
    .await;

    // 6. Async `(Option<&PolicyUser>, &str) -> laravel::Result<bool>`
    run_standard_checks(
        |t| {
            t.authorize_policy(TenantPolicy::access_guest_async_result);
        },
        &alice,
        &bob,
        true,
    )
    .await;

    // 7. Plain `TenantedServiceProvider::authorize_policy` boots in production with zero turbofish.
    let temp = TempTenants::new();
    let cfg = temp.config().auto_create(true);
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "production")]))
        .with_config(|c, _| c.app.key = Some(APP_KEY.into()))
        .with_providers(move |p| {
            p.add(PolicyUsersProvider);
            p.add(
                TenantedServiceProvider::new(cfg.clone())
                    .resolve_from_header("x-tenant-id")
                    .authorize_policy(TenantPolicy::access_async_result),
            );
        })
        .with_auth(|auth, _| {
            auth.session::<PolicyUsers>();
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/whoami", |tenant: Tenant| async move {
                    let conn = laravel_tenanted::connection().await?;
                    let _ = conn.table("sqlite_master").count().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "tenant": tenant })))
                });
            });
        })
        .create();
    app.boot().await.expect("provider with authorize_policy boots");
    app.get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await
        .assert_status(404);
    app.get("/whoami")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .acting_as(&alice)
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");
}
