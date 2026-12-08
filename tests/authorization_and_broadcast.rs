//! Comprehensive security & ergonomics tests for:
//! - Fail-closed untrusted HTTP tenant resolution (`MissingTenantAuthorizer` before opening DB)
//! - Middleware-level `authorize_tenant` (inline async closures, named `async fn`, trait structs;
//!   `bool`, `()`, `Option<Response>` outcomes; running on central connection before DB open)
//! - Automatic Web + API middleware coverage (`on_web_and_api_middleware`, `on_api_middleware`)
//! - Signed session resolution alone AND stacked with live membership revocation authorizer
//! - Explicit `.allow_public_tenants()`
//! - Reusable cross-tenant audit harness (`TenantIsolationAudit`, `routes_missing_tenant_middleware`)
//! - Fail-closed tenant-scoped broadcasting / WebSocket channels (`laravel_tenanted::broadcast`)

use std::collections::HashMap;

use laravel::broadcast::Member;
use laravel::config::Env;
use laravel::config::broadcasting::Reverb;
use laravel::config::database::ConnectionConfig;
use laravel::http::{IntoResponse, Json, Redirect, Request};
use laravel::model::{create, model};
use laravel::routing::Params;
use laravel::testing::MakesHttpRequests;
use laravel_tenanted::testing::{
    TempTenants, TenantIsolationAudit, routes_missing_tenant_middleware,
};
use laravel_tenanted::{
    Tenant, TenantAuthDecision, TenantAuthFuture, TenantAuthorizer, TenantedChannelsExt,
    TenantedError, WithTenancy,
};

#[model]
pub struct SecretDoc {
    pub id: i64,
    pub title: String,
}

#[model(table = "memberships", connection = "central")]
pub struct Membership {
    pub id: i64,
    pub user_id: String,
    pub tenant_slug: String,
}

fn central_db_url(temp: &TempTenants) -> String {
    format!(
        "sqlite://{}?mode=rwc",
        temp.root().join("central.sqlite3").display()
    )
}

async fn setup_central_memberships(pairs: &[(&str, &str)]) -> laravel::Result<()> {
    laravel::db::connection("central")?
        .schema()
        .create("memberships", |t| {
            t.id();
            t.string("user_id");
            t.string("tenant_slug");
        })
        .await?;
    for (user_id, tenant_slug) in pairs {
        create!(Membership {
            user_id: (*user_id).to_owned(),
            tenant_slug: (*tenant_slug).to_owned(),
        })
        .await?;
    }
    Ok(())
}

fn extract_cookies(headers: &laravel::axum::http::HeaderMap) -> String {
    headers
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s))
        .collect::<Vec<_>>()
        .join("; ")
}

/// Non-production env: the provider boots (with a warning) and each tenant request is refused.
/// With `APP_ENV=production` (the default) these apps refuse to boot instead — see
/// `tests/authorization_hardening.rs`.
fn local_env() -> Env {
    Env::from_iter([("APP_ENV", "local")])
}

#[tokio::test]
async fn untrusted_resolvers_fail_closed_without_authorizer_and_never_open_tenant_db() {
    // 1. Subdomain resolver with neither `.authorize_tenant(...)` nor `.allow_public_tenants()`
    let temp_sub = TempTenants::new();
    let tpl_sub = temp_sub.config().url_template;
    let app_sub = laravel::Application::configure()
        .replace_env(local_env())
        .with_tenancy_using(move |t| {
            t.database(tpl_sub)
                .subdomain("failclosed.test")
                .auto_create(true)
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/health", || async { Json(serde_json::json!({ "ok": true })) });
                // Completely unprotected handler with ZERO auth logic inside!
                r.get("/docs", || async {
                    let docs = SecretDoc::query().get().await?;
                    Ok::<_, laravel::Error>(Json(docs))
                });
            });
        })
        .create();

    // Public route without tenant still succeeds.
    app_sub
        .get("/health")
        .header("accept", "application/json")
        .await
        .assert_ok();

    // Tenant subdomain request MUST fail closed with 500 MissingTenantAuthorizer BEFORE opening DB!
    app_sub
        .get("http://victim.failclosed.test/docs")
        .header("accept", "application/json")
        .await
        .assert_status(500);
    assert!(
        !temp_sub.tenant_db_path("victim").exists(),
        "victim tenant DB must NEVER be opened or created when authorizer is missing"
    );

    // 2. Header resolver without authorizer -> 500 MissingTenantAuthorizer, never opens DB
    let temp_hdr = TempTenants::new();
    let tpl_hdr = temp_hdr.config().url_template;
    let app_hdr = laravel::Application::configure()
        .replace_env(local_env())
        .with_tenancy_using(move |t| {
            t.database(tpl_hdr)
                .header("x-tenant-id")
                .auto_create(true)
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/docs", || async {
                    let docs = SecretDoc::query().get().await?;
                    Ok::<_, laravel::Error>(Json(docs))
                });
            });
        })
        .create();

    // Malformed tenant ID still returns 400 InvalidTenantId before auth check.
    app_hdr
        .get("/docs")
        .header("x-tenant-id", "../etc/passwd")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    app_hdr
        .get("/docs")
        .header("x-tenant-id", "victim")
        .header("accept", "application/json")
        .await
        .assert_status(500);
    assert!(
        !temp_hdr.tenant_db_path("victim").exists(),
        "header resolver must NEVER open tenant DB without authorizer"
    );

    // 3. Custom URL path resolver (`resolve_tenant`) without authorizer -> 500, never opens DB
    let temp_path = TempTenants::new();
    let tpl_path = temp_path.config().url_template;
    let app_path = laravel::Application::configure()
        .replace_env(local_env())
        .with_tenancy_using(move |t| {
            t.database(tpl_path)
                .resolve_tenant(|req| {
                    let segs: Vec<&str> = req.path().trim_start_matches('/').split('/').collect();
                    if segs.first().copied() == Some("t") {
                        segs.get(1).map(|s| (*s).to_owned())
                    } else {
                        None
                    }
                })
                .auto_create(true)
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/t/{tenant}/docs", || async {
                    let docs = SecretDoc::query().get().await?;
                    Ok::<_, laravel::Error>(Json(docs))
                });
            });
        })
        .create();

    app_path
        .get("/t/victim/docs")
        .header("accept", "application/json")
        .await
        .assert_status(500);
    assert!(
        !temp_path.tenant_db_path("victim").exists(),
        "custom URL resolver must NEVER open tenant DB without authorizer"
    );
}

/// Named async fn authorizer returning `()` and aborting with 403 when unauthorized.
async fn named_unit_authorizer(req: &Request, tenant: &str) -> laravel::Result<()> {
    assert_eq!(
        laravel_tenanted::current(),
        None,
        "authorizer must run outside any tenant scope"
    );
    let user_id = req.header("x-user").unwrap_or("");
    let allowed = Membership::query()
        .filter(Membership::user_id.eq(user_id))
        .filter(Membership::tenant_slug.eq(tenant))
        .exists()
        .await?;
    laravel::abort_unless(allowed, 403)?;
    Ok(())
}

/// Custom struct implementing `TenantAuthorizer` directly.
struct HeaderMatchesTenantAuthorizer;

impl TenantAuthorizer for HeaderMatchesTenantAuthorizer {
    fn authorize<'a>(&'a self, request: &'a Request, tenant: &'a str) -> TenantAuthFuture<'a> {
        let allowed = request.header("x-allowed-tenant") == Some(tenant);
        Box::pin(async move {
            Ok(if allowed {
                TenantAuthDecision::Allow
            } else {
                TenantAuthDecision::Deny
            })
        })
    }
}

#[tokio::test]
async fn authorize_tenant_supports_bool_unit_redirect_named_fn_and_trait_impl_before_opening_db() {
    // --- A. Inline Rust 2024 async closure returning `bool` querying central DB ---
    let temp = TempTenants::new();
    let central_url = central_db_url(&temp);
    let tpl = temp.config().url_template;

    let app_bool = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(move |cfg, _| {
            cfg.database.default = "central".into();
            cfg.database
                .connections
                .insert("central".into(), ConnectionConfig::new(central_url.clone()));
        })
        .with_tenancy_using(move |t| {
            // Note: calling `.authorize_tenant(...)` BEFORE `.subdomain(...)` also works!
            t.database(tpl)
                .auto_create(true)
                .central_connection("central")
                .authorize_tenant(async |req: &Request, tenant: &str| {
                    // Must execute on central connection, outside any tenant scope!
                    assert_eq!(laravel_tenanted::current(), None);
                    let Some(uid) = req.header("x-user") else {
                        return Ok(false);
                    };
                    // Query central DB cleanly via default connection (switched to central by
                    // `without_tenant`) even though `require_tenant` is armed!
                    let count = laravel::db::table("memberships")
                        .filter(Membership::user_id.eq(uid))
                        .filter(Membership::tenant_slug.eq(tenant))
                        .count()
                        .await?;
                    Ok(count > 0)
                })
                .subdomain("bool.test")
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                // Intentionally ZERO auth code inside this handler!
                r.get("/docs", || async {
                    let docs = SecretDoc::query().get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": laravel_tenanted::current(),
                        "titles": docs.into_iter().map(|d| d.title).collect::<Vec<_>>(),
                    })))
                });
            });
        })
        .create();

    app_bool
        .scope(async || -> laravel::Result<()> {
            setup_central_memberships(&[("alice", "acme")]).await?;
            laravel_tenanted::using_tenant("acme", async {
                create!(SecretDoc { title: "ACME-TOP-SECRET" }).await?;
                Ok(())
            })
            .await?;
            Ok(())
        })
        .await
        .unwrap();

    // Alice accessing her own tenant `acme` -> 200 OK.
    app_bool
        .get("http://acme.bool.test/docs")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("titles.0", "ACME-TOP-SECRET");

    // Alice trying to access `globex` -> 404 UnauthorizedTenant, AND `globex` DB NEVER opened!
    app_bool
        .get("http://globex.bool.test/docs")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert!(
        !temp.tenant_db_path("globex").exists(),
        "unauthorized caller must NEVER trigger creation/opening of victim tenant DB"
    );

    // Unauthenticated request to `acme` -> 404!
    app_bool
        .get("http://acme.bool.test/docs")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    // --- B. Named `async fn` returning `laravel::Result<()>` (abort_unless! 403) ---
    let temp_unit = TempTenants::new();
    let central_unit = central_db_url(&temp_unit);
    let tpl_unit = temp_unit.config().url_template;

    let app_unit = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(move |cfg, _| {
            cfg.database.default = "central".into();
            cfg.database
                .connections
                .insert("central".into(), ConnectionConfig::new(central_unit.clone()));
        })
        .with_tenancy_using(move |t| {
            t.database(tpl_unit)
                .auto_create(true)
                .central_connection("central")
                .header("x-tenant-id")
                .authorize_tenant(named_unit_authorizer)
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/docs", |tenant: Tenant| async move {
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "tenant": tenant })))
                });
            });
        })
        .create();

    app_unit
        .scope(async || setup_central_memberships(&[("bob", "globex")]).await)
        .await
        .unwrap();

    app_unit
        .get("/docs")
        .header("x-tenant-id", "globex")
        .header("x-user", "bob")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "globex");

    app_unit
        .get("/docs")
        .header("x-tenant-id", "acme")
        .header("x-user", "bob")
        .header("accept", "application/json")
        .await
        .assert_status(403);
    assert!(!temp_unit.tenant_db_path("acme").exists());

    // --- C. Inline async closure returning `Option<Response>` (`302 Redirect` for guests) ---
    let temp_redir = TempTenants::new();
    let tpl_redir = temp_redir.config().url_template;

    let app_redir = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl_redir)
                .auto_create(true)
                .subdomain("redir.test")
                .authorize_tenant(async |req: &Request, tenant: &str| {
                    match req.header("x-user") {
                        None => Ok(Some(Redirect::to("/login").into_response())),
                        Some(user) if user == tenant => Ok(None),
                        Some(_) => Err(TenantedError::UnauthorizedTenant {
                            tenant: tenant.to_owned(),
                        }
                        .into()),
                    }
                })
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/docs", |tenant: Tenant| async move {
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "tenant": tenant })))
                });
            });
        })
        .create();

    let redir_res = app_redir.get("http://acme.redir.test/docs").await;
    redir_res.assert_status(302);
    assert_eq!(redir_res.header("location"), Some("/login"));
    assert!(
        !temp_redir.tenant_db_path("acme").exists(),
        "302 redirect short-circuit must NEVER open tenant DB"
    );

    app_redir
        .get("http://acme.redir.test/docs")
        .header("x-user", "acme")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");

    // --- D. Struct implementing `TenantAuthorizer` trait directly ---
    let temp_struct = TempTenants::new();
    let tpl_struct = temp_struct.config().url_template;
    let app_struct = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl_struct)
                .auto_create(true)
                .header("x-tenant-id")
                .authorize_tenant(HeaderMatchesTenantAuthorizer);
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/ping", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();

    app_struct
        .get("/ping")
        .header("x-tenant-id", "acme")
        .header("x-allowed-tenant", "acme")
        .header("accept", "application/json")
        .await
        .assert_ok();

    app_struct
        .get("/ping")
        .header("x-tenant-id", "globex")
        .header("x-allowed-tenant", "acme")
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert!(!temp_struct.tenant_db_path("globex").exists());
}

#[tokio::test]
async fn on_web_and_api_middleware_covers_both_groups_and_isolation_audit_catches_leaks() {
    let temp = TempTenants::new();
    let central_url = central_db_url(&temp);
    let tpl = temp.config().url_template;

    let path_resolver = |req: &Request| -> Option<String> {
        let path = req.path().trim_start_matches('/');
        let trimmed = path.strip_prefix("api/").unwrap_or(path);
        let mut parts = trimmed.split('/');
        if parts.next() == Some("t") {
            parts.next().map(str::to_owned)
        } else {
            None
        }
    };

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(move |cfg, _| {
            cfg.app.key = Some("base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
            cfg.database.default = "central".into();
            cfg.database
                .connections
                .insert("central".into(), ConnectionConfig::new(central_url.clone()));
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .central_connection("central")
                .resolve_tenant(path_resolver)
                .authorize_tenant(async |req: &Request, tenant: &str| {
                    // Supports both Bearer token (API) and X-User header (web) in one authorizer!
                    let actor = req
                        .bearer_token()
                        .or_else(|| req.header("x-user"))
                        .unwrap_or("");
                    let ok = Membership::query()
                        .filter(Membership::user_id.eq(actor))
                        .filter(Membership::tenant_slug.eq(tenant))
                        .exists()
                        .await?;
                    Ok(ok)
                })
                .on_web_and_api_middleware()
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/t/{tenant}/dashboard", |tenant: Tenant| async move {
                    let docs = SecretDoc::query().get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "group": "web",
                        "tenant": tenant,
                        "count": docs.len(),
                    })))
                });
                r.get(
                    "/t/{tenant}/docs/{doc}",
                    |tenant: Tenant, doc: SecretDoc| async move {
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "title": doc.title,
                        })))
                    },
                );
            });
            routing.api(|r| {
                r.get("/t/{tenant}/docs", |tenant: Tenant| async move {
                    let docs = SecretDoc::query().get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "group": "api",
                        "tenant": tenant,
                        "count": docs.len(),
                    })))
                });
                r.post("/t/{tenant}/docs", || async {
                    let doc = create!(SecretDoc { title: "CREATED-VIA-API" }).await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({ "id": doc.id })))
                });
            });
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        setup_central_memberships(&[("alice", "acme"), ("bob", "globex")]).await?;
        laravel_tenanted::using_tenant("acme", async {
            create!(SecretDoc { title: "ACME-DOC" }).await?;
            Ok(())
        })
        .await?;
        laravel_tenanted::using_tenant("globex", async {
            create!(SecretDoc { title: "GLOBEX-DOC" }).await?;
            Ok(())
        })
        .await?;
        Ok(())
    })
    .await
    .unwrap();

    // 1. Authorized member accesses BOTH web and `/api/...` routes cleanly!
    app.get("/t/acme/dashboard")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("group", "web")
        .assert_json_path("tenant", "acme")
        .assert_json_path("count", 1);

    app.get("/api/t/acme/docs")
        .token("alice")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("group", "api")
        .assert_json_path("tenant", "acme")
        .assert_json_path("count", 1);

    // 2. Reusable `TenantIsolationAudit` automatically discovers ALL `{tenant}` web + api routes
    //    and proves Alice is rejected (404, never entering `globex`) across EVERY SINGLE ONE!
    let report = TenantIsolationAudit::new(&app)
        .discover_param_routes("tenant", "globex")
        .configure_request(|req| {
            req.token("alice")
                .header("x-user", "alice")
                .header("accept", "application/json")
        })
        .run()
        .await;
    assert_eq!(
        report.probes.len(),
        4,
        "expected 2 web + 2 api probes, got {:?}",
        report.probes
    );
    report.assert_middleware_attached();
    report.assert_all_rejected();

    // 3. Verify `routes_missing_tenant_middleware` catches the classic `.on_web_middleware()` trap
    //    where `/api/...` routes were left unscoped!
    let temp_bad = TempTenants::new();
    let tpl_bad = temp_bad.config().url_template;
    let bad_app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl_bad)
                .resolve_tenant(path_resolver)
                .allow_public_tenants()
                .on_web_middleware(); // BUG: leaves `api` routes unscoped!
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/t/{tenant}/dashboard", || async { "ok" });
            });
            routing.api(|r| {
                r.get("/t/{tenant}/docs", || async { "ok" });
            });
        })
        .create();

    let missing = routes_missing_tenant_middleware(&bad_app, "tenant");
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].uri, "/api/t/{tenant}/docs");
}

#[tokio::test]
async fn session_resolver_works_alone_and_with_stacked_live_revocation_authorizer() {
    let temp = TempTenants::new();
    let central_url = central_db_url(&temp);
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(move |cfg, _| {
            cfg.app.key = Some("base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
            cfg.database.default = "central".into();
            cfg.database
                .connections
                .insert("central".into(), ConnectionConfig::new(central_url.clone()));
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .central_connection("central")
                .session("active_org")
                .authorize_tenant(async |req: &Request, tenant: &str| {
                    let Some(uid) = req.session().ok().and_then(|s| s.get::<String>("user_id"))
                    else {
                        return Ok(false);
                    };
                    let active = Membership::query()
                        .filter(Membership::user_id.eq(uid))
                        .filter(Membership::tenant_slug.eq(tenant))
                        .exists()
                        .await?;
                    Ok(active)
                })
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/csrf", |session: laravel::session::Session| async move {
                    Json(serde_json::json!({ "token": session.token() }))
                });
                r.post(
                    "/login/{user}/{org}",
                    |params: Params<HashMap<String, String>>,
                     session: laravel::session::Session| async move {
                        session.put("user_id", params.get("user").cloned().unwrap_or_default());
                        session.put("active_org", params.get("org").cloned().unwrap_or_default());
                        Json(serde_json::json!({ "ok": true }))
                    },
                );
                r.get("/dashboard", |tenant: Tenant| async move {
                    let count = SecretDoc::query().count().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "count": count,
                    })))
                });
            });
        })
        .create();

    app.scope(async || setup_central_memberships(&[("alice", "acme")]).await)
        .await
        .unwrap();

    // Start signed session as Alice in `acme`.
    let csrf_res = app.get("/csrf").header("accept", "application/json").await;
    csrf_res.assert_ok();
    let token = csrf_res.json()["token"].as_str().unwrap().to_string();
    let cookie0 = extract_cookies(csrf_res.headers());

    let login = app
        .post("/login/alice/acme")
        .header("cookie", &cookie0)
        .header("x-csrf-token", &token)
        .header("accept", "application/json")
        .await;
    login.assert_ok();
    let cookie1 = {
        let c = extract_cookies(login.headers());
        if c.is_empty() { cookie0 } else { c }
    };

    // While Alice is a member of `acme`, `/dashboard` returns 200 OK.
    app.get("/dashboard")
        .header("cookie", &cookie1)
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");

    // Revoke Alice's membership in central DB while she still holds the signed cookie!
    app.scope(async || -> laravel::Result<()> {
        Membership::query()
            .filter(Membership::user_id.eq("alice"))
            .delete()
            .await?;
        Ok(())
    })
    .await
    .unwrap();

    // Stacked `.authorize_tenant(...)` immediately rejects the revoked session with 404!
    app.get("/dashboard")
        .header("cookie", &cookie1)
        .header("accept", "application/json")
        .await
        .assert_status(404);
}

#[tokio::test]
async fn allow_public_tenants_explicitly_enables_public_multi_tenant_access() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .subdomain("public.test")
                .allow_public_tenants()
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/docs", |tenant: Tenant| async move {
                    let count = SecretDoc::query().count().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "count": count,
                    })))
                });
            });
        })
        .create();

    app.get("http://acme.public.test/docs")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("count", 0);

    app.get("http://globex.public.test/docs")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "globex")
        .assert_json_path("count", 0);
}

#[derive(serde::Deserialize)]
struct SiteChannelParams {
    site_id: i64,
}

#[tokio::test]
async fn broadcast_channels_topics_and_tenanted_channel_auth_fail_closed() {
    // 1. Fail-closed topic / channel helpers outside vs inside a tenant scope
    let temp = TempTenants::new();
    let central_url = central_db_url(&temp);
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(move |cfg, _| {
            cfg.app.key = Some("base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
            cfg.database.default = "central".into();
            cfg.database
                .connections
                .insert("central".into(), ConnectionConfig::new(central_url.clone()));
            cfg.broadcasting
                .add_connection("reverb", Reverb::new("app-1", "test-key", "test-secret"));
            cfg.broadcasting.default = "reverb".into();
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .central_connection("central")
                .subdomain("rt.test")
                .authorize_tenant(async |req: &Request, tenant: &str| {
                    let Some(uid) = req.header("x-user") else {
                        return Ok(false);
                    };
                    let ok = Membership::query()
                        .filter(Membership::user_id.eq(uid))
                        .filter(Membership::tenant_slug.eq(tenant))
                        .exists()
                        .await?;
                    Ok(ok)
                })
                .on_web_and_api_middleware()
                .create_table("secret_docs", |table| {
                    table.id();
                    table.string("title");
                });
        })
        .with_routing(|routing, _| {
            routing.channels(|channel| {
                // Queries `SecretDoc` inside the authorized tenant's DB!
                channel.tenanted_private(
                    "live-volume.{site_id}",
                    |tenant: Tenant, Params(p): Params<SiteChannelParams>| async move {
                        assert_eq!(laravel_tenanted::current().as_deref(), Some(tenant.as_str()));
                        let exists = SecretDoc::query()
                            .filter(SecretDoc::id.eq(p.site_id))
                            .exists()
                            .await?;
                        Ok(exists)
                    },
                );

                // Intentionally naive handler returning `true` unconditionally —
                // MUST STILL reject non-members of the target tenant with 403!
                channel.tenanted_private("unprotected-alerts", || async { true });

                // Presence channel returning a Member inside the authorized tenant scope.
                channel.tenanted_presence("room.{room_id}", |req: Request| async move {
                    let uid = req.header("x-user").unwrap_or("anon").to_owned();
                    let tenant = laravel_tenanted::require()?;
                    let member = Member::new(uid, serde_json::json!({ "tenant": tenant }))?;
                    Ok(Some(member))
                });
            });

            // Also verify direct `laravel_tenanted::authorize_request(&req, &tenant)` for SSE endpoints!
            routing.web(|r| {
                r.get("/sse/{tenant}", |Params(tenant): Params<String>, req: Request| async move {
                    if let Some(early) = laravel_tenanted::authorize_request(&req, &tenant).await? {
                        return Ok::<_, laravel::Error>(early);
                    }
                    let topic = laravel_tenanted::broadcast::topic_for(&tenant, "live-volume.1")?;
                    Ok(Json(serde_json::json!({ "topic": topic })).into_response())
                });
            });
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        setup_central_memberships(&[("alice", "acme")]).await?;

        // Outside a tenant scope: `broadcast::private`, `presence`, `topic`, `channel_name` ALL fail closed!
        assert!(TenantedError::is_no_tenant(
            &laravel_tenanted::broadcast::private("orders.1").unwrap_err()
        ));
        assert!(TenantedError::is_no_tenant(
            &laravel_tenanted::broadcast::presence("chat.1").unwrap_err()
        ));
        assert!(TenantedError::is_no_tenant(
            &laravel_tenanted::broadcast::topic("live-volume.1").unwrap_err()
        ));
        assert!(TenantedError::is_no_tenant(
            &laravel_tenanted::broadcast::channel_name("orders.1").unwrap_err()
        ));

        // Explicit `*_for` helpers sanitize tenant IDs and work outside a tenant scope!
        assert!(laravel_tenanted::broadcast::topic_for("../evil", "orders.1").is_err());
        assert_eq!(
            laravel_tenanted::broadcast::topic_for("acme", "live-volume.1")?,
            "tenant.acme.live-volume.1"
        );
        assert_eq!(
            laravel_tenanted::broadcast::wire_name(&laravel_tenanted::broadcast::private_for("acme", "orders.1")?),
            "private-tenant.acme.orders.1"
        );

        // Inside `acme`, create SecretDoc #1 and verify tenant-prefixed channel/topic names.
        let acme_topic = laravel_tenanted::using_tenant("acme", async {
            create!(SecretDoc { title: "ACME-SITE-1" }).await?;
            let ch = laravel_tenanted::broadcast::private("live-volume.1")?;
            assert_eq!(ch.name(), "tenant.acme.live-volume.1");
            assert_eq!(laravel_tenanted::broadcast::wire_name(&ch), "private-tenant.acme.live-volume.1");
            laravel_tenanted::broadcast::topic("live-volume.1")
        })
        .await?;

        // Inside `globex`, same numeric ID produces a completely distinct topic (zero collision!).
        let globex_topic = laravel_tenanted::using_tenant("globex", async {
            laravel_tenanted::broadcast::topic("live-volume.1")
        })
        .await?;
        assert_eq!(acme_topic, "tenant.acme.live-volume.1");
        assert_eq!(globex_topic, "tenant.globex.live-volume.1");
        assert_ne!(acme_topic, globex_topic);

        Ok(())
    })
    .await
    .unwrap();

    // 2. Authorized member Alice subscribing to `private-tenant.acme.live-volume.1` -> 200 OK + signed grant!
    let auth_ok = app
        .post("http://acme.rt.test/broadcasting/auth")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "123.456",
            "channel_name": "private-tenant.acme.live-volume.1",
        }))
        .await;
    auth_ok.assert_ok();
    assert!(
        auth_ok.json()["auth"]
            .as_str()
            .is_some_and(|s| s.starts_with("test-key:")),
        "expected signed Reverb auth grant, got: {}",
        auth_ok.json()
    );

    // Authorized member Alice subscribing to non-existent site #999 in `acme` -> 403 (handler queried acme's DB!)
    app.post("http://acme.rt.test/broadcasting/auth")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "123.456",
            "channel_name": "private-tenant.acme.live-volume.999",
        }))
        .await
        .assert_status(403);

    // Presence channel for authorized member Alice -> 200 OK with `auth` + `channel_data`!
    let pres_ok = app
        .post("http://acme.rt.test/broadcasting/auth")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "123.456",
            "channel_name": "presence-tenant.acme.room.7",
        }))
        .await;
    pres_ok.assert_ok();
    assert!(pres_ok.json()["auth"].is_string());
    assert!(
        pres_ok.json()["channel_data"]
            .as_str()
            .is_some_and(|d| d.contains("\"tenant\":\"acme\"")),
        "expected presence channel_data with tenant=acme, got: {}",
        pres_ok.json()
    );

    // 3. Cross-tenant attack! Alice (authorized ONLY for `acme`) tries to subscribe to `stark`'s
    //    `unprotected-alerts` channel (whose handler returns `true` unconditionally!) — even from
    //    her own authorized subdomain `acme.rt.test`!
    //    MUST BE REJECTED WITH 403 AND `stark` DB MUST NEVER BE CREATED!
    app.post("http://acme.rt.test/broadcasting/auth")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "123.456",
            "channel_name": "private-tenant.stark.unprotected-alerts",
        }))
        .await
        .assert_status(403);
    assert!(
        !temp.tenant_db_path("stark").exists(),
        "unauthorized channel subscription must NEVER open or create target tenant DB"
    );

    // 4. Direct `authorize_request` SSE endpoint enforces the exact same authorizer!
    app.get("/sse/acme")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("topic", "tenant.acme.live-volume.1");

    app.get("/sse/stark")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .await
        .assert_status(404);
    assert!(!temp.tenant_db_path("stark").exists());

    // 5. Missing authorizer on `tenanted_private` -> FAILS CLOSED with 500 MissingTenantAuthorizer!
    let temp_noauth = TempTenants::new();
    let tpl_noauth = temp_noauth.config().url_template;
    let app_noauth = laravel::Application::configure()
        .replace_env(local_env())
        .with_config(|cfg, _| {
            cfg.app.key = Some("base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
            cfg.broadcasting
                .add_connection("reverb", Reverb::new("app-1", "test-key", "test-secret"));
            cfg.broadcasting.default = "reverb".into();
        })
        .with_tenancy_using(move |t| {
            t.database(tpl_noauth).subdomain("noauth.test");
        })
        .with_routing(|routing, _| {
            routing.channels(|channel| {
                channel.tenanted_private("alerts", || async { true });
            });
        })
        .create();

    app_noauth
        .post("http://victim.noauth.test/broadcasting/auth")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "123.456",
            "channel_name": "private-tenant.victim.alerts",
        }))
        .await
        .assert_status(500);
    assert!(
        !temp_noauth.tenant_db_path("victim").exists(),
        "tenanted_private without authorizer must fail closed without opening victim DB"
    );

    // 6. Signed-session app (`t.session("active_org")` + explicit `.trust_signed_session()`) without
    //    `.authorize_tenant(...)`: `POST /broadcasting/auth` allows active session's tenant and
    //    rejects any OTHER tenant with 403!
    let temp_sess = TempTenants::new();
    let tpl_sess = temp_sess.config().url_template;
    let app_sess = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(|cfg, _| {
            cfg.app.key = Some("base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
            cfg.broadcasting
                .add_connection("reverb", Reverb::new("app-1", "test-key", "test-secret"));
            cfg.broadcasting.default = "reverb".into();
        })
        .with_tenancy_using(move |t| {
            t.database(tpl_sess)
                .auto_create(true)
                .session("active_org")
                .trust_signed_session();
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/csrf", |session: laravel::session::Session| async move {
                    Json(serde_json::json!({ "token": session.token() }))
                });
                r.post(
                    "/switch/{org}",
                    |Params(org): Params<String>, session: laravel::session::Session| async move {
                        session.put("active_org", &org);
                        Json(serde_json::json!({ "org": org }))
                    },
                );
            });
            routing.channels(|channel| {
                channel.tenanted_private("alerts", || async { true });
            });
        })
        .create();

    let csrf = app_sess
        .get("/csrf")
        .header("accept", "application/json")
        .await;
    csrf.assert_ok();
    let csrf_tok = csrf.json()["token"].as_str().unwrap().to_string();
    let c0 = extract_cookies(csrf.headers());

    let sw = app_sess
        .post("/switch/acme")
        .header("cookie", &c0)
        .header("x-csrf-token", &csrf_tok)
        .header("accept", "application/json")
        .await;
    sw.assert_ok();
    let c1 = {
        let c = extract_cookies(sw.headers());
        if c.is_empty() { c0 } else { c }
    };

    // Subscribing to session's own org `acme` -> 200 OK!
    app_sess
        .post("/broadcasting/auth")
        .header("cookie", &c1)
        .header("x-csrf-token", &csrf_tok)
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "123.456",
            "channel_name": "private-tenant.acme.alerts",
        }))
        .await
        .assert_ok();

    // Attempting to subscribe to ANOTHER org `globex` while session is `acme` -> 403!
    app_sess
        .post("/broadcasting/auth")
        .header("cookie", &c1)
        .header("x-csrf-token", &csrf_tok)
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "123.456",
            "channel_name": "private-tenant.globex.alerts",
        }))
        .await
        .assert_status(403);
    assert!(!temp_sess.tenant_db_path("globex").exists());
}
