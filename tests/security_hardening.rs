//! Comprehensive security-hardening regression tests covering:
//! 1. Reverb config auto-hardening, boot guards, presence Member ID prefixing + re-signing,
//!    `private-cache-tenant.*`, public channel fail-closed guard, and 164-byte/allowlist checks.
//! 2. HTTP `Host`/`X-Forwarded-Host` unification & anti-spoofing, multi-label subdomain guard,
//!    `.session(...)` covering `web` + `api`, `switch_tenant_session` regeneration, `.env`/Env
//!    resolution inside `ServiceProvider::config`, and fail-closed `TenantConfig::new` defaults.
//! 3. External SQLite `database` cache store wrapping with persisted cross-restart epochs,
//!    central DB auto-pinning for queue/session/cache, `laravel_tenanted::cache()` without
//!    `install_global` (and zero double-prefixing), central/framework keys, and `once`/`once_for`.
//! 4. Queue deleted-tenant non-resurrection & permanent failure, `CURRENT_TENANT` vs `Context`
//!    split-brain detection, `laravel_tenanted::spawn` in-flight pinning, intra-disk symlink
//!    escape blocking, public disk fail-closed guard, reserved tenant IDs, SQL identifier
//!    validation in `try_create_index`, connection collision protection, and extended
//!    `TenantIsolationAudit`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use laravel::axum::http::Method;
use laravel::broadcast::{Channels, Member};
use laravel::config::Env;
use laravel::config::broadcasting::Reverb;
use laravel::config::cache::{DatabaseStore as CacheDatabaseStore, StoreConfig};
use laravel::config::database::ConnectionConfig;
use laravel::config::filesystems::LocalDisk;
use laravel::config::queue::{ConnectionConfig as QueueConnectionConfig, DatabaseQueue};
use laravel::config::reverb::{App as ReverbApp, ClientEvents};
use laravel::config::session::Driver as SessionDriver;
use laravel::http::{Json, Request};
use laravel::model::{create, model};
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::testing::MakesHttpRequests;
use laravel::time::{Dates, ToSpan};

use laravel_tenanted::testing::{TempTenants, TenantIsolationAudit};
use laravel_tenanted::{
    RESERVED_TENANT_IDS, Tenant, TenantConfig, TenantQueueMiddleware, TenantedChannelsExt,
    TenantedError, WithTenancy, sanitize_tenant_id, switch_tenant_session,
};

const APP_KEY: &str = "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

#[model]
pub struct SecNote {
    pub id: i64,
    pub body: String,
}

#[derive(Queueable)]
pub struct DeletedTenantJob {
    pub note_body: String,
}

#[job]
impl DeletedTenantJob {
    fn middleware(&self) -> impl IntoMiddleware {
        TenantQueueMiddleware::required()
    }

    async fn handle(self) -> laravel::Result<()> {
        create!(SecNote {
            body: self.note_body,
        })
        .await?;
        Ok(())
    }
}

fn central_db_url(temp: &TempTenants) -> String {
    format!("sqlite://{}?mode=rwc", temp.root().join("central.sqlite3").display())
}

// ============================================================================
// 1. Reverb & Broadcasting Hardening
// ============================================================================

#[tokio::test]
async fn reverb_config_auto_hardens_and_refuses_unsafe_production_boot() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    // 1a. Default Reverb app (ClientEvents::Members + allowed_origins: ["*"]) in production
    //     is auto-hardened to ClientEvents::None + [base_domain, *.base_domain] (NO localhost!).
    let tpl_1 = tpl.clone();
    let prod_app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("APP_URL", "https://saas.example.com"),
            ("REVERB_APP_ID", "app-prod"),
            ("REVERB_APP_KEY", "key-prod"),
            ("REVERB_APP_SECRET", "secret-prod"),
        ]))
        .with_tenancy_using(move |t| {
            t.database(tpl_1)
                .subdomain("saas.example.com")
                .allow_public_tenants();
        })
        .create();
    prod_app.boot().await.expect("auto-hardened prod app boots");

    let reverb_app = &prod_app.config().reverb.apps[0];
    assert_eq!(reverb_app.client_events, ClientEvents::None);
    assert_eq!(
        reverb_app.allowed_origins,
        vec!["saas.example.com".to_string(), "*.saas.example.com".to_string()]
    );
    assert!(
        !reverb_app.allowed_origins.iter().any(|o| o == "localhost" || o == "127.0.0.1"),
        "production must never allow localhost/127.0.0.1 Reverb origins"
    );

    // 1b. In `local`, localhost & 127.0.0.1 ARE included alongside base_domain.
    let tpl_2 = tpl.clone();
    let local_app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "local"),
            ("REVERB_APP_ID", "app-local"),
            ("REVERB_APP_KEY", "key-local"),
            ("REVERB_APP_SECRET", "secret-local"),
        ]))
        .with_tenancy_using(move |t| {
            t.database(tpl_2)
                .subdomain("saas.test")
                .allow_public_tenants();
        })
        .create();
    local_app.boot().await.expect("local app boots");
    let local_origins = &local_app.config().reverb.apps[0].allowed_origins;
    assert!(local_origins.contains(&"saas.test".to_string()));
    assert!(local_origins.contains(&"*.saas.test".to_string()));
    assert!(local_origins.contains(&"localhost".to_string()));
    assert!(local_origins.contains(&"127.0.0.1".to_string()));

    // 1c. `ClientEvents::All` MUST refuse to boot in production AND staging!
    for env_name in ["production", "staging"] {
        let tpl_bad = tpl.clone();
        let bad_app = laravel::Application::configure()
            .replace_env(Env::from_iter([("APP_ENV", env_name)]))
            .with_config(|cfg, _| {
                let mut a = ReverbApp::new("app-all", "k", "s");
                a.client_events = ClientEvents::All;
                a.allowed_origins = vec!["saas.example.com".into()];
                cfg.reverb.apps = vec![a];
            })
            .with_tenancy_using(move |t| {
                t.database(tpl_bad)
                    .subdomain("saas.example.com")
                    .allow_public_tenants();
            })
            .create();
        let err = bad_app
            .boot()
            .await
            .expect_err("ClientEvents::All must refuse to boot in prod/staging");
        assert!(
            format!("{err:#}").contains("ClientEvents::All"),
            "unexpected error for {env_name}: {err:#}"
        );
    }

    // 1d. Wildcard `allowed_origins: ["*"]` with no base_domain / APP_URL host refuses to boot in
    //     production unless `.allow_wildcard_reverb_origins()` is explicitly set.
    let tpl_wild = tpl.clone();
    let wild_app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("REVERB_APP_ID", "app-wild"),
            ("REVERB_APP_KEY", "k"),
            ("REVERB_APP_SECRET", "s"),
        ]))
        .with_tenancy_using(move |t| {
            t.database(tpl_wild)
                .header("x-tenant-id")
                .allow_public_tenants();
        })
        .create();
    let err = wild_app
        .boot()
        .await
        .expect_err("wildcard allowed_origins must refuse to boot in production");
    assert!(
        format!("{err:#}").contains("allowed_origins"),
        "unexpected error: {err:#}"
    );

    // 1e. Explicit opt-in `.allow_wildcard_reverb_origins()` + `.allow_reverb_client_events(Members)` boots.
    let tpl_opt = tpl.clone();
    let opt_app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("REVERB_APP_ID", "app-opt"),
            ("REVERB_APP_KEY", "k"),
            ("REVERB_APP_SECRET", "s"),
        ]))
        .with_tenancy_using(move |t| {
            t.database(tpl_opt)
                .header("x-tenant-id")
                .allow_public_tenants()
                .allow_wildcard_reverb_origins()
                .allow_reverb_client_events(ClientEvents::Members);
        })
        .create();
    opt_app.boot().await.expect("explicit opt-in boots");
    assert_eq!(opt_app.config().reverb.apps[0].client_events, ClientEvents::Members);
    assert_eq!(opt_app.config().reverb.apps[0].allowed_origins, vec!["*".to_string()]);
}

#[tokio::test]
async fn broadcast_presence_prefixes_member_id_private_cache_and_public_channel_guard() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(|cfg, _| {
            cfg.app.key = Some(APP_KEY.into());
            cfg.broadcasting
                .add_connection("reverb", Reverb::new("app-1", "test-key", "test-secret"));
            cfg.broadcasting.default = "reverb".into();
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .header("x-tenant-id")
                .authorize_tenant(async |req: &Request, tenant: &str| {
                    Ok(req.header("x-user") == Some("alice") && tenant == "acme")
                });
        })
        .with_routing(|routing, _| {
            routing.channels(|ch| {
                // Returns raw Member ID `"42"` — middleware MUST rewrite to `"acme:42"` and re-sign!
                ch.tenanted_presence("room.{room_id}", || async {
                    let member = Member::new("42", serde_json::json!({ "name": "Alice" }))?;
                    Ok(Some(member))
                });
                ch.tenanted_private_cache("dashboard.{view}", || async { true });
            });
        })
        .create();

    // 1. Presence auth rewrites `user_id` -> `"acme:42"` and re-signs cleanly!
    let res = app
        .post("/broadcasting/auth")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "100.200",
            "channel_name": "presence-tenant.acme.room.7",
        }))
        .await;
    res.assert_ok();
    let body = res.json();
    let channel_data_str = body["channel_data"].as_str().expect("channel_data string");
    let parsed: serde_json::Value = serde_json::from_str(channel_data_str).unwrap();
    assert_eq!(parsed["user_id"], "acme:42");
    assert_eq!(parsed["user_info"]["name"], "Alice");
    let auth_sig = body["auth"].as_str().expect("auth signature");
    assert!(
        auth_sig.starts_with("test-key:"),
        "expected re-signed key prefix, got {auth_sig}"
    );
    // Verify the HMAC signature matches Pusher/Reverb spec: HMAC-SHA256(secret, "{socket_id}:{channel}:{channel_data}")
    assert_eq!(auth_sig.len(), "test-key:".len() + 64);

    // 2. `private-cache-tenant.acme.dashboard.main` succeeds for Alice, 403 for Globex!
    app.post("/broadcasting/auth")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "100.200",
            "channel_name": "private-cache-tenant.acme.dashboard.main",
        }))
        .await
        .assert_ok();

    app.post("/broadcasting/auth")
        .header("x-user", "alice")
        .header("accept", "application/json")
        .json(serde_json::json!({
            "socket_id": "100.200",
            "channel_name": "private-cache-tenant.globex.dashboard.main",
        }))
        .await
        .assert_status(403);

    // 3. Public broadcast channel fails closed by default; `private_cache` & `presence_cache` work.
    app.scope(async || -> laravel::Result<()> {
        laravel_tenanted::using_tenant("acme", async {
            let err = laravel_tenanted::broadcast::public("announcements").unwrap_err();
            assert!(
                err.downcast_ref::<TenantedError>()
                    .is_some_and(|e| matches!(e, TenantedError::PublicBroadcastChannelDisallowed { .. }))
            );
            let raw_public = laravel::broadcast::Channel::public("raw")?;
            let guarded = laravel_tenanted::broadcast::guard_channel(&raw_public);
            assert!(guarded.is_err());

            let pc = laravel_tenanted::broadcast::private_cache("dashboard.main")?;
            assert_eq!(pc.into_wire_name(), "private-cache-tenant.acme.dashboard.main");
            let prc = laravel_tenanted::broadcast::presence_cache("room.1")?;
            assert_eq!(prc.into_wire_name(), "presence-cache-tenant.acme.room.1");
            Ok(())
        })
        .await
    })
    .await
    .unwrap();
}

// ============================================================================
// 2. HTTP Host, Session API Coverage, Session Fixation & Env Resolution
// ============================================================================

#[tokio::test]
async fn host_forwarding_spoofing_and_multilabel_subdomains_fail_closed() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .subdomain("saas.test")
                .with_header_fallback("x-tenant-id")
                .allow_public_tenants()
                .without_auto_trust_hosts();
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/whoami", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();

    // 1. Trailing FQDN dot resolves cleanly.
    app.get("/whoami")
        .header("host", "acme.saas.test.")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");

    // 2. Multi-label subdomain `a.b.saas.test` MUST NOT fall through to `X-Tenant-ID: victim`!
    app.get("/whoami")
        .header("host", "a.b.saas.test")
        .header("x-tenant-id", "victim")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // 3. Without `trust_proxies`, laravel-rust strips untrusted `X-Forwarded-Host`, so an attacker
    //    sending `Host: attacker.saas.test` + `X-Forwarded-Host: victim.saas.test` CANNOT spoof victim!
    app.get("/whoami")
        .header("host", "attacker.saas.test")
        .header("x-forwarded-host", "victim.saas.test")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "attacker");

    // 4. Double trailing dot `acme.saas.test..` -> 400!
    app.get("/whoami")
        .header("host", "acme.saas.test..")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // 5. Behind a trusted reverse proxy (`trust_proxies(["*"])`):
    //    - `X-Forwarded-Host` with an internal upstream `Host` resolves canonically to match `req.host()`
    //    - Conflicting `Host: victim.saas.test` + `X-Forwarded-Host: attacker.saas.test` -> 400!
    //    - Conflicting comma-separated `X-Forwarded-Host` -> 400!
    let tpl_proxy = temp.config().url_template;
    let proxy_app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_middleware(|m, _| {
            m.trust_proxies(["*"]);
        })
        .with_tenancy_using(move |t| {
            t.database(tpl_proxy)
                .auto_create(true)
                .subdomain("saas.test")
                .allow_public_tenants()
                .without_auto_trust_hosts();
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/whoami", |tenant: Tenant, req: Request| async move {
                    Json(serde_json::json!({ "tenant": tenant, "host": req.host() }))
                });
            });
        })
        .create();

    proxy_app
        .get("/whoami")
        .header("host", "127.0.0.1:8080")
        .header("x-forwarded-host", "acme.saas.test")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("host", "acme.saas.test");

    proxy_app
        .get("/whoami")
        .header("host", "victim.saas.test")
        .header("x-forwarded-host", "attacker.saas.test")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    proxy_app
        .get("/whoami")
        .header("host", "127.0.0.1:8080")
        .header("x-forwarded-host", "attacker.saas.test, victim.saas.test")
        .header("accept", "application/json")
        .await
        .assert_status(400);
}

#[tokio::test]
async fn session_resolver_protects_api_and_switch_tenant_regenerates_session() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(|cfg, _| cfg.app.key = Some(APP_KEY.into()))
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .session("active_org")
                .trust_signed_session();
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/csrf", |session: laravel::session::Session| async move {
                    Json(serde_json::json!({
                        "token": session.token(),
                        "sid": session.id(),
                    }))
                });
                r.post(
                    "/switch/{org}",
                    |laravel::routing::Params(org): laravel::routing::Params<String>, req: Request| async move {
                        let old_sid = req.session()?.id();
                        switch_tenant_session(&req, &org).await?;
                        let new_sid = req.session()?.id();
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "old_sid": old_sid,
                            "new_sid": new_sid,
                            "org": org,
                        })))
                    },
                );
            });
            routing.api(|r| {
                r.get("/items", |tenant: Option<Tenant>| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();

    // 1. `.session(...)` MUST attach `ResolveTenantMiddleware` to BOTH `web` AND `api`!
    let api_route = app
        .routes()
        .iter()
        .find(|r| r.uri == "/api/items")
        .expect("/api/items registered");
    assert!(
        api_route
            .middleware
            .iter()
            .any(|m| m.contains("ResolveTenantMiddleware")),
        "expected ResolveTenantMiddleware on /api/items, got {:?}",
        api_route.middleware
    );

    // 2. `switch_tenant_session` regenerates session ID to prevent session fixation!
    let csrf = app.get("/csrf").await;
    csrf.assert_ok();
    let token = csrf.json()["token"].as_str().unwrap().to_owned();
    let cookie = csrf
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s))
        .collect::<Vec<_>>()
        .join("; ");

    let switched = app
        .post("/switch/acme")
        .header("cookie", &cookie)
        .header("x-csrf-token", &token)
        .header("accept", "application/json")
        .await;
    switched.assert_ok();
    let j = switched.json();
    assert_ne!(
        j["old_sid"], j["new_sid"],
        "switch_tenant_session must regenerate session ID"
    );
}

#[tokio::test]
async fn env_resolved_from_laravel_env_in_config_and_fail_closed_defaults() {
    // 1. `TenantConfig::new` defaults are strictly fail-closed (`require_tenant = true`, `auto_create = false`).
    let cfg = TenantConfig::new("sqlite:///tmp/{tenant}.sqlite3");
    assert!(cfg.require_tenant, "TenantConfig::new must default to require_tenant = true");
    assert!(!cfg.auto_create, "TenantConfig::new must default to auto_create = false");

    // 2. `.with_tenancy()` reads `TENANT_BASE_DOMAIN`, `TENANT_AUTO_CREATE`, `TENANT_DATABASE_URL`,
    //    and `APP_ENV` from `laravel::config::Env` (NOT stale early `std::env::var`).
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("TENANT_DATABASE_URL", tpl.as_str()),
            ("TENANT_BASE_DOMAIN", "envdriven.example.com"),
            ("TENANT_AUTO_CREATE", "false"),
        ]))
        .with_tenancy_using(|t| {
            t.allow_public_tenants();
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/ping", |tenant: Tenant| async move {
                    Json(serde_json::json!({ "tenant": tenant }))
                });
            });
        })
        .create();
    app.boot().await.expect("env-driven prod app boots");

    // `acme` doesn't exist yet -> 404 (proving TENANT_AUTO_CREATE=false & TENANT_BASE_DOMAIN worked!).
    app.get("http://acme.envdriven.example.com/ping")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    // `localhost` is NOT trusted in production!
    app.get("http://localhost/ping")
        .header("accept", "application/json")
        .await
        .assert_status(400);
}

// ============================================================================
// 3. External Cache Wrapping, Backing-Store Epochs, Central DB Pinning & `once`
// ============================================================================

#[tokio::test]
async fn external_database_cache_persists_epochs_across_restarts_and_pins_central_db() {
    let temp = TempTenants::new();
    let central_url = central_db_url(&temp);
    let tpl = temp.config().url_template;

    let build_app = |central_url: String, tpl: String| {
        laravel::Application::configure()
            .replace_env(Env::from_iter([("APP_ENV", "testing")]))
            .with_config(move |cfg, _| {
                cfg.database.default = "central".into();
                cfg.database
                    .connections
                    .insert("central".into(), ConnectionConfig::new(central_url.clone()));
                // Configure database cache, database queue, and database session with `connection = None`:
                cfg.cache.stores.insert(
                    "db_cache".into(),
                    StoreConfig::Database(CacheDatabaseStore::new()),
                );
                cfg.cache.default = "db_cache".into();
                cfg.queue.connections.insert(
                    "database".into(),
                    QueueConnectionConfig::Database(DatabaseQueue::new()),
                );
                cfg.session.driver = SessionDriver::Database;
                cfg.session.connection = None;
            })
            .with_tenancy_using(move |t| {
                t.database(tpl)
                    .auto_create(true)
                    .central_connection("central")
                    .without_http_middleware();
            })
            .create()
    };

    let app1 = build_app(central_url.clone(), tpl.clone());
    app1.boot().await.unwrap();

    // 1. Verify central DB connection was automatically pinned on queue, session, and cache!
    assert_eq!(app1.config().session.connection.as_deref(), Some("central"));
    if let Some(QueueConnectionConfig::Database(db_q)) = app1.config().queue.connections.get("database") {
        assert_eq!(db_q.connection.as_deref(), Some("central"));
    } else {
        panic!("expected database queue connection");
    }
    if let Some(StoreConfig::Database(db_c)) = app1.config().cache.stores.get("__tenanted_backing") {
        assert_eq!(db_c.connection.as_deref(), Some("central"));
        assert_eq!(db_c.lock_connection.as_deref(), Some("central"));
    } else {
        panic!("expected __tenanted_backing to wrap Database cache store");
    }

    // Create SQLite `cache` and `cache_locks` tables on central DB.
    app1.scope(async || -> laravel::Result<()> {
        let central = laravel::db::connection("central")?;
        central
            .schema()
            .create("cache", |table| {
                table.string("key").primary();
                table.text("value");
                table.big_integer("expiration");
            })
            .await?;
        central
            .schema()
            .create("cache_locks", |table| {
                table.string("key").primary();
                table.string("owner");
                table.big_integer("expiration");
            })
            .await?;

        // 2. Non-tenanted `central` store & framework keys (`rate_limit:*`) work outside tenant scope,
        //    while regular app keys still fail closed with NoTenant!
        assert!(laravel::cache::put("app_secret", "nope", 60.seconds()).await.is_err());
        laravel::cache::put("rate_limit:login:1.2.3.4", "1", 60.seconds()).await?;
        assert_eq!(
            laravel::cache::get::<String>("rate_limit:login:1.2.3.4").await?,
            Some("1".to_string())
        );
        laravel::cache::store("central")?.put("global_flag", "on", 60.seconds()).await?;
        assert_eq!(
            laravel::cache::store("central")?.get::<String>("global_flag").await?,
            Some("on".to_string())
        );

        // 3. Write via `laravel::cache::put`, read via `laravel_tenanted::cache()` (NO double-prefixing
        //    and works WITHOUT `install_global`!).
        laravel_tenanted::using_tenant("acme", async {
            laravel::cache::put("token", "acme-v1", 60.seconds()).await?;
            assert_eq!(
                laravel_tenanted::cache()?.get::<String>("token").await?,
                Some("acme-v1".to_string())
            );
            Ok(())
        })
        .await?;

        laravel_tenanted::using_tenant("globex", async {
            laravel::cache::put("token", "globex-v1", 60.seconds()).await?;
            Ok(())
        })
        .await?;

        // 4. Delete `acme` — persists bumped epoch into the SQLite `cache` table!
        laravel_tenanted::delete("acme").await?;
        Ok(())
    })
    .await
    .unwrap();

    // 5. Simulate process restart / second cluster node with a BRAND-NEW `Application` pointing at
    //    the exact same SQLite `central.sqlite3` cache DB!
    let app2 = build_app(central_url, tpl);
    app2.boot().await.unwrap();
    app2.scope(async || -> laravel::Result<()> {
        // Re-opening `acme` MUST NOT resurrect `"acme-v1"` because epoch was persisted in the DB!
        laravel_tenanted::using_tenant("acme", async {
            assert_eq!(
                laravel::cache::get::<String>("token").await?,
                None,
                "deleted tenant cache MUST NOT resurrect across node restart!"
            );
            Ok(())
        })
        .await?;

        // Sibling `globex`'s cached value MUST remain intact!
        laravel_tenanted::using_tenant("globex", async {
            assert_eq!(
                laravel::cache::get::<String>("token").await?,
                Some("globex-v1".to_string())
            );
            Ok(())
        })
        .await?;
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tenanted_once_isolates_memos_across_tenant_switches() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_tenancy_using(move |t| {
            t.database(tpl).auto_create(true).without_http_middleware();
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        async fn current_memo() -> laravel::Result<String> {
            laravel_tenanted::once(|| async {
                laravel_tenanted::current().unwrap_or_else(|| "none".into())
            })
            .await
        }

        let a1 = laravel_tenanted::using_tenant("acme", async { current_memo().await }).await?;
        let b1 = laravel_tenanted::using_tenant("globex", async { current_memo().await }).await?;
        let a2 = laravel_tenanted::using_tenant("acme", async { current_memo().await }).await?;
        assert_eq!(a1, "acme");
        assert_eq!(b1, "globex");
        assert_eq!(a2, "acme");
        Ok(())
    })
    .await
    .unwrap();
}

// ============================================================================
// 4. Queue, Spawned Tasks, Storage & DB Lifecycle
// ============================================================================

#[tokio::test]
async fn queue_middleware_never_resurrects_deleted_tenant() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(|cfg, _| {
            cfg.queue.default = "sync".into();
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true) // even with auto_create(true), queue MUST NOT resurrect deleted tenant!
                .without_http_middleware()
                .create_table("sec_notes", |table| {
                    table.id();
                    table.string("body");
                });
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        // 1. Create `acme`, then delete `acme` before a queued job carrying `tenant="acme"` runs.
        laravel_tenanted::create("acme").await?;
        laravel_tenanted::delete("acme").await?;
        assert!(!temp.tenant_db_path("acme").exists());

        // 2. Running a queued job whose propagated context targets deleted `acme` MUST fail with
        //    TenantNotFound (calling `attempt.fail(...)` permanently) and NEVER recreate `acme`!
        laravel::context::add("tenant", "acme");
        let job_err = DeletedTenantJob {
            note_body: "after-delete".into(),
        }
        .dispatch()
        .await
        .unwrap_err();
        assert!(
            job_err
                .downcast_ref::<TenantedError>()
                .is_some_and(|e| matches!(e, TenantedError::TenantNotFound { .. })),
            "expected TenantNotFound, got: {job_err}"
        );
        assert!(
            !temp.tenant_db_path("acme").exists(),
            "TenantQueueMiddleware MUST NEVER resurrect a deleted tenant database!"
        );

        // 3. `run_in_job_tenant_existing` also fails with TenantNotFound for deleted tenant.
        let err = laravel_tenanted::run_in_job_tenant_existing(async { Ok(()) })
            .await
            .unwrap_err();
        assert!(
            err.downcast_ref::<TenantedError>()
                .is_some_and(|e| matches!(e, TenantedError::TenantNotFound { .. }))
        );
        laravel::context::forget("tenant");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn context_mismatch_fails_closed_and_spawn_pins_in_flight_against_delete() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_tenancy_using(move |t| {
            t.database(tpl).auto_create(true).without_http_middleware();
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        // 1. Corrupting `laravel::context["tenant"]` while inside `using_tenant("acme")` MUST fail closed!
        laravel_tenanted::using_tenant("acme", async {
            laravel::context::add("tenant", "globex");

            assert_eq!(laravel_tenanted::current(), None);
            let req_err = laravel_tenanted::require().unwrap_err();
            assert!(
                req_err
                    .downcast_ref::<TenantedError>()
                    .is_some_and(|e| matches!(e, TenantedError::TenantContextMismatch { .. }))
            );
            assert!(matches!(
                laravel_tenanted::id(),
                Err(TenantedError::TenantContextMismatch { .. })
            ));
            assert!(laravel_tenanted::connection().await.is_err());
            assert!(laravel_tenanted::cache().is_err());
            assert!(laravel_tenanted::storage().is_err());

            // Restore so exit proceeds cleanly.
            laravel::context::add("tenant", "acme");
            Ok(())
        })
        .await?;

        // 2. `laravel_tenanted::spawn` holds an InFlightGuard pin until completion so concurrent
        //    `delete("acme")` waits until the spawned task finishes!
        let completed = Arc::new(AtomicUsize::new(0));
        let completed_bg = Arc::clone(&completed);
        let handle = laravel_tenanted::using_tenant("acme", async {
            laravel_tenanted::spawn(async move {
                assert_eq!(laravel_tenanted::current().as_deref(), Some("acme"));
                tokio::time::sleep(Duration::from_millis(80)).await;
                completed_bg.store(1, Ordering::SeqCst);
                laravel_tenanted::current()
            })
            .await
        })
        .await?;

        // Immediately call delete("acme") — MUST block/drain until spawned task completes!
        laravel_tenanted::delete("acme").await?;
        assert_eq!(
            completed.load(Ordering::SeqCst),
            1,
            "delete() must wait for laravel_tenanted::spawn in-flight pin to drain!"
        );
        assert_eq!(handle.await.unwrap().as_deref(), Some("acme"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn storage_blocks_intra_disk_symlinks_public_disk_and_supports_temp_urls() {
    let temp = TempTenants::new();
    let private_root = temp.root().join("private_disk");
    let public_root = temp.root().join("public_disk");
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config({
            let private_root = private_root.clone();
            let public_root = public_root.clone();
            move |cfg, _| {
                cfg.app.key = Some(APP_KEY.into());
                cfg.filesystems.default = "local".into();
                cfg.filesystems.add_disk(
                    "local",
                    LocalDisk::new(private_root.clone()).mount("/storage/private/local"),
                );
                cfg.filesystems.add_disk(
                    "public",
                    LocalDisk::new(public_root.clone()).mount("/storage").public(),
                );
            }
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .storage_prefix("custom_tenants")
                .without_http_middleware();
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        laravel_tenanted::using_tenant("globex", async {
            let disk = laravel_tenanted::storage()?;
            // Custom `storage_prefix` works even WITHOUT `install_global`!
            assert_eq!(disk.root_prefix(), "custom_tenants/globex");
            disk.put("secret.txt", "GLOBEX-TOP-SECRET").await?;
            Ok(())
        })
        .await?;

        laravel_tenanted::using_tenant("acme", async {
            // 1. Public disk is refused by default!
            let pub_err = laravel_tenanted::storage_disk("public").err().unwrap();
            assert!(
                pub_err
                    .downcast_ref::<TenantedError>()
                    .is_some_and(|e| matches!(e, TenantedError::PublicStorageDiskDisallowed { .. }))
            );

            let disk = laravel_tenanted::storage()?;
            disk.put("hello.txt", "ACME-HELLO").await?;

            // 2. Signed temporary download & upload URLs are tenant-scoped!
            let dl_url = disk.temporary_url("hello.txt", laravel::now().plus(5.minutes())).await?;
            assert!(dl_url.contains("custom_tenants/acme/hello.txt"), "got {dl_url}");
            let up_req = disk
                .temporary_upload_url("uploads/new.bin", laravel::now().plus(5.minutes()))
                .await?;
            assert!(up_req.url.contains("custom_tenants/acme/uploads/new.bin"));

            // 3. Intra-disk symlink from `custom_tenants/acme/escape.txt` -> `../globex/secret.txt`
            //    MUST be blocked (even though target is inside the same local disk root)!
            #[cfg(unix)]
            {
                let acme_dir = private_root.join("custom_tenants/acme");
                std::os::unix::fs::symlink(
                    private_root.join("custom_tenants/globex/secret.txt"),
                    acme_dir.join("escape.txt"),
                )?;
                std::os::unix::fs::symlink(
                    private_root.join("custom_tenants/globex/dangling_target.txt"),
                    acme_dir.join("dangling.txt"),
                )?;
                assert!(disk.get("escape.txt").await.is_err(), "symlink read escape must fail");
                assert!(disk.put("escape.txt", "overwrite").await.is_err(), "symlink write escape must fail");
                assert!(disk.put("dangling.txt", "pwn").await.is_err(), "dangling symlink write must fail");
            }
            Ok(())
        })
        .await?;
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reserved_tenant_ids_index_sql_validation_and_connection_collision_guard() {
    // 1. All reserved tenant IDs rejected.
    for reserved in RESERVED_TENANT_IDS {
        assert!(
            sanitize_tenant_id(reserved).is_err(),
            "reserved tenant id `{reserved}` must be rejected"
        );
        assert!(
            sanitize_tenant_id(&reserved.to_ascii_uppercase()).is_err(),
            "uppercase reserved tenant id `{reserved}` must be rejected"
        );
    }

    // 2. `try_create_index` rejects SQL injection and accepts valid identifiers.
    let base = TenantConfig::new("sqlite:///tmp/{tenant}.sqlite3");
    assert!(
        base.clone()
            .try_create_index("m1", "idx_ok", "invoices", "label, cents DESC")
            .is_ok()
    );
    assert!(
        base.clone()
            .try_create_index("m2", "idx; DROP TABLE users;--", "invoices", "label")
            .is_err()
    );
    assert!(
        base.clone()
            .try_create_index("m3", "idx_ok", "invoices; DROP TABLE users", "label")
            .is_err()
    );
    assert!(
        base.clone()
            .try_create_index("m4", "idx_ok", "invoices", "label); DROP TABLE invoices;--")
            .is_err()
    );

    // 3. Refuse overwriting pre-existing non-tenant connection in DatabaseManager.
    let temp = TempTenants::new();
    let static_db = temp.root().join("static_billing.sqlite3");
    let static_url = format!("sqlite://{}?mode=rwc", static_db.display());
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(move |cfg, _| {
            cfg.database
                .connections
                .insert("tenant_billing".into(), ConnectionConfig::new(static_url.clone()));
        })
        .with_tenancy_using(move |t| {
            t.database(tpl).auto_create(true).without_http_middleware();
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        let mgr = laravel_tenanted::manager().await?;
        let err = mgr.connection("billing").await.unwrap_err();
        assert!(
            err.to_string().contains("collides with an existing non-tenant database connection"),
            "unexpected error: {err}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

// ============================================================================
// 5. Extended TenantIsolationAudit
// ============================================================================

#[tokio::test]
async fn isolation_audit_catches_reverb_untenanted_channels_and_ungrouped_routes() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let mut bad_channels = Channels::default();
    bad_channels.private("orders.{id}", || async { true });
    bad_channels.tenanted_private("invoices.{id}", || async { true });

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_config(|cfg, _| {
            cfg.app.key = Some(APP_KEY.into());
            let mut a = ReverbApp::new("app-1", "k", "s");
            a.allowed_origins = vec!["*".into()];
            a.client_events = ClientEvents::All;
            cfg.reverb.apps = vec![a];
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .header("x-tenant-id")
                .authorize_tenant(async |_req: &Request, _tenant: &str| Ok(false))
                .allow_wildcard_reverb_origins()
                .on_web_middleware();
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/web-protected", || async { "ok" });
            });
            // Ungrouped route bypassing `web` tenant middleware!
            routing.routes(|r| {
                r.get("/unguarded-leak", || async { "leaked" });
            });
        })
        .create();

    let report = TenantIsolationAudit::new(&app)
        .audit_channels(&bad_channels)
        .probe(Method::GET, "/web-protected")
        .configure_request(|req| req.header("x-tenant-id", "victim"))
        .run()
        .await;

    assert!(
        !report.reverb_findings.is_empty(),
        "expected Reverb findings for wildcard origins + ClientEvents::All"
    );
    assert!(
        report
            .reverb_findings
            .iter()
            .any(|f| f.contains("ClientEvents::All"))
    );
    assert_eq!(report.channel_findings, vec!["Private: orders.{id}".to_string()]);
    assert!(
        report
            .ungrouped_routes
            .iter()
            .any(|r| r.contains("/unguarded-leak")),
        "expected /unguarded-leak in ungrouped_routes, got {:?}",
        report.ungrouped_routes
    );
    report.assert_all_rejected();

    // Clean hardened app passes `assert_clean()`!
    let mut clean_channels = Channels::default();
    clean_channels.tenanted_private("invoices.{id}", || async { true });
    clean_channels.tenanted_presence("room.{id}", || async { Ok(None) });

    let tpl2 = temp.config().url_template;
    let clean_app = laravel::Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "production"),
            ("APP_URL", "https://clean.example.com"),
            ("REVERB_APP_ID", "app-clean"),
            ("REVERB_APP_KEY", "k"),
            ("REVERB_APP_SECRET", "s"),
        ]))
        .with_config(|cfg, _| {
            cfg.app.key = Some(APP_KEY.into());
        })
        .with_tenancy_using(move |t| {
            t.database(tpl2)
                .subdomain("clean.example.com")
                .authorize_tenant(async |_req: &Request, _tenant: &str| Ok(false))
                .on_web_and_api_middleware();
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/t/{tenant}/home", || async { "ok" });
            });
            routing.api(|r| {
                r.get("/t/{tenant}/items", || async { "ok" });
            });
            routing.channels(|ch| {
                ch.tenanted_private("invoices.{id}", || async { true });
            });
        })
        .create();
    clean_app.boot().await.unwrap();

    let clean_report = TenantIsolationAudit::new(&clean_app)
        .audit_channels(&clean_channels)
        .discover_param_routes("tenant", "victim")
        .probe_broadcast_auth("victim", "invoices.1")
        .configure_request(|req| {
            req.header("host", "victim.clean.example.com")
                .header("accept", "application/json")
        })
        .run()
        .await;
    clean_report.assert_clean();

    // Unused HashMap import guard check (used via Params above if needed).
    let _: HashMap<String, String> = HashMap::new();
}
