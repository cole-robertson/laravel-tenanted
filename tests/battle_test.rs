//! Production battle-test suite for `laravel-tenanted`:
//!
//! Covers concurrency, LRU eviction under active in-flight load (`max_open_tenants = 1`),
//! thundering-herd cold opens, `create()`/`delete()` TOCTOU races, strictly tenant-scoped cache
//! `flush()` + delete-recreate invalidation + lock isolation, subdomain-over-header anti-spoofing,
//! duplicate header smuggling rejection, deep scope nesting, future cancellation (`tokio::select!`),
//! panic safety, `alter_table`, and transactional rollback isolation.

use std::sync::Arc;
use std::time::Duration;

use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::container::Inject;
use laravel::http::Json;
use laravel::model::{create, model};
use laravel::testing::MakesHttpRequests;
use laravel::time::ToSpan;
use laravel_tenanted::{
    ResolveTenantMiddleware, Tenant, TenantManager, WithTenancy, testing::TempTenants,
};

#[model(table = "battle_items")]
pub struct BattleItem {
    pub id: i64,
    pub label: String,
    pub note: Option<String>,
}

#[model(table = "central_audit", connection = "central")]
pub struct CentralAudit {
    pub id: i64,
    pub message: String,
}

fn build_battle_app(
    tenants: &TempTenants,
    max_open: usize,
    auto_create: bool,
) -> laravel::Application {
    let central_db = tenants.root().join("central.sqlite3");
    let central_url = format!("sqlite://{}?mode=rwc", central_db.display());
    let tpl = tenants.config().url_template;

    laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(move |cfg, _| {
            cfg.database.default = "central".into();
            cfg.database.connections.insert(
                "central".into(),
                ConnectionConfig::new(central_url.clone()).max_connections(4),
            );
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .central_connection("central")
                .subdomain("battle.test")
                .allow_public_tenants()
                .auto_create(auto_create)
                .max_open_tenants(max_open)
                .max_connections_per_tenant(4)
                .create_table("battle_items", |table| {
                    table.id();
                    table.string("label").unique();
                })
                .alter_table(
                    "2026_12_03_000002_add_note_to_battle_items",
                    "battle_items",
                    |table| {
                        table.string("note").nullable();
                    },
                );
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/whoami", |tenant: Tenant| async move {
                    let count = BattleItem::query().count().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant.into_inner(),
                        "count": count,
                    })))
                });
            });
        })
        .create()
}

#[tokio::test]
async fn lru_eviction_never_breaks_in_flight_requests_even_with_cap_one() {
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 1, true);

    app.scope(async || {
        let mgr: Arc<TenantManager> = laravel::resolve::<TenantManager>().await.unwrap().into();

        // Spawn 12 concurrent tenants against `max_open_tenants(1)` with deliberate async yields
        // inside each tenant scope so multiple tenants overlap in-flight simultaneously.
        let mut handles = Vec::new();
        for idx in 0..12 {
            let tid = format!("tenant-{idx:02}");
            let handle = laravel::task::spawn(async move {
                laravel_tenanted::using_tenant(&tid, async {
                    let label = format!("ITEM-{tid}");
                    let note = format!("note-for-{tid}");
                    create!(BattleItem {
                        label: label.clone(),
                        note: Some(note.clone()),
                    })
                    .await?;

                    // Yield while other tenants open & compete for the single LRU slot!
                    tokio::time::sleep(Duration::from_millis(15)).await;

                    let items: Vec<BattleItem> = BattleItem::query().get().await?;
                    assert_eq!(items.len(), 1, "cross-tenant leak or lost write in {tid}");
                    assert_eq!(items[0].label, label);
                    assert_eq!(items[0].note.as_deref(), Some(note.as_str()));

                    // Second write after yield confirms connection remained valid throughout!
                    let label2 = format!("ITEM2-{tid}");
                    create!(BattleItem {
                        label: label2,
                        note: None::<&str>,
                    })
                    .await?;
                    assert_eq!(BattleItem::query().count().await?, 2);
                    Ok::<_, laravel::Error>(tid.clone())
                })
                .await
            });
            handles.push(handle);
        }

        for h in handles {
            let res = h.await.expect("task should not panic");
            assert!(
                res.is_ok(),
                "in-flight tenant scope must never break under LRU eviction: {res:?}"
            );
        }

        // Once all 12 finish, LRU cap of 1 must be strictly enforced with >= 11 evictions!
        let stats = mgr.stats();
        assert!(
            stats.open_tenants <= 1,
            "expected open_tenants <= 1 after all requests finished, got {stats:?}"
        );
        assert!(
            stats.total_evictions >= 11,
            "expected >= 11 LRU evictions across 12 tenants with cap=1, got {stats:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn thundering_herd_cold_open_and_duplicate_create_delete_races() {
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 16, false);

    app.scope(async || {
        let mgr: Arc<TenantManager> = laravel::resolve::<TenantManager>().await.unwrap().into();

        // 1. 16 concurrent `create("race-co")` calls -> EXACTLY 1 Ok, 15 TenantAlreadyExists!
        let barrier = Arc::new(tokio::sync::Barrier::new(16));
        let mut create_handles = Vec::new();
        for _ in 0..16 {
            let b = Arc::clone(&barrier);
            let m = Arc::clone(&mgr);
            create_handles.push(laravel::task::spawn(async move {
                b.wait().await;
                m.create("race-co").await.map(|_| ())
            }));
        }
        let mut ok_count = 0;
        let mut exists_count = 0;
        for h in create_handles {
            match h.await.unwrap() {
                Ok(()) => ok_count += 1,
                Err(e) if e.to_string().contains("already exists") => exists_count += 1,
                Err(other) => panic!("unexpected error in concurrent create race: {other}"),
            }
        }
        assert_eq!(ok_count, 1, "exact 1 winner on duplicate create race");
        assert_eq!(exists_count, 15, "exact 15 TenantAlreadyExists losers");

        // 2. Evict `race-co`, then fire 20 simultaneous cold-open reads/writes against it!
        mgr.evict("race-co").unwrap();
        let herd_barrier = Arc::new(tokio::sync::Barrier::new(20));
        let mut herd_handles = Vec::new();
        for i in 0..20 {
            let b = Arc::clone(&herd_barrier);
            herd_handles.push(laravel::task::spawn(async move {
                b.wait().await;
                laravel_tenanted::using_tenant("race-co", async move {
                    create!(BattleItem {
                        label: format!("HERD-{i:02}"),
                        note: Some("concurrent"),
                    })
                    .await?;
                    Ok::<_, laravel::Error>(())
                })
                .await
            }));
        }
        for h in herd_handles {
            let res = h.await.unwrap();
            assert!(res.is_ok(), "cold-open thundering herd failed: {res:?}");
        }

        // Verify all 20 rows landed and migrations table has exact 2 entries (create + alter)!
        let (items_count, mig_count) = laravel_tenanted::using_tenant("race-co", async {
            let items = BattleItem::query().count().await?;
            let migs = laravel::db::table("migrations").count().await?;
            Ok::<_, laravel::Error>((items, migs))
        })
        .await
        .unwrap();
        assert_eq!(items_count, 20);
        assert_eq!(mig_count, 2);

        // 3. `migrate("ghost")` with `auto_create(false)` must return TenantNotFound, not create a DB!
        let ghost_mig = mgr.migrate("ghost").await;
        assert!(
            ghost_mig.is_err() && ghost_mig.unwrap_err().to_string().contains("does not exist"),
            "migrate on nonexistent tenant with auto_create(false) must fail closed"
        );
        assert!(!mgr.exists("ghost").unwrap());

        // 4. 16 concurrent `delete("race-co")` calls -> EXACTLY 1 Ok, 15 TenantNotFound!
        let del_barrier = Arc::new(tokio::sync::Barrier::new(16));
        let mut del_handles = Vec::new();
        for _ in 0..16 {
            let b = Arc::clone(&del_barrier);
            let m = Arc::clone(&mgr);
            del_handles.push(laravel::task::spawn(async move {
                b.wait().await;
                m.delete("race-co").await
            }));
        }
        let mut del_ok = 0;
        let mut del_404 = 0;
        for h in del_handles {
            match h.await.unwrap() {
                Ok(()) => del_ok += 1,
                Err(e) if e.to_string().contains("does not exist") => del_404 += 1,
                Err(other) => panic!("unexpected error in concurrent delete race: {other}"),
            }
        }
        assert_eq!(del_ok, 1, "exact 1 winner on concurrent delete race");
        assert_eq!(del_404, 15, "exact 15 TenantNotFound losers");
    })
    .await;
}

#[tokio::test]
async fn cache_flush_is_tenant_scoped_fails_closed_and_delete_prevents_resurrection() {
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 8, true);

    app.scope(async || {
        let mgr: Arc<TenantManager> = laravel::resolve::<TenantManager>().await.unwrap().into();

        // Populate both tenants' cache namespaces.
        laravel_tenanted::using_tenant("acme", async {
            laravel::cache::put("banner", "acme-v1", 5.minutes()).await?;
            laravel::cache::put("secret", "acme-secret", 5.minutes()).await?;
            Ok(())
        })
        .await
        .unwrap();

        laravel_tenanted::using_tenant("globex", async {
            laravel::cache::put("banner", "globex-v1", 5.minutes()).await?;
            Ok(())
        })
        .await
        .unwrap();

        // 1. Calling `flush()` outside any tenant scope MUST fail closed (NoTenant) and wipe nothing!
        let outside_flush = laravel::cache::flush().await;
        assert!(
            outside_flush.is_err(),
            "cache::flush() outside a tenant must fail closed"
        );

        // 2. Calling `flush()` inside `acme` MUST wipe ONLY `acme`, never `globex`!
        laravel_tenanted::using_tenant("acme", async {
            laravel::cache::flush().await?;
            let after: Option<String> = laravel::cache::get("banner").await?;
            assert_eq!(after, None, "acme key must be cleared by acme flush");
            Ok(())
        })
        .await
        .unwrap();

        laravel_tenanted::using_tenant("globex", async {
            let intact: Option<String> = laravel::cache::get("banner").await?;
            assert_eq!(
                intact.as_deref(),
                Some("globex-v1"),
                "globex cache must NEVER be wiped by acme flush!"
            );
            Ok(())
        })
        .await
        .unwrap();

        // 3. Atomic lock isolation: same lock name can be held simultaneously by acme AND globex!
        let acme_lock_ok = laravel_tenanted::using_tenant("acme", async {
            let lock = laravel::cache::lock("billing-run", 60.seconds())?;
            let acquired = lock.acquire().await?;
            assert!(acquired, "acme should acquire billing-run lock");

            // While acme holds the lock, globex MUST still be able to acquire its own billing-run lock!
            let globex_acquired = laravel_tenanted::using_tenant("globex", async {
                let g_lock = laravel::cache::lock("billing-run", 60.seconds())?;
                let ok = g_lock.acquire().await?;
                let _ = g_lock.release().await;
                Ok(ok)
            })
            .await?;

            let _ = lock.release().await;
            Ok(globex_acquired)
        })
        .await
        .unwrap();
        assert!(
            acme_lock_ok,
            "globex must acquire its own isolated lock while acme holds same lock name"
        );

        // 4. Delete + recreate MUST invalidate deleted tenant's cache (zero stale resurrection)!
        laravel_tenanted::using_tenant("acme", async {
            laravel::cache::put("banner", "stale-from-deleted-acme", 5.minutes()).await?;
            Ok(())
        })
        .await
        .unwrap();

        mgr.delete("acme").await.unwrap();
        mgr.create("acme").await.unwrap();

        laravel_tenanted::using_tenant("acme", async {
            let revived: Option<String> = laravel::cache::get("banner").await?;
            assert_eq!(
                revived, None,
                "recreated tenant must NEVER resurrect cache values from deleted tenant!"
            );
            Ok(())
        })
        .await
        .unwrap();

        // globex cache STILL untouched!
        laravel_tenanted::using_tenant("globex", async {
            let intact: Option<String> = laravel::cache::get("banner").await?;
            assert_eq!(intact.as_deref(), Some("globex-v1"));
            Ok(())
        })
        .await
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn subdomain_beats_spoofed_header_and_handles_trailing_dot_and_ports() {
    let mw = ResolveTenantMiddleware::with_subdomain("battle.test")
        .ignore_subdomains(["www", "api", "admin"])
        .optional();

    // Subdomain MUST take precedence over spoofed X-Tenant-ID header!
    assert_eq!(
        mw.resolve_from_headers(Some("acme.battle.test"), Some("globex")),
        Some("acme".into())
    );
    assert_eq!(
        mw.resolve_from_headers(Some("ACME.BATTLE.TEST:8980"), Some("globex")),
        Some("acme".into())
    );
    assert_eq!(
        mw.resolve_from_headers(Some("acme.battle.test."), None),
        Some("acme".into())
    );
    assert_eq!(
        mw.resolve_from_headers(Some("acme.battle.test.:8980"), None),
        Some("acme".into())
    );

    // Apex, ignored subdomains, localhost, and IPv6 fall back cleanly to X-Tenant-ID header.
    assert_eq!(
        mw.resolve_from_headers(Some("battle.test"), Some("globex")),
        Some("globex".into())
    );
    assert_eq!(
        mw.resolve_from_headers(Some("api.battle.test"), Some("globex")),
        Some("globex".into())
    );
    assert_eq!(
        mw.resolve_from_headers(Some("[::1]:8980"), Some("globex")),
        Some("globex".into())
    );
    assert_eq!(
        mw.resolve_from_headers(Some("sub.acme.battle.test"), None),
        None
    );

    // End-to-end HTTP anti-spoofing test: Host: acme.battle.test + X-Tenant-ID: globex hits acme!
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 8, true);

    app.scope(async || {
        laravel_tenanted::using_tenant("acme", async {
            create!(BattleItem {
                label: "ACME-ONLY",
                note: None::<&str>,
            })
            .await?;
            Ok(())
        })
        .await
        .unwrap();

        laravel_tenanted::using_tenant("globex", async {
            create!(BattleItem {
                label: "GLOBEX-1",
                note: None::<&str>,
            })
            .await?;
            create!(BattleItem {
                label: "GLOBEX-2",
                note: None::<&str>,
            })
            .await?;
            Ok(())
        })
        .await
        .unwrap();
    })
    .await;

    app.get("http://acme.battle.test/whoami")
        .header("x-tenant-id", "globex")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("count", 1);
}

#[tokio::test]
async fn nested_scopes_cancellation_panic_safety_and_tx_rollback() {
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 1, true);

    app.scope(async || {
        let mgr: Arc<TenantManager> = laravel::resolve::<TenantManager>().await.unwrap().into();

        // Create central table for without_tenant verification.
        laravel_tenanted::without_tenant(async {
            laravel::db::default_connection()?
                .schema()
                .create("central_audit", |table| {
                    table.id();
                    table.string("message");
                })
                .await
        })
        .await
        .unwrap();

        // 1. Deep nesting: acme -> globex -> without_tenant -> globex -> acme.
        laravel_tenanted::using_tenant("acme", async {
            assert_eq!(laravel_tenanted::current().as_deref(), Some("acme"));
            create!(BattleItem {
                label: "OUTER-ACME",
                note: None::<&str>,
            })
            .await?;

            laravel_tenanted::using_tenant("globex", async {
                assert_eq!(laravel_tenanted::current().as_deref(), Some("globex"));
                create!(BattleItem {
                    label: "INNER-GLOBEX",
                    note: None::<&str>,
                })
                .await?;

                laravel_tenanted::without_tenant(async {
                    assert_eq!(laravel_tenanted::current(), None);
                    create!(CentralAudit {
                        message: "from-nested-central",
                    })
                    .await?;
                    Ok(())
                })
                .await?;

                // Globex restored!
                assert_eq!(laravel_tenanted::current().as_deref(), Some("globex"));
                assert_eq!(BattleItem::query().count().await?, 1);
                Ok(())
            })
            .await?;

            // Acme restored!
            assert_eq!(laravel_tenanted::current().as_deref(), Some("acme"));
            let acme_rows: Vec<BattleItem> = BattleItem::query().get().await?;
            assert_eq!(acme_rows.len(), 1);
            assert_eq!(acme_rows[0].label, "OUTER-ACME");
            Ok(())
        })
        .await
        .unwrap();

        // Context completely clean after outer exit.
        assert_eq!(laravel_tenanted::current(), None);

        // 2. Mid-flight future cancellation (`tokio::select!`) must restore context & release pin!
        tokio::select! {
            _ = laravel_tenanted::using_tenant("cancelled-co", async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok::<(), laravel::Error>(())
            }) => unreachable!("sleep should be cancelled"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        assert_eq!(
            laravel_tenanted::current(),
            None,
            "context must be restored after future cancellation"
        );

        // 3. Panic inside `using_tenant` on a spawned task must release its in-flight pin cleanly!
        let panic_join = laravel::task::spawn(async {
            laravel_tenanted::using_tenant("panic-co", async {
                panic!("simulated handler crash");
                #[allow(unreachable_code)]
                Ok::<(), laravel::Error>(())
            })
            .await
        })
        .await;
        assert!(panic_join.is_err(), "spawned task should report panic");

        // Because `max_open_tenants(1)` and both cancelled/panicked pins were released on Drop,
        // opening one fresh tenant must immediately bring `open_tenants` back to 1!
        laravel_tenanted::using_tenant("fresh-co", async {
            // Also verify transactional rollback leaves zero rows in fresh-co:
            let rollback_res: laravel::Result<()> = laravel::db::transaction(async |tx| {
                tx.query("INSERT INTO battle_items (label) VALUES (?)")
                    .bind("ROLLED-BACK")
                    .insert()
                    .await?;
                Err(laravel::Error::msg("force rollback"))
            })
            .await;
            assert!(rollback_res.is_err());
            assert_eq!(BattleItem::query().count().await?, 0);
            Ok(())
        })
        .await
        .unwrap();

        let stats = mgr.stats();
        assert_eq!(
            stats.open_tenants, 1,
            "cancelled and panicked tenants must release their in-flight pins so LRU cap holds: {stats:?}"
        );
        assert_eq!(stats.active_tenant_ids, vec!["fresh-co".to_string()]);
    })
    .await;
}

#[tokio::test]
async fn injected_manager_cache_helper_respects_delete_invalidation() {
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 4, true);

    app.scope(async || {
        let mgr: Inject<TenantManager> = laravel::resolve::<TenantManager>().await.unwrap();

        laravel_tenanted::using_tenant("alpha", async {
            let c = mgr.cache()?;
            c.put("greeting", "hello-alpha", 60.seconds()).await?;
            assert_eq!(
                c.get::<String>("greeting").await?.as_deref(),
                Some("hello-alpha")
            );
            Ok(())
        })
        .await
        .unwrap();

        mgr.delete("alpha").await.unwrap();
        mgr.create("alpha").await.unwrap();

        laravel_tenanted::using_tenant("alpha", async {
            let c = mgr.cache()?;
            assert_eq!(c.get::<String>("greeting").await?, None);
            Ok(())
        })
        .await
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn duplicate_header_smuggling_rejected_and_cache_flush_preserves_active_locks() {
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 4, true);

    // 1a. Subdomain middleware is subdomain-only by default — X-Tenant-ID header on apex/ignored
    //     hosts is NOT accepted unless `.with_header_fallback(...)` is opted in.
    let mw_sub = ResolveTenantMiddleware::with_subdomain("battle.test").optional();
    let spoof_apex = laravel::http::Request::from_http(
        laravel::axum::http::Request::builder()
            .uri("/whoami")
            .header("host", "battle.test")
            .header("x-tenant-id", "victim")
            .body(laravel::axum::body::Body::empty())
            .unwrap(),
    );
    assert_eq!(
        mw_sub.resolve_request(&spoof_apex).unwrap(),
        None,
        "subdomain middleware must ignore spoofed X-Tenant-ID on apex by default"
    );

    // 1b. Host header vs URI :authority mismatch must be rejected (host-smuggling defense).
    let mismatch_req = laravel::http::Request::from_http(
        laravel::axum::http::Request::builder()
            .uri("https://acme.battle.test/whoami")
            .header("host", "globex.battle.test")
            .body(laravel::axum::body::Body::empty())
            .unwrap(),
    );
    assert!(
        mw_sub.resolve_request(&mismatch_req).is_err(),
        "Host vs URI :authority mismatch must be rejected"
    );

    // 1c. Duplicate X-Tenant-ID headers must be rejected when header fallback is enabled,
    //     while HTTP/2 `:authority` resolves subdomain cleanly!
    let mw = ResolveTenantMiddleware::with_subdomain("battle.test")
        .with_header_fallback("x-tenant-id")
        .optional();
    let mut dup_req = laravel::http::Request::from_http(
        laravel::axum::http::Request::builder()
            .uri("/whoami")
            .body(laravel::axum::body::Body::empty())
            .unwrap(),
    );
    dup_req.headers_mut().append(
        laravel::axum::http::header::HeaderName::from_static("x-tenant-id"),
        laravel::axum::http::HeaderValue::from_static("acme"),
    );
    dup_req.headers_mut().append(
        laravel::axum::http::header::HeaderName::from_static("x-tenant-id"),
        laravel::axum::http::HeaderValue::from_static("globex"),
    );
    assert!(
        mw.resolve_request(&dup_req).is_err(),
        "duplicate X-Tenant-ID headers must be rejected"
    );

    let h2_req = laravel::http::Request::from_http(
        laravel::axum::http::Request::builder()
            .uri("https://acme.battle.test/whoami")
            .body(laravel::axum::body::Body::empty())
            .unwrap(),
    );
    assert_eq!(
        mw.resolve_request(&h2_req).unwrap(),
        Some("acme".into()),
        "HTTP/2 :authority fallback should resolve subdomain"
    );

    // 2. Flushing cache keys inside a tenant must NOT wipe an active atomic lock in that tenant!
    app.scope(async || {
        laravel_tenanted::using_tenant("acme", async {
            laravel::cache::put("k", "v", 60.seconds()).await?;
            let lock = laravel::cache::lock("critical-job", 60.seconds())?;
            assert!(lock.acquire().await?, "initial lock acquire");

            laravel::cache::flush().await?;
            assert_eq!(
                laravel::cache::get::<String>("k").await?,
                None,
                "cache key must be flushed"
            );

            // Second lock attempt on same name MUST still fail because the first lock is held!
            let contender = laravel::cache::lock("critical-job", 60.seconds())?;
            assert!(
                !contender.acquire().await?,
                "cache::flush() must NEVER break an active atomic lock"
            );

            let _ = lock.release().await;
            Ok(())
        })
        .await
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn tenanted_storage_isolates_files_blocks_traversal_and_cleans_up_on_delete() {
    let tmp = TempTenants::new();
    let storage_root = tmp.root().join("disk_uploads");
    let tpl = tmp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(move |cfg, _| {
            cfg.filesystems.default = "uploads".into();
            cfg.filesystems.add_disk(
                "uploads",
                laravel::config::filesystems::LocalDisk::new(storage_root.clone()),
            );
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .without_http_middleware()
                .cleanup_storage_disk("uploads")
                .create_table("battle_items", |table| {
                    table.id();
                    table.string("label").unique();
                });
        })
        .create();

    app.scope(async || {
        let mgr: Inject<TenantManager> = laravel::resolve::<TenantManager>().await.unwrap();

        // 1. Calling `storage()` outside any tenant scope MUST fail closed with NoTenant!
        assert!(
            laravel_tenanted::storage().is_err(),
            "storage() outside a tenant must fail closed"
        );

        // 2. Both tenants write the EXACT same relative path `avatars/logo.txt` without colliding!
        laravel_tenanted::using_tenant("acme", async {
            let disk = laravel_tenanted::storage()?;
            disk.put("avatars/logo.txt", "ACME-SECRET-FILE").await?;
            disk.put("exports/q1.json", r#"{"ok":true}"#).await?;

            // Path traversal attempts MUST be strictly rejected!
            assert!(disk.get("../globex/avatars/logo.txt").await.is_err());
            assert!(disk.put("../../evil.txt", "nope").await.is_err());
            assert!(disk.get("avatars\\..\\globex\\logo.txt").await.is_err());

            // `all_files("")` returns clean tenant-relative paths (prefix stripped)!
            let mut files = disk.all_files("").await?;
            files.sort();
            assert_eq!(files, vec!["avatars/logo.txt", "exports/q1.json"]);
            Ok(())
        })
        .await
        .unwrap();

        laravel_tenanted::using_tenant("globex", async {
            let disk = laravel_tenanted::storage()?;
            disk.put("avatars/logo.txt", "GLOBEX-ONLY-FILE").await?;

            // Reads ONLY globex's file, never acme's!
            assert_eq!(disk.get("avatars/logo.txt").await?, "GLOBEX-ONLY-FILE");
            assert!(disk.missing("exports/q1.json").await?);
            assert!(disk.get("../acme/avatars/logo.txt").await.is_err());
            Ok(())
        })
        .await
        .unwrap();

        // 3. Verify physical paths on underlying disk are strictly prefixed under `tenants/{id}/`!
        let raw_disk = laravel::storage::disk("uploads").unwrap();
        assert!(raw_disk.exists("tenants/acme/avatars/logo.txt").await.unwrap());
        assert!(raw_disk.exists("tenants/globex/avatars/logo.txt").await.unwrap());

        // 4. `mgr.delete("acme")` automatically deletes `tenants/acme/` on `cleanup_storage_disk`
        //    while leaving `tenants/globex/` completely untouched!
        mgr.delete("acme").await.unwrap();
        assert!(!raw_disk.exists("tenants/acme/avatars/logo.txt").await.unwrap());
        assert!(raw_disk.exists("tenants/globex/avatars/logo.txt").await.unwrap());
    })
    .await;
}

#[tokio::test]
async fn session_org_switcher_routes_web_requests_to_selected_org() {
    let tmp = TempTenants::new();
    let tpl = tmp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(|cfg, _| {
            cfg.app.key = Some("base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
        })
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .session("active_org")
                .trust_signed_session()
                .create_table("battle_items", |table| {
                    table.id();
                    table.string("label").unique();
                    table.string("note").nullable();
                });
        })
        .with_routing(|routing, _| {
            routing.web(|r| {
                r.get("/csrf", |session: laravel::session::Session| async move {
                    Json(serde_json::json!({ "token": session.token() }))
                });
                r.post(
                    "/orgs/switch/{org}",
                    |params: laravel::routing::Params<std::collections::HashMap<String, String>>,
                     session: laravel::session::Session| async move {
                        let org = params.get("org").cloned().unwrap_or_default();
                        session.put("active_org", &org);
                        Ok::<_, laravel::Error>(Json(serde_json::json!({ "switched_to": org })))
                    },
                );
                r.get("/dashboard", |tenant: Tenant| async move {
                    let items: Vec<BattleItem> = BattleItem::query().get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "org": tenant.into_inner(),
                        "labels": items.into_iter().map(|i| i.label).collect::<Vec<_>>(),
                    })))
                });
            });
        })
        .create();

    app.scope(async || {
        laravel_tenanted::using_tenant("acme", async {
            create!(BattleItem {
                label: "ACME-DASH".to_string(),
                note: None::<&str>,
            })
            .await?;
            Ok(())
        })
        .await
        .unwrap();

        laravel_tenanted::using_tenant("globex", async {
            create!(BattleItem {
                label: "GLOBEX-DASH".to_string(),
                note: None::<&str>,
            })
            .await?;
            Ok(())
        })
        .await
        .unwrap();
    })
    .await;

    let extract_cookies = |headers: &laravel::axum::http::HeaderMap| -> String {
        headers
            .get_all("set-cookie")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .map(|s| s.split(';').next().unwrap_or(s))
            .collect::<Vec<_>>()
            .join("; ")
    };

    // 1. Before selecting an org, `/dashboard` fails closed with 400 MissingTenant.
    app.get("/dashboard")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // 2. Start a real signed Laravel session + switch to `acme`, then query `/dashboard`.
    let csrf_res = app.get("/csrf").header("accept", "application/json").await;
    csrf_res.assert_ok();
    let csrf_token = csrf_res.json()["token"]
        .as_str()
        .unwrap()
        .to_string();
    let cookie0 = extract_cookies(csrf_res.headers());

    let sw1 = app
        .post("/orgs/switch/acme")
        .header("cookie", &cookie0)
        .header("x-csrf-token", &csrf_token)
        .header("accept", "application/json")
        .await;
    sw1.assert_ok().assert_json_path("switched_to", "acme");
    let cookie1 = {
        let c = extract_cookies(sw1.headers());
        if c.is_empty() { cookie0 } else { c }
    };

    app.get("/dashboard")
        .header("cookie", &cookie1)
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("org", "acme")
        .assert_json_path("labels", serde_json::json!(["ACME-DASH"]));

    // 3. Switch the exact same session to `globex` (user or super-admin org switcher!).
    let sw2 = app
        .post("/orgs/switch/globex")
        .header("cookie", &cookie1)
        .header("x-csrf-token", &csrf_token)
        .header("accept", "application/json")
        .await;
    sw2.assert_ok().assert_json_path("switched_to", "globex");
    let cookie2 = {
        let c = extract_cookies(sw2.headers());
        if c.is_empty() { cookie1 } else { c }
    };

    app.get("/dashboard")
        .header("cookie", &cookie2)
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("org", "globex")
        .assert_json_path("labels", serde_json::json!(["GLOBEX-DASH"]));
}

#[tokio::test]
async fn security_regressions_delete_drain_cache_namespaces_and_storage_dir_guard() {
    let tmp = TempTenants::new();
    let app = build_battle_app(&tmp, 4, true);

    app.scope(async || {
        laravel_tenanted::create("alpha").await.unwrap();
        let mgr = laravel_tenanted::manager().await.unwrap();

        // 1. Cache keys named `v1:foo` or `lock:billing` must NEVER collide with flushed keys or locks!
        laravel_tenanted::using_tenant("alpha", async {
            laravel::cache::put("v1:foo", "epoch0-v1-key", 60.seconds()).await?;
            laravel::cache::put("lock:billing", "cache-key-named-lock", 60.seconds()).await?;

            let lock = laravel::cache::lock("billing", 60.seconds())?;
            assert!(
                lock.acquire().await?,
                "cache key named `lock:billing` must not collide with atomic lock `billing`"
            );

            laravel::cache::flush().await?;
            assert_eq!(
                laravel::cache::get::<String>("foo").await?,
                None,
                "post-flush key `foo` must not collide with pre-flush `v1:foo`"
            );
            let _ = lock.release().await;

            // 2. delete_directory("") and delete_directory("/") must fail closed instead of wiping root.
            let disk = laravel_tenanted::storage_disk("local")?;
            disk.put("keep/secret.txt", b"do-not-wipe").await?;
            assert!(
                disk.delete_directory("").await.is_err(),
                "delete_directory(\"\") must be rejected"
            );
            assert!(
                disk.delete_directory("/").await.is_err(),
                "delete_directory(\"/\") must be rejected"
            );
            assert!(
                disk.exists("keep/secret.txt").await?,
                "rejected delete_directory must leave tenant files untouched"
            );
            Ok(())
        })
        .await
        .unwrap();

        // 3. In-flight tenant cannot be evicted mid-request, and `delete()` drains in-flight work
        //    safely before removing the database while blocking new entrants.
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let entered_c = std::sync::Arc::clone(&entered);
        let release_c = std::sync::Arc::clone(&release);
        let mgr_run = std::sync::Arc::clone(&mgr);

        let holder = laravel::task::spawn(async move {
            mgr_run
                .run("alpha", async move {
                    entered_c.notify_one();
                    release_c.notified().await;
                    // Query still succeeds cleanly before delete completes!
                    let n = BattleItem::query().count().await?;
                    Ok::<_, laravel::Error>(n)
                })
                .await
        });

        entered.notified().await;

        // `evict()` while in-flight must return TenantBusy.
        let evict_err = mgr.evict("alpha").unwrap_err();
        assert!(
            matches!(
                evict_err.downcast_ref::<laravel_tenanted::TenantedError>(),
                Some(laravel_tenanted::TenantedError::TenantBusy { .. })
            ),
            "evict() while in-flight must return TenantBusy, got: {evict_err}"
        );

        // Start `delete("alpha")` while holder is still in-flight; release holder shortly after.
        let mgr_del = std::sync::Arc::clone(&mgr);
        let deleter = laravel::task::spawn(async move { mgr_del.delete("alpha").await });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // While deleting, new entrants must be rejected immediately with TenantBusy!
        let entrant_err = mgr.run("alpha", async { Ok(()) }).await.unwrap_err();
        assert!(
            matches!(
                entrant_err.downcast_ref::<laravel_tenanted::TenantedError>(),
                Some(laravel_tenanted::TenantedError::TenantBusy { .. })
            ),
            "new entrant during delete drain must be rejected, got: {entrant_err}"
        );

        release.notify_one();
        assert_eq!(holder.await.unwrap().unwrap(), 0);
        deleter.await.unwrap().unwrap();
        assert!(!mgr.exists("alpha").unwrap());
    })
    .await;
}
