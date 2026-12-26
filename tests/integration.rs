use std::sync::{Arc, Mutex};

use laravel::config::Env;
use laravel::config::cache::StoreConfig;
use laravel::config::database::{ConnectionConfig, Database as DatabaseConfig};
use laravel::db::DatabaseManager;
use laravel::event::Event;
use laravel::http::{Json, Request};
use laravel::model::{create, model};
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::testing::{MakesConsoleRequests, MakesHttpRequests};
use laravel::time::ToSpan;
use laravel::validation::Valid;
use laravel_tenanted::testing::TempTenants;
use laravel_tenanted::{
    ResolveTenantMiddleware, Tenant, TenantConfig, TenantCreated, TenantDeleted, TenantEntered,
    TenantEvicted, TenantExited, TenantManager, TenantMigrated, TenantQueueMiddleware, TenantedError,
    TenantedServiceProvider, WithTenancy,
};

#[model]
pub struct Invoice {
    pub id: i64,
    pub label: String,
    pub cents: i64,
}

#[laravel::input(fills = Invoice)]
#[validate(anyone)]
pub struct CreateInvoiceInput {
    #[validate(required, unique(Invoice::label))]
    pub label: String,
    #[validate(required)]
    pub cents: i64,
}

#[model(connection = "landlord")]
pub struct BillingPlan {
    pub id: i64,
    pub name: String,
}

#[derive(Queueable)]
pub struct RecordAuditInvoice {
    pub label: String,
    pub cents: i64,
}

#[job]
impl RecordAuditInvoice {
    fn middleware(&self) -> impl IntoMiddleware {
        TenantQueueMiddleware::required()
    }

    async fn handle(self) -> laravel::Result<()> {
        // 100% vanilla laravel-rust Model create — automatically targets dispatching tenant!
        create!(Invoice {
            label: self.label,
            cents: self.cents,
        })
        .await?;
        Ok(())
    }
}

fn invoice_config(temp: &TempTenants) -> TenantConfig {
    temp.config()
        .auto_create(true)
        .schema_migration("2026_01_01_000001_create_invoices_table", |tx| {
            Box::pin(async move {
                tx.schema()
                    .create("invoices", |table| {
                        table.id();
                        table.string("label");
                        table.big_integer("cents");
                    })
                    .await
            })
        })
}

#[tokio::test]
async fn native_models_create_fail_closed_landlord_and_task_spawn() {
    let temp = TempTenants::new();
    let landlord_db = temp.root().join("landlord.sqlite3");
    let landlord_url = format!("sqlite://{}?mode=rwc", landlord_db.display());

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(move |cfg, _| {
            cfg.database.default = "landlord".into();
            cfg.database
                .connections
                .insert("landlord".into(), ConnectionConfig::new(landlord_url.clone()));
        })
        .with_providers(|p| {
            p.add(TenantedServiceProvider::new(
                invoice_config(&temp)
                    .landlord_connection("landlord")
                    .require_tenant(),
            ));
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        // Prepare landlord schema explicitly on the `landlord` connection.
        laravel::db::connection("landlord")?
            .schema()
            .create("billing_plans", |t| {
                t.id();
                t.string("name");
            })
            .await?;

        // 1. Fail-closed: vanilla `Invoice::query()` and `db::table("invoices")` outside a tenant
        //    scope MUST error immediately rather than silently querying the landlord DB!
        let err = Invoice::query().get().await.unwrap_err();
        assert!(
            TenantedError::is_no_tenant(&err),
            "expected fail-closed no-tenant error, got: {err}"
        );
        let raw_err = laravel::db::table("invoices").count().await.unwrap_err();
        assert!(TenantedError::is_no_tenant(&raw_err));

        // 2. Landlord model (`#[model(connection = "landlord")]`) STILL works cleanly outside a tenant!
        let pro = create!(BillingPlan { name: "Enterprise" }).await?;
        assert_eq!(pro.name, "Enterprise");

        // 3. Inside `run("acme", ...)`, 100% vanilla `#[model]`, `create!`, `db::table`, `db::transaction`,
        //    and `laravel::task::spawn` automatically hit acme's physical SQLite file!
        laravel_tenanted::run("acme", async {
            assert_eq!(laravel_tenanted::current().as_deref(), Some("acme"));
            assert_eq!(
                laravel::context::get::<String>("tenant").as_deref(),
                Some("acme")
            );

            let inv = create!(Invoice {
                label: "ACME-001",
                cents: 5000,
            })
            .await?;
            assert_eq!(inv.label, "ACME-001");

            // Nested `landlord(...)` temporarily switches to landlord DB & clears current tenant,
            // then restores `acme` on exit!
            let plans_count = laravel_tenanted::landlord(async {
                assert_eq!(laravel_tenanted::current(), None);
                assert_eq!(laravel::context::get::<String>("tenant"), None);
                laravel::db::table("billing_plans").count().await
            })
            .await?;
            assert_eq!(plans_count, 1);
            assert_eq!(laravel_tenanted::current().as_deref(), Some("acme"));
            assert_eq!(
                laravel::context::get::<String>("tenant").as_deref(),
                Some("acme")
            );

            // `laravel::task::spawn` inherits both `using_connection` AND `laravel::context`!
            let spawned_tid = laravel::task::spawn(async {
                let tid = laravel_tenanted::current();
                create!(Invoice {
                    label: "ACME-SPAWNED",
                    cents: 2500,
                })
                .await
                .unwrap();
                tid
            })
            .await
            .unwrap();
            assert_eq!(spawned_tid.as_deref(), Some("acme"));

            // Landlord model STILL accessible inside tenant scope!
            let all_plans = BillingPlan::query().get().await?;
            assert_eq!(all_plans.len(), 1);

            Ok(())
        })
        .await?;

        // 4. Write isolated data into `globex` and verify complete physical separation.
        laravel_tenanted::run("globex", async {
            create!(Invoice {
                label: "GLOBEX-001",
                cents: 9900,
            })
            .await?;

            let rows = Invoice::query().get().await?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].label, "GLOBEX-001");
            Ok(())
        })
        .await?;

        // 5. Re-read `acme` and verify it sees its 2 invoices and NEVER `globex`'s row.
        let acme_labels: Vec<String> = laravel_tenanted::run("acme", async {
            let rows = Invoice::query().order_by(Invoice::id).get().await?;
            Ok(rows.into_iter().map(|i| i.label).collect())
        })
        .await?;
        assert_eq!(acme_labels, vec!["ACME-001", "ACME-SPAWNED"]);

        // Context cleaned up on exit!
        assert_eq!(laravel_tenanted::current(), None);
        assert_eq!(laravel::context::get::<String>("tenant"), None);

        // Verify physical separate SQLite files exist on disk.
        assert!(temp.tenant_db_path("acme").is_file());
        assert!(temp.tenant_db_path("globex").is_file());

        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn http_middleware_subdomain_header_typed_errors_and_auto_create_false() {
    let temp = TempTenants::new();

    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_providers(|p| {
            p.add(
                TenantedServiceProvider::new(
                    invoice_config(&temp).require_tenant().auto_create(false),
                )
                .with_middleware(
                    ResolveTenantMiddleware::with_subdomain("rebulk.app")
                        .with_header_fallback("x-tenant-id")
                        .ignore_subdomains(["www", "api"])
                        .allow_public_tenants(),
                ),
            );
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                // Completely vanilla laravel-rust controllers — zero tenancy boilerplate!
                r.get("/invoices", || async {
                    let rows = Invoice::query().order_by(Invoice::id).get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": laravel_tenanted::current(),
                        "count": rows.len(),
                        "labels": rows.iter().map(|i| i.label.clone()).collect::<Vec<_>>(),
                    })))
                });
                r.post("/invoices", |req: Request| async move {
                    let label = req
                        .header("x-label")
                        .unwrap_or("DEFAULT")
                        .to_string();
                    let inv = create!(Invoice { label, cents: 4200 }).await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "id": inv.id,
                        "label": inv.label,
                    })))
                });
            });
        })
        .create();

    // Missing tenant header/subdomain -> 400
    app.get("/invoices")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // Ignored subdomain `www.rebulk.app` -> treated as no tenant -> 400
    app.get("http://www.rebulk.app/invoices")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // Path traversal tenant ID -> 400 (`InvalidTenantId`)
    app.get("/invoices")
        .header("x-tenant-id", "../etc/passwd")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // Unknown tenant when `auto_create(false)` -> 404 (`TenantNotFound`)
    app.get("http://ghost.rebulk.app/invoices")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    // Provision `acme` and `globex` explicitly.
    app.scope(async || -> laravel::Result<()> {
        laravel_tenanted::create("acme").await?;
        laravel_tenanted::create("globex").await?;
        Ok(())
    })
    .await
    .unwrap();

    // Subdomain request to `acme.rebulk.app` writes to acme's DB.
    app.post("http://acme.rebulk.app/invoices")
        .header("x-label", "SUBDOMAIN-ACME")
        .header("accept", "application/json")
        .await
        .assert_ok();

    // Header request for `globex` writes to globex's DB.
    app.post("/invoices")
        .header("x-tenant-id", "globex")
        .header("x-label", "HEADER-GLOBEX")
        .header("accept", "application/json")
        .await
        .assert_ok();

    // Verify complete HTTP tenant isolation!
    app.get("http://acme.rebulk.app/invoices")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("count", 1)
        .assert_json_path("labels.0", "SUBDOMAIN-ACME");

    app.get("/invoices")
        .header("x-tenant-id", "globex")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "globex")
        .assert_json_path("count", 1)
        .assert_json_path("labels.0", "HEADER-GLOBEX");
}

#[tokio::test]
async fn queue_job_auto_propagates_tenant_via_context_and_fails_closed_without_tenant() {
    let temp = TempTenants::new();

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(|cfg, _| {
            cfg.queue.default = "sync".into();
        })
        .with_providers(|p| {
            p.add(TenantedServiceProvider::new(
                invoice_config(&temp).require_tenant(),
            ));
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        // Dispatching a tenant job OUTSIDE a tenant scope MUST fail closed with `NoTenant`!
        let err = RecordAuditInvoice {
            label: "ORPHAN".into(),
            cents: 100,
        }
        .dispatch()
        .await
        .unwrap_err();
        assert!(
            TenantedError::is_no_tenant(&err),
            "expected NoTenant error for untenant-scoped job, got: {err}"
        );

        // Dispatching inside `acme` automatically propagates tenant="acme" via `laravel::context`,
        // and `TenantQueueMiddleware` re-enters `acme` inside the job!
        laravel_tenanted::run("acme", async {
            RecordAuditInvoice {
                label: "QUEUED-FOR-ACME".into(),
                cents: 7777,
            }
            .dispatch()
            .await?;
            Ok(())
        })
        .await?;

        // Verify the job wrote to `acme` and NOT `globex`.
        let acme_rows = laravel_tenanted::run("acme", async {
            Invoice::query().get().await
        })
        .await?;
        assert_eq!(acme_rows.len(), 1);
        assert_eq!(acme_rows[0].label, "QUEUED-FOR-ACME");
        assert_eq!(acme_rows[0].cents, 7777);

        let globex_rows = laravel_tenanted::run("globex", async {
            Invoice::query().get().await
        })
        .await?;
        assert!(globex_rows.is_empty());

        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tenanted_cache_driver_isolates_keys_and_fails_closed() {
    let temp = TempTenants::new();

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_config(|cfg, _| {
            cfg.cache.default = "tenanted".into();
            cfg.cache
                .stores
                .insert("tenanted".into(), StoreConfig::custom("tenanted").into());
        })
        .with_providers(|p| {
            p.add(TenantedServiceProvider::new(invoice_config(&temp)));
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        // Outside any tenant, native `laravel::cache::get` MUST fail closed with `NoTenant`!
        let err = laravel::cache::get::<String>("dashboard").await.unwrap_err();
        assert!(
            TenantedError::is_no_tenant(&err),
            "expected NoTenant on cache outside tenant, got: {err}"
        );

        // Inside `acme`, vanilla `laravel::cache::put` stores under `tenant:acme:dashboard`.
        laravel_tenanted::run("acme", async {
            laravel::cache::put("dashboard", "acme-secret", 5.minutes()).await?;
            assert_eq!(
                laravel::cache::get::<String>("dashboard").await?.as_deref(),
                Some("acme-secret")
            );
            Ok(())
        })
        .await?;

        // Inside `globex`, `dashboard` is completely isolated (no cross-tenant cache bleed!).
        laravel_tenanted::run("globex", async {
            assert_eq!(laravel::cache::get::<String>("dashboard").await?, None);
            laravel::cache::put("dashboard", "globex-secret", 5.minutes()).await?;
            assert_eq!(
                laravel::cache::get::<String>("dashboard").await?.as_deref(),
                Some("globex-secret")
            );
            Ok(())
        })
        .await?;

        // `acme` still has its untouched value.
        laravel_tenanted::run("acme", async {
            assert_eq!(
                laravel::cache::get::<String>("dashboard").await?.as_deref(),
                Some("acme-secret")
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
async fn artisan_commands_lifecycle_events_discovery_and_lru_eviction() {
    let temp = TempTenants::new();
    let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let log_created = Arc::clone(&log);
    let log_entered = Arc::clone(&log);
    let log_exited = Arc::clone(&log);
    let log_migrated = Arc::clone(&log);
    let log_evicted = Arc::clone(&log);

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(|p| {
            p.add(TenantedServiceProvider::new(
                invoice_config(&temp).max_open_tenants(2),
            ));
        })
        .with_events(move |events, _| {
            let l = Arc::clone(&log_created);
            events.listen(move |ev: Event<TenantCreated>| {
                let l = Arc::clone(&l);
                async move { l.lock().unwrap().push(format!("created:{}", ev.tenant)) }
            });
            let l = Arc::clone(&log_entered);
            events.listen(move |ev: Event<TenantEntered>| {
                let l = Arc::clone(&l);
                async move { l.lock().unwrap().push(format!("entered:{}", ev.tenant)) }
            });
            let l = Arc::clone(&log_exited);
            events.listen(move |ev: Event<TenantExited>| {
                let l = Arc::clone(&l);
                async move { l.lock().unwrap().push(format!("exited:{}", ev.tenant)) }
            });
            let l = Arc::clone(&log_migrated);
            events.listen(move |ev: Event<TenantMigrated>| {
                let l = Arc::clone(&l);
                async move {
                    l.lock()
                        .unwrap()
                        .push(format!("migrated:{}:{}", ev.tenant, ev.applied.len()))
                }
            });
            let l = Arc::clone(&log_evicted);
            events.listen(move |ev: Event<TenantEvicted>| {
                let l = Arc::clone(&l);
                async move { l.lock().unwrap().push(format!("evicted:{}", ev.tenant)) }
            });
        })
        .create();

    // 1. Artisan `tenant:create` provisions & migrates `acme` and `globex`, and rejects duplicate!
    app.command("tenant:create acme")
        .await
        .assert_successful()
        .assert_error_output_contains("Created and migrated tenant `acme`");

    app.command("tenant:create globex")
        .await
        .assert_successful();

    app.command("tenant:create acme").await.assert_failed();

    // 2. Creating a 3rd tenant (`stark`) with `max_open_tenants(2)` triggers LRU eviction of `acme`!
    app.command("tenant:create stark")
        .await
        .assert_successful();

    // 3. `tenant:list` discovers all 3 local SQLite tenants and reports pool stats.
    app.command("tenant:list")
        .await
        .assert_successful()
        .assert_output_contains("3 discovered")
        .assert_output_contains("acme")
        .assert_output_contains("globex")
        .assert_output_contains("stark");

    // 4. `tenant:migrate --all` runs cleanly across all discovered tenants.
    app.command("tenant:migrate --all")
        .await
        .assert_successful()
        .assert_error_output_contains("Migrated 3 tenant(s).");

    // 5. `for_each` visits all 3 discovered tenants and writes a row to each.
    app.scope(async || -> laravel::Result<()> {
        laravel_tenanted::for_each(|tid| async move {
            create!(Invoice {
                label: format!("BULK-{tid}"),
                cents: 1000,
            })
            .await?;
            Ok(())
        })
        .await?;

        for tid in ["acme", "globex", "stark"] {
            let count = laravel_tenanted::run(tid, async {
                Invoice::query().count().await
            })
            .await?;
            assert_eq!(count, 1, "tenant {tid} should have 1 invoice");
        }
        Ok(())
    })
    .await
    .unwrap();

    // 6. `tenant:evict --all` closes all open pools cleanly.
    app.command("tenant:evict --all")
        .await
        .assert_successful()
        .assert_error_output_contains("Evicted");

    // 7. Verify all 5 native `laravel::event` lifecycle event types fired!
    let events_seen = log.lock().unwrap().clone();
    assert!(events_seen.iter().any(|e| e == "created:acme"), "events: {events_seen:?}");
    assert!(events_seen.iter().any(|e| e == "migrated:acme:1"), "events: {events_seen:?}");
    assert!(events_seen.iter().any(|e| e == "evicted:acme"), "events: {events_seen:?}");
    assert!(events_seen.iter().any(|e| e == "entered:acme"), "events: {events_seen:?}");
    assert!(events_seen.iter().any(|e| e == "exited:acme"), "events: {events_seen:?}");
}

#[tokio::test]
async fn optional_custom_resolver_transactions_and_tenancy_cache_wrapper() {
    let temp = TempTenants::new();

    // Test custom path/query resolver + `.optional()` + raw SQL `.migration(...)` backwards compat
    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(|p| {
            p.add(
                TenantedServiceProvider::new(
                    temp.config()
                        .auto_create(true)
                        .require_tenant()
                        .migration("CREATE TABLE invoices (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL, cents INTEGER NOT NULL)"),
                )
                .resolve_tenant(|req| req.header("x-custom-workspace").map(|s| s.to_owned()))
                .allow_public_tenants(),
            );
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                // `Option<Tenant>` extractor works on public/marketing/health routes!
                r.get("/public-health", |tenant: Option<Tenant>| async move {
                    Json(serde_json::json!({
                        "status": "ok",
                        "tenant": tenant,
                    }))
                });
                // `Tenant` extractor enforces an active tenant (400 Bad Request if missing)!
                r.get("/workspace-info", |tenant: Tenant| async move {
                    let count = Invoice::query().count().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant.as_str(),
                        "count": count,
                    })))
                });
            });
        })
        .create();

    // Optional middleware + `Option<Tenant>` allows non-tenant public routes cleanly!
    app.get("/public-health")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("status", "ok")
        .assert_json_path("tenant", serde_json::Value::Null);

    // `Option<Tenant>` also extracts `Some("acme")` when a tenant header is present!
    app.get("/public-health")
        .header("x-custom-workspace", "acme")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme");

    // Route with `tenant: Tenant` extractor without a tenant returns `400 Bad Request` (`MissingTenant`)!
    app.get("/workspace-info")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // Custom resolver + `Tenant` extractor routes directly to `acme`'s DB!
    app.get("/workspace-info")
        .header("x-custom-workspace", "acme")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("count", 0);

    // Verify `using_tenant`, `without_tenant`, native `laravel::db::transaction` rollback isolation,
    // and `tenancy::cache()` wrapper!
    app.scope(async || -> laravel::Result<()> {
        // Rolled-back transaction inside `using_tenant("acme", ...)` leaves zero rows.
        let tx_res: laravel::Result<()> = laravel_tenanted::using_tenant("acme", async {
            assert_eq!(
                laravel_tenanted::without_tenant(async { Ok(laravel_tenanted::current()) })
                    .await?,
                None
            );
            assert_eq!(laravel_tenanted::current().as_deref(), Some("acme"));

            laravel::db::transaction(async |_tx| {
                create!(Invoice {
                    label: "ROLLED-BACK",
                    cents: 1234,
                })
                .await?;
                Err::<(), laravel::Error>(laravel::Error::msg("intentional rollback"))
            })
            .await
        })
        .await;
        assert!(tx_res.is_err());

        let count_after_rb = laravel_tenanted::run("acme", async {
            // Also verify `tenancy::cache()` wrapper isolates keys over the default memory store!
            laravel_tenanted::cache()?
                .put("greeting", "hello-acme", 5.minutes())
                .await?;
            assert_eq!(
                laravel_tenanted::cache()?
                    .get::<String>("greeting")
                    .await?
                    .as_deref(),
                Some("hello-acme")
            );
            Invoice::query().count().await
        })
        .await?;
        assert_eq!(count_after_rb, 0);

        // `globex` does NOT see `acme`'s `tenancy::cache()` key!
        laravel_tenanted::run("globex", async {
            assert_eq!(
                laravel_tenanted::cache()?
                    .get::<String>("greeting")
                    .await?,
                None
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
async fn route_model_binding_unique_validation_and_tenant_delete_command() {
    let temp = TempTenants::new();
    let deleted_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let deleted_clone = Arc::clone(&deleted_log);

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(|p| {
            p.add(
                TenantedServiceProvider::new(invoice_config(&temp).require_tenant())
                    .resolve_from_header("x-tenant-id")
                    .allow_public_tenants(),
            );
        })
        .with_events(move |events, _| {
            let l = Arc::clone(&deleted_clone);
            events.listen(move |ev: Event<TenantDeleted>| {
                let l = Arc::clone(&l);
                async move { l.lock().unwrap().push(ev.tenant.clone()) }
            });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                // Native DB `unique(Invoice::label)` validation — scoped automatically per tenant!
                r.post(
                    "/invoices",
                    |_tenant: Tenant, Valid(input): Valid<CreateInvoiceInput>| async move {
                        let inv = create!(Invoice { ..input }).await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "id": inv.id,
                            "label": inv.label,
                            "cents": inv.cents,
                        })))
                    },
                );
                // Native Route Model Binding (`invoice: Invoice`) — queries ONLY active tenant's DB!
                r.get("/invoices/{invoice}", |tenant: Tenant, invoice: Invoice| async move {
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "id": invoice.id,
                        "label": invoice.label,
                    })))
                });
            });
        })
        .create();

    // 1. Create `"INV-001"` in `acme` -> 200 OK (id = 1) and `"INV-002"` -> 200 OK (id = 2).
    app.post("/invoices")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .json(serde_json::json!({ "label": "INV-001", "cents": 5000 }))
        .await
        .assert_ok()
        .assert_json_path("id", 1);

    app.post("/invoices")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .json(serde_json::json!({ "label": "INV-002", "cents": 6000 }))
        .await
        .assert_ok()
        .assert_json_path("id", 2);

    // 2. Duplicate `"INV-001"` in `acme` -> 422 Unprocessable Entity (tenant-scoped uniqueness!).
    app.post("/invoices")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .json(serde_json::json!({ "label": "INV-001", "cents": 9999 }))
        .await
        .assert_status(422);

    // 3. Same label `"INV-001"` in `globex` -> 200 OK (id = 1)! Uniqueness is isolated per tenant!
    app.post("/invoices")
        .header("x-tenant-id", "globex")
        .header("accept", "application/json")
        .json(serde_json::json!({ "label": "INV-001", "cents": 7500 }))
        .await
        .assert_ok()
        .assert_json_path("id", 1);

    // 4. Route Model Binding (`GET /invoices/{invoice}`):
    //    - `acme` sees invoice 2 (`"INV-002"`),
    //    - `globex` requesting invoice 2 gets `404 Not Found` (zero cross-tenant IDOR!).
    app.get("/invoices/2")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("label", "INV-002");

    app.get("/invoices/2")
        .header("x-tenant-id", "globex")
        .header("accept", "application/json")
        .await
        .assert_status(404);

    // 5. Artisan `tenant:delete` refuses without `--force`, succeeds with `--force`, removes files,
    //    and dispatches `TenantDeleted`!
    app.command("tenant:delete globex").await.assert_failed();
    app.command("tenant:delete globex --force")
        .await
        .assert_successful()
        .assert_error_output_contains("Deleted tenant `globex`");

    assert!(!temp.tenant_db_path("globex").exists());
    assert!(temp.tenant_db_path("acme").is_file());
    assert_eq!(deleted_log.lock().unwrap().as_slice(), ["globex"]);
}

#[tokio::test]
async fn automagic_with_tenancy_using_wires_db_cache_middleware_migrations_and_commands() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    // ZERO TenantedServiceProvider, ZERO ResolveTenantMiddleware, ZERO StoreConfig, ZERO Box::pin!
    let app = laravel::Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "testing")]))
        .with_tenancy_using(|t| {
            t.database(tpl)
                .subdomain("saas.test")
                .allow_public_tenants()
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label").unique();
                    table.big_integer("cents");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.get("/health", |tenant: Option<Tenant>| async move {
                    Json(serde_json::json!({ "ok": true, "tenant": tenant }))
                });
                r.post(
                    "/invoices",
                    |tenant: Tenant, Valid(input): Valid<CreateInvoiceInput>| async move {
                        let inv = create!(Invoice { ..input }).await?;
                        laravel::cache::put("last_label", &inv.label, 5.minutes()).await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "label": inv.label,
                        })))
                    },
                );
                r.get("/last-cached", |tenant: Tenant| async move {
                    let val: Option<String> = laravel::cache::get("last_label").await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "last_label": val,
                    })))
                });
            });
        })
        .create();

    // 1. Public route works cleanly with no tenant.
    app.get("/health")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("tenant", serde_json::Value::Null);

    // 2. Subdomain + TrustHosts + create_table + automatic `"tenanted"` cache ALL work out of the box!
    app.post("http://acme.saas.test/invoices")
        .header("accept", "application/json")
        .json(serde_json::json!({ "label": "AUTO-1", "cents": 1500 }))
        .await
        .assert_ok()
        .assert_json_path("tenant", "acme")
        .assert_json_path("label", "AUTO-1");

    app.get("http://acme.saas.test/last-cached")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("last_label", "AUTO-1");

    // 3. `globex` has isolated cache + DB!
    app.get("http://globex.saas.test/last-cached")
        .header("accept", "application/json")
        .await
        .assert_ok()
        .assert_json_path("last_label", serde_json::Value::Null);

    // 4. Fail-closed `require_tenant` is enabled by default!
    app.scope(async || -> laravel::Result<()> {
        let err = Invoice::query().get().await.unwrap_err();
        assert!(TenantedError::is_no_tenant(&err));
        Ok(())
    })
    .await
    .unwrap();

    // 5. Artisan commands auto-registered too!
    app.command("tenant:list")
        .await
        .assert_successful()
        .assert_output_contains("acme");
}

#[tokio::test(flavor = "current_thread")]
async fn list_tenants_async_offloads_lister_to_blocking_pool_for_all_callers() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    let temp = TempTenants::new();
    let tpl = temp.config().url_template;
    let worker_tid = std::thread::current().id();
    let calls = Arc::new(AtomicUsize::new(0));
    let gate: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>> = Arc::new(Mutex::new(None));

    let calls_cb = Arc::clone(&calls);
    let gate_cb = Arc::clone(&gate);

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .without_http_middleware()
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label");
                    table.big_integer("cents");
                })
                .discover_tenants(move || {
                    // Must execute on a Tokio blocking pool thread, NEVER the async worker thread.
                    assert_ne!(
                        std::thread::current().id(),
                        worker_tid,
                        "discover_tenants lister ran synchronously on the Tokio worker thread!"
                    );
                    if let Some(rx) = gate_cb.lock().unwrap().take() {
                        rx.recv_timeout(Duration::from_secs(2))
                            .expect("Tokio worker thread was blocked and could not release gate");
                    }
                    calls_cb.fetch_add(1, Ordering::SeqCst);
                    Ok(vec!["alpha".into(), "beta".into()])
                });
        })
        .create();

    // Helper: arm a oneshot gate that can ONLY be released if the single-threaded Tokio worker
    // remains free to run a concurrent spawned task while the lister is blocking.
    let arm_gate = |gate: &Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>| {
        let (tx, rx) = std::sync::mpsc::channel();
        *gate.lock().unwrap() = Some(rx);
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            let _ = tx.send(());
        });
    };

    // 1. Direct `TenantManager::list_tenants_async()`
    arm_gate(&gate);
    app.scope(async || -> laravel::Result<()> {
        let mgr = laravel_tenanted::manager().await?;
        let discovered = mgr.list_tenants_async().await?;
        assert_eq!(discovered, vec!["alpha", "beta"]);
        Ok(())
    })
    .await
    .unwrap();

    // 2. `TenantManager::migrate_all()`
    arm_gate(&gate);
    app.scope(async || -> laravel::Result<()> {
        let mgr = laravel_tenanted::manager().await?;
        let migrated = mgr.migrate_all().await?;
        assert_eq!(migrated.len(), 2);
        assert_eq!(migrated[0].0, "alpha");
        assert_eq!(migrated[1].0, "beta");
        Ok(())
    })
    .await
    .unwrap();

    // 3. `laravel_tenanted::for_each(...)`
    arm_gate(&gate);
    app.scope(async || -> laravel::Result<()> {
        let visited = Arc::new(Mutex::new(Vec::new()));
        let visited_cb = Arc::clone(&visited);
        laravel_tenanted::for_each(move |tid| {
            let v = Arc::clone(&visited_cb);
            async move {
                v.lock().unwrap().push(tid);
                Ok(())
            }
        })
        .await?;
        assert_eq!(*visited.lock().unwrap(), vec!["alpha", "beta"]);
        Ok(())
    })
    .await
    .unwrap();

    // 4. Artisan `tenant:list`
    arm_gate(&gate);
    app.command("tenant:list")
        .await
        .assert_successful()
        .assert_output_contains("2 discovered")
        .assert_output_contains("alpha")
        .assert_output_contains("beta");

    assert_eq!(calls.load(Ordering::SeqCst), 4);

    // 5. Lister errors propagate cleanly through `list_tenants_async()`.
    let err_temp = TempTenants::new();
    let err_app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(err_temp.config().url_template)
                .without_http_middleware()
                .discover_tenants(|| Err(laravel::Error::msg("s3 list_objects_v2 failed")));
        })
        .create();
    err_app
        .scope(async || -> laravel::Result<()> {
            let err = laravel_tenanted::list().await.unwrap_err();
            assert!(err.to_string().contains("s3 list_objects_v2 failed"), "got: {err}");
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn migrate_all_report_and_continue_on_error_cli_survive_broken_tenant() {
    // Helper to build a v1 app (initial table) and v2 app (adds `notes` column).
    let make_v1 = |tpl: String| {
        laravel::Application::configure()
            .replace_env(Env::default())
            .with_tenancy_using(move |t| {
                t.database(tpl)
                    .without_http_middleware()
                    .create_table("invoices", |table| {
                        table.id();
                        table.string("label");
                        table.big_integer("cents");
                    });
            })
            .create()
    };
    let make_v2 = |tpl: String| {
        laravel::Application::configure()
            .replace_env(Env::default())
            .with_tenancy_using(move |t| {
                t.database(tpl)
                    .without_http_middleware()
                    .create_table("invoices", |table| {
                        table.id();
                        table.string("label");
                        table.big_integer("cents");
                    })
                    .alter_table("2026_04_01_add_notes", "invoices", |table| {
                        table.string("notes").nullable();
                    });
            })
            .create()
    };

    // --- Part A: `TenantManager::migrate_all_report(false)` vs `migrate_all_report(true)` ---
    let temp_a = TempTenants::new();
    let tpl_a = temp_a.config().url_template;
    let app_a1 = make_v1(tpl_a.clone());
    app_a1
        .scope(async || -> laravel::Result<()> {
            for tid in ["alpha", "broken", "zebra"] {
                laravel_tenanted::create(tid).await?;
            }
            // Introduce a conflicting column ONLY in `broken` so the v2 alter_table migration fails.
            laravel_tenanted::using_tenant("broken", async {
                let conn = laravel_tenanted::connection().await?;
                conn.query("ALTER TABLE invoices ADD COLUMN notes TEXT")
                    .statement()
                    .await?;
                Ok(())
            })
            .await?;
            Ok(())
        })
        .await
        .unwrap();

    let app_a2 = make_v2(tpl_a);
    app_a2
        .scope(async || -> laravel::Result<()> {
            let mgr = laravel_tenanted::manager().await?;

            // `continue_on_error = false` stops at `broken` and does NOT touch `zebra`.
            let halt_report = mgr.migrate_all_report(false).await?;
            assert_eq!(halt_report.len(), 2);
            assert_eq!(halt_report[0].0, "alpha");
            assert_eq!(
                halt_report[0].1.as_ref().unwrap(),
                &vec!["2026_04_01_add_notes".to_string()]
            );
            assert_eq!(halt_report[1].0, "broken");
            assert!(halt_report[1].1.is_err());

            // `continue_on_error = true` reports `alpha` up-to-date, `broken` failed, AND migrates `zebra`!
            let fleet_report = mgr.migrate_all_report(true).await?;
            assert_eq!(fleet_report.len(), 3);
            assert_eq!(fleet_report[0].0, "alpha");
            assert!(fleet_report[0].1.as_ref().unwrap().is_empty());
            assert_eq!(fleet_report[1].0, "broken");
            assert!(fleet_report[1].1.is_err());
            assert_eq!(fleet_report[2].0, "zebra");
            assert_eq!(
                fleet_report[2].1.as_ref().unwrap(),
                &vec!["2026_04_01_add_notes".to_string()]
            );

            // Verify `zebra` actually has the new `notes` column.
            let has_notes = laravel_tenanted::using_tenant("zebra", async {
                let conn = laravel_tenanted::connection().await?;
                let rows = conn.query("PRAGMA table_info(invoices)").select().await?;
                Ok(rows.iter().any(|r| {
                    r.try_get::<String>("name")
                        .map(|n| n == "notes")
                        .unwrap_or(false)
                }))
            })
            .await?;
            assert!(has_notes, "expected `zebra` to receive v2 migration");
            Ok(())
        })
        .await
        .unwrap();

    // --- Part B: Artisan `tenant:migrate --all` vs `tenant:migrate --all --continue-on-error` ---
    let temp_b = TempTenants::new();
    let tpl_b = temp_b.config().url_template;
    let app_b1 = make_v1(tpl_b.clone());
    app_b1
        .scope(async || -> laravel::Result<()> {
            for tid in ["alpha", "broken", "zebra"] {
                laravel_tenanted::create(tid).await?;
            }
            laravel_tenanted::using_tenant("broken", async {
                let conn = laravel_tenanted::connection().await?;
                conn.query("ALTER TABLE invoices ADD COLUMN notes TEXT")
                    .statement()
                    .await?;
                Ok(())
            })
            .await?;
            Ok(())
        })
        .await
        .unwrap();

    let app_b2 = make_v2(tpl_b);

    // Without `--continue-on-error`: halts on `broken` (never attempts `zebra`).
    app_b2
        .command("tenant:migrate --all")
        .await
        .assert_failed()
        .assert_output_contains("alpha: applied 2026_04_01_add_notes")
        .assert_error_output_contains("broken: FAILED");

    // With `--continue-on-error`: migrates `zebra` despite `broken` failing, prints full summary,
    // and still returns a non-zero error exit code!
    app_b2
        .command("tenant:migrate --all --continue-on-error")
        .await
        .assert_failed()
        .assert_output_contains("alpha: up to date")
        .assert_error_output_contains("broken: FAILED")
        .assert_output_contains("zebra: applied 2026_04_01_add_notes")
        .assert_error_output_contains("Migrated 2/3 tenant(s); 1 failed (broken)");

    // Confirm `zebra` was upgraded on disk.
    app_b2
        .scope(async || -> laravel::Result<()> {
            let has_notes = laravel_tenanted::using_tenant("zebra", async {
                let conn = laravel_tenanted::connection().await?;
                let rows = conn.query("PRAGMA table_info(invoices)").select().await?;
                Ok(rows.iter().any(|r| {
                    r.try_get::<String>("name")
                        .map(|n| n == "notes")
                        .unwrap_or(false)
                }))
            })
            .await?;
            assert!(has_notes, "expected `zebra` to be migrated via --continue-on-error");
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn create_index_builder_helper_creates_idempotent_covering_index() {
    let temp = TempTenants::new();
    let tpl = temp.config().url_template;

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(tpl)
                .auto_create(true)
                .without_http_middleware()
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label");
                    table.big_integer("cents");
                })
                .create_index(
                    "2026_04_02_000001_idx_invoices_label_cents",
                    "idx_invoices_label_cents",
                    "invoices",
                    "label, cents DESC",
                );
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        laravel_tenanted::create("acme").await?;

        // Verify the index exists in sqlite_master and migration was recorded cleanly.
        let (idx_table, idx_sql, mig_recorded) = laravel_tenanted::using_tenant("acme", async {
            let conn = laravel_tenanted::connection().await?;
            let idx_rows = conn
                .query(
                    "SELECT tbl_name, sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_invoices_label_cents'",
                )
                .select()
                .await?;
            assert_eq!(idx_rows.len(), 1, "expected covering index to exist");
            let tbl: String = idx_rows[0].try_get("tbl_name")?;
            let sql: String = idx_rows[0].try_get("sql")?;

            let mig_rows = conn
                .query(
                    "SELECT migration FROM migrations WHERE migration = '2026_04_02_000001_idx_invoices_label_cents'",
                )
                .select()
                .await?;
            Ok((tbl, sql, mig_rows.len() == 1))
        })
        .await?;

        assert_eq!(idx_table, "invoices");
        assert!(
            idx_sql.contains("label, cents DESC"),
            "unexpected index SQL: {idx_sql}"
        );
        assert!(mig_recorded, "expected create_index migration in `migrations` table");

        // Re-migrating is a no-op.
        let second = laravel_tenanted::migrate("acme").await?;
        assert!(second.is_empty());

        // Even if the index already existed on disk before a new migration name ran,
        // `CREATE INDEX IF NOT EXISTS` succeeds idempotently!
        let existing_idx_temp = TempTenants::new();
        let existing_tpl = existing_idx_temp.config().url_template;
        let app_v1 = laravel::Application::configure()
            .replace_env(Env::default())
            .with_tenancy_using(move |t| {
                t.database(existing_tpl)
                    .without_http_middleware()
                    .create_table("invoices", |table| {
                        table.id();
                        table.string("label");
                        table.big_integer("cents");
                    });
            })
            .create();
        app_v1
            .scope(async || -> laravel::Result<()> {
                laravel_tenanted::create("preexisting").await?;
                laravel_tenanted::using_tenant("preexisting", async {
                    let conn = laravel_tenanted::connection().await?;
                    conn.query("CREATE INDEX idx_invoices_label_cents ON invoices (label, cents DESC)")
                        .statement()
                        .await?;
                    Ok(())
                })
                .await?;
                Ok(())
            })
            .await?;

        let existing_tpl2 = existing_idx_temp.config().url_template;
        let app_v2 = laravel::Application::configure()
            .replace_env(Env::default())
            .with_tenancy_using(move |t| {
                t.database(existing_tpl2)
                    .without_http_middleware()
                    .create_table("invoices", |table| {
                        table.id();
                        table.string("label");
                        table.big_integer("cents");
                    })
                    .create_index(
                        "2026_04_02_000001_idx_invoices_label_cents",
                        "idx_invoices_label_cents",
                        "invoices",
                        "label, cents DESC",
                    );
            })
            .create();
        app_v2
            .scope(async || -> laravel::Result<()> {
                let applied = laravel_tenanted::migrate("preexisting").await?;
                assert_eq!(applied, vec!["2026_04_02_000001_idx_invoices_label_cents"]);
                Ok(())
            })
            .await?;

        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn precognition_validates_tenant_scoped_unique_without_running_handler() {
    let temp = TempTenants::new();
    let cfg = temp.config();

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_tenancy_using(move |t| {
            t.database(cfg.url_template)
                .header("X-Tenant")
                .allow_public_tenants()
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label").unique();
                    table.big_integer("cents");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                r.post(
                    "/invoices",
                    |Valid(input): Valid<CreateInvoiceInput>| async move {
                        let inv = create!(Invoice { ..input }).await?;
                        Ok::<_, laravel::Error>(Json(inv))
                    },
                )
                .precognitive();
            });
        })
        .create();

    app.scope(async || -> laravel::Result<()> {
        laravel_tenanted::create("acme").await?;
        laravel_tenanted::create("globex").await?;
        laravel_tenanted::using_tenant("acme", async {
            create!(Invoice {
                label: "INV-001",
                cents: 1000,
            })
            .await?;
            Ok(())
        })
        .await?;
        Ok(())
    })
    .await
    .unwrap();

    // Duplicate label in acme fails live Precognition check with 422
    app.post("/invoices")
        .header("X-Tenant", "acme")
        .precognitive()
        .header("Precognition-Validate-Only", "label")
        .json(serde_json::json!({ "label": "INV-001", "cents": 0 }))
        .await
        .assert_status(422);

    // Same label in globex succeeds live Precognition check (204 + Precognition-Success: true)
    // WITHOUT executing the handler or inserting a row into globex!
    app.post("/invoices")
        .header("X-Tenant", "globex")
        .precognitive()
        .header("Precognition-Validate-Only", "label")
        .json(serde_json::json!({ "label": "INV-001", "cents": 0 }))
        .await
        .assert_successful_precognition();

    // Confirm handler did not run during precognition
    let globex_count: u64 = app
        .scope(async || {
            laravel_tenanted::using_tenant("globex", async { Invoice::query().count().await }).await
        })
        .await
        .unwrap();
    assert_eq!(globex_count, 0);
}

/// Closing a LiteBucket tenant's last connection throws the database away: the next request downloads
/// all of it, and commits that a bucket outage kept from uploading are lost. So those connections
/// outlive the framework's limits. Local SQLite tenants keep them.
#[tokio::test]
async fn litebucket_tenants_outlive_the_framework_connection_limits() {
    let temp = TempTenants::new();
    let db = Arc::new(DatabaseManager::new(
        &DatabaseConfig::from_env(&Env::default()),
        ".",
    ));
    let limits = |name: &str| {
        let config = db.configuration(name).unwrap();
        (config.idle_timeout.map(|t| t.as_secs()), config.max_lifetime.map(|t| t.as_secs()))
    };
    let litebucket = || {
        let mut config = temp.config();
        config.url_template = "sqlite://tenants/{tenant}/main?mode=rwc&vfs=litebucket".into();
        config
    };

    let hours = |hours: u64| Some(hours * 60 * 60);
    for (tenant, config, expected) in [
        ("local", temp.config(), (Some(10 * 60), Some(30 * 60))),
        ("cloud", litebucket(), (hours(4), hours(24))),
        ("tuned", litebucket().init_sql("PRAGMA foreign_keys = ON"), (hours(4), hours(24))),
    ] {
        let manager = TenantManager::new(Arc::clone(&db), config.auto_create(true));
        manager.connection(tenant).await.unwrap();
        let name = manager.connection_name(tenant).unwrap();
        assert_eq!(limits(&name), expected, "{tenant}");

        // Closed and asked for again.
        manager.evict(tenant).unwrap();
        manager.connection(tenant).await.unwrap();
        assert_eq!(limits(&name), expected, "{tenant} reopened");
    }
}
