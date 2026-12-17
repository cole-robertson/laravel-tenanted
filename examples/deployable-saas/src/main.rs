use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use laravel::config::database::ConnectionConfig;
use laravel::config::filesystems::LocalDisk;
use laravel::container::{Container, Inject, Registrar};
use laravel::event::Event;
use laravel::foundation::ServiceProvider;
use laravel::http::{Json, Response, StatusCode};
use laravel::model::{create, model};
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::routing::Params;
use laravel::time::ToSpan;
use laravel::validation::Valid;
use laravel_tenanted::{
    Tenant, TenantCreated, TenantDeleted, TenantEntered, TenantEvicted, TenantExited,
    TenantMigrated, TenantQueueMiddleware, TenantedError, WithTenancy,
};
use serde::{Deserialize, Serialize};

const UI_HTML: &str = include_str!("ui.html");

/// Tenanted model — no connection attribute needed! Automatically routes to the active tenant's DB.
#[model]
pub struct Invoice {
    pub id: i64,
    pub label: String,
    pub cents: i64,
    pub receipt_sent: i64,
}

/// Central (shared) model — always queries the `"central"` database, inside or outside a tenant!
#[model(connection = "central")]
pub struct BillingPlan {
    pub id: i64,
    pub name: String,
    pub price_cents: i64,
}

/// Validated input — `unique(Invoice::label)` is automatically scoped per tenant!
#[laravel::input(fills = Invoice)]
#[validate(anyone)]
pub struct CreateInvoice {
    #[validate(required, unique(Invoice::label))]
    pub label: String,
    #[validate(required)]
    pub cents: i64,
}

/// Background job — automatically receives the dispatching tenant via `laravel::context`!
#[derive(Queueable)]
pub struct SendInvoiceReceipt {
    pub invoice_id: i64,
}

#[job(unique)]
impl SendInvoiceReceipt {
    fn unique_id(&self) -> String {
        self.invoice_id.to_string()
    }

    fn middleware(&self) -> impl IntoMiddleware {
        TenantQueueMiddleware::required()
    }

    async fn handle(self) -> laravel::Result<()> {
        Invoice::query()
            .filter(Invoice::id.eq(self.invoice_id))
            .update()
            .receipt_sent(1)
            .await?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
struct EventEntry {
    kind: &'static str,
    detail: String,
    ts_ms: u64,
}

#[derive(Default)]
struct EventLog(Mutex<VecDeque<EventEntry>>);

impl EventLog {
    fn push(&self, kind: &'static str, detail: impl Into<String>) {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut q = self.0.lock().unwrap();
        q.push_front(EventEntry {
            kind,
            detail: detail.into(),
            ts_ms,
        });
        while q.len() > 80 {
            q.pop_back();
        }
    }

    fn recent(&self) -> Vec<EventEntry> {
        self.0.lock().unwrap().iter().cloned().collect()
    }
}

#[laravel::input]
#[validate(anyone)]
struct CreateTenantReq {
    #[validate(required)]
    tenant: String,
}

#[laravel::input]
#[validate(anyone)]
struct SetCacheReq {
    #[validate(required)]
    value: String,
}

#[laravel::input]
#[validate(anyone)]
struct PutFileReq {
    #[validate(required)]
    path: String,
    #[validate(required)]
    content: String,
}

#[derive(Deserialize)]
struct FilePathParam {
    name: String,
}

#[derive(Deserialize)]
struct SlugParam {
    slug: String,
}

/// Boots the central `billing_plans` schema and seeds two demo tenants (`acme`, `globex`) if empty.
struct DemoBootstrapProvider;

impl ServiceProvider for DemoBootstrapProvider {
    fn register(&self, _app: &mut Registrar) {}

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let central = laravel::db::connection("central")?;
        if !central.schema().has_table("billing_plans").await? {
            central
                .schema()
                .create("billing_plans", |table| {
                    table.id();
                    table.string("name").unique();
                    table.big_integer("price_cents");
                })
                .await?;

            for (name, price_cents) in [
                ("Starter", 2900i64),
                ("Growth", 9900i64),
                ("Enterprise", 29900i64),
            ] {
                create!(BillingPlan { name, price_cents }).await?;
            }
        }

        let tenants: Arc<laravel_tenanted::TenantManager> = app.resolve().await?;
        if tenants.list_tenants()?.is_empty() {
            for (tid, label, cents) in [
                ("acme", "ACME-001", 4900i64),
                ("globex", "GLOBEX-001", 12900i64),
            ] {
                tenants.create(tid).await?;
                tenants
                    .run(tid, async {
                        create!(Invoice {
                            label,
                            cents,
                            receipt_sent: 0,
                        })
                        .await?;
                        Ok(())
                    })
                    .await?;
            }
        }
        Ok(())
    }
}

fn ensure_sqlite_parent(url: &str) {
    if let Some(rest) = url.strip_prefix("sqlite://") {
        let path = rest.split('?').next().unwrap_or(rest);
        if let Some(parent) = Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
    }
}

fn main() -> ExitCode {
    let central_url = std::env::var("CENTRAL_DATABASE_URL")
        .unwrap_or_else(|_| "sqlite://storage/central.sqlite3?mode=rwc".into());
    ensure_sqlite_parent(&central_url);

    let uploads_root = std::env::var("TENANT_STORAGE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            // Co-locate uploads right beside central.sqlite3 by default!
            central_url
                .strip_prefix("sqlite://")
                .and_then(|rest| rest.split('?').next())
                .and_then(|p| Path::new(p).parent())
                .map(|dir| dir.join("uploads"))
                .unwrap_or_else(|| PathBuf::from("storage/uploads"))
        });
    let _ = std::fs::create_dir_all(&uploads_root);

    let event_log = Arc::new(EventLog::default());
    let log_for_events = Arc::clone(&event_log);
    let log_for_routes = Arc::clone(&event_log);

    laravel::Application::configure()
        .with_config(move |cfg, _| {
            cfg.database.default = "central".into();
            cfg.database
                .connections
                .insert("central".into(), ConnectionConfig::new(central_url.clone()));

            // Tenant-isolated file storage disk (`tenants/{id}/...`).
            cfg.filesystems.default = "uploads".into();
            cfg.filesystems
                .add_disk("uploads", LocalDisk::new(uploads_root.clone()));

            // Sync queue so dispatched jobs execute immediately in this single-process starter.
            cfg.queue.default = "sync".into();
        })
        // Automagic 1-line tenancy: reads TENANT_DATABASE_URL_TEMPLATE, TENANT_BASE_DOMAIN,
        // TENANT_MAX_OPEN, arms fail-closed `require_tenant()`, wires `ResolveTenantMiddleware` +
        // `TrustHosts`, registers `"tenanted"` cache as default, and registers all 5 `tenant:*` commands!
        .with_tenancy_using(|t| {
            // This interactive demo is intentionally public & unauthenticated; authenticated
            // SaaS apps should call `.authorize_tenant(...)` instead of `.allow_public_tenants()`.
            t.central_connection("central")
                .allow_public_tenants()
                .auto_create(false)
                .cleanup_storage_disk("uploads")
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label").unique();
                    table.big_integer("cents");
                    table.big_integer("receipt_sent").default(0);
                });
        })
        .with_providers(|providers| {
            providers.add(DemoBootstrapProvider);
        })
        .with_events(move |events, _| {
            let l = Arc::clone(&log_for_events);
            events.listen(move |ev: Event<TenantCreated>| {
                let l = Arc::clone(&l);
                async move { l.push("TenantCreated", format!("{} ({})", ev.tenant, ev.connection)) }
            });
            let l = Arc::clone(&log_for_events);
            events.listen(move |ev: Event<TenantEntered>| {
                let l = Arc::clone(&l);
                async move { l.push("TenantEntered", ev.tenant.clone()) }
            });
            let l = Arc::clone(&log_for_events);
            events.listen(move |ev: Event<TenantExited>| {
                let l = Arc::clone(&l);
                async move { l.push("TenantExited", ev.tenant.clone()) }
            });
            let l = Arc::clone(&log_for_events);
            events.listen(move |ev: Event<TenantMigrated>| {
                let l = Arc::clone(&l);
                async move {
                    l.push(
                        "TenantMigrated",
                        format!("{}: {}", ev.tenant, ev.applied.join(", ")),
                    )
                }
            });
            let l = Arc::clone(&log_for_events);
            events.listen(move |ev: Event<TenantEvicted>| {
                let l = Arc::clone(&l);
                async move { l.push("TenantEvicted", ev.tenant.clone()) }
            });
            let l = Arc::clone(&log_for_events);
            events.listen(move |ev: Event<TenantDeleted>| {
                let l = Arc::clone(&l);
                async move { l.push("TenantDeleted", ev.tenant.clone()) }
            });
        })
        .with_routing(move |routing, _| {
            let events_ref = Arc::clone(&log_for_routes);
            routing.routes(move |r| {
                // Interactive multi-tenant playground UI
                r.get("/", || async {
                    Response::new(UI_HTML)
                        .with_header("content-type", "text/html; charset=utf-8")
                });

                // Public health check (works with or without a tenant!)
                r.get("/health", |tenant: Option<Tenant>| async move {
                    Json(serde_json::json!({
                        "status": "ok",
                        "tenant": tenant,
                    }))
                });

                // Central overview: discovered tenants, LRU pool stats, central BillingPlans, events
                let ev_overview = Arc::clone(&events_ref);
                r.get(
                    "/api/overview",
                    move |tenants: Inject<laravel_tenanted::TenantManager>| {
                        let ev_overview = Arc::clone(&ev_overview);
                        async move {
                            let discovered = tenants.list_tenants()?;
                            let stats = tenants.stats();
                            let plans = BillingPlan::query()
                                .order_by(BillingPlan::price_cents)
                                .get()
                                .await?;
                            Ok::<_, laravel::Error>(Json(serde_json::json!({
                                "tenants": discovered,
                                "pool": stats,
                                "central_plans": plans,
                                "events": ev_overview.recent(),
                            })))
                        }
                    },
                );

                // Provision a new tenant (409 if already exists, 400 if invalid slug)
                r.post(
                    "/api/tenants",
                    |Valid(req): Valid<CreateTenantReq>| async move {
                        laravel_tenanted::create(&req.tenant).await?;
                        Ok::<_, laravel::Error>((
                            StatusCode::CREATED,
                            Json(serde_json::json!({
                                "created": req.tenant.trim().to_ascii_lowercase()
                            })),
                        ))
                    },
                );

                // Permanently delete a tenant (404 if not found)
                r.delete(
                    "/api/tenants/{slug}",
                    |Params(p): Params<SlugParam>| async move {
                        laravel_tenanted::delete(&p.slug).await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "deleted": p.slug.trim().to_ascii_lowercase()
                        })))
                    },
                );

                // === TENANT-SCOPED ROUTES (100% vanilla laravel-rust!) ===

                // List invoices for the active tenant
                r.get("/api/invoices", |tenant: Tenant| async move {
                    let invoices = Invoice::query().order_by(Invoice::id).get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "invoices": invoices,
                    })))
                });

                // Route Model Binding — automatically scoped to active tenant (404 across tenants!)
                r.get(
                    "/api/invoices/{invoice}",
                    |tenant: Tenant, invoice: Invoice| async move {
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "invoice": invoice,
                        })))
                    },
                );

                // Validated create — `unique(Invoice::label)` is automatically per-tenant,
                // and `.precognitive()` supports live field validation without inserting a row!
                r.post(
                    "/api/invoices",
                    |tenant: Tenant, Valid(input): Valid<CreateInvoice>| async move {
                        let invoice = create!(Invoice {
                            receipt_sent: 0,
                            ..input
                        })
                        .await?;
                        Ok::<_, laravel::Error>((
                            StatusCode::CREATED,
                            Json(serde_json::json!({
                                "tenant": tenant,
                                "invoice": invoice,
                            })),
                        ))
                    },
                )
                .precognitive();

                // Dispatch background job (`TenantQueueMiddleware` restores tenant scope!)
                r.post(
                    "/api/invoices/{invoice}/receipt",
                    |tenant: Tenant, invoice: Invoice| async move {
                        SendInvoiceReceipt {
                            invoice_id: invoice.id,
                        }
                        .dispatch()
                        .await?;
                        let updated = Invoice::find_or_fail(invoice.id).await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "invoice": updated,
                            "job": "SendInvoiceReceipt dispatched via laravel::context",
                        })))
                    },
                );

                // Tenant-scoped cache (`"tenanted"` cache driver — fails closed without a tenant!)
                r.get("/api/cache", |tenant: Tenant| async move {
                    let banner: Option<String> = laravel::cache::get("workspace_banner").await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "key": "workspace_banner",
                        "value": banner,
                    })))
                });

                r.post(
                    "/api/cache",
                    |tenant: Tenant, Valid(req): Valid<SetCacheReq>| async move {
                        laravel::cache::put("workspace_banner", &req.value, 10.minutes()).await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "saved": req.value,
                        })))
                    },
                );

                // Tenant-scoped file storage (`TenantedStorage`: auto-prefixed under `tenants/{id}/`)
                r.get("/api/storage", |tenant: Tenant| async move {
                    let disk = laravel_tenanted::storage()?;
                    let mut paths = disk.all_files("").await.unwrap_or_default();
                    paths.sort();
                    let mut files = Vec::with_capacity(paths.len());
                    for path in paths {
                        let bytes = disk.get(&path).await.unwrap_or_default();
                        let preview = String::from_utf8_lossy(&bytes).to_string();
                        let physical = disk.resolve_path(&path).unwrap_or_default();
                        files.push(serde_json::json!({
                            "path": path,
                            "physical": physical,
                            "size": bytes.len(),
                            "content": preview,
                        }));
                    }
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "prefix": disk.root_prefix(),
                        "files": files,
                    })))
                });

                r.post(
                    "/api/storage",
                    |tenant: Tenant, Valid(req): Valid<PutFileReq>| async move {
                        let disk = laravel_tenanted::storage()?;
                        let physical = match disk.resolve_path(&req.path) {
                            Ok(p) => p,
                            Err(err) => {
                                return Ok::<_, laravel::Error>((
                                    StatusCode::BAD_REQUEST,
                                    Json(serde_json::json!({
                                        "tenant": tenant,
                                        "blocked": true,
                                        "error": err.to_string(),
                                    })),
                                ));
                            }
                        };
                        disk.put(&req.path, req.content.clone()).await?;
                        Ok((
                            StatusCode::CREATED,
                            Json(serde_json::json!({
                                "tenant": tenant,
                                "path": req.path,
                                "physical": physical,
                                "size": req.content.len(),
                            })),
                        ))
                    },
                );

                r.delete(
                    "/api/storage/{name}",
                    |tenant: Tenant, Params(p): Params<FilePathParam>| async move {
                        let disk = laravel_tenanted::storage()?;
                        disk.delete(&p.name).await?;
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "deleted": p.name,
                        })))
                    },
                );

                // 1-click LRU Scale Burst: provisions & queries 20 temporary tenants through the
                // bounded LRU pool so visitors can watch `TenantEvicted` and open/idle states live!
                r.post(
                    "/api/scale-burst",
                    |tenants: Inject<laravel_tenanted::TenantManager>| async move {
                        let t0 = Instant::now();
                        let before_evictions = tenants.stats().total_evictions;
                        let mut created = 0usize;
                        for i in 1..=20 {
                            let slug = format!("burst-{i:02}");
                            if !tenants.exists(&slug)? {
                                tenants.create(&slug).await?;
                                created += 1;
                            }
                            let label = format!("BURST-{i:02}");
                            tenants
                                .run(&slug, async {
                                    if Invoice::query().count().await? == 0 {
                                        create!(Invoice {
                                            label,
                                            cents: (i as i64) * 500,
                                            receipt_sent: 0,
                                        })
                                        .await?;
                                    }
                                    Ok(())
                                })
                                .await?;
                        }
                        let stats = tenants.stats();
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "burst_tenants": 20,
                            "newly_created": created,
                            "elapsed_ms": t0.elapsed().as_millis(),
                            "evictions_triggered": stats.total_evictions.saturating_sub(before_evictions),
                            "pool": stats,
                        })))
                    },
                );

                r.delete(
                    "/api/scale-burst",
                    |tenants: Inject<laravel_tenanted::TenantManager>| async move {
                        let mut deleted = 0usize;
                        for tid in tenants.list_tenants()? {
                            if tid.starts_with("burst-") && tenants.delete(&tid).await.is_ok() {
                                deleted += 1;
                            }
                        }
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "deleted": deleted,
                            "pool": tenants.stats(),
                        })))
                    },
                );

                // Fail-closed safety demo: deliberately runs `Invoice::query()` outside any tenant!
                r.get("/api/fail-closed-check", || async {
                    match Invoice::query().count().await {
                        Ok(n) => Json(serde_json::json!({
                            "blocked": false,
                            "count": n,
                        })),
                        Err(err) => Json(serde_json::json!({
                            "blocked": TenantedError::is_no_tenant(&err),
                            "error": err.to_string(),
                        })),
                    }
                });
            });
        })
        .run()
}
