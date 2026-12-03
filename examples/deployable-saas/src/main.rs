use std::collections::VecDeque;
use std::path::Path;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use laravel::config::cache::StoreConfig;
use laravel::config::database::ConnectionConfig;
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
    ResolveTenantMiddleware, Tenant, TenantConfig, TenantCreated, TenantDeleted, TenantEntered,
    TenantEvicted, TenantMigrated, TenantQueueMiddleware, TenantedError, TenantedServiceProvider,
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

#[job]
impl SendInvoiceReceipt {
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
}

#[derive(Default)]
struct EventLog(Mutex<VecDeque<EventEntry>>);

impl EventLog {
    fn push(&self, kind: &'static str, detail: impl Into<String>) {
        let mut q = self.0.lock().unwrap();
        q.push_front(EventEntry {
            kind,
            detail: detail.into(),
        });
        while q.len() > 25 {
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

    let tenant_template = std::env::var("TENANT_DATABASE_URL_TEMPLATE")
        .unwrap_or_else(|_| "sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc".into());

    let base_domain =
        std::env::var("TENANT_BASE_DOMAIN").unwrap_or_else(|_| "myapp.test".into());

    let max_open: usize = std::env::var("TENANT_MAX_OPEN")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);

    let tenancy_config = TenantConfig::new(tenant_template)
        .central_connection("central")
        .require_tenant()
        .auto_create(false)
        .max_open_tenants(max_open)
        .schema_migration("2026_01_01_000001_create_invoices_table", |tx| {
            Box::pin(async move {
                tx.schema()
                    .create("invoices", |table| {
                        table.id();
                        table.string("label").unique();
                        table.big_integer("cents");
                        table.big_integer("receipt_sent").default(0);
                    })
                    .await
            })
        });

    let event_log = Arc::new(EventLog::default());
    let log_for_events = Arc::clone(&event_log);
    let log_for_routes = Arc::clone(&event_log);

    laravel::Application::configure()
        .with_config(move |cfg, _| {
            cfg.database.default = "central".into();
            cfg.database
                .connections
                .insert("central".into(), ConnectionConfig::new(central_url.clone()));

            // Use the built-in fail-closed `"tenanted"` cache driver!
            cfg.cache.default = "tenanted".into();
            cfg.cache
                .stores
                .insert("tenanted".into(), StoreConfig::custom("tenanted").into());

            // Sync queue so dispatched jobs execute immediately in this single-process starter.
            cfg.queue.default = "sync".into();
        })
        .with_providers(move |providers| {
            providers.add(
                TenantedServiceProvider::new(tenancy_config.clone()).with_middleware(
                    ResolveTenantMiddleware::with_subdomain(base_domain.clone())
                        .ignore_subdomains(["www", "api", "admin"])
                        .optional(),
                ),
            );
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

                // Validated create — `unique(Invoice::label)` is automatically per-tenant!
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
                );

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
