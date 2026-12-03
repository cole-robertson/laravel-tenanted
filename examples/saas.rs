//! Complete runnable multi-tenant SaaS example using `laravel-tenanted` with local SQLite
//! (swap the URL template for Postgres, MySQL, or `laravel_rust_litevault::tenanted_database_url`
//! with zero controller changes).
//!
//! Run the HTTP server:
//! ```bash
//! cargo run -p laravel-tenanted --example saas -- serve
//! ```
//!
//! Or run built-in tenant Artisan commands:
//! ```bash
//! cargo run -p laravel-tenanted --example saas -- tenant:create acme
//! cargo run -p laravel-tenanted --example saas -- tenant:list
//! ```
//!
//! Try it with curl:
//! ```bash
//! # Public route (no tenant required):
//! curl http://127.0.0.1:8000/health
//!
//! # Create and read isolated tenant invoices via header (or `<tenant>.myapp.test` subdomain):
//! curl -X POST http://127.0.0.1:8000/invoices \
//!   -H "X-Tenant-ID: acme" -H "Content-Type: application/json" \
//!   -d '{"label":"INV-001","cents":5000}'
//!
//! curl http://127.0.0.1:8000/invoices -H "X-Tenant-ID: acme"
//! curl http://127.0.0.1:8000/invoices -H "X-Tenant-ID: globex"
//! ```

use std::process::ExitCode;

use laravel::http::Json;
use laravel::model::{create, model};
use laravel::validation::Valid;
use laravel_tenanted::{
    ResolveTenantMiddleware, Tenant, TenantConfig, TenantedServiceProvider,
};

#[model]
pub struct Invoice {
    pub id: i64,
    pub label: String,
    pub cents: i64,
}

#[laravel::input(fills = Invoice)]
#[validate(anyone)]
pub struct CreateInvoice {
    #[validate(required, unique(Invoice::label))]
    pub label: String,
    #[validate(required)]
    pub cents: i64,
}

fn main() -> ExitCode {
    let config = TenantConfig::new("sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc")
        .require_tenant()
        .max_open_tenants(64)
        .schema_migration("2026_01_01_000001_create_invoices_table", |tx| {
            Box::pin(async move {
                tx.schema()
                    .create("invoices", |table| {
                        table.id();
                        table.string("label").unique();
                        table.big_integer("cents");
                    })
                    .await
            })
        });

    laravel::Application::configure()
        .with_providers(|p| {
            p.add(
                TenantedServiceProvider::new(config).with_middleware(
                    ResolveTenantMiddleware::with_subdomain("myapp.test")
                        .ignore_subdomains(["www", "api"])
                        .optional(),
                ),
            );
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                // Public/marketing route — works with or without a tenant!
                r.get("/health", |tenant: Option<Tenant>| async move {
                    Json(serde_json::json!({
                        "status": "ok",
                        "tenant": tenant,
                    }))
                });

                // 100% vanilla laravel-rust controllers — automatically scoped to the active tenant!
                r.get("/invoices", |tenant: Tenant| async move {
                    let invoices = Invoice::query().order_by(Invoice::id).get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "invoices": invoices,
                    })))
                });

                // Route model binding (`invoice: Invoice`) automatically queries ONLY this tenant's DB!
                r.get(
                    "/invoices/{invoice}",
                    |tenant: Tenant, invoice: Invoice| async move {
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "invoice": invoice,
                        })))
                    },
                );

                // Input validation (`unique(Invoice::label)`) is automatically scoped per tenant!
                r.post(
                    "/invoices",
                    |_tenant: Tenant, Valid(input): Valid<CreateInvoice>| async move {
                        let invoice = create!(Invoice { ..input }).await?;
                        Ok::<_, laravel::Error>(Json(invoice))
                    },
                );
            });
        })
        .run()
}
