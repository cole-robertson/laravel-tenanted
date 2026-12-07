//! Complete runnable multi-tenant SaaS example using `laravel-tenanted` with one-line
//! `.with_tenancy_using(...)` registration.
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

use std::process::ExitCode;

use laravel::http::Json;
use laravel::model::{create, model};
use laravel::validation::Valid;
use laravel_tenanted::{Tenant, WithTenancy};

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
    laravel::Application::configure()
        .with_tenancy_using(|t| {
            // Production apps should call `.authorize_tenant(...)` (or use `.session("active_org")`).
            // This minimal demo opts into public multi-tenant access explicitly.
            t.subdomain("myapp.test")
                .allow_public_tenants()
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label").unique();
                    table.big_integer("cents");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|r| {
                // Public route — works with or without a tenant!
                r.get("/health", |tenant: Option<Tenant>| async move {
                    Json(serde_json::json!({ "status": "ok", "tenant": tenant }))
                });

                // 100% vanilla laravel-rust controllers — automatically scoped to the active tenant!
                r.get("/invoices", |tenant: Tenant| async move {
                    let invoices = Invoice::query().order_by(Invoice::id).get().await?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "tenant": tenant,
                        "invoices": invoices,
                    })))
                });

                r.get(
                    "/invoices/{invoice}",
                    |tenant: Tenant, invoice: Invoice| async move {
                        Ok::<_, laravel::Error>(Json(serde_json::json!({
                            "tenant": tenant,
                            "invoice": invoice,
                        })))
                    },
                );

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
