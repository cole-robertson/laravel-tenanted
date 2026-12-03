# `laravel-tenanted`

Storage-agnostic **database-per-tenant** support for [`laravel-rust`](https://github.com/laravel/rust-framework) — the idiomatic Rust equivalent of Rails' `activerecord-tenanted`, with **zero external storage dependencies**.

Built natively on `laravel::db::DatabaseManager::using_connection`, `laravel::context`, `laravel::queue::Middleware`, `laravel::cache::Store`, `laravel::event`, `laravel::errors::Status`, and Artisan commands so **completely vanilla `laravel-rust` code** works automatically per tenant across:

- **Plain local SQLite** (`sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc`)
- **PostgreSQL / MySQL** (`postgres://user:pass@host/tenant_{tenant}`)
- **LiteVault S3/R2 SQLite VFS** (`laravel_rust_litevault::tenanted_database_url("tenants/{tenant}/main")`)

## Installation

```toml
# SQLite (default):
laravel-tenanted = "0.1"

# PostgreSQL (without SQLite):
laravel-tenanted = { version = "0.1", default-features = false, features = ["postgres"] }

# MySQL (without SQLite):
laravel-tenanted = { version = "0.1", default-features = false, features = ["mysql"] }
```

## Setup (3 lines)

```rust
use laravel_tenanted::{TenantConfig, TenantedServiceProvider};

let config = TenantConfig::new("sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc")
    .require_tenant() // Fail-closed: errors if any query runs outside a tenant scope!
    .max_open_tenants(64)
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
    });

laravel::Application::configure()
    .with_providers(|p| {
        p.add(TenantedServiceProvider::new(config).resolve_from_subdomain("myapp.com"));
    })
    .create();
```

`TenantedServiceProvider` automatically registers:
- `TenantManager` in the DI container (`Inject<TenantManager>` works everywhere, with complete per-`Application` test isolation)
- `ResolveTenantMiddleware` + automatic `TrustHosts` allowlisting for `<base_domain>` and `*.<base_domain>`
- The `"tenanted"` `laravel::cache` driver (`tenant:{id}:` prefixing, fail-closed outside a tenant)
- Five native Artisan commands: `tenant:create`, `tenant:migrate`, `tenant:list`, `tenant:evict`, and `tenant:delete`

## Writing Application Code (100% Vanilla `laravel-rust`)

Inside any HTTP route (scoped by `ResolveTenantMiddleware`), queued job (scoped by `TenantQueueMiddleware`), or explicit `laravel_tenanted::run("acme", async { ... })`:

```rust
use laravel::model::{create, model};
use laravel::time::ToSpan;
use laravel_tenanted::Tenant;

#[model]
pub struct Invoice {
    pub id: i64,
    pub label: String,
    pub cents: i64,
}

#[model(connection = "central")]
pub struct BillingPlan {
    pub id: i64,
    pub name: String,
}

// `tenant: Tenant` extracts the active tenant (or returns 400 Bad Request if missing).
// Use `tenant: Option<Tenant>` on mixed public/tenant routes!
async fn store(tenant: Tenant) -> laravel::Result<laravel::http::Json<Invoice>> {
    // Automatically hits the active tenant's database!
    let invoice = create!(Invoice { label: format!("{tenant}-INV-1"), cents: 5000 }).await?;

    // Automatically scoped to `tenant:{id}:dashboard` (fails closed outside a tenant)!
    laravel::cache::forget("dashboard").await?;

    // Automatically carries `tenant = "<id>"` via `laravel::context` into queue workers & logs!
    SendInvoiceReceipt { invoice_id: invoice.id }.dispatch().await?;

    // Central (non-tenanted) models keep hitting the central connection seamlessly!
    let _plans = BillingPlan::query().get().await?;

    // Or escape a tenant scope explicitly (sibling of `laravel::model::without_events`):
    // laravel_tenanted::without_tenant(async { ... }).await?;

    Ok(laravel::http::Json(invoice))
}
```

### Queue Jobs

Because `laravel-tenanted` writes the active tenant into `laravel::context`, `laravel::queue` automatically serializes it with every dispatched job. Add `TenantQueueMiddleware::required()` to restore the tenant scope inside the worker (or fail closed with `TenantedError::NoTenant`):

```rust
#[laravel::queue::job]
impl SendInvoiceReceipt {
    fn middleware(&self) -> impl laravel::queue::IntoMiddleware {
        laravel_tenanted::TenantQueueMiddleware::required()
    }

    async fn handle(self) -> laravel::Result<()> {
        let invoice = Invoice::find_or_fail(self.invoice_id).await?;
        Ok(())
    }
}
```

### Fail-Closed Safety & Typed Errors

- **`TenantConfig::require_tenant()`**: Any accidental `Model::query()`, `create!(...)`, `db::table(...)`, or `db::query!(...)` outside a tenant scope fails closed immediately instead of silently writing to the default database.
- **`TenantConfig::auto_create(false)`**: Unknown tenants return `404 Not Found` (`TenantedError::TenantNotFound`) until provisioned via `tenancy::create("acme")` or `artisan tenant:create acme`.
- **Strict InfoSec Tenant ID Validation**: `sanitize_tenant_id` enforces `1..=63` ASCII `[a-z0-9_-]` characters, rejecting path traversal (`..`, `/`, `\`) with `400 Bad Request` (`TenantedError::InvalidTenantId`).

### Artisan Commands

```bash
artisan tenant:create acme
artisan tenant:list
artisan tenant:migrate acme
artisan tenant:migrate --all
artisan tenant:evict --all
artisan tenant:delete acme --force
```

### Lifecycle Events

Listen to native `laravel::event` events (`#[event(at_dispatch)]`):
- `TenantEntered { tenant, connection }`
- `TenantExited { tenant }`
- `TenantCreated { tenant, connection }`
- `TenantMigrated { tenant, applied }`
- `TenantEvicted { tenant }`
- `TenantDeleted { tenant }`

### Runnable Example

```bash
cargo run --example saas -- serve
```
