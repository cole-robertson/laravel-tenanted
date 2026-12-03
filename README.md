# Laravel Tenanted

[![Crates.io](https://img.shields.io/crates/v/laravel-tenanted.svg)](https://crates.io/crates/laravel-tenanted)
[![Docs.rs](https://docs.rs/laravel-tenanted/badge.svg)](https://docs.rs/laravel-tenanted)
[![CI](https://github.com/cole-robertson/laravel-tenanted/actions/workflows/ci.yml/badge.svg)](https://github.com/cole-robertson/laravel-tenanted/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Database-per-tenant multi-tenancy for [Laravel for Rust (`laravel-rust`)](https://github.com/laravel/rust-framework).**

Inspired by Rails' `activerecord-tenanted` and built natively on `laravel-rust`'s own primitives (`DatabaseManager::using_connection`, `laravel::context`, `laravel::queue::Middleware`, `laravel::cache::Store`, `laravel::event`, and `#[derive(Status)]`), `laravel-tenanted` gives every customer their own isolated database while letting you write **100% ordinary `laravel-rust` code**.

- **Zero wrapper boilerplate in controllers & jobs** — vanilla `#[model]`, `create!`, `Model::query()`, `db::table()`, `db::query!()`, `db::transaction()`, Route Model Binding, DB validation (`unique` / `exists`), and `laravel::task::spawn` automatically route to the active tenant's database.
- **Fail-closed by default** — enable `.require_tenant()` so any accidental query outside a tenant scope errors immediately instead of leaking or mutating the wrong database.
- **Storage-agnostic** — works with **local SQLite** (default), **PostgreSQL**, **MySQL**, or **S3/R2-backed SQLite (LiteVault)** by changing a single URL template.
- **Full-stack tenant isolation** — HTTP subdomain/header/custom resolution (with automatic `TrustHosts` & anti-spoofing), `Tenant` & `Option<Tenant>` controller extractors, automatic `laravel::context` propagation to queued jobs & structured logs, tenant-prefixed `"tenanted"` cache & atomic locks, tenant-prefixed file storage (`laravel_tenanted::storage()` / `storage_disk("s3")` with traversal protection), transactional schema migrations, in-flight-pinned LRU pool eviction, lifecycle events, and 5 native Artisan commands.

---

## Installation

```toml
# SQLite (default — ideal for local-first, VPS, Kamal, Fly.io, edge, or LiteVault):
[dependencies]
laravel-tenanted = "0.1"

# PostgreSQL (without compiling SQLite):
[dependencies]
laravel-tenanted = { version = "0.1", default-features = false, features = ["postgres"] }

# MySQL (without compiling SQLite):
[dependencies]
laravel-tenanted = { version = "0.1", default-features = false, features = ["mysql"] }
```

Requires `laravel-rust` `0.1.2+` and Rust `1.99+` (matching `laravel-rust`'s MSRV).

---

## Quick Start (1 Line of Setup)

### 1. Enable Tenancy on `Application::configure()`

Import `laravel_tenanted::WithTenancy` and call `.with_tenancy()` (zero-config from env vars / `APP_URL`) or `.with_tenancy_using(|t| ...)` (exact sibling of `with_routing` and `with_middleware`):

```rust
use std::process::ExitCode;
use laravel_tenanted::WithTenancy;

fn main() -> ExitCode {
    laravel::Application::configure()
        // Zero-config 1-liner: `.with_tenancy()`
        // Or declare your subdomain + schema inline (no Box::pin, no manual cache/provider wiring!):
        .with_tenancy_using(|t| {
            t.subdomain("myapp.com")
                .create_table("invoices", |table| {
                    table.id();
                    table.string("label").unique();
                    table.big_integer("cents");
                });
        })
        .with_routing(|routing, _| {
            routing.routes(|route| {
                route.get("/invoices", list_invoices);
                route.get("/invoices/{invoice}", show_invoice);
                route.post("/invoices", create_invoice);
            });
        })
        .run()
}
```

`.with_tenancy()` / `.with_tenancy_using(...)` automatically wires everything behind the scenes:
- **Env-driven defaults:** reads `TENANT_DATABASE_URL` (defaults to `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc`), `TENANT_BASE_DOMAIN` (or infers from `APP_URL`), `TENANT_AUTO_CREATE` (`false` in production, `true` locally), and `TENANT_MAX_OPEN` (`64`).
- **Fail-closed DB guard:** `require_tenant()` is enabled by default so accidental queries outside a tenant scope error immediately.
- **HTTP resolution + `TrustHosts`:** registers `ResolveTenantMiddleware` (subdomain + `X-Tenant-ID` fallback, ignoring `www`/`api`/`admin`, optional so public routes like `/health` just work) and auto-trusts `myapp.com` & `*.myapp.com`.
- **Tenant-isolated cache:** registers the `"tenanted"` cache driver (`tenant:{id}:` prefixing, fail-closed) and sets it as the default cache store (opt out with `.keep_default_cache()`).
- **DI + Artisan CLI:** binds `TenantManager` (`Inject<TenantManager>`) and registers all 5 commands (`tenant:create`, `tenant:migrate`, `tenant:list`, `tenant:evict`, `tenant:delete`).

### 2. Write Completely Normal `laravel-rust` Code

Inside any HTTP route, everything is **tenanted by default** — no wrappers required:

```rust
use laravel::http::Json;
use laravel::model::{create, model};
use laravel::validation::Valid;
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

#[laravel::input(fills = Invoice)]
#[validate(anyone)]
pub struct CreateInvoice {
    #[validate(required, unique(Invoice::label))] // Scoped per tenant automatically!
    pub label: String,
    #[validate(required)]
    pub cents: i64,
}

// `tenant: Tenant` guarantees an active tenant (400 Bad Request if absent).
async fn list_invoices(tenant: Tenant) -> laravel::Result<Json<serde_json::Value>> {
    let invoices = Invoice::query().order_by(Invoice::id).get().await?;
    Ok(Json(serde_json::json!({ "tenant": tenant, "invoices": invoices })))
}

// Route Model Binding automatically queries ONLY the active tenant's DB (404 across tenants!).
async fn show_invoice(_tenant: Tenant, invoice: Invoice) -> Json<Invoice> {
    Json(invoice)
}

// Validation, create!, cache, and queued jobs are all automatically tenant-scoped.
async fn create_invoice(
    _tenant: Tenant,
    Valid(input): Valid<CreateInvoice>,
) -> laravel::Result<Json<Invoice>> {
    let invoice = create!(Invoice { ..input }).await?;

    // Uses the `"tenanted"` cache driver — isolated to `tenant:{id}:invoice_count`.
    laravel::cache::forget("invoice_count").await?;

    // Automatically carries `tenant` via `laravel::context` into the background worker.
    SendInvoiceReceipt { invoice_id: invoice.id }.dispatch().await?;

    // Models marked `#[model(connection = "central")]` keep querying the central DB.
    let _plans = BillingPlan::query().get().await?;

    Ok(Json(invoice))
}
```

### 3. Background Jobs & CLI

```rust
#[derive(laravel::queue::Queueable)]
pub struct SendInvoiceReceipt {
    pub invoice_id: i64,
}

#[laravel::queue::job]
impl SendInvoiceReceipt {
    fn middleware(&self) -> impl laravel::queue::IntoMiddleware {
        laravel_tenanted::TenantQueueMiddleware::required()
    }

    async fn handle(self) -> laravel::Result<()> {
        // Automatically runs inside the dispatching tenant's DB scope!
        let _invoice = Invoice::find_or_fail(self.invoice_id).await?;
        Ok(())
    }
}
```

```bash
# Built-in Artisan CLI commands
cargo run -- tenant:create acme
cargo run -- tenant:list
cargo run -- tenant:migrate --all
cargo run -- tenant:evict --all
cargo run -- tenant:delete acme --force
```

---

## Choosing a Database Backend

`laravel-tenanted` is completely storage-agnostic — swap backends by changing one URL template:

| Backend | URL Template | Best For |
|---|---|---|
| **Local SQLite** *(default)* | `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc` | Single-box VPS, Kamal, Fly.io volumes, local-first, edge devices |
| **PostgreSQL** | `postgres://user:pass@host/tenant_{tenant}` | Laravel Cloud, managed Postgres clusters, stateless containers |
| **MySQL** | `mysql://user:pass@host/tenant_{tenant}` | Managed MySQL / PlanetScale |
| **LiteVault (S3/R2 SQLite VFS)** | `laravel_rust_litevault::tenanted_database_url("tenants/{tenant}/main")` | Ephemeral containers with SQLite-per-tenant + per-tenant HKDF encryption |

---

## Battle-Tested Scale & Isolation

Verified end-to-end against real infrastructure (no mocks):

- **500-Tenant SQLite Scale Proof (`TENANT_MAX_OPEN=16`)**: Provisioned 500 physical SQLite databases in `0.49s` (`1,029 tenants/s`), hammered **5,000 random-access concurrent ops in `1.88s` (`2,653 req/s`, `p50 3.4ms`)** across **5,840 live LRU evictions** with **43.8 MiB RSS**, **65 open FDs**, `0` errors, `0` leaks, and `500/500` verified.
- **Crash & Multi-Process Durability**: Mid-load `SIGKILL` (`kill -9`) across 10 concurrent tenants (`169/169` acked rows survived, `PRAGMA integrity_check = ok` on all 11 DBs); 2 separate servers hammering the same SQLite directory (`640` cross-process ops, `0` `SQLITE_BUSY`, `0` leaks).
- **Multi-Database & Infrastructure Matrix**: Full migrations (`create_table` + `alter_table`), models, per-tenant `unique` validation, Route Model Binding + IDOR `404`, transactions/rollbacks, LRU eviction, and delete cleanup verified live on **PostgreSQL 15.1**, **MySQL 8.0.31**, **Redis/Valkey**, **S3 (RustFS)**, **Local SQLite**, and **LiteVault**.

---

## Documentation

Read the full guides in [`docs/`](docs/):

- **[Getting Started & Architecture](docs/getting-started.md)** — How `laravel-tenanted` works under the hood, 1-line `.with_tenancy()` setup, fail-closed mode, and choosing a backend.
- **[Tenant Resolution & Routing](docs/resolution-and-routing.md)** — Subdomains, `TrustHosts`, anti-spoofing, headers, signed sessions (`.session("active_org")`), custom `resolve_tenant` closures, `Tenant` / `Option<Tenant>` extractors, Route Model Binding, and per-tenant validation.
- **[Models, Migrations & Central Data](docs/models-migrations-and-central.md)** — Tenanted vs. central models, `without_tenant`, `using_tenant`, `for_each`, zero-`Box::pin` schema blueprint migrations, LRU connection eviction, and Artisan CLI.
- **[Queues, Cache, Storage, Events & Testing](docs/queues-cache-and-events.md)** — `laravel::context` job propagation, `"tenanted"` cache & atomic locks, `TenantedStorage` (`tenants/{id}/...`), lifecycle events, and isolated multi-tenant testing with `TempTenants`.
- **[Inertia + React Starter Kit: Org Switcher & Super-Admin Tenancy](docs/inertia-org-switcher.md)** — Drop-in org/account switcher and super-admin workspace switching for `laravel-rust` + Inertia apps.
- **[Deployment Guide](docs/deployment.md)** — Production checklists for Docker/VPS, Fly.io, Kamal, Laravel Cloud (Postgres or LiteVault), wildcard TLS, backups, and offboarding.

---

## Deployable Example App

See **[`examples/deployable-saas/`](examples/deployable-saas/)** for a complete, standalone deployable multi-tenant SaaS app (interactive web playground UI + JSON API + `Dockerfile` + `fly.toml` + smoke test script) built directly on `laravel-tenanted = "0.1"`.

For a minimal single-file example right inside this crate:

```bash
cargo run --example saas -- serve
```

---

## License

MIT — see [LICENSE](LICENSE).
