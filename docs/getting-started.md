# Getting Started & Architecture

`laravel-tenanted` brings **database-per-tenant** multi-tenancy to `laravel-rust` without forcing custom query wrappers, global locks, or process-per-tenant compromises.

## How It Works Under the Hood

In a PHP-FPM app, multi-tenancy packages mutate the process's default database connection because each HTTP request runs in its own isolated PHP process. **`laravel-rust` is a long-lived async Tokio server** handling thousands of concurrent requests inside one binary — mutating a process-global default connection would race and leak Tenant A's data into Tenant B's request.

Instead, `laravel-tenanted` builds directly on four native `laravel-rust` primitives:

1. **Dynamic Connections (`DatabaseManager::add_connection` / `purge` / `remove_connection`)**
   Each tenant gets a named connection pool (`tenant_acme`, `tenant_globex`, ...) registered lazily on first touch and bounded by an LRU cache (`max_open_tenants`).
2. **Task-Local Connection Routing (`DatabaseManager::using_connection`)**
   Entering a tenant scope wraps the request/job future in `db.using_connection("tenant_acme", ...)`. Inside that async task — and any child tasks started with `laravel::task::spawn` — **every `#[model]`, `create!`, `db::table()`, `db::query!()`, `db::transaction()`, Route Model Binding lookup, and DB validation rule automatically routes to `tenant_acme`**.
   Meanwhile, any model declaring an explicit connection (`#[model(connection = "central")]`) ignores the default connection override and keeps querying the central database.
3. **Request & Job Context (`laravel::context`)**
   Entering a tenant scope writes `tenant = "acme"` into `laravel::context` (and restores the previous value via an RAII drop guard on exit, error, or cancellation). Every structured log line automatically carries `tenant="acme"`, and every dispatched `laravel::queue` job automatically serializes that context to the worker.
4. **Fail-Closed Sentinel (`TenantConfig::require_tenant()`)**
   When enabled, `TenantedServiceProvider::boot` points the process's default database connection to a sentinel name (`no_active_tenant (...)`) that is intentionally undefined. Any accidental query against a tenanted model outside a tenant scope fails immediately instead of silently reading or writing the default database.

```
Incoming Request (acme.myapp.com)
        │
        ▼
  TrustHosts (auto-configured for myapp.com & *.myapp.com)
        │
        ▼
  ResolveTenantMiddleware
    ├── sanitize_tenant_id("acme")  → rejects .., /, \, spaces (400 Bad Request)
    ├── TenantManager::connection() → lazy register + migrate + LRU evict if full
    ├── laravel::context::add("tenant", "acme")
    ├── dispatch TenantEntered event
    └── db.using_connection("tenant_acme", next.run(request))
            │
            ▼
      Your Controller (100% vanilla laravel-rust!)
        ├── Invoice::query()                  → tenant_acme
        ├── create!(Invoice { ..input })      → tenant_acme
        ├── laravel::cache::get("dashboard")  → tenant:acme:dashboard
        ├── SendReceipt.dispatch()            → carries tenant="acme" in Context
        └── BillingPlan::query()              → central DB (#[model(connection = "central")])
```

---

## Adding `laravel-tenanted` to an Existing `laravel-rust` App

### 1. Add the Dependency

```toml
# Cargo.toml (SQLite default)
[dependencies]
laravel-tenanted = "0.1"
```

If your app uses PostgreSQL or MySQL and does not need SQLite:

```toml
[dependencies]
laravel-tenanted = { version = "0.1", default-features = false, features = ["postgres"] }
```

### 2. Configure `TenantConfig`

```rust
use laravel_tenanted::{TenantConfig, TenantedServiceProvider};

let tenancy = TenantConfig::new("sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc")
    // Fail closed if any tenanted model/query runs outside a tenant scope:
    .require_tenant()
    // Optional: set the central DB connection name for `without_tenant(...)`:
    .central_connection("central")
    // Optional: reject unknown tenants with 404 instead of creating them lazily:
    .auto_create(false)
    // Keep at most 64 tenant SQLite pools open in RAM (LRU-evicted cleanly):
    .max_open_tenants(64)
    .max_connections_per_tenant(4)
    // Transactional migrations applied idempotently once per tenant:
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
```

### 3. Register the Service Provider

```rust
laravel::Application::configure()
    .with_providers(|providers| {
        providers.add(
            TenantedServiceProvider::new(tenancy)
                .resolve_from_subdomain("myapp.com"),
        );
    })
    .run()
```

### 4. Provision Your First Tenant

If `auto_create(true)` (default), the first request to `acme.myapp.com` creates and migrates `storage/tenants/acme/main.sqlite3` automatically.

If `auto_create(false)` (recommended for production SaaS where tenants sign up through a provisioning flow):

```bash
cargo run -- tenant:create acme
```

Or programmatically during customer onboarding:

```rust
laravel_tenanted::create("acme").await?;
```

---

## Security & Tenant ID Validation

Every tenant identifier passes through `laravel_tenanted::sanitize_tenant_id` before any URL template rendering, file path creation, or connection lookup:

- Length: `1..=63` characters (DNS subdomain compatible)
- Characters: ASCII lowercase `[a-z0-9_-]`, starting with alphanumeric
- Normalized to lowercase (`"Acme_01"` → `"acme_01"`)
- Rejects path traversal (`../globex`, `acme/evil`, `\`), whitespace, null bytes, and control characters with `TenantedError::InvalidTenantId` (`400 Bad Request`).

---

## Next Steps

- [Tenant Resolution & Routing](resolution-and-routing.md)
- [Models, Migrations & Central Data](models-migrations-and-central.md)
- [Queues, Cache, Events & Testing](queues-cache-and-events.md)
- [Deployment Guide](deployment.md)
