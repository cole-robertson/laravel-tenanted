# Deployable Multi-Tenant SaaS Starter (`laravel-tenanted`)

A complete, production-structured `laravel-rust` multi-tenant SaaS application built directly on the published **`laravel-tenanted = "0.1"`** crate from crates.io.

### What It Demonstrates Live
- **Interactive Web Playground UI** at `/` — switch/create/delete tenants, add invoices, dispatch queued jobs, test tenant cache, and run live isolation proofs.
- **Physical Database-Per-Tenant Isolation** — each tenant gets its own SQLite database (`storage/tenants/{tenant}/main.sqlite3`), lazily migrated and LRU-bounded.
- **Central Shared Models** — `BillingPlan` (`#[model(connection = "central")]`) works everywhere alongside tenanted `Invoice` models.
- **Fail-Closed Safety** — `TenantConfig::require_tenant()` + `auto_create(false)` blocks untenant-scoped queries (`NoTenant`), rejects unknown tenants (`404`), and blocks path traversal (`400`).
- **Route Model Binding & Per-Tenant Validation** — `GET /api/invoices/{invoice}` enforces zero cross-tenant IDOR (`404`), and `unique(Invoice::label)` enforces uniqueness strictly inside each tenant's database.
- **Queue Jobs & Cache** — `SendInvoiceReceipt` uses `TenantQueueMiddleware::required()` (propagated via `laravel::context`), and `.with_tenancy_using(...)` automatically registers the `"tenanted"` default cache store to isolate cache keys per tenant.
- **Native Artisan CLI** — `tenant:create`, `tenant:list`, `tenant:migrate`, `tenant:evict`, `tenant:delete`.

---

## Run Locally

```bash
cargo run -- serve --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000` (or run the 10-point automated smoke test):

```bash
chmod +x smoke_test.sh
./smoke_test.sh http://127.0.0.1:8000
```

Run built-in Artisan commands:

```bash
cargo run -- tenant:list
cargo run -- tenant:create stark
cargo run -- tenant:migrate --all
cargo run -- tenant:delete stark --force
```

---

## Deploy with Docker (VPS / Kamal / Render / Railway)

```bash
docker build -t deployable-saas .
docker run -d --name deployable-saas \
  -p 8000:8000 \
  -v saas-data:/data \
  -e APP_URL=https://myapp.com \
  -e TENANT_BASE_DOMAIN=myapp.com \
  deployable-saas
```

## Deploy to Fly.io

```bash
fly launch --no-deploy
fly volumes create tenanted_data --region iad --size 1
fly deploy
```

## Switch to PostgreSQL (e.g. Laravel Cloud)

1. In `Cargo.toml`, replace `laravel-rust` / `laravel-tenanted` features with `postgres`:
   ```toml
   laravel-rust = { version = "0.1", features = ["database-postgres"] }
   laravel-tenanted = { version = "0.1", default-features = false, features = ["postgres"] }
   ```
2. Set `CENTRAL_DATABASE_URL="postgres://..."` and `TENANT_DATABASE_URL_TEMPLATE="postgres://user:pass@host/tenant_{tenant}"` — **zero controller or model code changes required**.
