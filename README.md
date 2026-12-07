# Laravel Tenanted

[![Crates.io](https://img.shields.io/crates/v/laravel-tenanted.svg)](https://crates.io/crates/laravel-tenanted)
[![Docs.rs](https://docs.rs/laravel-tenanted/badge.svg)](https://docs.rs/laravel-tenanted)
[![CI](https://github.com/cole-robertson/laravel-tenanted/actions/workflows/ci.yml/badge.svg)](https://github.com/cole-robertson/laravel-tenanted/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Structural multi-tenancy (database-per-tenant) for [Laravel for Rust (`laravel-rust`)](https://github.com/laravel/rust-framework).**

**[Docs (`tenanted.dev`)](https://tenanted.dev)** · **[Live Org Switcher Demo (`demo.tenanted.dev`)](https://demo.tenanted.dev/login)** · **[crates.io](https://crates.io/crates/laravel-tenanted)** · **[docs.rs](https://docs.rs/laravel-tenanted)**

> **Try it live on Laravel Cloud:** Open [**demo.tenanted.dev**](https://demo.tenanted.dev/login) and click **Cole Admin** (Super Admin), **Alice Mercer**, or **Bob Vance** to switch between isolated per-tenant SQLite databases (`storage/tenants/{slug}/main.sqlite3`) and provision new organizations on the fly.

Inspired by Basecamp's `activerecord-tenanted` (*"Everybody Gets a Database"*) and built natively on `laravel-rust`'s own primitives (`DatabaseManager::using_connection`, `laravel::context`, `laravel::queue::Middleware`, `laravel::cache::Store`, `laravel::event`, and `#[derive(Status)]`), `laravel-tenanted` is intentionally opinionated around **structural isolation by default**: every customer gets their own isolated database (SQLite-first, or Postgres schema/database) with **zero `tenant_id` columns** and **100% ordinary `laravel-rust` code**.

> **Why not shared-table `tenant_id` / Row-Level Security?** Shared-table row-level tenancy is a different architectural model where every table, index, and query carries `tenant_id`. If you want row-level multi-tenancy, use a row-level pattern or package instead. `laravel-tenanted` exists for teams who believe structural isolation is the cleanest, safest default.

- **Zero wrapper boilerplate in controllers & jobs** — vanilla `#[model]`, `create!`, `Model::query()`, `db::table()`, `db::query!()`, `db::transaction()`, Route Model Binding, DB validation (`unique` / `exists`), and `laravel::task::spawn` automatically route to the active tenant's database.
- **Fail-closed by default** — `.with_tenancy()` enables fail-closed mode automatically (or call `.require_tenant()` on manual `TenantConfig`) so any accidental query outside a tenant scope errors immediately instead of leaking or mutating the wrong database.
- **Storage-agnostic** — works with **local SQLite** (default), **PostgreSQL**, **MySQL**, or **S3/R2-backed SQLite (LiteBucket)** by changing a single URL template.
- **Full-stack tenant isolation** — HTTP subdomain/header/custom resolution (with automatic `TrustHosts` & anti-spoofing), `Tenant` & `Option<Tenant>` controller extractors, automatic `laravel::context` propagation to queued jobs & structured logs, tenant-prefixed `"tenanted"` cache & atomic locks, tenant-prefixed file storage (`laravel_tenanted::storage()` / `storage_disk("s3")` with traversal protection), transactional schema migrations, in-flight-pinned LRU pool eviction, lifecycle events, and 5 native Artisan commands.

---

## Installation

```toml
# SQLite (default — ideal for local-first, VPS, Kamal, Fly.io, edge, or LiteBucket):
[dependencies]
laravel-tenanted = "0.3"

# PostgreSQL (without compiling SQLite):
[dependencies]
laravel-tenanted = { version = "0.3", default-features = false, features = ["postgres"] }

# MySQL (without compiling SQLite):
[dependencies]
laravel-tenanted = { version = "0.3", default-features = false, features = ["mysql"] }
```

Requires `laravel-rust` `0.2+` and Rust `1.99+` (matching `laravel-rust`'s MSRV).

---

## Quick Start

### 1. Enable Tenancy in 1 Line

Import `laravel_tenanted::WithTenancy` and call `.with_tenancy()` on `Application::configure()`:

```rust
use std::process::ExitCode;
use laravel_tenanted::WithTenancy;

fn main() -> ExitCode {
    laravel::Application::configure()
        .with_tenancy()
        .with_routing(|routing, _| {
            routing.routes(|route| {
                route.get("/invoices", list_invoices);
                route.get("/invoices/{invoice}", show_invoice);
            });
        })
        .run()
}
```

> Zero-config `.with_tenancy()` boots locally, but with `APP_ENV=production` it refuses to start until you tell it who may enter which tenant — see [Tenant Authorization](#tenant-authorization-fail-closed).

Need to declare a subdomain, signed-session resolver, tenant authorization, or tenant tables in Rust? Swap `.with_tenancy()` for `.with_tenancy_using(|t| ...)`:

```rust
.with_tenancy_using(|t| {
    t.subdomain("myapp.com") // or t.session("active_org") for Inertia apps
        .on_web_middleware() // after StartSession, so the authorizer can see the signed-in user
        // Who may enter this tenant? Runs before the tenant DB is opened; `false` -> 404.
        .authorize(|request, tenant| Box::pin(async move {
            let Some(user) = request.user::<User>().await? else { return Ok(false) };
            Membership::query()
                .where_eq(Membership::user_id, user.id)
                .where_eq(Membership::org_slug, tenant)
                .exists()
                .await
        }))
        .create_table("invoices", |table| {
            table.id();
            table.string("label").unique();
            table.big_integer("cents");
        });
})
```

### 2. Write Completely Normal `laravel-rust` Code

No tenant columns, no custom query wrappers — standard models and Route Model Binding automatically run against the active tenant's database:

```rust
use laravel::http::Json;
use laravel::model::model;
use laravel_tenanted::Tenant;

#[model]
pub struct Invoice {
    pub id: i64,
    pub label: String,
    pub cents: i64,
}

// Queries ONLY the active tenant's DB (`Tenant` returns 400 if none is active):
async fn list_invoices(_tenant: Tenant) -> laravel::Result<Json<Vec<Invoice>>> {
    Ok(Json(Invoice::query().order_by(Invoice::id).get().await?))
}

// Route Model Binding is automatically tenant-scoped: an ID from another tenant's DB is a 404.
// That only protects you once the *right* tenant is chosen — see "Tenant Authorization" below.
async fn show_invoice(_tenant: Tenant, invoice: Invoice) -> Json<Invoice> {
    Json(invoice)
}
```

### 3. Provision & Migrate with Built-In Artisan Commands

```bash
cargo run -- tenant:create acme
cargo run -- tenant:migrate --all
cargo run -- tenant:migrate --all --continue-on-error
cargo run -- tenant:list
```

### What `.with_tenancy()` Wires Automatically

- **Env-driven defaults:** `TENANT_DATABASE_URL` (defaults to `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc`), `TENANT_BASE_DOMAIN` (or inferred from `APP_URL`), `TENANT_AUTO_CREATE` (`false` when `APP_ENV=production`, `true` locally), and `TENANT_MAX_OPEN` (`64`).
- **Fail-closed DB guard:** `require_tenant()` is enabled by default so accidental queries outside a tenant scope error immediately instead of leaking data.
- **HTTP resolution + `TrustHosts`:** registers `ResolveTenantMiddleware` (subdomain + `X-Tenant-ID` fallback with anti-spoofing, ignoring `www`/`api`/`admin`, optional so `/health` works) and auto-trusts `myapp.com` & `*.myapp.com`.
- **Fail-closed tenant authorization:** refuses to boot with `APP_ENV=production` until you add `.authorize(...)` or explicitly opt out with `.allow_unauthorized_tenants()` (see below). Other environments log a warning instead.
- **Tenant-isolated cache:** registers the `"tenanted"` cache store (`tenant:{id}:` prefixing, fail-closed) as the default cache store.
- **DI + Artisan CLI:** binds `TenantManager` and registers `tenant:create`, `tenant:list`, `tenant:migrate`, `tenant:evict`, and `tenant:delete`.

---

## Tenant Authorization (Fail-Closed)

Every way of picking a tenant — subdomain, header, path, session — is input the client controls. Database-per-tenant isolation guarantees a request **inside** `acme` can't see `globex`'s rows, but it can't stop a signed-in outsider from simply naming `globex`. That check is `authorize`:

```rust
t.authorize(|request, tenant| Box::pin(async move {
    let Some(user) = request.user::<User>().await? else { return Ok(false) };
    user.is_member_of(tenant).await // your central-DB membership check
}))
```

- Runs in `ResolveTenantMiddleware` **after** resolving and **before** entering the tenant: a denied request gets `404 Not Found` (same as a tenant that doesn't exist), never reaches your handler, and never opens — or with `auto_create(true)`, creates — the tenant database.
- Runs on the central connection (outside any tenant scope), so central models work directly. Errors propagate unchanged.
- **No authorizer, no boot in production.** If HTTP resolution is configured but neither `.authorize(...)` nor `.allow_unauthorized_tenants()` is set, booting fails with `TenantedError::AuthorizationNotConfigured` when `APP_ENV=production` (laravel-rust's default when `APP_ENV` is unset). Other environments boot and log a warning. A hand-registered `ResolveTenantMiddleware` without an authorizer refuses tenant requests (`500`) in production as well.
- `.allow_unauthorized_tenants()` is the explicit opt-out for apps where naming a tenant *is* the access model: public per-tenant sites, single-tenant/on-prem deployments, or demos.
- Queue-only / CLI-only apps (`.without_http_middleware()`) are unaffected.

---

## Full-Stack Isolation Out of the Box

- **Raw tenant connections** — inside `laravel_tenanted::using_tenant("acme", async { ... })` blocks or tenant handlers, normal models and `laravel::db::table(...)` route automatically; when you need an explicit `AnyConnection` handle, call `laravel_tenanted::connection().await?` (not `laravel::db::connection("tenant")`, since pools are registered dynamically as `tenant_<id>`).
- **Central (shared) models** — pin shared tables to `"central"` and query them anywhere:
  ```rust
  #[model(connection = "central")]
  pub struct BillingPlan { pub id: i64, pub name: String }
  ```
- **Cache & atomic locks** — `laravel::cache::put("banner", "Hi", ...)` automatically namespaces keys to `tenant:{id}:banner` and flushes only the active tenant.
- **File storage** — `laravel_tenanted::storage()?.put("exports/report.csv", bytes).await?` (or `storage_disk("s3")?`) automatically prefixes paths to `tenants/{id}/...` and blocks path traversal.
- **Background jobs** — add `laravel_tenanted::TenantQueueMiddleware::required()` on any `#[laravel::queue::job]` and dispatched jobs automatically restore the dispatching tenant via `laravel::context`.
- **Inertia + Org Switcher** — use `t.session("active_org")` to resolve tenants from the signed Laravel session cookie (see [Inertia Org Switcher Guide](docs/inertia-org-switcher.md)).

---

## Choosing a Database Backend

SQLite is the sweet spot for structural isolation — database-per-tenant is essentially free (zero idle connection cost, instant creation, trivial per-tenant backups & GDPR erasure). For stateless clouds, pair with [`laravel-litebucket`](https://litebucket.dev). If you already run PostgreSQL or MySQL, `laravel-tenanted` supports structural isolation there too on a **single server**:

| Backend | URL Template | Best For |
|---|---|---|
| **Local SQLite** *(default)* | `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc` | Single-box VPS, Kamal, Fly.io volumes, local-first, edge devices |
| **LiteBucket (S3/R2 SQLite VFS)** | `laravel-litebucket` (`t.litebucket()`) | Stateless Laravel Cloud / Kubernetes containers with SQLite-per-tenant + per-tenant HKDF encryption |
| **PostgreSQL (Schema-per-Tenant)** | `postgres://user:pass@host/myapp?options=-c%20search_path%3D%22tenant_{tenant}%22` | One Postgres server & one database (Laravel Cloud Postgres, RDS, Neon — no `CREATEDB` needed) |
| **PostgreSQL / MySQL (Logical DB-per-Tenant)** | `postgres://user:pass@host/tenant_{tenant}` | One server, separate logical databases (`stancl/tenancy` model) for strict compliance isolation |

---

## Battle-Tested Scale & Isolation

Verified end-to-end against real infrastructure (no mocks):

- **500-Tenant SQLite Scale Proof (`TENANT_MAX_OPEN=16`)**: Provisioned 500 physical SQLite databases in `0.49s` (`1,029 tenants/s`), hammered **5,000 random-access concurrent ops in `1.88s` (`2,653 req/s`, `p50 3.4ms`)** across **5,840 live LRU evictions** with **43.8 MiB RSS**, **65 open FDs**, `0` errors, `0` leaks, and `500/500` verified.
- **Crash & Multi-Process Durability**: Mid-load `SIGKILL` (`kill -9`) across 10 concurrent tenants (`169/169` acked rows survived, `PRAGMA integrity_check = ok` on all 11 DBs); 2 separate servers hammering the same SQLite directory (`640` cross-process ops, `0` `SQLITE_BUSY`, `0` leaks).
- **Multi-Database & Infrastructure Matrix**: Full migrations (`create_table` + `alter_table`), models, per-tenant `unique` validation, Route Model Binding + IDOR `404`, transactions/rollbacks, LRU eviction, and delete cleanup verified live on **PostgreSQL 15.1**, **MySQL 8.0.31**, **Redis/Valkey**, **S3 (RustFS)**, **Local SQLite**, and **LiteBucket**.

---

## Documentation & Agent Skill

Install the official coding-agent skill (bundles version-matched Markdown docs inside the crate, just like `laravel-rust`):

```sh
npx skills@latest add cole-robertson/laravel-tenanted --skill laravel-tenanted
```

Or point your agent at **[`https://tenanted.dev/llms.txt`](https://tenanted.dev/llms.txt)** ([`llms-full.txt`](https://tenanted.dev/llms-full.txt)).

Read the full guides in [`docs/`](docs/):

- **[Getting Started & Architecture](docs/getting-started.md)** — Why SQLite makes database-per-tenant practical, how `laravel-tenanted` works under the hood, 1-line `.with_tenancy()` setup, and fail-closed safety.
- **[Configuration Reference & Real-World Recipes](docs/configuration.md)** — Every `TENANT_*` env var, all 27 `TenancyBuilder` methods, Laravel Cloud + LiteBucket auto-setup, custom domains, Postgres schema-per-tenant, and shadcn UI SDK starter kit setup.
- **[Tenant Resolution & Routing](docs/resolution-and-routing.md)** — Subdomains, `TrustHosts`, anti-spoofing, headers, signed sessions (`.session("active_org")`), custom `resolve_tenant` closures, `Tenant` / `Option<Tenant>` extractors, Route Model Binding, and per-tenant validation.
- **[Models, Migrations & Central Data](docs/models-migrations-and-central.md)** — Tenanted vs. central models, `without_tenant`, `using_tenant`, `for_each`, zero-`Box::pin` schema blueprint migrations, LRU connection eviction, and Artisan CLI.
- **[Queues, Cache, Storage, Events & Testing](docs/queues-cache-and-events.md)** — `laravel::context` job propagation, `"tenanted"` cache & atomic locks, `TenantedStorage` (`tenants/{id}/...`), lifecycle events, and isolated multi-tenant testing with `TempTenants`.
- **[Inertia + React Starter Kit: Org Switcher & Super-Admin Tenancy](docs/inertia-org-switcher.md)** — Drop-in org/account switcher and super-admin workspace switching for `laravel-rust` + Inertia apps.
- **[Deployment Guide](docs/deployment.md)** — Production checklists for Laravel Cloud + LiteBucket, Docker/VPS, Fly.io, Kamal, Postgres schema-per-tenant, wildcard TLS, backups, and offboarding.

---

## Deployable Example App

See **[`examples/deployable-saas/`](examples/deployable-saas/)** for a complete, standalone deployable multi-tenant SaaS app (interactive web playground UI + JSON API + `Dockerfile` + `fly.toml` + smoke test script) built directly on `laravel-tenanted = "0.3"`.

For a minimal single-file example right inside this crate:

```bash
cargo run --example saas -- serve
```

---

## License

MIT — see [LICENSE](LICENSE).
