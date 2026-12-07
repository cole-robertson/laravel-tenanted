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
- **Fail-closed by default (DB, HTTP, and WebSockets)** — `.with_tenancy()` enables fail-closed DB isolation (`require_tenant`) AND fail-closed HTTP tenant authorization: until you configure `.authorize_tenant(...)` (or explicitly opt out with `.allow_public_tenants()` / `.trust_signed_session()`), the app refuses to boot with `APP_ENV=production` (laravel-rust's default) and refuses every tenant request elsewhere — so an unauthorized request never opens another customer's database.
- **Storage-agnostic** — works with **local SQLite** (default), **PostgreSQL**, **MySQL**, or **S3/R2-backed SQLite (LiteBucket)** by changing a single URL template.
- **Full-stack tenant isolation** — zero-config signed-session resolution by default (no wildcard DNS needed) plus 1-line `path_prefix`, `subdomain`, `header`, and custom resolvers, 1-line native `#[laravel::auth::policy]` authorization (`.with_tenancy_policy(TenantPolicy::access)` / `.authorize_policy(...)`) and custom `.authorize_tenant(...)` hooks, automatic `web` + `api` middleware group coverage, `Tenant` & `Option<Tenant>` extractors, fail-closed tenant-prefixed broadcasting & WebSocket channels (`laravel_tenanted::broadcast` + `TenantedChannelsExt`), automatic `laravel::context` propagation to queued jobs & logs, tenant-prefixed `"tenanted"` cache & atomic locks, tenant-prefixed file storage (`laravel_tenanted::storage()`), transactional schema migrations, in-flight-pinned LRU pool eviction, reusable `TenantIsolationAudit` test harness, lifecycle events, and 5 native Artisan commands.

---

## Installation

```toml
# SQLite (default — ideal for local-first, VPS, Kamal, Fly.io, edge, or LiteBucket):
[dependencies]
laravel-tenanted = "0.5"

# PostgreSQL (without compiling SQLite):
[dependencies]
laravel-tenanted = { version = "0.5", default-features = false, features = ["postgres"] }

# MySQL (without compiling SQLite):
[dependencies]
laravel-tenanted = { version = "0.5", default-features = false, features = ["mysql"] }
```

Requires `laravel-rust` `0.2+` and Rust `1.99+` (matching `laravel-rust`'s MSRV).

---

## Quick Start

### 1. Enable Production-Ready Tenancy in 1 Line

Import `laravel_tenanted::WithTenancy` and pass a native `#[laravel::auth::policy]` method directly to `.with_tenancy_policy(TenantPolicy::access)` on `Application::configure()`. By default it resolves the active tenant from the signed Laravel session key `"tenant"` (**zero `.env` config and no wildcard DNS needed**), runs `req.can(TenantPolicy::access, tenant)` on the central DB before opening the tenant DB, and attaches to both `web` (after `StartSession`) and `api` middleware groups automatically:

```rust
use std::process::ExitCode;
use laravel::auth::policy;
use laravel_tenanted::WithTenancy;

pub struct TenantPolicy;

#[policy]
impl TenantPolicy {
    pub async fn access(user: &User, tenant: &str) -> laravel::Result<bool> {
        Membership::query()
            .filter(Membership::user_id.eq(user.id))
            .filter(Membership::tenant_slug.eq(tenant))
            .exists()
            .await
    }
}

fn main() -> ExitCode {
    laravel::Application::configure()
        .with_auth(|auth, _| { auth.session::<laravel::model::Users<User>>(); })
        .with_tenancy_policy(TenantPolicy::access)
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/invoices", list_invoices);
                route.get("/invoices/{invoice}", show_invoice);
            });
        })
        .run()
}
```

Want a different resolver (URL path prefix, subdomain, header, or custom session key) or inline tenant migrations? Use `.with_tenancy_using(|t| ...)` with any of the 4 first-class 1-line resolvers — `t.session("tenant")` (default), `t.path_prefix("/orgs")`, `t.subdomain("yourapp.com")`, or `t.header("X-Tenant-ID")`:

```rust
.with_tenancy_using(|t| {
    t.path_prefix("/orgs") // or t.session("tenant"), t.subdomain("yourapp.com"), t.header("X-Tenant-ID")
        .central_connection("central")
        .authorize_policy(TenantPolicy::access) // runs on central DB before opening tenant DB
        .create_table("invoices", |table| {
            table.id();
            table.string("label").unique();
            table.big_integer("cents");
        });
})
```

> **Tenant authorization is required.** The tenant comes from the request (subdomain, header, path, or a session value the user picked), so something has to check that this request may enter it. Without `.with_tenancy_policy(...)` / `.authorize_policy(...)` / `.authorize_tenant(...)` — or an explicit opt-out: `.allow_public_tenants()` for intentionally public tenants, `.trust_signed_session()` to skip the per-request re-check for `.session(...)` — `TenantedServiceProvider` **refuses to boot when `APP_ENV=production`** (laravel-rust's default when `APP_ENV` is unset). In other environments it logs a warning and refuses each tenant request with `500 MissingTenantAuthorizer`. The authorizer runs on every request, session-resolved ones included, so revoking a membership takes effect on the user's next request. A denied request gets `404`, identical to a tenant that does not exist.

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

// Route Model Binding looks the record up in the active tenant's database only, so an ID that
// belongs to another tenant is a 404. That does NOT stop a caller from choosing the tenant
// itself: only `.authorize_tenant(...)` (required, see above) decides who may enter `acme`.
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

### What `.with_tenancy()` / `.with_tenancy_policy(...)` Wires Automatically

- **Zero-config signed-session resolver (no wildcard DNS needed):** resolves from the signed Laravel session key `"tenant"` (or `TENANT_SESSION_KEY`) on both `web` (after `StartSession`) and `api` middleware groups. Set `TENANT_BASE_DOMAIN=yourapp.com` for automatic subdomain resolution (+ `TrustHosts`), or `TENANT_HEADER=X-Tenant-ID` for header resolution.
- **Env-driven defaults:** `TENANT_DATABASE_URL` (defaults to `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc`), `TENANT_AUTO_CREATE` (`false` when `APP_ENV=production`, `true` locally), and `TENANT_MAX_OPEN` (`64`).
- **Fail-closed DB & HTTP guards:** `require_tenant()` is enabled by default so accidental queries outside a tenant scope error immediately, and `.with_tenancy_policy(TenantPolicy::access)` enforces membership on the central DB before opening any tenant DB (without an authorizer or explicit opt-out, the app refuses to boot in `APP_ENV=production`).
- **Tenant-isolated cache:** registers the `"tenanted"` cache store (`tenant:{id}:` prefixing, fail-closed) as the default cache store.
- **DI + Artisan CLI:** binds `TenantManager` and registers `tenant:create`, `tenant:list`, `tenant:migrate`, `tenant:evict`, and `tenant:delete`.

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
- **Broadcasting / WebSockets & SSE** — use `laravel_tenanted::broadcast::private("orders.1")?` / `topic("live-volume.1")?` (automatically prefixes `tenant.<id>.` and fails closed outside a tenant scope) and `channel.tenanted_private("orders.{order}", handler)` on `laravel::broadcast::Channels` (runs your `.authorize_tenant(...)` hook BEFORE opening the tenant DB on `POST /broadcasting/auth`, then scopes the handler to that tenant's DB).
- **Inertia + Org Switcher** — use `t.session("active_org")` to resolve tenants from the signed Laravel session cookie, with `.authorize_tenant(...)` re-checking membership on every request (see [Inertia Org Switcher Guide](docs/inertia-org-switcher.md)).
- **Cross-tenant audit helper** — use `laravel_tenanted::testing::TenantIsolationAudit` in your test suite to probe every `{tenant}` web & API route as an outsider and fail if any probe enters the tenant or is not rejected.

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
- **[Tenant Resolution & Routing](docs/resolution-and-routing.md)** — Signed sessions (default `"tenant"`), path prefixes (`t.path_prefix("/orgs")`), subdomains + `TrustHosts`, headers, custom `resolve_tenant` closures, `Tenant` / `Option<Tenant>` extractors, Route Model Binding, and per-tenant validation.
- **[Models, Migrations & Central Data](docs/models-migrations-and-central.md)** — Tenanted vs. central models, `without_tenant`, `using_tenant`, `for_each`, zero-`Box::pin` schema blueprint migrations, LRU connection eviction, and Artisan CLI.
- **[Queues, Cache, Storage, Events & Testing](docs/queues-cache-and-events.md)** — `laravel::context` job propagation, `"tenanted"` cache & atomic locks, `TenantedStorage` (`tenants/{id}/...`), lifecycle events, and isolated multi-tenant testing with `TempTenants`.
- **[Inertia + React Starter Kit: Org Switcher & Super-Admin Tenancy](docs/inertia-org-switcher.md)** — Drop-in org/account switcher and super-admin workspace switching for `laravel-rust` + Inertia apps.
- **[Deployment Guide](docs/deployment.md)** — Production checklists for Laravel Cloud + LiteBucket, Docker/VPS, Fly.io, Kamal, Postgres schema-per-tenant, wildcard TLS, backups, and offboarding.

---

## Deployable Example App

See **[`examples/deployable-saas/`](examples/deployable-saas/)** for a complete, standalone deployable multi-tenant SaaS app (interactive web playground UI + JSON API + `Dockerfile` + `fly.toml` + smoke test script) built directly on `laravel-tenanted = "0.5"`.

For a minimal single-file example right inside this crate:

```bash
cargo run --example saas -- serve
```

---

## License

MIT — see [LICENSE](LICENSE).
