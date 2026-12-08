---
name: laravel-tenanted
description: Implements structural database-per-tenant multi-tenancy in Laravel for Rust apps using laravel-tenanted (SQLite-first, LiteBucket S3/R2, or Postgres schema-per-tenant). Use when adding multi-tenancy, org switchers, tenant resolution, central vs. tenant models, tenant migrations, tenant-scoped queues/cache/storage, or multi-tenant tests.
---

# Laravel Tenanted (`laravel-tenanted`)

`laravel-tenanted` provides **structural multi-tenancy by default** for `laravel-rust`: every tenant gets their own isolated database (SQLite-first, or Postgres schema/database) with vanilla `laravel-rust` models, fail-closed safety, and zero `tenant_id` columns on tenant tables.

## 1. Consult the Installed Crate Docs First

The `laravel-tenanted` crate bundles version-matched Markdown guides inside the package. Locate them via:

```sh
scripts/docs-path.sh
```

(Or if installed under `.agents/skills/laravel-tenanted/`, run `.agents/skills/laravel-tenanted/scripts/docs-path.sh`.)

If the crate is not yet in `Cargo.toml`, fetch `https://tenanted.dev/llms.txt` (index) or `https://tenanted.dev/llms-full.txt` (complete reference).

| Topic | Guide |
| --- | --- |
| Quick overview & index | `llms.txt`, `README.md` |
| Architecture, why SQLite, fail-closed model | `getting-started.md` |
| All `TENANT_*` env vars, all 27 `TenancyBuilder` methods, real-world recipes | `configuration.md` |
| Subdomain/header/session/custom resolvers, extractors, RMB, validation | `resolution-and-routing.md` |
| Central vs. tenant models, Blueprint migrations, `for_each`, Artisan commands | `models-migrations-and-central.md` |
| Queues, `laravel::context` logs, cache, `TenantedStorage`, events, `TempTenants` | `queues-cache-and-events.md` |
| Inertia + React `<OrgSwitcher />` + Super-Admin inspection | `inertia-org-switcher.md` |
| Docker/VPS, Fly.io, Laravel Cloud + LiteBucket, production checklist | `deployment.md` |

## 2. Core Thesis & Non-Negotiable Rules

1. **Structural isolation, NOT row-level `tenant_id`:**
   - Do **not** add `tenant_id` columns or manual `WHERE tenant_id = ?` filters to tenanted models (`Project`, `Invoice`, etc.).
   - Write vanilla `#[model]`, `create!`, `Model::query()`, `db::table()`, `db::transaction()`, Route Model Binding, and DB validation rules (`unique` / `exists`). `DatabaseManager::using_connection` routes them automatically inside the active tenant scope.
   - When you need an explicit `AnyConnection` handle inside `using_tenant(...)` / `run(...)` blocks, call `laravel_tenanted::connection().await?` — **never** `laravel::db::connection("tenant")`, because tenant pools are registered dynamically as `tenant_<id>`.
2. **Pin shared/central models explicitly:**
   - Any model stored in the central/landlord database (`User`, `Organization`, `OrganizationMembership`, billing/plans) **must** declare `#[model(connection = "central")]` and configure `.central_connection("central")` on `TenancyBuilder`.
   - When querying a central-only model or running code outside a tenant scope, use `#[model(connection = "central")]` or `laravel_tenanted::without_tenant(async { ... }).await`.
3. **Never bypass fail-closed safety (HTTP, Reverb, and SSE):**
   - `.with_tenancy()` / `.with_tenancy_using(...)` enables `require_tenant(true)` by default so queries outside a tenant scope error loudly (`NoTenant`). Keep it enabled.
   - Keep `.auto_create(false)` in production (default when `APP_ENV=production`) so bot traffic to random subdomains cannot create databases. Provision explicitly via `laravel_tenanted::create(&slug).await?` or `tenant:create <slug>`.
   - **Reverb & sub-tenant broadcast channels:** Always use `laravel_tenanted::broadcast::private(...)` / `presence(...)` and `ch.tenanted_private(...)` / `ch.tenanted_presence(...)`. `TenantedBroadcastMiddleware` enforces fail-closed tenant scoping on `POST /broadcasting/auth` (including for `t.path_prefix(...)` apps). If your app also has resource-scoped users (e.g. site/project-scoped grants who can enter a tenant for one site only), **never** use `|| async { true }` on tenant-wide channels — check org-wide access in the channel handler or scope to per-resource channels.
   - **Long-lived SSE streams (`EventStream`):** HTTP middleware authorizes only when the stream opens. Always wrap open SSE loops in `TenantedSseGuard` (`SseAccess::TenantWide` / `SseAccess::Scoped(...)` / `SseAccess::Denied`) so revoking grants, narrowing sub-tenant scopes, blocking a user, or deleting a tenant immediately narrows or terminates open connections.
4. **Module-level migrations in `laravel-rust 0.2`:**
   - Always declare central migrations at module level: `laravel::db::migrations!(fn migrations = "database/migrations");`, then pass `.with_migrations(migrations())`.
5. **Central auth / rate-limiters + tenanted cache:**
   - `.with_tenancy()` makes the `"tenanted"` cache store default (fail-closed outside a tenant). If your app has public routes, login throttling, or central auth sessions using the default cache, call `.allow_untenanted_cache()` (or `.keep_default_cache()`) on `TenancyBuilder`.
6. **Session-based SaaS Org Switchers:**
   - Use `.session("active_org")` — it automatically runs on the `web` middleware group after `StartSession`.
   - Always authorize membership (or `user.is_super_admin`) against the central DB before calling `session.put("active_org", &org.slug)`.
7. **Pairing with LiteBucket (Stateless Cloud / Laravel Cloud):**
   - For durable SQLite on S3 / Cloudflare R2 / Laravel Cloud Object Storage, add `laravel-litebucket = "0.4"`, set `DATABASE_URL=litebucket://central/main`, call `.with_litebucket()`, and call `t.litebucket()` (or `t.litebucket_from_env()` to keep local SQLite in dev/tests) inside `.with_tenancy_using(|t| ...)`.
8. **PostgreSQL & MySQL:**
   - Default to SQLite (`laravel-tenanted = "0.2"`).
   - If the user requires Postgres, use `default-features = false, features = ["postgres"]` and lead with **schema-per-tenant on one database**: `postgres://user:pass@host:5432/myapp?options=-c%20search_path%3D%22tenant_{tenant}%22` (note quoted schema name so hyphenated slugs like `acme-corp` work). Use `.../tenant_{tenant}` only when logical DB-per-tenant on one server is required.

## 3. Canonical Setup Patterns

### Zero-config subdomain tenancy
```rust
use laravel_tenanted::WithTenancy;

laravel::db::migrations!(fn migrations = "database/migrations");

laravel::Application::configure()
    .with_migrations(migrations())
    .with_tenancy()
    .with_routing(|routing, _| {
        routing.web(routes::web::routes).health("/up");
    })
    .run();
```

### SaaS Org Switcher + Central DB + LiteBucket (Laravel Cloud ready)
```rust
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::db::migrations!(fn migrations = "database/migrations");

laravel::Application::configure()
    .with_litebucket()
    .with_migrations(migrations())
    .with_tenancy_using(|t| {
        t.litebucket_from_env()
            .session("active_org")
            .central_connection("central")
            .auto_create(false)
            .allow_untenanted_cache()
            .create_table("projects", |table| {
                table.id();
                table.string("name");
                table.string("status").default("active");
                table.timestamps();
            });
    })
    .with_routing(|routing, _| {
        routing.web(routes::web::routes).health("/up");
    })
    .run();
```

### Testing Multi-Tenant Apps
Always isolate tests in a temporary directory using `laravel_tenanted::testing::TempTenants` (or a per-test temp URL template via `configure_with_tenant_url`) so parallel tests never share SQLite files:
- Assert cross-tenant isolation explicitly (Tenant A cannot read/mutate Tenant B's records; Route Model Binding returns `404`).
- Assert fail-closed behavior (`NoTenant` when querying a tenanted model outside a tenant scope).

## 4. Verification Checklist

Before finishing any tenancy change:
1. `cargo test` — including at least one cross-tenant isolation test.
2. `cargo clippy --all-targets -- -D warnings`.
3. Verify Artisan commands if migrations/hooks changed: `cargo run -- tenant:list`, `cargo run -- tenant:migrate --all` (or `--continue-on-error` for fleet rollouts).
