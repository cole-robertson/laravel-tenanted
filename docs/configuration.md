# Configuration Reference & Real-World Recipes

Every `laravel-tenanted` setting can be configured **from environment variables** (with zero Rust boilerplate via `.with_tenancy_policy(TenantPolicy::access)` or `.with_tenancy()`) or **fluently in code** via `.with_tenancy_using(|t| { ... })`. Code settings always override env defaults.

---

## 1. Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `TENANT_DATABASE_URL` | `sqlite://storage/tenants/{tenant}/main.sqlite3?mode=rwc` | Per-tenant database URL template. Must contain `{tenant}` (or `%{tenant}`). Alias: `TENANT_DATABASE_URL_TEMPLATE`. |
| `TENANT_SESSION_KEY` | `tenant` | Default zero-config signed Laravel session key (used when neither `TENANT_BASE_DOMAIN` nor `TENANT_HEADER` is set). Automatically attached to both `web` and `api` middleware groups. |
| `TENANT_BASE_DOMAIN` | *(unset)* | When set, overrides the default session resolver with wildcard subdomain routing (`acme.<domain>`) and auto-configures `TrustHosts` for `<domain>` and `*.<domain>`. (Note: `APP_URL` is still used for Reverb `allowed_origins` hardening, not to implicitly enable subdomain tenancy.) |
| `TENANT_HEADER` | *(unset)* | When set (and `TENANT_BASE_DOMAIN` is unset), overrides the default session resolver with an HTTP header resolver (e.g. `X-Tenant-ID`). When combined with `TENANT_BASE_DOMAIN`, acts as an explicit header fallback. |
| `TENANT_REQUIRE` | `true` | Fail-closed guard: queries on tenanted models outside a tenant scope fail with `NoTenant` instead of hitting a shared DB. |
| `TENANT_AUTO_CREATE` | `false` when `APP_ENV=production`, `true` otherwise | Automatically create & migrate a tenant DB on first request. Keep `false` in production so bot traffic cannot create DBs. |
| `TENANT_MAX_OPEN` | `64` | Maximum open tenant connection pools cached in the LRU pool before least-recently-used idle pools are evicted. |
| `TENANT_MAX_CONNECTIONS` | `4` | Maximum SQLx connections per open tenant pool. |
| `TENANT_CONTEXT_KEY` | `tenant` | Structured logging key written into `laravel::context` (and propagated to queue jobs). |
| `TENANT_CENTRAL_CONNECTION` | *(none)* | Optional named central/landlord connection (e.g. `"central"`). Excluded from tenant rewriting. |

---

## 2. `TenancyBuilder` Method Reference

Every method available inside `Application::configure().with_tenancy_using(|t| { ... })`:

### Database & Pool

| Method | Signature | What it does |
|---|---|---|
| `database` | `t.database("sqlite://.../tenants/{tenant}/main.sqlite3?mode=rwc")` | Sets the per-tenant URL template (`url_template` is an alias). |
| `central_connection` | `t.central_connection("central")` | Marks a central/landlord DB connection for users, orgs, and billing. |
| `require_tenant` | `t.require_tenant(true)` | Enables/disables fail-closed default connection guard (`true` by default). |
| `auto_create` | `t.auto_create(false)` | Controls whether unknown tenants are created on the fly (`false` in `APP_ENV=production`). |
| `max_open_tenants` | `t.max_open_tenants(128)` | Sets the LRU open-tenant pool capacity (default `64`). |
| `max_connections_per_tenant` | `t.max_connections_per_tenant(4)` | Sets SQLx `max_connections` per tenant pool (default `4`). |

### Resolution & HTTP Middleware

| Method | Signature | What it does |
|---|---|---|
| `session` | `t.session("tenant")` | Resolves tenants from a signed Laravel session key (the zero-config default is `"tenant"`). Automatically runs on BOTH `web` (after `StartSession`) and `api` middleware groups. Pair with `.authorize_policy(...)` / `.authorize_tenant(...)`, which re-checks membership on every request, or opt out with `.trust_signed_session()`. |
| `path_prefix` | `t.path_prefix("/orgs")` | Resolves tenants from a URL path prefix (`/orgs/{slug}` and `/orgs/{slug}/...`). Normalizes leading/trailing slashes, leaves non-matching paths (`/login`, `/orgs`) untenanted, rejects empty/traversal slugs with `400`, and automatically attaches to `web` + `api` middleware groups. Pair with `.authorize_policy(...)` / `.authorize_tenant(...)` or `.allow_public_tenants()`. |
| `subdomain` | `t.subdomain("yourapp.com")` | Resolves `<tenant>.yourapp.com` and registers `TrustHosts` for `yourapp.com` + `*.yourapp.com`. |
| `subdomain_only` | `t.subdomain_only()` | Disables any HTTP header fallback so only subdomains resolve tenants (already the default on `t.subdomain(...)`). |
| `with_header_fallback` | `t.with_header_fallback("x-tenant-id")` | Explicitly opts in to an HTTP header fallback when subdomain resolution does not match (e.g. local dev or trusted API gateway). |
| `header` | `t.header("X-Tenant-ID")` | Resolves tenants from a custom HTTP header. |
| `resolve_tenant` | `t.resolve_tenant(\|req\| ...)` | Custom tenant resolver closure (e.g. custom host map or composite lookup). Untrusted by default — pair with `.authorize_policy(...)` / `.authorize_tenant(...)` or `.allow_public_tenants()`. |
| `authorize_policy` | `t.authorize_policy(TenantPolicy::access)` | Middleware-level tenant authorizer powered by a native `#[laravel::auth::policy]` method (`(&User, &str)` or `(Option<&User>, &str)`, sync or async, returning `bool`, `Access`, or `laravel::Result` of either — zero turbofish). Runs `request.can(ability, tenant)` on the central/landlord DB BEFORE opening the target tenant's DB, maps denials & guests to `404 Not Found`, and automatically attaches `ResolveTenantMiddleware` to both `web` (after `StartSession`) and `api` middleware groups. Also available as a 1-liner: `Application::configure().with_tenancy_policy(TenantPolicy::access)`. |
| `authorize_tenant` | `t.authorize_tenant(async \|req: &Request, tenant: &str\| { ... })` | Middleware-level tenant authorizer running on the central/landlord DB AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's DB. Accepts inline async closures, named `async fn`s, or `TenantAuthorizer` structs returning `bool`, `()`, `Option<Response>`, or `TenantAuthDecision`. Also reused automatically by `TenantedChannelsExt` (`POST /broadcasting/auth`) and `laravel_tenanted::authorize_request`. |
| `allow_public_tenants` | `t.allow_public_tenants()` | Explicitly opts in to allowing tenant resolution without `.authorize_tenant(...)` (for public multi-tenant storefronts, docs, or demos). Without either, the app refuses to boot with `APP_ENV=production` and refuses tenant requests with `500 MissingTenantAuthorizer` elsewhere. |
| `trust_signed_session` | `t.trust_signed_session()` | `session(...)` only: enter the session's tenant without an authorizer. Revoked memberships keep access until the session changes — prefer `.authorize_tenant(...)`. |
| `ignore_subdomains` | `t.ignore_subdomains(["www", "api", "admin", "status"])` | Subdomains treated as central/untenanted (defaults to `["www", "api", "admin"]`). |
| `require_http_tenant` | `t.require_http_tenant()` | Rejects every HTTP request without a resolved tenant (`400` / `404`), instead of leaving public routes untenanted. |
| `on_web_middleware` | `t.on_web_middleware()` | Attaches tenant middleware to the `web` group (after sessions/cookies). Note: leaves `/api/...` routes unscoped — use `.on_web_and_api_middleware()` when your app serves both web and API routes. |
| `on_api_middleware` | `t.on_api_middleware()` | Attaches tenant middleware to the `api` middleware group. |
| `on_web_and_api_middleware` | `t.on_web_and_api_middleware()` | Attaches `ResolveTenantMiddleware` (with the same `authorize_tenant` hook) to BOTH the `web` and `api` middleware groups in one call. |
| `middleware` | `t.middleware(custom_mw)` | Replaces the auto-configured `ResolveTenantMiddleware` with a hand-built instance. |
| `without_http_middleware` | `t.without_http_middleware()` | Disables automatic HTTP middleware registration (e.g. pure worker/CLI binaries or route-group-only middleware). |
| `without_auto_trust_hosts` | `t.without_auto_trust_hosts()` | Opts out of automatic `TrustHosts` registration when managing `TrustHosts` yourself. |

### Migrations & Lifecycle Hooks

| Method | Signature | What it does |
|---|---|---|
| `create_table` | `t.create_table("projects", \|table\| { ... })` | Adds a transactional Laravel Blueprint `CREATE TABLE` migration (auto-named `create_<table>_table`). |
| `create_table_named` | `t.create_table_named("0001_projects", "projects", \|table\| { ... })` | Explicit migration name for strict ordering. |
| `alter_table` | `t.alter_table("0002_add_slug", "projects", \|table\| { ... })` | Adds a transactional Blueprint `ALTER TABLE` migration. |
| `schema_migration` | `t.schema_migration("0003_custom", \|schema\| Box::pin(...))` | Runs arbitrary async schema builder operations inside a tenant migration. |
| `sql_migration` | `t.sql_migration("0004_idx", "CREATE INDEX ...")` | Runs raw SQL inside a tenant migration. |
| `create_index` | `t.create_index("0004_idx", "idx_projects_status", "projects", "status, created_at DESC")` | Adds an idempotent `CREATE INDEX IF NOT EXISTS` migration for composite or covering indexes. |
| `migration` | `t.migration(custom_migration)` | Registers any `IntoTenantMigration` implementation. |
| `check_exists` | `t.check_exists(\|tenant_id\| Ok(exists))` | Custom existence check (used when `auto_create(false)` for Postgres/S3/R2 backends). |
| `discover_tenants` | `t.discover_tenants(\|\| Ok(vec![...]))` | Custom tenant discovery callback powering `tenant:list` and `tenant:migrate --all`. |
| `on_delete` | `t.on_delete(\|tenant_id\| Ok(()))` | Cleanup hook called by `tenant:delete <id> --force` (e.g. `DROP DATABASE` or S3 shred). |

### Cache, Storage, Commands & Advanced

| Method | Signature | What it does |
|---|---|---|
| `keep_default_cache` | `t.keep_default_cache()` | Registers the `"tenanted"` cache store without replacing your app's default cache store. |
| `allow_untenanted_cache` | `t.allow_untenanted_cache()` | Allows cache calls outside a tenant scope (e.g. login rate-limiters and public pages) using a `"global:"` namespace. |
| `without_tenanted_cache` | `t.without_tenanted_cache()` | Skips registering the `"tenanted"` cache store altogether. |
| `storage_prefix` | `t.storage_prefix("tenants")` | Custom prefix used by `TenantedStorage` (`tenants/<id>/...`). |
| `cleanup_storage_disk` | `t.cleanup_storage_disk("local")` | Automatically deletes a tenant's files from the named disk during `tenant:delete`. |
| `without_commands` | `t.without_commands()` | Skips registering the 5 `tenant:*` Artisan commands. |
| `install_global` | `t.install_global()` | Installs the manager into the global `laravel_tenanted::*` handle even in non-global/test setups. |
| `config_mut` | `t.config_mut()` | Direct mutable escape hatch to the underlying `TenantConfig`. |
| `TenancyBuilder::from_env()` | `TenancyBuilder::from_env()` | Constructs a builder pre-loaded from the environment variables above. |

---

## 3. Real-World Recipes

### Recipe A — Laravel Cloud + `laravel-litebucket` Auto-Setup (Zero Postgres, Zero Disk)

Run database-per-tenant SQLite on **stateless Laravel Cloud containers** with zero Postgres server and zero persistent disk. Attach a Laravel Cloud Object Storage (Cloudflare R2) bucket to your environment and Laravel Cloud automatically injects `FILESYSTEM_ENDPOINT`, `FILESYSTEM_BUCKET`, `FILESYSTEM_ACCESS_KEY_ID`, `FILESYSTEM_SECRET_ACCESS_KEY`, and `FILESYSTEM_REGION` — `laravel-litebucket` discovers them automatically with **zero S3 credentials to copy-paste**.

Set just two variables in your Laravel Cloud environment:

```dotenv
LITEBUCKET_VFS=1
LITEBUCKET_ENCRYPTION_KEY=pass:replace-with-a-strong-secret-passphrase
```

**`Cargo.toml`:**

```toml
[dependencies]
laravel-rust = { version = "0.2", features = ["database-sqlite"] }
laravel-tenanted = "0.5"
laravel-litebucket = "0.2"
```

**`src/config/database.rs`** — strict zero-RPO central DB in R2 when `LITEBUCKET_VFS=1`, plain local SQLite in dev/tests:

```rust
use laravel::config::database::{ConnectionConfig, Database};
use laravel::config::{self, Env};

#[config::section]
fn database(env: &Env) -> Database {
    let mut database = Database::from_env(env);
    let use_litebucket = env
        .get::<String>("LITEBUCKET_VFS")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);

    let central_url = if use_litebucket {
        // Strict mode: every central auth/org commit is durable in R2 before returning
        laravel_litebucket::database_url_strict("central/main")
    } else {
        "sqlite://storage/database/central.sqlite3?mode=rwc".to_owned()
    };

    database.default = "central".to_owned();
    database
        .add_connection("central", ConnectionConfig::new(central_url))
        .apply_env(env);
    database
}
```

**`src/app.rs`** — 1-line `t.litebucket_from_env()` wires tenant URLs, per-tenant HKDF encryption, existence checks, discovery, and GDPR shred hooks when `LITEBUCKET_VFS=1`, while keeping local SQLite for `cargo test` and local dev:

```rust
use laravel::foundation::ApplicationBuilder;
use laravel::{Application, model};
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::db::migrations!(fn migrations = "database/migrations");

pub fn configure() -> ApplicationBuilder {
    Application::configure()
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
}
```

> This exact pattern powers the live demo at **[demo.litebucket.dev](https://demo.litebucket.dev)** — running on Laravel Cloud with zero Postgres and zero persistent disk.

---

### Recipe B — Custom Customer Domains (`app.acmecorp.com`) + Subdomain Fallback

Use `t.resolve_tenant(...)` to look up custom domains in your central database while falling back to `<slug>.myapp.com`:

```rust
use laravel_tenanted::{WithTenancy, without_tenant};

Application::configure()
    .with_tenancy_using(|t| {
        t.central_connection("central")
            .auto_create(false)
            .without_auto_trust_hosts() // allow customer domains via your proxy/TLS layer
            .resolve_tenant(|req| {
                let host = req
                    .headers()
                    .get("host")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .split(':')
                    .next()
                    .unwrap_or("")
                    .to_ascii_lowercase();

                Box::pin(async move {
                    // 1. Standard subdomain: acme.myapp.com
                    if let Some(sub) = host.strip_suffix(".myapp.com") {
                        if !matches!(sub, "" | "www" | "api" | "admin") {
                            return Ok(Some(sub.to_string()));
                        }
                        return Ok(None);
                    }

                    // 2. Custom customer domain lookup against central DB
                    without_tenant(async move {
                        let domain = CustomDomain::query()
                            .filter(CustomDomain::hostname.eq(host))
                            .filter(CustomDomain::verified.eq(true))
                            .first()
                            .await?;
                        Ok(domain.map(|d| d.tenant_slug))
                    })
                    .await
                })
            });
    })
```

---

### Recipe C — PostgreSQL Structural Isolation (Schema-per-Tenant on One Database)

`laravel-tenanted` is built for **structural isolation** (zero `tenant_id` columns, zero row-level scoping bugs). While SQLite + `laravel-litebucket` is the primary target where database-per-tenant is genuinely free, on **PostgreSQL** you should usually isolate tenants by **schema inside a single Postgres database** (one server, one database — works on Laravel Cloud Postgres, Neon, and RDS without `CREATEDB` permissions):

```toml
[dependencies]
laravel-rust = { version = "0.2", features = ["database-postgres"] }
laravel-tenanted = { version = "0.5", default-features = false, features = ["postgres"] }
```

```rust
Application::configure()
    .with_tenancy_using(|t| {
        // One Postgres server, ONE database (`myapp`), isolated schema per tenant via `search_path`:
        t.database("postgres://app:secret@db.internal:5432/myapp?options=-c%20search_path%3D%22tenant_{tenant}%22")
            .central_connection("central")
            .subdomain("myapp.com")
            .auto_create(false)
            .max_open_tenants(32)
            .max_connections_per_tenant(2)
            .check_exists(|tenant_id| {
                // Verify the tenant schema exists in `information_schema.schemata`
                // (or check your central `organizations` table)
                Ok(true)
            })
            .discover_tenants(|| {
                // Query active tenant slugs from your central `organizations` table
                Ok(vec!["acme".into(), "globex".into()])
            })
            .on_delete(|tenant_id| {
                tracing::info!(tenant = tenant_id, "DROP SCHEMA IF EXISTS \"tenant_{tenant_id}\" CASCADE");
                Ok(())
            });
    })
```

> **Enterprise alternative (logical DB-per-tenant on one server):** If compliance requires separate logical databases on the same Postgres server (`CREATE DATABASE tenant_acme`, similar to PHP Laravel's `stancl/tenancy`), point `t.database(...)` at `"postgres://app:secret@db.internal:5432/tenant_{tenant}"` instead.
>
> **Looking for shared-table `tenant_id` / Postgres RLS?** That's a different architectural model — `laravel-tenanted` intentionally focuses on structural isolation (separate databases or schemas).

---

### Recipe D — Starting Fresh with shadcn's Official Laravel Rust UI SDK Kit

Combine Laravel's Rust template, [shadcn's official UI SDK starter kit](https://github.com/shadcn/laravel-starter-kits/tree/main/rust-react), `laravel-tenanted`, and `laravel-litebucket`:

```bash
laravel new my-saas --rust
cd my-saas
npx shadcn add shadcn/laravel-starter-kits/rust-react
cargo add laravel-tenanted laravel-litebucket
```

Or clone the ready-to-deploy reference app with Auth + Org Switcher + Super-Admin + LiteBucket R2 already wired: **[cole-robertson/litebucket-laravel-demo](https://github.com/cole-robertson/litebucket-laravel-demo)** (`tenancy-org-switcher` and `litebucket-demo` branches).
