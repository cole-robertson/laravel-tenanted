# Changelog

All notable changes to `laravel-tenanted` will be documented in this file.

## [0.3.0] - Unreleased

### Security — fail-closed tenant authorization (breaking for apps without an authorizer)

Until now `ResolveTenantMiddleware` entered whatever tenant the request named — via subdomain, header, path (`resolve_tenant`), or session key, all client-controlled — and left checking that the signed-in user belongs to it to each handler. One handler that forgot was enough for any registered user to read another tenant's data by changing the slug. Database-per-tenant isolation (and the Route Model Binding `404`) only protect you *after* the right tenant is chosen; the README's "404 across tenants — zero IDOR" claim overstated that and has been corrected.

- **New: `authorize(|request, tenant| Box::pin(async move { ... }))`** on `TenancyBuilder`, `TenantedServiceProvider`, and `ResolveTenantMiddleware`. Runs after the tenant is resolved and sanitized and **before** `TenantManager::run`, on the central connection. `Ok(false)` → `404 Not Found` (`TenantNotFound`, indistinguishable from a missing tenant); the handler never runs and the tenant database is never opened — or, with `auto_create(true)`, never created. Errors propagate unchanged. Not called when no tenant is resolved.
- **New: `allow_unauthorized_tenants()`** on the same three types: an explicit, greppable opt-out for apps where naming a tenant *is* the access model (public per-tenant sites, single-tenant / on-prem deployments, demos, tests).
- **Breaking: boot fails in production without one of the two.** When HTTP tenant resolution is configured and neither is set, `TenantedServiceProvider::boot` returns `TenantedError::AuthorizationNotConfigured` if `APP_ENV` is `production`/`prod` — which is also laravel-rust's default when `APP_ENV` is unset. Every other environment boots and logs a `tracing` warning, so local development and staging keep working while the gap is visible. A `ResolveTenantMiddleware` appended by hand (bypassing the provider) refuses tenant requests with `500` in production for the same reason. Apps without HTTP resolution (`without_http_middleware()`) are unaffected.
- **Why break instead of warn:** a warning in production is exactly the silent-success failure that caused this; a boot error is loud, happens at deploy time rather than in a breach, and the fix is one line either way. Non-production environments only warn so upgrading doesn't break dev loops or test suites that set `APP_ENV=local`/`testing`. Tests built on `Env::default()` count as production (laravel-rust's default) and need `.authorize(...)` or `.allow_unauthorized_tenants()`.
- **New:** `TenantedError::AuthorizationNotConfigured` (`500`), `ResolveTenantMiddleware::has_authorization()`, and the `TenantAuthorizer` / `AuthorizeFuture` type aliases.
- The middleware now sanitizes the tenant ID before authorizing, so the authorizer always sees the same normalized ID the tenant database uses (`ACME` → `acme`; invalid IDs still `400`).

#### Upgrading from 0.2

```rust
.with_tenancy_using(|t| {
    t.session("active_org") // or subdomain / header / resolve_tenant
        .authorize(|request, tenant| Box::pin(async move {
            let Some(user) = request.user::<User>().await? else { return Ok(false) };
            user.is_member_of(tenant).await
        }));
})
```

If the authorizer reads the session-authenticated user, make sure the middleware runs after `StartSession` (`t.session(...)` does this already; otherwise add `.on_web_middleware()`).

**Companion crates:** `laravel-litebucket` 0.2.x depends on `laravel-tenanted` 0.2, so its `t.litebucket()` / `t.litebucket_from_env()` builder extension won't apply to a 0.3 `TenancyBuilder` until `laravel-litebucket` publishes a release depending on 0.3.

## [0.2.4] - 2026-12-06

### Added
- **Non-blocking `TenantManager::list_tenants_async()`**: offloads custom `discover_tenants` hooks (e.g. S3/R2 tenant listing) onto Tokio's blocking pool so async workers are never stalled.
- **Fleet-safe migrations (`migrate_all_report(continue_on_error)` & `tenant:migrate --all --continue-on-error`)**: continues migrating remaining tenants when a single tenant fails, printing a per-tenant summary and returning a combined error if any tenant failed.
- **`TenancyBuilder::create_index(...)` & `TenantConfig::create_index(...)`**: idempotent `CREATE INDEX IF NOT EXISTS` migration helper for composite and covering SQLite indexes.
- **Automated CI & release pipeline**: added MySQL-only feature check, doctests, and one-tag automated crates.io + GitHub Releases workflow.

### Fixed
- Updated stale `laravel_rust_litebucket::` doc references to `laravel_litebucket::` and clarified `laravel_tenanted::connection().await?` usage inside `using_tenant` / `run` blocks.

## [0.2.0 - 0.2.3] - 2026-12-05

### Added & Hardened
- Upgraded to `laravel-rust 0.2` (Rust 2024 edition), added non-blocking `exists_async` / `delete_fn` offload onto `spawn_blocking`, single-flight cold opens, and companion `laravel-litebucket` 1-line `t.litebucket()` integration.

## [0.1.3] - 2026-12-03

### Added
- **Session-based org switcher support**: `t.session("active_org")` on `TenancyBuilder` and `TenantedServiceProvider::resolve_from_session("active_org")` + `.on_web_middleware()`, automatically attaching `ResolveTenantMiddleware` to the `web` middleware group (after `StartSession`) so signed Laravel sessions work seamlessly for Inertia / React org switchers and super-admin workspace switching.
- Complete Inertia + React starter kit guide ([`docs/inertia-org-switcher.md`](docs/inertia-org-switcher.md)).
- Upgraded `examples/deployable-saas` with interactive `TenantedStorage` panel, 1-click 20-tenant LRU Scale Burst lever, timestamped & filterable lifecycle event stream (`Lifecycle` / `All` / `Evictions`), and fixed `1280px` sticky sidebar layout.

## [0.1.2] - 2026-12-03

### Added
- **Tenant-scoped file storage (`TenantedStorage`)**: `laravel_tenanted::storage()`, `laravel_tenanted::storage_disk("s3")`, and `TenantManager::storage()` / `storage_disk(...)` wrap any `laravel::storage::Disk` (`local`, `public`, `s3`, `laravel_cloud`, `read_through`), automatically prefixing every path with `tenants/{id}/` (configurable via `.storage_prefix(...)`), strictly blocking path traversal (`..`, `\`, null bytes), stripping the tenant prefix on `files()`/`all_files()`/`directories()`, and failing closed with `TenantedError::NoTenant` outside a tenant scope.
- **Automatic storage cleanup on tenant deletion**: opt in via `.cleanup_storage_disk("s3")` / `.cleanup_storage_disk("local")` on `TenantConfig` or `.with_tenancy_using(...)` so `TenantManager::delete(...)` removes the tenant's DB, cache, locks, AND uploaded files together.

### Concurrency Hardening
- **Linearized LRU eviction vs. concurrent re-open**: `add_connection`, `purge`, and `remove_connection` are now strictly linearized under `TenantManager`'s pool state lock, eliminating a 1-in-1,000 race caught by the 50-tenant `max_open_tenants=4` scale storm where an idle eviction could remove a connection just re-added by another thread.

## [0.1.1] - 2026-12-03

### Added
- Automagic one-line registration via `WithTenancy` (`Application::configure().with_tenancy()` and `.with_tenancy_using(|t| ...)`): automatically wires env-driven `TenantConfig`, fail-closed `require_tenant()`, `ResolveTenantMiddleware` + `TrustHosts`, `"tenanted"` cache store as default, `TenantManager`, and all 5 `tenant:*` Artisan commands.
- `TenantConfig::from_env()` reading `TENANT_DATABASE_URL`, `TENANT_AUTO_CREATE`, `TENANT_REQUIRE`, `TENANT_MAX_OPEN`, `TENANT_MAX_CONNECTIONS`, and `TENANT_CENTRAL_CONNECTION`.
- Zero-boilerplate schema blueprint helpers `create_table`, `create_table_named`, and `alter_table` on `TenantConfig` and `TenancyBuilder` (no `Box::pin(async move { ... })` needed).
- `TenantManager::cache()` and `TenantManager::cache_store()` helpers sharing epoch invalidation with `delete()`.
- Comprehensive production battle-test suite (`tests/battle_test.rs`).

### Security & Concurrency Hardening
- **In-flight LRU pinning**: `TenantManager::run` now pins active tenants with an RAII guard so LRU eviction never removes a connection pool out from under running queries/transactions (even with `max_open_tenants(1)`), releasing and evicting excess idle pools cleanly on exit, cancellation (`tokio::select!`), or panic.
- **Per-tenant serialization**: cold opens, lazy migrations, `create()`, and `delete()` now serialize per tenant — eliminating cold-open `add_connection` races, ghost LRU entries, duplicate `create()` TOCTOU races (`1×201`, rest `409`), and concurrent `delete()` `ENOENT` races (`1×200`, rest `404`).
- **Tenant-scoped cache `flush()` & delete invalidation**: `TenantedCacheStore::flush()` now fails closed outside a tenant and invalidates ONLY the active tenant's keys via per-tenant epochs without wiping other tenants or breaking active atomic locks; `TenantManager::delete()` invalidates both keys and locks so recreating a tenant slug never resurrects stale cached values.
- **HTTP subdomain anti-spoofing & header smuggling defense**: subdomain resolution now takes strict precedence over `X-Tenant-ID` header fallback, duplicate or non-ASCII `Host`/`X-Tenant-ID` headers are rejected with `400`, trailing FQDN dots and HTTP/2 `:authority` are handled cleanly, and `TENANT_HEADER=""` cleanly disables header fallback.
- **Scoped lifecycle events & queue/SQLite hardening**: `TenantEntered`/`TenantExited` now dispatch inside the active tenant scope, `laravel_tenanted::run()` fails closed when unconfigured, `TenantQueueMiddleware::optional()` runs central jobs via `without_tenant()`, `PRAGMA busy_timeout` runs before `PRAGMA journal_mode = WAL`, `migrations` uses portable `laravel::db::query!` placeholders + unique constraint, `migrate()` respects `auto_create(false)`, and `delete()` also cleans `-journal` files.

## [0.1.0] - 2026-12-03

### Added
- Storage-agnostic database-per-tenant support for `laravel-rust` (works with local SQLite, PostgreSQL, MySQL, or LiteBucket).
- Native `DatabaseManager::using_connection` integration so vanilla `#[model]`, `create!`, `Model::query()`, `db::table()`, `db::query!()`, `db::transaction()`, route model binding, DB validation (`unique`/`exists`), and `laravel::task::spawn` automatically route to the active tenant.
- Fail-closed `TenantConfig::require_tenant()` guard and `TenantConfig::auto_create(false)` (`404 TenantNotFound`).
- Typed `TenantedError` with `#[derive(laravel::errors::Status)]` HTTP status rendering (`400` / `404` / `409` / `500`) and strict InfoSec `sanitize_tenant_id` validation.
- First-class `Tenant` and `Option<Tenant>` HTTP route extractors (`FromRequestParts` / `OptionalFromRequestParts`).
- `ResolveTenantMiddleware` (subdomain with automatic `TrustHosts`, header, custom closure, `.optional()`, `.required()`, `.ignore_subdomains(...)`).
- Automatic `laravel::context` propagation for structured logs and `laravel::queue` jobs via `TenantQueueMiddleware`.
- Native `"tenanted"` `laravel::cache::Store` driver + `cache()` / `cache_store()` helpers with fail-closed `tenant:{id}:` key and atomic lock isolation.
- Transactional schema blueprint and SQL migrations recorded in Laravel's standard `migrations` table, plus bounded LRU connection pool eviction.
- Native `#[event(at_dispatch)]` lifecycle events (`TenantEntered`, `TenantExited`, `TenantCreated`, `TenantMigrated`, `TenantEvicted`, `TenantDeleted`).
- Auto-registered Artisan commands (`tenant:create`, `tenant:migrate`, `tenant:list`, `tenant:evict`, `tenant:delete`).
- Ergonomic `without_tenant` / `using_tenant` / `run` / `for_each` facade functions and `testing::TempTenants` RAII helper.
