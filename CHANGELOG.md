# Changelog

All notable changes to `laravel-tenanted` will be documented in this file.

## [0.8.0] - 2026-12-28

### Breaking Changes
- **Upgraded to `laravel-rust 0.7`** (from 0.4). Nothing else has changed: apps on 0.7 can depend on this crate again without a branch.

## [0.7.0] - 2026-12-16

### Breaking Changes
- **Upgraded to `laravel-rust 0.4`**:
  - Bumped `laravel-rust` dependency requirement to `0.4` (supporting Precognition live validation with tenant-scoped `unique(...)`/`exists(...)` rules, `#[job(unique)]`, SQLite `BEGIN IMMEDIATE` transactions, and `with_where` / `eq_if_some` / `find_or_fail` query APIs).
  - Updated `examples/deployable-saas` to `laravel-rust 0.4` with `.precognitive()` on `POST /api/invoices` and `#[job(unique)]` on `SendInvoiceReceipt`.

## [0.6.0] - 2026-12-08

### Breaking Changes
- **Upgraded to `laravel-rust 0.3`**:
  - Migrated database types from `laravel::db::AnyConnection` / `laravel::db::AnyTransaction` to `laravel::db::Connection` / `laravel::db::Transaction` (and `laravel::db::AssertSqlSafe`).
  - Added `laravel_tenanted::broadcast::wire_name(&Channel)` helper replacing removed `Channel::into_wire_name()`.

## [0.5.2] - 2026-12-08

### Performance & Reliability
- **Boxed tenant-scope futures (`run`, `run_existing`, `using_tenant`, `with_tenant`, `without_tenant`, `central`, `landlord`)**:
  - `Box::pin(fut)` at scope entry eliminates 6x stack-frame amplification of large `async` blocks in debug builds (preventing 2 MiB default test-thread stack overflows in downstream apps with large `using_tenant(...)` handlers/tests).
- **Thin hot-path stack frame in `TenantedBroadcastMiddleware`**:
  - Outlined and boxed the `POST /broadcasting/auth` verification and presence-response rewrite paths so non-broadcasting HTTP requests pay near-zero stack overhead and zero heap allocation.

## [0.5.1] - 2026-12-08

### Added & Security Hardening
- **First-class long-lived SSE revocation & sub-resource scoping guard (`TenantedSseGuard`, `SseAccess<S>`, `SseGuardConfig`)**:
  - Added `TenantedSseGuard::new` / `for_current_tenant` / `new_with_manager` (re-exported at crate root) so open `EventStream` connections continuously re-verify tenant existence (`TenantManager::exists_async`) and user authorization on configurable intervals, low-frequency events, and heartbeats — failing closed immediately when grants are revoked, a user is blocked/deleted, the `TenantManager` is unavailable, or the tenant is deleted (including races at stream construction).
  - Supports sub-tenant resource filtering via `SseAccess::Scoped(S)` + `guard.allows(...)` so resource-scoped grantees on a tenant-level SSE channel can never receive events for restricted sub-resources.
- **Fail-closed `POST /broadcasting/auth` support for `t.path_prefix(...)` apps**:
  - `TenantedBroadcastMiddleware` now supports path-prefix tenancy (`uses_path_prefix`) on Reverb's fixed `POST /broadcasting/auth` endpoint by strictly extracting `<tenant_id>` from `private-tenant.<tid>.*` / `presence-tenant.<tid>.*` (and cache variants) and running `manager.authorize_request(&request, &tid)` before any handler or tenant DB runs, while continuing to reject unscoped channels, cross-tenant channels, and subdomain apex-host requests with `403 Forbidden`.
- **Docs & skill**: Documented `TenantedSseGuard`, `path_prefix` `/broadcasting/auth`, and sub-tenant/resource-scoped authorization requirements on tenant-wide Reverb channels in `docs/queues-cache-and-events.md` and `skills/laravel-tenanted/SKILL.md`.

## [0.5.0] - 2026-12-07

### Breaking Changes
- **Signed session is now the zero-config default HTTP tenant resolver** (replacing `APP_URL`-inferred subdomains):
  - When no explicit resolver (`session`, `path_prefix`, `subdomain`, `header`, `resolve_tenant`, `middleware`) is configured on `TenancyBuilder` / `TenantedServiceProvider`, env resolution now follows:
    1. `TENANT_BASE_DOMAIN` (non-empty) → subdomain resolver (`<tenant>.<base_domain>`, optional `TENANT_HEADER` fallback if also set, plus automatic `TrustHosts`).
    2. `TENANT_HEADER` (non-empty) → header resolver (`ResolveTenantMiddleware::with_header`).
    3. Otherwise (zero-config default) → signed session resolver `ResolveTenantMiddleware::from_session("tenant")` (or `TENANT_SESSION_KEY` if set), automatically attached to both `web` (after `StartSession`) and `api` middleware groups — requiring **no wildcard DNS and no `.env` changes**.
  - Reverb origin hardening (`allowed_origins`) continues to use `TENANT_BASE_DOMAIN` or `APP_URL`.
  - Fail-closed authorization is unchanged: `from_session("tenant")` still requires `.with_tenancy_policy(...)` / `.authorize_policy(...)` / `.authorize_tenant(...)` (or explicit `.trust_signed_session()` / `.allow_public_tenants()`) in `APP_ENV=production`. `Application::configure().with_tenancy_policy(TenantPolicy::access)` is now a true 1-line, zero-`.env`, session-backed, fail-closed starter setup.
  - Apps previously relying on `APP_URL` implicitly enabling subdomain tenancy should either set `TENANT_BASE_DOMAIN=yourapp.com` or call `t.subdomain("yourapp.com")`.

### Added
- **First-class URL path-prefix tenant resolver (`path_prefix`)**:
  - Added `ResolveTenantMiddleware::from_path_prefix(prefix)`, `TenancyBuilder::path_prefix(prefix)`, and `TenantedServiceProvider::resolve_from_path_prefix(prefix)` (e.g. `t.path_prefix("/orgs")`).
  - Normalizes leading/trailing slashes (`"/orgs"`, `"orgs"`, `"/orgs/"` → matches `/orgs/{slug}` and `/orgs/{slug}/...`), ignores non-matching paths like `/login` or `/orgs`, rejects empty slugs and traversal/reserved slugs with `400 Bad Request`, marks the resolver `TenantResolverTrust::UntrustedHttp` (fail-closed until authorized or opted out), and attaches to both `web` and `api` middleware groups by default.

## [0.4.2] - 2026-12-07

### Added
- **First-class native `#[laravel::auth::policy]` tenant authorization**:
  - Added `WithTenancy::with_tenancy_policy(TenantPolicy::access)` on `Application::configure()` for **1-line production-ready tenancy** — infers the subdomain base domain from `TENANT_BASE_DOMAIN` or `APP_URL`, authorizes every tenant request via `request.can(ability, tenant)` on the central DB BEFORE opening the target tenant's DB, and automatically attaches `ResolveTenantMiddleware` to both `web` (after `StartSession`) and `api` middleware groups.
  - Added `.authorize_policy(TenantPolicy::access)` on `TenancyBuilder`, `ResolveTenantMiddleware`, and `TenantedServiceProvider` (plus `policy_authorizer`), supporting sync and async `#[policy]` methods taking `(&User, &str)` or `(Option<&User>, &str)` and returning `bool`, `laravel::auth::Access`, or `laravel::Result` of either — with **zero turbofish** at the call site.
  - Denied decisions (including guests on `(&User, &str)` policies and `Access::deny*` variants) map cleanly to `TenantAuthDecision::Deny` (`404 Not Found`, anti-enumeration) before the tenant database is ever opened.

## [0.4.1] - 2026-12-07

### Security Hardening
- **Durable, non-evictable cache epochs (`_tenanted_cache_epochs`)**: Per-tenant key & lock cache epochs are now persisted in a durable central/landlord DB table (auto-created across SQLite, PostgreSQL, and MySQL/MariaDB) in addition to the backing cache store. Redis `allkeys-lru` eviction or node restarts can no longer reset an epoch back to `0` or resurrect deleted/flushed tenant keys on slug reuse. Also fixed `evict_all` to bump both key and lock epochs across repository-wrapped stores.
- **Runtime fail-closed `/broadcasting/auth` enforcement**: `TenantedBroadcastMiddleware` now rejects (`403 Forbidden`) any `POST /broadcasting/auth` subscription (JSON or form-encoded) whose `channel_name` is not strictly prefixed for the active authorized tenant (`private-tenant.{id}.*`, `presence-tenant.{id}.*`, `private-cache-tenant.{id}.*`, `presence-cache-tenant.{id}.*`) unless explicitly allowlisted via `.allow_unscoped_broadcast_channel(...)` / `.allow_unscoped_broadcast_channels()`.
- **All named cache stores tenant-scoped by default**: `configure_tenanted_cache` now automatically wraps every pre-existing named store (`redis`, `database`, `memory`, `file`, `failover`, etc.) with `TenantedCacheStore` sharing the same durable epochs (keeping `"central"` / `"landlord"` explicitly unwrapped). Calling `laravel::cache::store("redis")` is now tenant-scoped by default.
- **Direct-provider Reverb `ClientEvents::Members` boot enforcement**: `TenantedServiceProvider::boot()` now also refuses `ClientEvents::Members` in production/staging unless `.allow_reverb_client_events(ClientEvents::Members)` was explicitly configured (preventing `config.discover("app")` from silently reverting whisper hardening).
- **Tightened framework-internal cache key allowlist & wildcard proxy warning**: Narrowed `is_framework_internal_key` to exact `laravel-rust` rate-limit/schedule/debounce key formats, added a `boot()` warning when host/subdomain tenancy runs with wildcard `TrustProxies::All` / Laravel Cloud, and updated `MissingTenantAuthorizer`'s hint text.

## [0.4.0] - 2026-12-07

### Breaking Security Hardening
- **Fail-closed Reverb & Broadcasting defaults**:
  - `TenantedServiceProvider::config` automatically tightens `config.reverb.apps[*].client_events` to `ClientEvents::None` (opt in via `.allow_reverb_client_events(...)`), refuses to boot in production/staging if `ClientEvents::All` is configured (`UnsafeReverbConfig`), and narrows wildcard `allowed_origins: ["*"]` to `[base_domain, *.base_domain]` (refusing wildcard origins in prod/staging unless `.allow_wildcard_reverb_origins()` is set).
  - `TenantedBroadcastMiddleware` automatically rewrites presence `channel_data.user_id` to `"{tenant}:{raw_id}"` and re-signs the Pusher/Reverb HMAC-SHA256 grant, eliminating cross-tenant `terminate_user` collisions.
  - Enforced Reverb's 164-byte channel limit and strict charset validation, added `private_cache` / `presence_cache` helpers, fail-closed `broadcast::public` / `guard_channel` (`PublicBroadcastChannelDisallowed`), and `terminate_tenant_user` / `delete()` Reverb termination hooks.
- **Fail-closed `TenantConfig::new` & production/staging env defaults**:
  - `TenantConfig::new(...)` now defaults to `require_tenant: true` and `auto_create: false` (explicit `.allow_landlord_fallback()` / `.auto_create(true)` opt-ins).
  - Env resolution runs inside `TenantedServiceProvider::config(&mut Config, &Env)` using `laravel::config::Env` (honoring `.env` and `.replace_env()`), treats every env except `local`/`testing`/`dev`/`development` (including `staging`, `preview`, `Production`, unset) as fail-closed, and never adds `localhost`/`127.0.0.1` to `TrustHosts` outside dev/test.
  - `.session(...)` now covers both `web` and `api` (`MiddlewareTarget::WebAndApi`); added `switch_tenant_session` / `clear_tenant_session` with session regeneration.
- **Unified `Host` / `X-Forwarded-Host` validation**: rejects conflicting `Host` vs trusted `X-Forwarded-Host`, duplicate/non-ASCII headers, and multi-label subdomain bypasses onto `X-Tenant-ID` fallback.
- **Backing-store cache epochs & external store wrapping**: `TenantedCacheStore` wraps external stores (`redis`, `database`, etc.) and persists per-tenant key/lock epochs in the backing store for multi-node & post-restart invalidation. Auto-pins central DB connections on database `queue`/`session`/`cache` drivers, routes framework cache keys (`rate_limit:`, `laravel:debounce:`, `framework/schedule-`) cleanly to `central:`, resolves per-Application `TenantedRuntimeHandles` without requiring `.install_global()`, and adds `laravel_tenanted::once` / `once_for`.
- **Queue, Tasks, Storage & DB lifecycle hardening**:
  - `TenantQueueMiddleware` never resurrects deleted tenants (permanently failing non-retryable on missing/invalid/absent tenants); added `run_in_job_tenant` for `Job::failed()`.
  - Added `active_tenant_checked` (failing closed on `CURRENT_TENANT` vs `Context` split-brain) and `laravel_tenanted::spawn` / `spawn_for_current` holding `OwnedInFlightGuard`.
  - `TenantedStorage` enforces local intra-disk symlink containment, refuses `"public"` / publicly-mounted local disks unless `.allow_public_disk()` is enabled, adds `temporary_url`/`temporary_upload_url`/`put_file`/`put_file_as`/`write_stream`, and propagates cleanup errors on `delete()`.
  - `sanitize_tenant_id` rejects reserved slugs (`central`, `landlord`, `default`, `admin`, `api`, `www`, `main`, etc.); `create_index` validates SQL identifiers; `TenantManager` prevents overwriting existing non-tenant connections, fences `connection()` during `delete()`, and drains pools before unlinking SQLite files.
- **Expanded `TenantIsolationAudit`**: now audits Reverb config, `Channels` registrations, `/broadcasting/auth`, and ungrouped `routing.routes(...)` bypassing group-scoped middleware.

## [0.3.1] - 2026-12-07

### Fixed
- **Physical cache key eviction on `TenantManager::delete()`**: `TenantCacheEpochs::evict_all` now deletes tracked physical keys directly on the underlying backing cache store (via registered `Weak` inner-store evictors) instead of calling `default_store()?.forget(&full_key)`, avoiding `NoTenant` errors and double-prefixing when `TenantedCacheStore` is the default store.
- **Concurrent `laravel::context` race fix**: Replaced `Drop`-only `ContextRestoreGuard` with per-`Context` reference-counted `ContextSyncFuture` so concurrent `tokio::join!` / `tokio::select!` scopes cannot clobber `laravel::context` while `laravel::task::spawn` continues inheriting the active tenant across `.await` points.
- **FQDN trailing-dot + `:port` normalization**: `ResolveTenantMiddleware::resolve_request` now normalizes trailing FQDN dots before `:port` (preserving IPv6 literals like `[::1]:443`) when validating `Host` against URI `:authority`.

## [0.3.0] - 2026-12-06

### Breaking Security Hardening
- **Production refuses to boot without tenant authorization (`TenantedError::TenantAuthorizationNotConfigured`)**: with `APP_ENV=production` or `prod` — and with `APP_ENV` unset, which laravel-rust treats as production — `TenantedServiceProvider::boot` now fails when a `ResolveTenantMiddleware` is configured without `.authorize_tenant(...)`, `.allow_public_tenants()`, or (session resolvers only) `.trust_signed_session()`. This includes zero-config `.with_tenancy()`, which resolves from `X-Tenant-ID` / subdomains. Other environments keep the boot warning and the per-request `500 MissingTenantAuthorizer`. Queue/CLI-only apps should call `.without_http_middleware()`.
- **Denied tenants render `404`, not `403`**: `TenantedError::UnauthorizedTenant` now maps to `404 Not Found` and its message is identical to `TenantNotFound` (``tenant `acme` does not exist``), so outsiders cannot probe which tenant slugs exist. `laravel_tenanted::authorize_request` returns the same. Broadcast channel auth (`tenanted_private` / `tenanted_presence`) keeps answering `403`, matching how `laravel::broadcast` reports every denied subscription. `TenantIsolationAudit` now accepts `401`/`403`/`404` by default but fails any probe that entered the tenant scope (new `TenantRouteProbe::entered_tenant`), so a handler's own record-not-found `404` cannot hide a bypass.
- **Session-resolved tenants are authorized too**: `.session(...)` / `ResolveTenantMiddleware::from_session` no longer skip authorization. `.authorize_tenant(...)` runs on every session request (a revoked membership is refused on the next request). Keeping the previous trust-the-session behaviour now requires an explicit `.trust_signed_session()` on `TenancyBuilder`, `TenantedServiceProvider`, or `ResolveTenantMiddleware`.
- **Docs**: the README no longer claims "404 across tenants — zero IDOR"; it states that Route Model Binding is scoped to the active tenant's database and that `.authorize_tenant(...)` is what decides who may enter a tenant.
- **Fail-closed untrusted HTTP tenant resolution (`TenantedError::MissingTenantAuthorizer`, HTTP `500`)**: Untrusted HTTP resolvers (`subdomain`, `header`, `resolve_tenant`, `from_env`) now refuse to open a tenant database in **all** environments unless you configure `.authorize_tenant(...)`, switch to signed-session resolution (`.session("active_org")` / `ResolveTenantMiddleware::from_session(...)`), or explicitly opt in to public multi-tenant access with `.allow_public_tenants()`. `TenantedServiceProvider::boot` also logs a clear `tracing::warn!` if an untrusted resolver is booted without authorization.

### Added
- **First-class middleware-level tenant authorization (`.authorize_tenant(...)`)**: Available on `TenancyBuilder`, `TenantedServiceProvider`, and `ResolveTenantMiddleware`. Accepts inline Rust 2024 async closures (`async |req: &Request, tenant: &str| { ... }`), named `async fn`s, or custom `TenantAuthorizer` implementations, supporting `TenantAuthOutcome` returns for `()`, `bool` (`false` -> `403 TenantedError::UnauthorizedTenant`), `Option<laravel::http::Response>` (short-circuit e.g. `302 Redirect`), and `TenantAuthDecision`. Always executes on the central/landlord connection (`without_tenant`) AFTER `sanitize_tenant_id` and BEFORE opening the target tenant's database pool.
- **Automatic Web + API middleware coverage**: Added `.on_api_middleware()` and `.on_web_and_api_middleware()` on `TenancyBuilder` and `TenantedServiceProvider` so apps with both Inertia/session web routes and Bearer-token `/api/...` routes share the exact same `ResolveTenantMiddleware` and `authorize_tenant` hook.
- **Fail-closed tenant-scoped broadcasting & WebSocket channels (`laravel_tenanted::broadcast`)**:
  - `TenantManager::authorize_request(&request, &tenant)` & top-level `laravel_tenanted::authorize_request(&request, &tenant)` reuse the app's single configured `TenantAuthPolicy` across HTTP, SSE, and WebSocket channel auth.
  - Fail-closed tenant-prefixed channel/topic helpers: `broadcast::private`, `presence`, `topic`, `channel_name` (fail closed with `NoTenant` outside a tenant scope) plus explicit `private_for`, `presence_for`, `topic_for`, `channel_name_for`.
  - `TenantedChannelsExt` on `laravel::broadcast::Channels` (`tenanted_private`, `tenanted_presence`): registers `tenant.{_tenanted_id}.<pattern>`, runs the app's configured tenant authorizer (or signed-session match) on `POST /broadcasting/auth` BEFORE opening the tenant DB, and executes the user's channel handler inside `TenantManager::run(&tenant, ...)`.
- **Reusable cross-tenant isolation test harness (`laravel_tenanted::testing`)**: Added `TenantIsolationAudit`, `TenantAuditReport`, `TenantRouteProbe`, `tenant_parameterized_routes`, and `routes_missing_tenant_middleware` to introspect `app.routes()`, catch missing middleware coverage on `/api/...` routes, and verify cross-tenant rejection across every route in a few lines.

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
