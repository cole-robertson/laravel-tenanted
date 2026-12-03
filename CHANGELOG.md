# Changelog

All notable changes to `laravel-tenanted` will be documented in this file.

## [0.1.0] - 2026-12-03

### Added
- Storage-agnostic database-per-tenant support for `laravel-rust` (works with local SQLite, PostgreSQL, MySQL, or LiteVault).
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
