# Laravel Tenanted Documentation

Welcome to the documentation for **`laravel-tenanted`** — database-per-tenant multi-tenancy for [`laravel-rust`](https://github.com/laravel/rust-framework).

## Guides

1. **[Getting Started & Architecture](getting-started.md)**
   How `DatabaseManager::using_connection`, `laravel::context`, and `require_tenant()` work under the hood, adding `laravel-tenanted` to an existing app, and strict InfoSec tenant ID sanitization.
2. **[Configuration Reference & Real-World Recipes](configuration.md)**
   Every `TENANT_*` environment variable, all 27 `TenancyBuilder` methods, plus copy-pasteable recipes for Laravel Cloud + LiteBucket auto-setup, custom customer domains, Postgres-per-tenant, and shadcn's UI SDK starter kit.
3. **[Tenant Resolution & Routing](resolution-and-routing.md)**
   Subdomains + automatic `TrustHosts`, HTTP headers, custom `resolve_tenant` closures, `Tenant` & `Option<Tenant>` controller extractors, Route Model Binding isolation, per-tenant validation (`unique` / `exists`), and typed HTTP errors.
3. **[Models, Migrations & Central Data](models-migrations-and-central.md)**
   Tenanted models vs. `#[model(connection = "central")]`, `without_tenant`, `using_tenant`, `for_each`, transactional schema blueprint migrations, LRU connection pool eviction, custom hooks, and built-in `tenant:*` Artisan commands.
4. **[Queues, Cache, Storage, Events & Testing](queues-cache-and-events.md)**
   Automatic `laravel::context` job propagation via `TenantQueueMiddleware`, structured logs, the fail-closed `"tenanted"` cache driver + `cache()` wrapper, tenant-scoped file storage (`TenantedStorage`), lifecycle events, and isolated parallel testing with `TempTenants`.
5. **[Inertia + React Starter Kit: Org Switcher & Super-Admin Tenancy](inertia-org-switcher.md)**
   Drop-in recipe for adding `.session("active_org")`, central `User`/`Organization`/`OrganizationMembership` models, super-admin org switching, and a shadcn/React `<OrgSwitcher />` sidebar menu to `laravel-rust` + Inertia apps.
6. **[Deployment Guide](deployment.md)**
   Deploying with Docker / VPS / Kamal, Fly.io persistent volumes, Laravel Cloud + PostgreSQL, or ephemeral SQLite with LiteBucket — plus wildcard TLS, reverse proxies, backups, and GDPR offboarding.

## Starter App & API Docs

- **[Deployable Multi-Tenant SaaS Starter](../examples/deployable-saas/)** — Interactive web playground UI, JSON API, `Dockerfile`, `fly.toml`, and automated smoke test script.
- **[API Reference on docs.rs](https://docs.rs/laravel-tenanted)**
