# Tenant Resolution & Routing

`laravel-tenanted` supports subdomain, HTTP header, and custom closure resolution — plus fail-closed tenant authorization, first-class `Tenant` / `Option<Tenant>` controller extractors, Route Model Binding, and per-tenant validation.

> **Every strategy below picks the tenant from client-controlled input.** Pair it with [`authorize`](#tenant-authorization-authorize) — in production the app refuses to boot until you do (or explicitly opt out with `.allow_unauthorized_tenants()`).

---

## Resolution Strategies

### 1. Subdomain Resolution (`acme.myapp.com`)

```rust
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.subdomain("myapp.com");
    })
```

What this configures automatically:
- Extracts `<tenant>` from `<tenant>.myapp.com` (case-insensitive, port-stripped, trailing FQDN dot stripped, HTTP/2 `:authority` aware, ignores `www`/`api`/`admin` by default).
- **Subdomain-only by default** — untrusted `X-Tenant-ID` headers on apex or ignored subdomains (`www`/`api`/`admin`) are ignored unless you explicitly opt in via `.with_header_fallback("x-tenant-id")`. Duplicate/non-ASCII headers and `Host`/URI `:authority` mismatches are rejected with `400 Bad Request`.
- Automatically updates `laravel-rust`'s `TrustHosts` middleware to allow `myapp.com`, `*.myapp.com`, and the host from `APP_URL` (plus `localhost`/`127.0.0.1` in non-production environments only). Disable with `.without_auto_trust_hosts()` if you manage `TrustHosts` manually.

To customize ignored subdomains or explicitly opt in to an `X-Tenant-ID` header fallback (e.g. for local dev or trusted API gateways):

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.subdomain("myapp.com")
            .ignore_subdomains(["www", "api", "admin", "status"])
            .with_header_fallback("x-tenant-id");
    })
```

### 2. Header Resolution (`X-Tenant-ID` / `X-Workspace-ID`)

Ideal for APIs, mobile clients, or internal microservices:

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.header("x-tenant-id");
    })
```

### 3. Signed Session Resolution (`t.session("active_org")`)

Ideal for SaaS apps with a sidebar organization/account switcher (including Inertia + React apps):

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.session("active_org")
            .central_connection("central")
            .auto_create(false);
    })
```

`t.session("active_org")` automatically attaches `ResolveTenantMiddleware` to the **`web` middleware group** (running right after `StartSession`) so it reads the active tenant from the encrypted Laravel session cookie. Public routes (`/login`, `/register`) pass through cleanly when the session key is absent. See the [Inertia + React Org Switcher Guide](inertia-org-switcher.md) for a full walkthrough including Super Admin org switching.

### 4. Custom Resolver Closure (`resolve_tenant`)

The direct Rust equivalent of `activerecord-tenanted`'s `tenant_resolver = ->(request) { ... }`. Return `Some(tenant_id)` for tenant requests, or `None` for public/marketing/health routes:

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.resolve_tenant(|req| {
            // Example: path-prefix tenancy (`/<tenant>/invoices`)
            let first_segment = req.path().trim_start_matches('/').split('/').next()?;
            if matches!(first_segment, "" | "health" | "signup" | "login") {
                return None;
            }
            Some(first_segment.to_owned())
        });
    })
```

`.resolve_tenant(...)` automatically marks the middleware `.optional()` so returning `None` lets public routes run cleanly while tenant routes stay protected by `Tenant` extractors and `.require_tenant()`.

---

## Tenant Authorization (`authorize`)

Resolution answers *which* tenant a request names; authorization answers *whether this request may enter it*. Without it, any signed-in user (or anonymous client) who types another org's slug, subdomain, or header gets that org's data — every handler would have to re-check membership, and the one that forgets leaks.

```rust
laravel::Application::configure()
    .with_auth(|auth, _| {
        auth.session::<model::Users<User>>();
    })
    .with_tenancy_using(|t| {
        t.resolve_tenant(|req| path_slug(req))
            .on_web_middleware() // run after StartSession so `request.user()` sees the session
            .central_connection("central")
            .authorize(|request, tenant| {
                Box::pin(async move {
                    let Some(user) = request.user::<User>().await? else {
                        return Ok(false);
                    };
                    OrganizationMembership::query()
                        .where_eq(OrganizationMembership::user_id, user.id)
                        .where_eq(OrganizationMembership::org_slug, tenant)
                        .exists()
                        .await
                })
            });
    })
```

Semantics:

| | |
|---|---|
| **When it runs** | In `ResolveTenantMiddleware`, after the tenant ID is resolved and sanitized, **before** `TenantManager::run` — so a denied request never opens (or with `auto_create(true)`, creates) the tenant database. |
| **Where it runs** | Outside any tenant scope, on the central connection (`without_tenant`), so central models can be queried directly. |
| **Arguments** | `(&Request, &str)` — the request and the sanitized tenant ID. Return `Ok(true)` to allow, `Ok(false)` to deny. |
| **Deny** | `404 Not Found` (`TenantedError::TenantNotFound`) — indistinguishable from a tenant that does not exist. |
| **Errors** | Propagate unchanged. To send guests to a login page instead of a `404`, return your auth error (e.g. `laravel::abort(401)`) for `None` users. |
| **No tenant resolved** | Not called; public routes behave exactly as before. |
| **Order** | `t.authorize(...)` applies to whichever resolver is configured, before or after the `subdomain` / `header` / `session` / `resolve_tenant` call. |

Super-admin "view as any org" is just another branch in the callback (`if user.is_super_admin { return Ok(true) }`).

### Fail-closed default

If HTTP resolution is configured but **neither** `authorize(...)` **nor** `allow_unauthorized_tenants()` is set:

- `APP_ENV=production` (also laravel-rust's default when `APP_ENV` is unset): `TenantedServiceProvider` refuses to boot with `TenantedError::AuthorizationNotConfigured`. A `ResolveTenantMiddleware` you append by hand (bypassing the provider) refuses tenant requests with `500`.
- Any other environment: the app boots, logs a `tracing` warning, and requests enter the named tenant (the pre-0.3 behavior) so local development keeps working.

### Opting out: `allow_unauthorized_tenants()`

```rust
t.subdomain("shops.example").allow_unauthorized_tenants();
```

Use it only when naming a tenant *is* the access model: public per-tenant sites (storefronts, status pages), single-tenant / on-prem deployments with one tenant, demos and test suites. On the manual API the same switches exist as `ResolveTenantMiddleware::authorize` / `::allow_unauthorized_tenants` and `TenantedServiceProvider::authorize` / `::allow_unauthorized_tenants`.

---

## Mixed Public & Tenant Routes (`.optional()` vs. `.required()`)

Most SaaS apps serve public routes (`/`, `/health`, `/signup`, `/webhooks/stripe`) alongside tenant routes (`/invoices`, `/settings`).

The cleanest `laravel-rust` pattern (already enabled by default when using `.with_tenancy()` / `.with_tenancy_using(...)`):

1. Keep fail-closed DB protection enabled (`t.require_tenant(true)`, the default — or `TenantConfig::require_tenant()` if wiring manually).
2. Keep `ResolveTenantMiddleware` optional (the default on `.with_tenancy()` — or `.optional()` when wiring manually).
3. Use `tenant: Option<Tenant>` on public routes and `tenant: Tenant` on tenant routes:

```rust
use laravel::http::Json;
use laravel_tenanted::Tenant;

// Works with OR without a tenant (returns `null` on myapp.com, `"acme"` on acme.myapp.com):
async fn health(tenant: Option<Tenant>) -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok", "tenant": tenant }))
}

// Automatically returns 400 Bad Request if no tenant is active:
async fn list_invoices(tenant: Tenant) -> laravel::Result<Json<serde_json::Value>> {
    let invoices = Invoice::query().get().await?;
    Ok(Json(serde_json::json!({ "tenant": tenant, "invoices": invoices })))
}
```

Even if a developer forgets to add `tenant: Tenant` on a tenant route, `Invoice::query()` still fails closed against the `NO_TENANT_CONNECTION` sentinel (`TenantedError::is_no_tenant(&err) == true`) instead of leaking data.

---

## Route Model Binding (`invoice: Invoice`)

`laravel-rust` Route Model Binding works **automatically per tenant** with zero extra code:

```rust
route.get("/invoices/{invoice}", |_tenant: Tenant, invoice: Invoice| async move {
    Json(invoice)
});
```

- Requesting `GET /invoices/2` as `acme` loads invoice #2 from `acme`'s database.
- Requesting `GET /invoices/2` as `globex` (which has no invoice #2) returns **`404 Not Found`** — record IDs can't be used to reach across tenants, because each tenant's queries only ever see its own database.

This rules out IDOR **between tenants once the tenant is chosen**. Whether the request may be *in* `globex` at all is the job of [`authorize`](#tenant-authorization-authorize).

---

## Per-Tenant Validation (`unique` & `exists`)

`laravel-rust`'s database validation rules execute against the active tenant's connection automatically:

```rust
#[laravel::input(fills = Invoice)]
#[validate(anyone)]
pub struct CreateInvoice {
    #[validate(required, unique(Invoice::label))]
    pub label: String,
    #[validate(required)]
    pub cents: i64,
}
```

- Creating `"INV-001"` in `acme` succeeds (`200`).
- Creating `"INV-001"` a second time in `acme` returns **`422 Unprocessable Entity`**.
- Creating `"INV-001"` in `globex` succeeds (`200`) — uniqueness is scoped strictly to each tenant's database.

---

## Typed HTTP Errors (`#[derive(Status)]`)

`TenantedError` implements `laravel::errors::Status`, so returning any error via `?` automatically renders JSON (for `Accept: application/json`) or HTML error pages with the proper HTTP status:

| Error Variant | HTTP Status | When It Fires |
|---|---|---|
| `TenantedError::MissingTenant` | `400 Bad Request` | Required middleware or `Tenant` extractor ran with no tenant |
| `TenantedError::InvalidTenantId` | `400 Bad Request` | Tenant ID failed `sanitize_tenant_id` (e.g. `../evil`) |
| `TenantedError::TenantNotFound` | `404 Not Found` | Unknown tenant when `auto_create(false)` (or `delete` on missing tenant) |
| `TenantedError::TenantAlreadyExists` | `409 Conflict` | `create("acme")` / `tenant:create acme` called for an existing tenant |
| `TenantedError::NoTenant` | `500 Internal Server Error` | Code requiring a tenant (cache, job middleware, `require()`) ran outside a tenant scope |
| `TenantedError::MigrationFailed` | `500 Internal Server Error` | A tenant migration returned an error |
