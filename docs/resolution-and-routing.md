# Tenant Resolution, Authorization & Routing

`laravel-tenanted` supports subdomain, HTTP header, signed-session, and custom closure resolution — with **fail-closed middleware-level tenant authorization**, automatic Web + API middleware group coverage, tenant-scoped WebSocket/broadcast channels, first-class `Tenant` / `Option<Tenant>` controller extractors, Route Model Binding, and per-tenant validation.

---

## Fail-Closed Middleware-Level Tenant Authorization

When a tenant slug comes from untrusted client-controlled HTTP input (`subdomain`, `header`, `resolve_tenant`, or `from_env`), `ResolveTenantMiddleware` **fails closed in all environments** with `500 TenantedError::MissingTenantAuthorizer` BEFORE opening the tenant database unless you configure one of:

1. **`.authorize_tenant(...)`** — runs AFTER `sanitize_tenant_id` and BEFORE `TenantManager::run`, executing on the **central/landlord connection** (`without_tenant`) so central auth/membership/token queries work cleanly even with `require_tenant(true)` armed. Unauthorized callers are rejected BEFORE the victim tenant's SQLite/LiteBucket database pool is ever opened or hydrated — even if a route handler forgets to add its own auth check!
2. **`.session("active_org")`** — resolves from a server-signed / encrypted Laravel session cookie (`TenantResolverTrust::SignedSession`), and still lets you stack `.authorize_tenant(...)` for live membership/revocation checks on every request.
3. **`.allow_public_tenants()`** — explicit opt-in for intentionally public multi-tenant apps (marketing storefronts, public docs, demos).

### Flexible `TenantAuthOutcome` Return Types

`.authorize_tenant(...)` accepts inline Rust 2024 async closures (`async |req: &Request, tenant: &str| { ... }`), named `async fn` functions, or custom `TenantAuthorizer` trait implementations. Return any `laravel::Result<O>` where `O: TenantAuthOutcome`:

- `bool` — `Ok(true)` allows; `Ok(false)` rejects with `403 TenantedError::UnauthorizedTenant`
- `()` — `Ok(())` allows; pair with `laravel::abort_unless(allowed, 403)?;` or `Err(...)` to reject
- `Option<laravel::http::Response>` — `Ok(None)` allows; `Ok(Some(Redirect::to("/login").into_response()))` short-circuits immediately (`302`) without opening the tenant DB
- `TenantAuthDecision` — explicit `Allow` / `Deny` / `Respond(response)`

```rust
use laravel::http::{IntoResponse, Redirect, Request};
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.subdomain("myapp.com")
            .central_connection("central")
            .authorize_tenant(async |req: &Request, tenant: &str| {
                // Runs on the central DB, outside any tenant scope!
                let Some(user_id) = req.bearer_token()
                    .or_else(|| req.header("x-user"))
                else {
                    return Ok(Some(Redirect::to("/login").into_response()));
                };
                let is_member = Membership::query()
                    .filter(Membership::user_id.eq(user_id))
                    .filter(Membership::tenant_slug.eq(tenant))
                    .exists()
                    .await?;
                if !is_member {
                    return Err(laravel_tenanted::TenantedError::UnauthorizedTenant {
                        tenant: tenant.to_owned(),
                    }.into());
                }
                Ok(None)
            })
            .on_web_and_api_middleware();
    })
```

---

## Web & API Middleware Coverage

If your application serves both Inertia/session web routes (`routing.web(...)`) AND Bearer-token API routes (`routing.api(...)`), call **`.on_web_and_api_middleware()`** (instead of `.on_web_middleware()`, which only covers the `web` group and leaves `/api/...` routes unscoped):

```rust
t.resolve_tenant(extract_tenant_from_path)
    .authorize_tenant(authorize_session_or_bearer)
    .on_web_and_api_middleware();
```

Use `.on_api_middleware()` for API-only apps, or omit both to attach globally.

---

## Fail-Closed Broadcasting & WebSocket Channels (`laravel_tenanted::broadcast`)

Realtime channels and pubsub topics are another critical cross-tenant boundary (`live-volume.1` in Tenant A must never collide with Tenant B, and an authenticated user in Tenant A must never be able to authorize `POST /broadcasting/auth` for Tenant B's channel).

```rust
use laravel::broadcast::Member;
use laravel::routing::Params;
use laravel_tenanted::{Tenant, TenantedChannelsExt, broadcast};

// 1. Publishing — automatically prefixes `tenant.<active_tenant>.` and fails closed outside a tenant!
let channel = broadcast::private("live-volume.1")?; // -> `private-tenant.acme.live-volume.1`
let topic   = broadcast::topic("live-volume.1")?;   // -> `tenant.acme.live-volume.1` (for SSE/pubsub)
// Or for background/edge-ingest workers that know the tenant explicitly:
let explicit = broadcast::private_for("acme", "live-volume.1")?;

// 2. Authorizing `POST /broadcasting/auth` — runs your `.authorize_tenant(...)` hook (or signed
//    session check) BEFORE opening the target tenant's DB, then runs your handler INSIDE that
//    tenant's DB scope!
routing.channels(|channel| {
    channel.tenanted_private("live-volume.{site_id}", |tenant: Tenant, Params(p): Params<SiteParams>| async move {
        let exists = Site::query().filter(Site::id.eq(p.site_id)).exists().await?;
        Ok(exists)
    });
});
```

For custom SSE or WebSocket endpoints outside `Channels`, call `laravel_tenanted::authorize_request(&req, &tenant).await?` to run the exact same configured tenant authorization policy before subscribing.

---

## Cross-Tenant Isolation Test Harness (`TenantIsolationAudit`)

Verify in a few lines that no route leaks across tenants and no API route was accidentally left without `ResolveTenantMiddleware`:

```rust
use laravel_tenanted::testing::TenantIsolationAudit;

let report = TenantIsolationAudit::new(&app)
    .discover_param_routes("tenant", "victim-org")
    .configure_request(|req| req.token(&attacker_token).header("accept", "application/json"))
    .run()
    .await;

report.assert_middleware_attached();
report.assert_all_rejected(); // fails if any route did not return 401/403
```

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
- Requesting `GET /invoices/2` as `globex` (which has no invoice #2) returns **`404 Not Found`** — eliminating cross-tenant IDOR bugs by construction.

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
| `TenantedError::UnauthorizedTenant` | `403 Forbidden` | `.authorize_tenant(...)` returned `false` / `Deny`, or a signed-session broadcast subscription targeted another tenant |
| `TenantedError::TenantNotFound` | `404 Not Found` | Unknown tenant when `auto_create(false)` (or `delete` on missing tenant) |
| `TenantedError::TenantAlreadyExists` | `409 Conflict` | `create("acme")` / `tenant:create acme` called for an existing tenant |
| `TenantedError::TenantBusy` | `409 Conflict` | `delete` or `evict` attempted while requests are still in-flight |
| `TenantedError::MissingTenantAuthorizer` | `500 Internal Server Error` | Untrusted HTTP resolver or `tenanted_*` channel ran without `.authorize_tenant(...)` or `.allow_public_tenants()` |
| `TenantedError::NoTenant` | `500 Internal Server Error` | Code requiring a tenant (cache, storage, broadcast, job middleware, `require()`) ran outside a tenant scope |
| `TenantedError::MigrationFailed` | `500 Internal Server Error` | A tenant migration returned an error |
