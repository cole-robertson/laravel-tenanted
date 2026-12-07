# Tenant Resolution, Authorization & Routing

`laravel-tenanted` defaults to **zero-config signed-session resolution (`"tenant"`)** — requiring no wildcard DNS and no `.env` changes — and provides 4 first-class 1-line resolvers (`t.session("tenant")`, `t.path_prefix("/orgs")`, `t.subdomain("yourapp.com")`, `t.header("X-Tenant-ID")`) plus custom closures, all with **fail-closed middleware-level tenant authorization**, automatic Web + API middleware group coverage, tenant-scoped WebSocket/broadcast channels, first-class `Tenant` / `Option<Tenant>` controller extractors, Route Model Binding, and per-tenant validation.

---

## Fail-Closed Middleware-Level Tenant Authorization

Every resolver (`session`, `path_prefix`, `subdomain`, `header`, `resolve_tenant`, and `from_env`) picks the tenant from something the client sent, so `ResolveTenantMiddleware` requires one of:

1. **`.with_tenancy_policy(TenantPolicy::access)` / `.authorize_policy(TenantPolicy::access)`** (recommended for `laravel::auth` apps) — passes any native `#[laravel::auth::policy]` method (`(&User, &str)` or `(Option<&User>, &str)`, sync or async, returning `bool`, `Access`, or `laravel::Result` of either — zero turbofish). Runs `request.can(ability, tenant)` on the central/landlord connection BEFORE opening the target tenant's DB, maps any denial (including guests on `(&User, &str)` policies) to `404 Not Found` (anti-enumeration), and automatically attaches `ResolveTenantMiddleware` to both `web` (after `StartSession`) and `api` middleware groups.
2. **`.authorize_tenant(...)`** (custom closure / non-`laravel::auth` guards) — runs AFTER `sanitize_tenant_id` and BEFORE `TenantManager::run`, executing on the **central/landlord connection** (`without_tenant`) so central auth/membership/token queries work cleanly even with `require_tenant(true)` armed. Unauthorized callers are rejected BEFORE the victim tenant's SQLite/LiteBucket database pool is ever opened or hydrated — even if a route handler forgets to add its own auth check. It runs on **every** request, including session-resolved ones, so revoking a membership takes effect on the user's next request.
3. **`.allow_public_tenants()`** — explicit opt-out for intentionally public multi-tenant apps (marketing storefronts, public docs, demos).
4. **`.trust_signed_session()`** — `.session(...)` only: enter whatever tenant the signed session holds without re-checking membership. The session value cannot be forged, but it outlives a revoked membership, so prefer `.authorize_policy(...)` / `.authorize_tenant(...)`.

What happens without one of them:

| `APP_ENV` | Behaviour |
|---|---|
| `production` / `prod`, or unset (laravel-rust's default) | `TenantedServiceProvider` **refuses to boot** with `TenantedError::TenantAuthorizationNotConfigured` |
| anything else (`local`, `testing`, `staging`, …) | boots with a warning; every tenant request is refused with `500 MissingTenantAuthorizer` before the tenant database is opened |

A `ResolveTenantMiddleware` you append yourself (bypassing the provider) still refuses each tenant request.

### Denied requests are `404`

A denied request (`Ok(false)`, `TenantAuthDecision::Deny`, or returning `TenantedError::UnauthorizedTenant`) renders `404 Not Found` with the message ``tenant `acme` does not exist`` — the same status and message as `TenantNotFound` — so an outsider cannot use the response to learn which tenant slugs exist. Return your own response (e.g. `Ok(Some(Redirect::to("/login").into_response()))` or `laravel::abort(401)`) if guests should see something else. Broadcast channel auth (`tenanted_private` / `tenanted_presence`) still answers `403`, because `laravel::broadcast` reports every denied subscription that way.

### Flexible `TenantAuthOutcome` Return Types

`.authorize_tenant(...)` accepts inline Rust 2024 async closures (`async |req: &Request, tenant: &str| { ... }`), named `async fn` functions, or custom `TenantAuthorizer` trait implementations. Return any `laravel::Result<O>` where `O: TenantAuthOutcome`:

- `bool` — `Ok(true)` allows; `Ok(false)` rejects with `404 TenantedError::UnauthorizedTenant`
- `()` — `Ok(())` allows; pair with `laravel::abort_unless(allowed, 404)?;` or `Err(...)` to reject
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
report.assert_all_rejected(); // fails if any probe entered the tenant or did not return 401/403/404
```

---

## Resolution Strategies

When no explicit resolver is called on `TenancyBuilder` (e.g. `.with_tenancy_policy(TenantPolicy::access)` or `.with_tenancy()`), `laravel-tenanted` picks the resolver in this order:

1. `TENANT_BASE_DOMAIN` set → subdomain resolver (`<tenant>.<base_domain>`, plus `TENANT_HEADER` fallback if also set, and automatic `TrustHosts`)
2. `TENANT_HEADER` set → HTTP header resolver (`ResolveTenantMiddleware::with_header(...)`)
3. **Default (zero `.env`, no wildcard DNS)** → signed session resolver `ResolveTenantMiddleware::from_session("tenant")` (or `TENANT_SESSION_KEY` if set), attached to both `web` (after `StartSession`) and `api` middleware groups

Or pick any of the 4 first-class 1-line resolvers explicitly inside `.with_tenancy_using(|t| ...)`:

### 1. Signed Session Resolution — Default (`t.session("tenant")`)

Ideal for SaaS apps with a sidebar organization/account switcher (including Inertia + React apps) and zero-DNS local or cloud deployments:

```rust
// Zero-config 1-liner (uses signed session key "tenant" automatically):
laravel::Application::configure()
    .with_auth(|auth, _| { auth.session::<laravel::model::Users<User>>(); })
    .with_tenancy_policy(TenantPolicy::access)
    .with_routing(...)
    .run();

// Or customize the session key:
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.session("active_org")
            .central_connection("central")
            .authorize_policy(TenantPolicy::access)
            .auto_create(false);
    })
```

`t.session(...)` (and the zero-config default `"tenant"`) automatically attaches `ResolveTenantMiddleware` to BOTH the **`web`** (running right after `StartSession`) and **`api`** middleware groups so `/api/*` routes are never left unprotected. Use `laravel_tenanted::switch_tenant_session(&req, &slug).await?` (which regenerates the session ID and CSRF token) to switch orgs, and `clear_tenant_session(&req).await?` to clear it. Public routes (`/login`, `/register`) pass through cleanly when the session key is absent. See the [Inertia + React Org Switcher Guide](inertia-org-switcher.md) for a full walkthrough.

### 2. Path Prefix Resolution (`t.path_prefix("/orgs")`)

Ideal for GitHub/Linear-style URLs (`/orgs/acme/dashboard`) with no wildcard DNS required:

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.path_prefix("/orgs")
            .authorize_policy(TenantPolicy::access);
    })
```

What `t.path_prefix("/orgs")` (or `ResolveTenantMiddleware::from_path_prefix("/orgs")` / `TenantedServiceProvider::resolve_from_path_prefix("/orgs")`) handles automatically:
- Normalizes leading/trailing slashes (`"/orgs"`, `"orgs"`, `"/orgs/"` all match `/orgs/{slug}` and `/orgs/{slug}/...`).
- Leaves non-matching paths (`/login`, `/register`, `/orgs`, `/orgsettings/...`) untenanted (`.optional()`).
- Rejects empty slugs (`/orgs/`, `/orgs//dashboard`), traversal attempts (`/orgs/../secret`, `/orgs/%2e%2e/secret`), and reserved slugs (`/orgs/admin/...`) with `400 Bad Request` via `sanitize_tenant_id`.
- Marked `TenantResolverTrust::UntrustedHttp` (fail-closed until `.authorize_policy(...)`, `.authorize_tenant(...)`, or `.allow_public_tenants()` is configured) and automatically attaches to both `web` and `api` middleware groups so auth/session runs first.

### 3. Subdomain Resolution (`t.subdomain("yourapp.com")`)

```rust
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.subdomain("yourapp.com")
            .authorize_policy(TenantPolicy::access);
    })
```

What this configures automatically:
- Extracts `<tenant>` from `<tenant>.yourapp.com` (case-insensitive, port-stripped, trailing FQDN dot stripped, HTTP/2 `:authority` aware, ignores `www`/`api`/`admin` by default).
- **Subdomain-only by default** — untrusted `X-Tenant-ID` headers on apex or ignored subdomains (`www`/`api`/`admin`) are ignored unless you explicitly opt in via `.with_header_fallback("x-tenant-id")`. Duplicate/non-ASCII headers and `Host`/URI `:authority` mismatches are rejected with `400 Bad Request`.
- Automatically updates `laravel-rust`'s `TrustHosts` middleware to allow `yourapp.com`, `*.yourapp.com`, and the host from `APP_URL` (plus `localhost`/`127.0.0.1` in non-production environments only). Disable with `.without_auto_trust_hosts()` if you manage `TrustHosts` manually.
- You can also enable subdomain resolution via `.env` without changing Rust code by setting `TENANT_BASE_DOMAIN=yourapp.com`.

To customize ignored subdomains or explicitly opt in to an `X-Tenant-ID` header fallback (e.g. for local dev or trusted API gateways):

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.subdomain("yourapp.com")
            .ignore_subdomains(["www", "api", "admin", "status"])
            .with_header_fallback("x-tenant-id")
            .authorize_policy(TenantPolicy::access);
    })
```

### 4. Header Resolution (`t.header("X-Tenant-ID")`)

Ideal for APIs, mobile clients, or internal microservices (or set `TENANT_HEADER=X-Tenant-ID` in `.env`):

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.header("X-Tenant-ID")
            .authorize_policy(TenantPolicy::access);
    })
```

### 5. Custom Resolver Closure (`t.resolve_tenant(...)`)

The direct Rust equivalent of `activerecord-tenanted`'s `tenant_resolver = ->(request) { ... }`. Return `Some(tenant_id)` for tenant requests, or `None` for public/marketing/health routes:

```rust
laravel::Application::configure()
    .with_tenancy_using(|t| {
        t.resolve_tenant(|req| {
            // Example: custom header or host map lookup
            req.header("x-workspace-slug").map(str::to_owned)
        })
        .authorize_policy(TenantPolicy::access);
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
| `TenantedError::UnauthorizedTenant` | `404 Not Found` (same message as `TenantNotFound`; `403` on `/broadcasting/auth`) | `.authorize_tenant(...)` returned `false` / `Deny`, or a `.trust_signed_session()` request targeted a tenant other than the session's |
| `TenantedError::TenantNotFound` | `404 Not Found` | Unknown tenant when `auto_create(false)` (or `delete` on missing tenant) |
| `TenantedError::TenantAlreadyExists` | `409 Conflict` | `create("acme")` / `tenant:create acme` called for an existing tenant |
| `TenantedError::TenantBusy` | `409 Conflict` | `delete` or `evict` attempted while requests are still in-flight |
| `TenantedError::MissingTenantAuthorizer` | `500 Internal Server Error` | A resolver or `tenanted_*` channel ran without `.authorize_tenant(...)`, `.allow_public_tenants()`, or (sessions) `.trust_signed_session()` outside production |
| `TenantedError::TenantAuthorizationNotConfigured` | boot error | Same misconfiguration with `APP_ENV=production` (or unset): the app refuses to boot |
| `TenantedError::NoTenant` | `500 Internal Server Error` | Code requiring a tenant (cache, storage, broadcast, job middleware, `require()`) ran outside a tenant scope |
| `TenantedError::MigrationFailed` | `500 Internal Server Error` | A tenant migration returned an error |
