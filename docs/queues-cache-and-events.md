# Queues, Cache, Events & Testing

Database isolation is only half of safe multi-tenancy — background jobs, caches, structured logs, and tests must stay isolated too. `laravel-tenanted` wires directly into `laravel-rust`'s native subsystems for all four.

---

## Background Queue Jobs (`TenantQueueMiddleware`)

Because `laravel-tenanted` writes the active tenant to `laravel::context` (`tenant = "acme"`), **`laravel::queue` automatically serializes the tenant into every dispatched job payload** — including chains, batches, retries, and `failed` hooks.

Add `TenantQueueMiddleware` to any tenanted job's `middleware` method:

```rust
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel_tenanted::TenantQueueMiddleware;

#[derive(Queueable)]
pub struct SendInvoiceReceipt {
    pub invoice_id: i64,
}

#[job(tries = 3)]
impl SendInvoiceReceipt {
    fn middleware(&self) -> impl IntoMiddleware {
        // Fails closed with `TenantedError::NoTenant` if dispatched outside a tenant scope!
        TenantQueueMiddleware::required()
    }

    async fn handle(self) -> laravel::Result<()> {
        // 100% vanilla laravel-rust — automatically queries the dispatching tenant's DB!
        let invoice = Invoice::find_or_fail(self.invoice_id).await?;
        tracing::info!(invoice_id = invoice.id, "sent receipt");
        Ok(())
    }
}
```

- Dispatching `SendInvoiceReceipt { invoice_id: 1 }.dispatch().await?` from an `acme` HTTP request automatically runs `handle()` inside `acme`'s database, cache, and log scope.
- Dispatching it outside any tenant scope fails closed immediately with `TenantedError::NoTenant`.
- For jobs that may run either inside a tenant or centrally, use `TenantQueueMiddleware::optional()`.

---

## Structured Logging (`laravel::context`)

Every log line written inside a tenant request, `using_tenant(...)` block, or `TenantQueueMiddleware` job automatically carries `tenant = "<id>"` via `laravel::context`.

Customize the context key if desired:

```rust
TenantConfig::new("...").context_key("workspace")
```

When the tenant scope exits (normally, via `?`, or via future cancellation), an RAII guard restores the previous context value so tenant tags never bleed between requests or nested scopes.

---

## Tenant-Scoped Caching

Sharing one cache namespace across tenants is one of the most common sources of production data leaks. `laravel-tenanted` gives you two fail-closed ways to isolate cache keys and atomic locks:

### Option A: Native `"tenanted"` Cache Driver (Automatic Everywhere)

`TenantedServiceProvider` automatically registers the `"tenanted"` cache driver (`app.cache().extend("tenanted", ...)`). Enable it as your default cache store in `.with_config(...)`:

```rust
use laravel::config::cache::StoreConfig;

laravel::Application::configure()
    .with_config(|cfg, _| {
        cfg.cache.default = "tenanted".into();
        cfg.cache
            .stores
            .insert("tenanted".into(), StoreConfig::custom("tenanted").into());
    })
```

Now **vanilla `laravel::cache::get` / `put` / `forget` / `lock`** automatically prefix every key and atomic lock with `tenant:{id}:` — and fail closed with `TenantedError::NoTenant` if called outside a tenant scope!

To allow non-tenant cache calls under a `central:` prefix instead of failing closed:

```rust
use laravel_tenanted::TenantedCacheSettings;

cfg.cache.stores.insert(
    "tenanted".into(),
    StoreConfig::custom("tenanted")
        .settings(TenantedCacheSettings::default().allow_untenanted())
        .into(),
);
```

### Option B: Wrapping Any Existing Store (Redis, Database, Memory)

If your app already uses Redis or a central cache store, wrap it on demand with `laravel_tenanted::cache()` or `laravel_tenanted::cache_store("redis")`:

```rust
use laravel::time::ToSpan;

// Prefixes with `tenant:{current}:dashboard`; fails with `NoTenant` outside a tenant!
laravel_tenanted::cache()?.put("dashboard", payload, 5.minutes()).await?;
let cached: Option<Dashboard> = laravel_tenanted::cache()?.get("dashboard").await?;

// Or target a named Redis store explicitly:
laravel_tenanted::cache_store("redis")?.forget("dashboard").await?;
```

---

## Lifecycle Events

`laravel-tenanted` dispatches six native `laravel::event` structs — all marked `#[event(at_dispatch)]` so listeners fire immediately even while a database transaction is open:

| Event | Fields | Fired When |
|---|---|---|
| `TenantEntered` | `tenant`, `connection` | Entering `using_tenant` / `ResolveTenantMiddleware` |
| `TenantExited` | `tenant` | Leaving a tenant scope |
| `TenantCreated` | `tenant`, `connection` | `create(...)` / `tenant:create` finishes provisioning |
| `TenantMigrated` | `tenant`, `applied: Vec<String>` | One or more migrations finish applying |
| `TenantEvicted` | `tenant` | An open pool is evicted by the LRU cap |
| `TenantDeleted` | `tenant` | `delete(...)` / `tenant:delete` removes a tenant |

Register listeners with standard `laravel-rust` `.with_events(...)`:

```rust
use laravel::event::Event;
use laravel_tenanted::TenantCreated;

laravel::Application::configure()
    .with_events(|events, _| {
        events.listen(|ev: Event<TenantCreated>| async move {
            tracing::info!(tenant = %ev.tenant, "provisioning welcome seed data");
        });
    })
```

---

## Testing Multi-Tenant Applications

Because `TenantedServiceProvider` binds `TenantManager` as a **per-`Application` DI singleton** (never relying on shared global state), parallel `#[tokio::test]` tests stay 100% isolated from each other.

Use the built-in RAII `laravel_tenanted::testing::TempTenants` helper to spin up an isolated temporary directory of tenant SQLite databases that cleans itself up automatically on drop:

```rust
use laravel::config::Env;
use laravel::testing::MakesHttpRequests;
use laravel_tenanted::{TenantedServiceProvider, testing::TempTenants};

#[tokio::test]
async fn tenants_cannot_see_each_others_invoices() {
    let temp = TempTenants::new();

    let app = laravel::Application::configure()
        .replace_env(Env::default())
        .with_providers(|p| {
            p.add(
                TenantedServiceProvider::new(
                    temp.config()
                        .require_tenant()
                        .schema_migration("create_invoices", |tx| {
                            Box::pin(async move {
                                tx.schema()
                                    .create("invoices", |t| {
                                        t.id();
                                        t.string("label");
                                        t.big_integer("cents");
                                    })
                                    .await
                            })
                        }),
                )
                .resolve_from_header("x-tenant-id"),
            );
        })
        .with_routing(|routing, _| {
            // ... your app routes ...
        })
        .create();

    app.post("/invoices")
        .header("x-tenant-id", "acme")
        .header("accept", "application/json")
        .json(serde_json::json!({ "label": "INV-1", "cents": 5000 }))
        .await
        .assert_ok();

    // Globex cannot see Acme's invoice #1 (404 Not Found):
    app.get("/invoices/1")
        .header("x-tenant-id", "globex")
        .header("accept", "application/json")
        .await
        .assert_status(404);
}
```
