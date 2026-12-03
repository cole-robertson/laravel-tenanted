//! Native `laravel::event::Event` lifecycle events dispatched as tenants are entered, exited,
//! created, migrated, evicted, and deleted.
//!
//! All tenancy lifecycle events are marked `#[event(at_dispatch)]` so listeners observe them
//! immediately even if triggered while another database transaction is open.

use laravel::event::Event;

/// Dispatched immediately after entering a tenant scope (`laravel_tenanted::run` or `ResolveTenantMiddleware`).
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(at_dispatch)]
pub struct TenantEntered {
    pub tenant: String,
    pub connection: String,
}

/// Dispatched when leaving a tenant scope.
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(at_dispatch)]
pub struct TenantExited {
    pub tenant: String,
}

/// Dispatched when a new tenant database is explicitly provisioned via `laravel_tenanted::create` or `tenant:create`.
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(at_dispatch)]
pub struct TenantCreated {
    pub tenant: String,
    pub connection: String,
}

/// Dispatched when one or more pending migrations finish applying to a tenant database.
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(at_dispatch)]
pub struct TenantMigrated {
    pub tenant: String,
    pub applied: Vec<String>,
}

/// Dispatched when a tenant's connection pool is evicted from the LRU cache.
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(at_dispatch)]
pub struct TenantEvicted {
    pub tenant: String,
}

/// Dispatched after a tenant database is deleted via `laravel_tenanted::delete` or `tenant:delete`.
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(at_dispatch)]
pub struct TenantDeleted {
    pub tenant: String,
}
