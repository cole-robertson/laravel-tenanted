//! Native `laravel::queue::Middleware` that automatically restores the dispatching tenant's
//! database, cache, and log scope inside background queue workers — fail-closed and without ever
//! resurrecting deleted tenants!
//!
//! Because [`crate::TenantManager::run`] writes the active tenant to `laravel::context`, and
//! `laravel::queue` automatically serializes `Context` values into every dispatched job, adding
//! `TenantQueueMiddleware` to a job's `middleware` method is all it takes for background jobs
//! to run against the exact tenant that dispatched them.
//!
//! # Important Guidelines for Tenanted Jobs
//!
//! 1. **Store raw IDs, not pre-hydrated tenant `#[model]` structs**: Model deserialization runs
//!    before `TenantQueueMiddleware::handle`, so a hydrated tenant model would either fail closed
//!    or query the wrong database. Store primitive IDs (e.g. `pub invoice_id: i64`) and load the
//!    model inside `handle()`.
//! 2. **Wrap tenant DB work inside `failed(&self, err)`**: `laravel::queue`'s `failed()` hook
//!    executes *outside* job middleware. Use [`run_in_job_tenant_existing`] inside `failed()` so
//!    cleanup/audit writes run inside the job's tenant scope without resurrecting deleted tenants.
//!
//! ```rust,ignore
//! #[derive(laravel::queue::Queueable)]
//! pub struct SendInvoiceReceipt {
//!     pub invoice_id: i64,
//! }
//!
//! #[laravel::queue::job]
//! impl SendInvoiceReceipt {
//!     fn middleware(&self) -> impl laravel::queue::IntoMiddleware {
//!         laravel_tenanted::TenantQueueMiddleware::required()
//!     }
//!
//!     async fn handle(self) -> laravel::Result<()> {
//!         // Automatically runs against the dispatching tenant's DB!
//!         let invoice = Invoice::find_or_fail(self.invoice_id).await?;
//!         Ok(())
//!     }
//!
//!     async fn failed(&self, err: &laravel::Error) -> laravel::Result<()> {
//!         laravel_tenanted::run_in_job_tenant_existing(async {
//!             // Runs inside the dispatching tenant's DB if the tenant still exists.
//!             Ok(())
//!         }).await
//!     }
//! }
//! ```

use std::future::Future;

use laravel::queue::{Attempt, Middleware, Next};

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::resolve_manager;

/// Queue job middleware that re-enters the tenant scope carried by `laravel::context`.
///
/// # Deleted Tenant Safety
///
/// Always checks that the target tenant still exists and executes via
/// [`crate::TenantManager::run_existing`]. If a tenant was deleted while jobs were in flight,
/// the job is permanently failed via [`Attempt::fail`] (non-retryable) and the deleted tenant's
/// database is **never** auto-created or resurrected.
#[derive(Debug, Clone)]
pub struct TenantQueueMiddleware {
    required: bool,
}

impl Default for TenantQueueMiddleware {
    fn default() -> Self {
        Self { required: true }
    }
}

impl TenantQueueMiddleware {
    /// Fail the job permanently with [`TenantedError::NoTenant`] if no tenant was propagated in
    /// `laravel::context`.
    pub const fn required() -> Self {
        Self { required: true }
    }

    /// Run the job on the central/landlord connection if no tenant was propagated in
    /// `laravel::context`.
    pub const fn optional() -> Self {
        Self { required: false }
    }
}

impl Middleware for TenantQueueMiddleware {
    async fn handle(self, attempt: &Attempt, next: Next) -> laravel::Result<()> {
        let manager = resolve_manager().await?;
        let tenant = laravel::context::get::<String>(&manager.config.context_key);
        match tenant {
            Some(raw_tid) => {
                let clean = match sanitize_tenant_id(&raw_tid) {
                    Ok(tid) => tid,
                    Err(err) => {
                        let copy = match &err {
                            TenantedError::InvalidTenantId { raw, reason } => {
                                TenantedError::InvalidTenantId {
                                    raw: raw.clone(),
                                    reason: reason.clone(),
                                }
                            }
                            _ => TenantedError::InvalidTenantId {
                                raw: raw_tid,
                                reason: err.to_string(),
                            },
                        };
                        attempt.fail(copy);
                        return Err(err.into());
                    }
                };
                // Never auto-create or resurrect a deleted tenant from a stale queued job!
                if !manager.exists_async(&clean).await? {
                    attempt.fail(TenantedError::TenantNotFound {
                        tenant: clean.clone(),
                    });
                    return Err(TenantedError::TenantNotFound { tenant: clean }.into());
                }
                match manager.run_existing(&clean, next.run()).await {
                    Ok(()) => Ok(()),
                    Err(err) => {
                        if let Some(te) = err.downcast_ref::<TenantedError>() {
                            match te {
                                TenantedError::TenantNotFound { tenant } => {
                                    attempt.fail(TenantedError::TenantNotFound {
                                        tenant: tenant.clone(),
                                    });
                                }
                                TenantedError::InvalidTenantId { raw, reason } => {
                                    attempt.fail(TenantedError::InvalidTenantId {
                                        raw: raw.clone(),
                                        reason: reason.clone(),
                                    });
                                }
                                _ => {}
                            }
                        }
                        Err(err)
                    }
                }
            }
            None if self.required => {
                attempt.fail(TenantedError::NoTenant);
                Err(TenantedError::NoTenant.into())
            }
            None => manager.without_tenant(next.run()).await,
        }
    }
}

/// Re-enter the tenant propagated in `laravel::context` for an already-existing tenant (ideal for
/// `Job::failed(&self, err)` hooks, which execute outside `TenantQueueMiddleware`).
///
/// Fails with [`TenantedError::NoTenant`] if no tenant is present in `laravel::context`, and with
/// [`TenantedError::TenantNotFound`] if the tenant has been deleted (never auto-creating it).
pub async fn run_in_job_tenant_existing<F, T>(fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    let manager = resolve_manager().await?;
    let raw_tid = laravel::context::get::<String>(&manager.config.context_key)
        .ok_or(TenantedError::NoTenant)?;
    manager.run_existing(&raw_tid, fut).await
}

/// Alias for [`run_in_job_tenant_existing`].
pub async fn run_in_job_tenant<F, T>(fut: F) -> laravel::Result<T>
where
    F: Future<Output = laravel::Result<T>>,
{
    run_in_job_tenant_existing(fut).await
}
