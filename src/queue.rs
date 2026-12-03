//! Native `laravel::queue::Middleware` that automatically restores the dispatching tenant's
//! database, cache, and log scope inside background queue workers!
//!
//! Because [`crate::TenantManager::run`] writes the active tenant to `laravel::context`, and
//! `laravel::queue` automatically serializes `Context` values into every dispatched job, adding
//! `TenantQueueMiddleware` to a job's `middleware` method is all it takes for background jobs
//! to run against the exact tenant that dispatched them.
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
//! }
//! ```

use laravel::queue::{Attempt, Middleware, Next};

use crate::error::TenantedError;
use crate::manager::resolve_manager;

/// Queue job middleware that re-enters the tenant scope carried by `laravel::context`.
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
    /// Fail the job with [`TenantedError::NoTenant`] if no tenant was propagated in `laravel::context`.
    pub const fn required() -> Self {
        Self { required: true }
    }

    /// Run the job without a tenant scope if none was propagated in `laravel::context`.
    pub const fn optional() -> Self {
        Self { required: false }
    }
}

impl Middleware for TenantQueueMiddleware {
    async fn handle(self, _attempt: &Attempt, next: Next) -> laravel::Result<()> {
        let manager = resolve_manager().await?;
        let tenant = laravel::context::get::<String>(&manager.config.context_key);
        match tenant {
            Some(tid) => manager.run(&tid, next.run()).await,
            None if self.required => Err(TenantedError::NoTenant.into()),
            None => manager.without_tenant(next.run()).await,
        }
    }
}
