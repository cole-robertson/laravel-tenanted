//! Ergonomic test helpers for isolated multi-tenant `laravel-rust` tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::config::TenantConfig;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// RAII temporary tenant storage directory for fast, isolated multi-tenant tests.
/// Automatically removes its temporary directory on drop.
///
/// ```rust,ignore
/// let env = laravel_tenanted::testing::TempTenants::new();
/// let config = env.config()
///     .require_tenant()
///     .schema_migration("create_invoices", |tx| Box::pin(async move {
///         tx.schema().create("invoices", |t| {
///             t.id();
///             t.string("label");
///         }).await
///     }));
/// ```
pub struct TempTenants {
    root: PathBuf,
}

impl TempTenants {
    pub fn new() -> Self {
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "laravel-tenanted-{}-{}-{seq}",
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&root).expect("failed to create temp tenant root dir");
        Self { root }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Return the local SQLite file path for a specific tenant.
    pub fn tenant_db_path(&self, tenant_id: &str) -> PathBuf {
        self.root.join(tenant_id).join("main.sqlite3")
    }

    /// Return a ready-to-use `TenantConfig` pointing at `sqlite://<temp>/{tenant}/main.sqlite3?mode=rwc`.
    pub fn config(&self) -> TenantConfig {
        let template = format!(
            "sqlite://{}/{{tenant}}/main.sqlite3?mode=rwc",
            self.root.display()
        );
        TenantConfig::new(template)
    }
}

impl Default for TempTenants {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TempTenants {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
