//! Native `laravel-rust` Artisan commands automatically registered by [`crate::TenantedServiceProvider`]:
//! - `tenant:create <tenant>` — Provision and migrate a new tenant database
//! - `tenant:migrate [tenant] [--all] [--continue-on-error]` — Run pending migrations for one or all discovered tenants
//! - `tenant:list` — List discovered and currently open tenants with LRU pool stats
//! - `tenant:evict [tenant] [--all]` — Close and evict one or all open tenant connection pools
//! - `tenant:delete <tenant> --force` — Evict and delete a tenant database

use laravel::console::{Commands, Console, clap};
use laravel::container::Inject;

use crate::manager::TenantManager;

/// Register all `tenant:*` Artisan commands on a `laravel::console::Commands` registry.
pub fn register(commands: &mut Commands) {
    commands
        .add::<TenantCreateCommand>()
        .add::<TenantMigrateCommand>()
        .add::<TenantListCommand>()
        .add::<TenantEvictCommand>()
        .add::<TenantDeleteCommand>();
}

/// Provision and migrate a new tenant database.
#[derive(clap::Parser)]
#[command(name = "tenant:create")]
pub struct TenantCreateCommand {
    /// Tenant identifier (1..=63 chars, `[a-z0-9_-]`).
    pub tenant: String,
}

#[laravel::console::command]
impl TenantCreateCommand {
    async fn handle(self, console: &mut Console, tenants: Inject<TenantManager>) -> laravel::Result<()> {
        tenants.create(&self.tenant).await?;
        let conn = tenants.connection_name(&self.tenant)?;
        console.success(format!(
            "Created and migrated tenant `{}` (connection `{conn}`).",
            self.tenant.trim().to_ascii_lowercase()
        ));
        Ok(())
    }
}

/// Run pending tenant migrations for one tenant or across all discovered tenants.
#[derive(clap::Parser)]
#[command(name = "tenant:migrate")]
pub struct TenantMigrateCommand {
    /// Tenant identifier to migrate (omit with `--all` to migrate every discovered tenant).
    pub tenant: Option<String>,
    /// Migrate all discovered tenants.
    #[arg(long)]
    pub all: bool,
    /// Continue migrating remaining tenants if one fails (use with `--all`).
    #[arg(long)]
    pub continue_on_error: bool,
}

#[laravel::console::command]
impl TenantMigrateCommand {
    async fn handle(self, console: &mut Console, tenants: Inject<TenantManager>) -> laravel::Result<()> {
        if self.all {
            let report = tenants.migrate_all_report(self.continue_on_error).await?;
            if report.is_empty() {
                console.line("No tenants discovered to migrate.");
                return Ok(());
            }
            let mut succeeded = 0usize;
            let mut failed = Vec::new();
            for (tid, outcome) in &report {
                match outcome {
                    Ok(applied) => {
                        succeeded += 1;
                        if applied.is_empty() {
                            console.line(format!("  {tid}: up to date"));
                        } else {
                            console.line(format!("  {tid}: applied {}", applied.join(", ")));
                        }
                    }
                    Err(err) => {
                        console.error(format!("  {tid}: FAILED ({err})"));
                        failed.push(tid.as_str());
                    }
                }
            }
            if failed.is_empty() {
                console.success(format!("Migrated {succeeded} tenant(s)."));
                return Ok(());
            }
            return Err(laravel::Error::msg(format!(
                "Migrated {succeeded}/{} tenant(s); {} failed ({})",
                report.len(),
                failed.len(),
                failed.join(", "),
            )));
        }

        let Some(tid) = self.tenant else {
            return Err(laravel::Error::msg(
                "specify a tenant ID (`tenant:migrate acme`) or pass `--all`",
            ));
        };

        let applied = tenants.migrate(&tid).await?;
        if applied.is_empty() {
            console.line(format!("Tenant `{tid}` is already up to date."));
        } else {
            console.success(format!(
                "Migrated tenant `{tid}`: {}",
                applied.join(", ")
            ));
        }
        Ok(())
    }
}

/// List discovered tenants and active LRU connection pool stats.
#[derive(clap::Parser)]
#[command(name = "tenant:list")]
pub struct TenantListCommand;

#[laravel::console::command]
impl TenantListCommand {
    async fn handle(self, console: &mut Console, tenants: Inject<TenantManager>) -> laravel::Result<()> {
        let discovered = tenants.list_tenants_async().await?;
        let stats = tenants.stats();
        console.line(format!(
            "Tenants: {} discovered | Pool: {}/{} open ({} evictions)",
            discovered.len(),
            stats.open_tenants,
            stats.max_open_tenants,
            stats.total_evictions
        ));
        for tid in &discovered {
            let open = if stats.active_tenant_ids.iter().any(|a| a == tid) {
                "open"
            } else {
                "idle"
            };
            console.line(format!("  - {tid} [{open}]"));
        }
        Ok(())
    }
}

/// Evict and close one or all open tenant connection pools.
#[derive(clap::Parser)]
#[command(name = "tenant:evict")]
pub struct TenantEvictCommand {
    /// Tenant identifier to evict (omit with `--all` to evict every open tenant).
    pub tenant: Option<String>,
    /// Evict all open tenant connection pools.
    #[arg(long)]
    pub all: bool,
}

#[laravel::console::command]
impl TenantEvictCommand {
    async fn handle(self, console: &mut Console, tenants: Inject<TenantManager>) -> laravel::Result<()> {
        if self.all {
            let count = tenants.evict_all();
            console.success(format!("Evicted {count} open tenant connection pool(s)."));
            return Ok(());
        }
        let Some(tid) = self.tenant else {
            return Err(laravel::Error::msg(
                "specify a tenant ID (`tenant:evict acme`) or pass `--all`",
            ));
        };
        tenants.evict(&tid)?;
        console.success(format!("Evicted tenant `{tid}`."));
        Ok(())
    }
}

/// Evict and permanently delete a tenant database.
#[derive(clap::Parser)]
#[command(name = "tenant:delete")]
pub struct TenantDeleteCommand {
    /// Tenant identifier to delete.
    pub tenant: String,
    /// Confirm destructive deletion of the tenant's database.
    #[arg(long)]
    pub force: bool,
}

#[laravel::console::command]
impl TenantDeleteCommand {
    async fn handle(self, console: &mut Console, tenants: Inject<TenantManager>) -> laravel::Result<()> {
        if !self.force {
            return Err(laravel::Error::msg(format!(
                "refusing to delete tenant `{}` without `--force`",
                self.tenant
            )));
        }
        tenants.delete(&self.tenant).await?;
        console.success(format!(
            "Deleted tenant `{}`.",
            self.tenant.trim().to_ascii_lowercase()
        ));
        Ok(())
    }
}
