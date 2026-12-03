//! Tenant-isolated caching for `laravel-rust`:
//!
//! 1. **[`TenantedCacheStore`]** — A native `laravel::cache::Store` automatically registered by
//!    [`crate::TenantedServiceProvider`] under the `"tenanted"` driver name. Every cache key and
//!    atomic lock is prefixed with `tenant:{id}:`, and calling it outside a tenant scope fails
//!    closed with [`TenantedError::NoTenant`] (preventing cross-tenant cache bleed!).
//! 2. **[`TenantedCache`]** — A lightweight wrapper over any existing `laravel::cache::Repository`
//!    (e.g., `"redis"`, `"database"`, `"memory"`), returned by `laravel_tenanted::cache()`.

use std::time::Duration;

use laravel::cache::{MemoryStore, Repository, Store};
use laravel::time::ZonedDateTimeArithmetic;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::TenantedError;
use crate::manager::active_tenant;

/// Settings passed via `StoreConfig::custom("tenanted").settings(...)` when configuring a
/// `"tenanted"` cache store in `config/cache.rs`.
#[derive(Debug, Clone)]
pub struct TenantedCacheSettings {
    pub context_key: String,
    pub allow_landlord: bool,
}

impl Default for TenantedCacheSettings {
    fn default() -> Self {
        Self {
            context_key: "tenant".into(),
            allow_landlord: false,
        }
    }
}

impl TenantedCacheSettings {
    /// Allow cache reads/writes outside a tenant scope under a `central:` prefix instead of
    /// failing closed with [`TenantedError::NoTenant`].
    pub fn allow_untenanted(mut self) -> Self {
        self.allow_landlord = true;
        self
    }

    /// Alias for [`Self::allow_untenanted`].
    pub fn allow_landlord(self) -> Self {
        self.allow_untenanted()
    }

    pub fn context_key(mut self, key: impl Into<String>) -> Self {
        self.context_key = key.into();
        self
    }
}

/// Native `laravel::cache::Store` that namespaces every cache key and lock under `tenant:{id}:`.
///
/// Fail-closed by default: calling cache operations without an active tenant returns
/// [`TenantedError::NoTenant`]. Call [`Self::allow_landlord`] to namespace non-tenant calls under
/// `landlord:` instead.
pub struct TenantedCacheStore<S: Store = MemoryStore> {
    inner: S,
    context_key: String,
    allow_landlord: bool,
}

impl TenantedCacheStore<MemoryStore> {
    /// Create an in-memory tenant-scoped cache store (default for the `"tenanted"` driver).
    pub fn memory() -> Self {
        Self::new(MemoryStore::default())
    }
}

impl<S: Store> TenantedCacheStore<S> {
    /// Wrap any `laravel::cache::Store` with automatic per-tenant key & lock namespacing.
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            context_key: "tenant".into(),
            allow_landlord: false,
        }
    }

    pub fn context_key(mut self, key: impl Into<String>) -> Self {
        self.context_key = key.into();
        self
    }

    /// Allow cache reads/writes outside a tenant scope under a `central:` prefix instead of
    /// failing closed with [`TenantedError::NoTenant`].
    pub fn allow_untenanted(mut self) -> Self {
        self.allow_landlord = true;
        self
    }

    /// Alias for [`Self::allow_untenanted`].
    pub fn allow_landlord(self) -> Self {
        self.allow_untenanted()
    }

    fn scoped_key(&self, key: &str) -> laravel::Result<String> {
        match active_tenant(&self.context_key) {
            Some(tid) => Ok(format!("tenant:{tid}:{key}")),
            None if self.allow_landlord => Ok(format!("central:{key}")),
            None => Err(TenantedError::NoTenant.into()),
        }
    }
}

impl<S: Store> Store for TenantedCacheStore<S> {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        let k = self.scoped_key(key)?;
        self.inner.get(&k).await
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        let k = self.scoped_key(key)?;
        self.inner.put(&k, value, ttl).await
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        let k = self.scoped_key(key)?;
        self.inner.add(&k, value, ttl).await
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        let k = self.scoped_key(key)?;
        self.inner.increment(&k, by).await
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        let k = self.scoped_key(key)?;
        self.inner.forget(&k).await
    }

    async fn flush(&self) -> laravel::Result<()> {
        self.inner.flush().await
    }

    async fn increment_or_add(&self, key: &str, by: i64, ttl: Duration) -> laravel::Result<i64> {
        let k = self.scoped_key(key)?;
        self.inner.increment_or_add(&k, by, ttl).await
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        current: Option<&str>,
        new: String,
        ttl: Duration,
    ) -> laravel::Result<bool> {
        let k = self.scoped_key(key)?;
        self.inner.compare_and_swap(&k, current, new, ttl).await
    }

    async fn touch(&self, key: &str, ttl: Duration) -> laravel::Result<bool> {
        let k = self.scoped_key(key)?;
        self.inner.touch(&k, ttl).await
    }

    async fn many(&self, keys: &[String]) -> laravel::Result<Vec<Option<String>>> {
        let scoped: Vec<String> = keys
            .iter()
            .map(|k| self.scoped_key(k))
            .collect::<laravel::Result<_>>()?;
        self.inner.many(&scoped).await
    }

    async fn put_many(&self, values: Vec<(String, String)>, ttl: Duration) -> laravel::Result<()> {
        let scoped: Vec<(String, String)> = values
            .into_iter()
            .map(|(k, v)| Ok((self.scoped_key(&k)?, v)))
            .collect::<laravel::Result<_>>()?;
        self.inner.put_many(scoped, ttl).await
    }

    async fn prune(&self) -> laravel::Result<bool> {
        self.inner.prune().await
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        let k = self.scoped_key(name)?;
        self.inner.acquire_lock(&k, owner, ttl).await
    }

    async fn release_lock(&self, name: &str, owner: &str) -> laravel::Result<bool> {
        let k = self.scoped_key(name)?;
        self.inner.release_lock(&k, owner).await
    }

    async fn force_release_lock(&self, name: &str) -> laravel::Result<()> {
        let k = self.scoped_key(name)?;
        self.inner.force_release_lock(&k).await
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        let k = self.scoped_key(name)?;
        self.inner.refresh_lock(&k, owner, ttl).await
    }

    async fn lock_owner(&self, name: &str) -> laravel::Result<Option<String>> {
        let k = self.scoped_key(name)?;
        self.inner.lock_owner(&k).await
    }
}

/// Tenant-scoped wrapper around any existing `laravel::cache::Repository` (such as `"redis"`,
/// `"database"`, or the app's default store). Every key is automatically prefixed with
/// `tenant:{id}:` and fails closed with [`TenantedError::NoTenant`] if no tenant is active.
pub struct TenantedCache {
    repo: Repository,
    tenant: String,
}

impl TenantedCache {
    /// Wrap `repo` scoped to the currently active tenant (errors with [`TenantedError::NoTenant`]
    /// if no tenant is active).
    pub fn for_current(repo: Repository, context_key: &str) -> laravel::Result<Self> {
        let tenant = active_tenant(context_key).ok_or(TenantedError::NoTenant)?;
        Ok(Self { repo, tenant })
    }

    fn key(&self, key: &str) -> String {
        format!("tenant:{}:{key}", self.tenant)
    }

    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> laravel::Result<Option<T>> {
        self.repo.get(&self.key(key)).await
    }

    pub async fn has(&self, key: &str) -> laravel::Result<bool> {
        self.repo.has(&self.key(key)).await
    }

    pub async fn put(
        &self,
        key: &str,
        value: impl Serialize,
        ttl: impl Into<ZonedDateTimeArithmetic>,
    ) -> laravel::Result<()> {
        self.repo.put(&self.key(key), value, ttl).await
    }

    pub async fn forget(&self, key: &str) -> laravel::Result<bool> {
        self.repo.forget(&self.key(key)).await
    }

    pub async fn pull<T: DeserializeOwned>(&self, key: &str) -> laravel::Result<Option<T>> {
        self.repo.pull(&self.key(key)).await
    }
}
