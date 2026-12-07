//! Tenant-isolated caching for `laravel-rust`:
//!
//! 1. **[`TenantedCacheStore`]** — A native `laravel::cache::Store` automatically registered by
//!    [`crate::TenantedServiceProvider`] under the `"tenanted"` driver name. Every cache key and
//!    atomic lock is prefixed with `tenant:{id}:`, `flush()` only invalidates the active tenant's
//!    namespace, `TenantManager::delete` invalidates the deleted tenant's namespace automatically,
//!    and calling it outside a tenant scope fails closed with [`TenantedError::NoTenant`].
//! 2. **[`TenantedCache`]** — A lightweight wrapper over any existing `laravel::cache::Repository`
//!    (e.g., `"redis"`, `"database"`, `"memory"`), returned by `laravel_tenanted::cache()`.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use laravel::cache::{MemoryStore, Repository, Store};
use laravel::time::ZonedDateTimeArithmetic;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::active_tenant;

const CENTRAL_SCOPE: &str = "__central__";
const MAX_TRACKED_KEYS_PER_SCOPE: usize = 32_768;

type BoxFutureUnit = Pin<Box<dyn Future<Output = ()> + Send>>;
type PhysicalKeyEvictor = Arc<dyn Fn(Vec<String>) -> Option<BoxFutureUnit> + Send + Sync>;

/// Shared per-tenant cache generation epochs so `flush()` invalidates only cache keys for the
/// active tenant (without breaking active atomic locks), while `TenantManager::delete()`
/// invalidates BOTH cache keys and locks in O(1) without touching any other tenant.
#[derive(Default)]
pub(crate) struct TenantCacheEpochs {
    key_epochs: RwLock<HashMap<String, u64>>,
    lock_epochs: RwLock<HashMap<String, u64>>,
    /// Physical keys written via [`TenantedCacheStore`] (evicted directly on each store's inner
    /// backend without going back through `TenantedCacheStore`'s prefixer).
    store_tracked_keys: Mutex<HashMap<String, HashSet<String>>>,
    /// Weak physical-key evictors registered by live [`TenantedCacheStore`] instances.
    store_evictors: Mutex<Vec<PhysicalKeyEvictor>>,
    /// Physical keys written via [`TenantedCache`] wrapper around a raw `Repository`.
    repo_tracked_keys: Mutex<HashMap<String, HashSet<String>>>,
    /// Raw `Repository` handles seen by [`TenantedCache`] so `delete()` can evict physical keys
    /// directly on the exact backing store (even non-default Redis/database stores).
    repo_evictors: Mutex<Vec<Repository>>,
}

impl std::fmt::Debug for TenantCacheEpochs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantCacheEpochs").finish_non_exhaustive()
    }
}

impl TenantCacheEpochs {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn key_epoch(&self, scope: &str) -> u64 {
        self.key_epochs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(scope)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn lock_epoch(&self, scope: &str) -> u64 {
        self.lock_epochs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(scope)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn format_key(&self, scope: &str, key: &str) -> String {
        let ep = self.key_epoch(scope);
        if scope == CENTRAL_SCOPE {
            format!("central:k:v{ep}:{key}")
        } else {
            format!("tenant:{scope}:k:v{ep}:{key}")
        }
    }

    pub(crate) fn format_lock_key(&self, scope: &str, name: &str) -> String {
        let ep = self.lock_epoch(scope);
        if scope == CENTRAL_SCOPE {
            format!("central:l:v{ep}:{name}")
        } else {
            format!("tenant:{scope}:l:v{ep}:{name}")
        }
    }

    pub(crate) fn record_key(&self, scope: &str, full_key: &str) {
        let mut tracked = self.store_tracked_keys.lock().unwrap_or_else(|e| e.into_inner());
        let set = tracked.entry(scope.to_owned()).or_default();
        if set.len() < MAX_TRACKED_KEYS_PER_SCOPE {
            set.insert(full_key.to_owned());
        }
    }

    pub(crate) fn forget_tracked_key(&self, scope: &str, full_key: &str) {
        let mut tracked = self.store_tracked_keys.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(set) = tracked.get_mut(scope) {
            set.remove(full_key);
        }
    }

    pub(crate) fn record_repo_key(&self, scope: &str, full_key: &str, repo: &Repository) {
        {
            let mut tracked = self.repo_tracked_keys.lock().unwrap_or_else(|e| e.into_inner());
            let set = tracked.entry(scope.to_owned()).or_default();
            if set.len() < MAX_TRACKED_KEYS_PER_SCOPE {
                set.insert(full_key.to_owned());
            }
        }
        let mut repos = self.repo_evictors.lock().unwrap_or_else(|e| e.into_inner());
        if repos.len() < 16 && !repos.iter().any(|r| r.name() == repo.name()) {
            repos.push(repo.clone());
        }
    }

    pub(crate) fn forget_tracked_repo_key(&self, scope: &str, full_key: &str) {
        let mut tracked = self.repo_tracked_keys.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(set) = tracked.get_mut(scope) {
            set.remove(full_key);
        }
    }

    pub(crate) fn register_store_evictor<S: Store + 'static>(&self, inner: &Arc<S>) {
        let weak = Arc::downgrade(inner);
        let evictor: PhysicalKeyEvictor = Arc::new(move |keys: Vec<String>| {
            let store = weak.upgrade()?;
            Some(Box::pin(async move {
                for k in keys {
                    let _ = store.forget(&k).await;
                }
            }))
        });
        let mut guard = self.store_evictors.lock().unwrap_or_else(|e| e.into_inner());
        guard.push(evictor);
    }

    /// Increment `scope`'s cache key epoch by 1 (used by `flush()` so active atomic locks stay
    /// intact) and return any tracked physical keys written through `TenantedCacheStore`.
    pub(crate) fn bump_keys(&self, scope: &str) -> Vec<String> {
        {
            let mut epochs = self.key_epochs.write().unwrap_or_else(|e| e.into_inner());
            let entry = epochs.entry(scope.to_owned()).or_insert(0);
            *entry = entry.wrapping_add(1).max(1);
        }
        let mut tracked = self.store_tracked_keys.lock().unwrap_or_else(|e| e.into_inner());
        tracked
            .remove(scope)
            .map(|set| set.into_iter().collect())
            .unwrap_or_default()
    }

    /// Increment BOTH key and lock epochs for `scope` and eagerly delete every tracked physical
    /// key directly on the underlying `TenantedCacheStore` inner stores and `TenantedCache`
    /// repositories — avoiding double-prefixing or `NoTenant` errors during `TenantManager::delete`.
    pub(crate) async fn evict_all(&self, scope: &str) {
        {
            let mut lock_ep = self.lock_epochs.write().unwrap_or_else(|e| e.into_inner());
            let entry = lock_ep.entry(scope.to_owned()).or_insert(0);
            *entry = entry.wrapping_add(1).max(1);
        }
        let store_keys = self.bump_keys(scope);
        let repo_keys: Vec<String> = {
            let mut tracked = self.repo_tracked_keys.lock().unwrap_or_else(|e| e.into_inner());
            tracked
                .remove(scope)
                .map(|set| set.into_iter().collect())
                .unwrap_or_default()
        };

        if !store_keys.is_empty() {
            let futs: Vec<BoxFutureUnit> = {
                let mut evictors = self.store_evictors.lock().unwrap_or_else(|e| e.into_inner());
                let mut live = Vec::with_capacity(evictors.len());
                let mut out = Vec::new();
                for ev in evictors.drain(..) {
                    if let Some(fut) = ev(store_keys.clone()) {
                        live.push(ev);
                        out.push(fut);
                    }
                }
                *evictors = live;
                out
            };
            for fut in futs {
                fut.await;
            }
        }

        if !repo_keys.is_empty() {
            let repos: Vec<Repository> = self
                .repo_evictors
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            for repo in repos {
                for full_key in &repo_keys {
                    let _ = repo.forget(full_key).await;
                }
            }
        }
    }
}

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
/// Fail-closed by default: calling cache operations (including `flush()`) without an active tenant
/// returns [`TenantedError::NoTenant`]. Call [`Self::allow_untenanted`] to namespace non-tenant
/// calls under `central:` instead.
pub struct TenantedCacheStore<S: Store = MemoryStore> {
    inner: Arc<S>,
    context_key: String,
    allow_landlord: bool,
    epochs: Arc<TenantCacheEpochs>,
}

impl TenantedCacheStore<MemoryStore> {
    /// Create an in-memory tenant-scoped cache store (default for the `"tenanted"` driver).
    pub fn memory() -> Self {
        Self::new(MemoryStore::default())
    }
}

impl<S: Store + 'static> TenantedCacheStore<S> {
    /// Wrap any `laravel::cache::Store` with automatic per-tenant key & lock namespacing.
    pub fn new(inner: S) -> Self {
        let inner = Arc::new(inner);
        let epochs = Arc::new(TenantCacheEpochs::new());
        epochs.register_store_evictor(&inner);
        Self {
            inner,
            context_key: "tenant".into(),
            allow_landlord: false,
            epochs,
        }
    }

    pub(crate) fn with_epochs(mut self, epochs: Arc<TenantCacheEpochs>) -> Self {
        epochs.register_store_evictor(&self.inner);
        self.epochs = epochs;
        self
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

    fn current_scope(&self) -> laravel::Result<String> {
        match active_tenant(&self.context_key) {
            Some(raw) => Ok(sanitize_tenant_id(&raw)?),
            None if self.allow_landlord => Ok(CENTRAL_SCOPE.to_owned()),
            None => Err(TenantedError::NoTenant.into()),
        }
    }

    fn scoped_key(&self, key: &str) -> laravel::Result<(String, String)> {
        let scope = self.current_scope()?;
        let full = self.epochs.format_key(&scope, key);
        Ok((scope, full))
    }

    fn scoped_lock_key(&self, name: &str) -> laravel::Result<String> {
        let scope = self.current_scope()?;
        Ok(self.epochs.format_lock_key(&scope, name))
    }
}

impl<S: Store + 'static> Store for TenantedCacheStore<S> {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        let (_, k) = self.scoped_key(key)?;
        self.inner.get(&k).await
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        let (scope, k) = self.scoped_key(key)?;
        self.inner.put(&k, value, ttl).await?;
        self.epochs.record_key(&scope, &k);
        Ok(())
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        let (scope, k) = self.scoped_key(key)?;
        let inserted = self.inner.add(&k, value, ttl).await?;
        if inserted {
            self.epochs.record_key(&scope, &k);
        }
        Ok(inserted)
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        let (_, k) = self.scoped_key(key)?;
        self.inner.increment(&k, by).await
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        let (scope, k) = self.scoped_key(key)?;
        self.epochs.forget_tracked_key(&scope, &k);
        self.inner.forget(&k).await
    }

    async fn flush(&self) -> laravel::Result<()> {
        let scope = self.current_scope()?;
        let old_keys = self.epochs.bump_keys(&scope);
        for k in old_keys {
            let _ = self.inner.forget(&k).await;
        }
        Ok(())
    }

    async fn increment_or_add(&self, key: &str, by: i64, ttl: Duration) -> laravel::Result<i64> {
        let (scope, k) = self.scoped_key(key)?;
        let val = self.inner.increment_or_add(&k, by, ttl).await?;
        self.epochs.record_key(&scope, &k);
        Ok(val)
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        current: Option<&str>,
        new: String,
        ttl: Duration,
    ) -> laravel::Result<bool> {
        let (scope, k) = self.scoped_key(key)?;
        let swapped = self.inner.compare_and_swap(&k, current, new, ttl).await?;
        if swapped {
            self.epochs.record_key(&scope, &k);
        }
        Ok(swapped)
    }

    async fn touch(&self, key: &str, ttl: Duration) -> laravel::Result<bool> {
        let (_, k) = self.scoped_key(key)?;
        self.inner.touch(&k, ttl).await
    }

    async fn many(&self, keys: &[String]) -> laravel::Result<Vec<Option<String>>> {
        let scope = self.current_scope()?;
        let scoped: Vec<String> = keys
            .iter()
            .map(|k| self.epochs.format_key(&scope, k))
            .collect();
        self.inner.many(&scoped).await
    }

    async fn put_many(&self, values: Vec<(String, String)>, ttl: Duration) -> laravel::Result<()> {
        let scope = self.current_scope()?;
        let scoped: Vec<(String, String)> = values
            .into_iter()
            .map(|(k, v)| (self.epochs.format_key(&scope, &k), v))
            .collect();
        let keys_to_track: Vec<String> = scoped.iter().map(|(k, _)| k.clone()).collect();
        self.inner.put_many(scoped, ttl).await?;
        for k in keys_to_track {
            self.epochs.record_key(&scope, &k);
        }
        Ok(())
    }

    async fn prune(&self) -> laravel::Result<bool> {
        self.inner.prune().await
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        let k = self.scoped_lock_key(name)?;
        self.inner.acquire_lock(&k, owner, ttl).await
    }

    async fn release_lock(&self, name: &str, owner: &str) -> laravel::Result<bool> {
        let k = self.scoped_lock_key(name)?;
        self.inner.release_lock(&k, owner).await
    }

    async fn force_release_lock(&self, name: &str) -> laravel::Result<()> {
        let k = self.scoped_lock_key(name)?;
        self.inner.force_release_lock(&k).await
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        let k = self.scoped_lock_key(name)?;
        self.inner.refresh_lock(&k, owner, ttl).await
    }

    async fn lock_owner(&self, name: &str) -> laravel::Result<Option<String>> {
        let k = self.scoped_lock_key(name)?;
        self.inner.lock_owner(&k).await
    }
}

/// Tenant-scoped wrapper around any existing `laravel::cache::Repository` (such as `"redis"`,
/// `"database"`, or the app's default store). Every key is automatically prefixed with
/// `tenant:{id}:` and fails closed with [`TenantedError::NoTenant`] if no tenant is active.
pub struct TenantedCache {
    repo: Repository,
    tenant: String,
    epochs: Option<Arc<TenantCacheEpochs>>,
}

impl TenantedCache {
    /// Wrap `repo` scoped to the currently active tenant (errors with [`TenantedError::NoTenant`]
    /// if no tenant is active).
    pub fn for_current(repo: Repository, context_key: &str) -> laravel::Result<Self> {
        let raw = active_tenant(context_key).ok_or(TenantedError::NoTenant)?;
        let tenant = sanitize_tenant_id(&raw)?;
        Ok(Self {
            repo,
            tenant,
            epochs: None,
        })
    }

    pub(crate) fn for_current_with_epochs(
        repo: Repository,
        context_key: &str,
        epochs: Arc<TenantCacheEpochs>,
    ) -> laravel::Result<Self> {
        let raw = active_tenant(context_key).ok_or(TenantedError::NoTenant)?;
        let tenant = sanitize_tenant_id(&raw)?;
        Ok(Self {
            repo,
            tenant,
            epochs: Some(epochs),
        })
    }

    fn key(&self, key: &str) -> String {
        if let Some(ref epochs) = self.epochs {
            epochs.format_key(&self.tenant, key)
        } else {
            format!("tenant:{}:k:v0:{key}", self.tenant)
        }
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
        let k = self.key(key);
        self.repo.put(&k, value, ttl).await?;
        if let Some(ref epochs) = self.epochs {
            epochs.record_repo_key(&self.tenant, &k, &self.repo);
        }
        Ok(())
    }

    pub async fn forget(&self, key: &str) -> laravel::Result<bool> {
        let k = self.key(key);
        if let Some(ref epochs) = self.epochs {
            epochs.forget_tracked_repo_key(&self.tenant, &k);
        }
        self.repo.forget(&k).await
    }

    pub async fn pull<T: DeserializeOwned>(&self, key: &str) -> laravel::Result<Option<T>> {
        let k = self.key(key);
        if let Some(ref epochs) = self.epochs {
            epochs.forget_tracked_repo_key(&self.tenant, &k);
        }
        self.repo.pull(&k).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::CURRENT_TENANT;

    #[tokio::test]
    async fn evict_all_deletes_physical_keys_directly_on_inner_store() {
        let epochs = Arc::new(TenantCacheEpochs::new());
        let inner = Arc::new(MemoryStore::default());
        epochs.register_store_evictor(&inner);
        let store = TenantedCacheStore {
            inner: Arc::clone(&inner),
            context_key: "tenant".into(),
            allow_landlord: false,
            epochs: Arc::clone(&epochs),
        };

        CURRENT_TENANT
            .scope(Some("acme".to_string()), async {
                store
                    .put("profile", "secret-acme".into(), Duration::from_secs(60))
                    .await
                    .unwrap();
            })
            .await;
        CURRENT_TENANT
            .scope(Some("beta".to_string()), async {
                store
                    .put("profile", "secret-beta".into(), Duration::from_secs(60))
                    .await
                    .unwrap();
            })
            .await;

        assert_eq!(
            inner.get("tenant:acme:k:v0:profile").await.unwrap().as_deref(),
            Some("secret-acme")
        );
        assert_eq!(
            inner.get("tenant:beta:k:v0:profile").await.unwrap().as_deref(),
            Some("secret-beta")
        );

        // Evict outside any tenant scope — must delete acme's physical key directly without
        // double-prefixing or failing with NoTenant, and leave beta untouched!
        epochs.evict_all("acme").await;

        assert_eq!(inner.get("tenant:acme:k:v0:profile").await.unwrap(), None);
        assert_eq!(
            inner.get("tenant:beta:k:v0:profile").await.unwrap().as_deref(),
            Some("secret-beta")
        );
    }
}
