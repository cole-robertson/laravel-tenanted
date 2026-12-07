//! Tenant-isolated caching for `laravel-rust`:
//!
//! 1. **[`TenantedCacheStore`]** — A native `laravel::cache::Store` automatically registered by
//!    [`crate::TenantedServiceProvider`] under the `"tenanted"` driver name, wrapping either
//!    in-memory storage or ANY configured external backing store (`database`, `redis`, `failover`,
//!    or custom drivers).
//!    - Every cache key and atomic lock is prefixed with `tenant:{id}:k:v{epoch}:` /
//!      `tenant:{id}:l:v{epoch}:`.
//!    - Per-tenant epoch counters are persisted directly in the **backing cache store**
//!      (`__tenanted_epoch:k:{tenant}` / `__tenanted_epoch:l:{tenant}`) so `flush()` and
//!      `TenantManager::delete()` invalidate across **multiple nodes AND restarts** (eliminating
//!      Redis/Database cache resurrection!).
//!    - Calling it outside a tenant scope fails closed with [`TenantedError::NoTenant`] for all
//!      application keys, while seamlessly routing `laravel-rust`'s own framework-internal
//!      rate-limiting (`Throttle` / `rate_limit:`), queue debouncing (`laravel:debounce:`), and
//!      scheduler mutex locks (`framework/schedule-`) to `central:` when outside a tenant scope so
//!      public endpoints like `/login` never 500!
//! 2. **[`TenantedCache`]** — A lightweight wrapper over any `laravel::cache::Repository` returned
//!    by `laravel_tenanted::cache()` and `laravel_tenanted::cache_store(...)`, with automatic
//!    double-prefix prevention when wrapping an already-tenanted store.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use laravel::cache::{CacheManager, MemoryStore, Repository, Store};
use laravel::context::Context;
use laravel::time::ZonedDateTimeArithmetic;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::active_tenant_checked;

const CENTRAL_SCOPE: &str = "__central__";
const MAX_TRACKED_KEYS_PER_SCOPE: usize = 32_768;
const EPOCH_TTL: Duration = Duration::from_secs(365 * 24 * 60 * 60);

fn key_epoch_storage_key(scope: &str) -> String {
    format!("__tenanted_epoch:k:{scope}")
}

fn lock_epoch_storage_key(scope: &str) -> String {
    format!("__tenanted_epoch:l:{scope}")
}

/// Returns `true` for `laravel-rust` internal keys (`Throttle` rate limits, `Queue::debounce`,
/// `Schedule` mutex locks) that must keep functioning on public routes like `/login` or outside a
/// tenant scope when `TenantedCacheStore` is the default store.
fn is_framework_internal_key(raw_key: &str) -> bool {
    let unprefixed = if Context::current().is_some() {
        let prefix = &laravel::config().cache.prefix;
        raw_key.strip_prefix(prefix.as_str()).unwrap_or(raw_key)
    } else {
        raw_key
    };
    unprefixed.starts_with("rate_limit:")
        || unprefixed.starts_with("laravel:debounce:")
        || unprefixed.starts_with("laravel:debounce-wait:")
        || unprefixed.starts_with("framework/schedule-")
}

type BoxFutureUnit = Pin<Box<dyn Future<Output = ()> + Send>>;
type PhysicalKeyEvictor =
    Arc<dyn Fn(String, Vec<String>) -> Option<BoxFutureUnit> + Send + Sync>;

/// Shared per-tenant cache generation epochs so `flush()` invalidates only cache keys for the
/// active tenant (without breaking active atomic locks), while `TenantManager::delete()`
/// invalidates BOTH cache keys and locks in O(1) — both locally AND persisted in the backing store
/// across nodes/restarts — without touching any other tenant.
#[derive(Default)]
pub(crate) struct TenantCacheEpochs {
    key_epochs: RwLock<HashMap<String, u64>>,
    lock_epochs: RwLock<HashMap<String, u64>>,
    /// Physical keys written via [`TenantedCacheStore`] (evicted directly on each store's inner
    /// backend without going back through `TenantedCacheStore`'s prefixer).
    store_tracked_keys: Mutex<HashMap<String, HashSet<String>>>,
    /// Weak physical-key + backing-epoch evictors registered by live [`TenantedCacheStore`]
    /// instances.
    store_evictors: Mutex<Vec<PhysicalKeyEvictor>>,
    /// Physical keys written via [`TenantedCache`] wrapper around a raw `Repository`.
    repo_tracked_keys: Mutex<HashMap<String, HashSet<String>>>,
    /// Raw `Repository` handles seen by [`TenantedCache`] so `delete()` can bump backing epochs
    /// and evict physical keys directly on non-default Redis/database stores.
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

    /// Synchronize the in-memory key epoch with a value observed in the backing store, returning
    /// the monotonic maximum.
    pub(crate) fn sync_key_epoch(&self, scope: &str, observed: u64) -> u64 {
        let current = self.key_epoch(scope);
        if observed > current {
            let mut epochs = self.key_epochs.write().unwrap_or_else(|e| e.into_inner());
            let entry = epochs.entry(scope.to_owned()).or_insert(0);
            if observed > *entry {
                *entry = observed;
            }
            *entry
        } else {
            current
        }
    }

    /// Synchronize the in-memory lock epoch with a value observed in the backing store.
    pub(crate) fn sync_lock_epoch(&self, scope: &str, observed: u64) -> u64 {
        let current = self.lock_epoch(scope);
        if observed > current {
            let mut epochs = self.lock_epochs.write().unwrap_or_else(|e| e.into_inner());
            let entry = epochs.entry(scope.to_owned()).or_insert(0);
            if observed > *entry {
                *entry = observed;
            }
            *entry
        } else {
            current
        }
    }

    pub(crate) fn format_key_with_epoch(scope: &str, epoch: u64, key: &str) -> String {
        if scope == CENTRAL_SCOPE {
            format!("central:k:v{epoch}:{key}")
        } else {
            format!("tenant:{scope}:k:v{epoch}:{key}")
        }
    }

    pub(crate) fn format_lock_key_with_epoch(scope: &str, epoch: u64, name: &str) -> String {
        if scope == CENTRAL_SCOPE {
            format!("central:l:v{epoch}:{name}")
        } else {
            format!("tenant:{scope}:l:v{epoch}:{name}")
        }
    }

    pub(crate) fn record_key(&self, scope: &str, full_key: &str) {
        let mut tracked = self
            .store_tracked_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let set = tracked.entry(scope.to_owned()).or_default();
        if set.len() < MAX_TRACKED_KEYS_PER_SCOPE {
            set.insert(full_key.to_owned());
        }
    }

    pub(crate) fn forget_tracked_key(&self, scope: &str, full_key: &str) {
        let mut tracked = self
            .store_tracked_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(set) = tracked.get_mut(scope) {
            set.remove(full_key);
        }
    }

    pub(crate) fn record_repo_key(&self, scope: &str, full_key: &str, repo: &Repository) {
        {
            let mut tracked = self
                .repo_tracked_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let set = tracked.entry(scope.to_owned()).or_default();
            if set.len() < MAX_TRACKED_KEYS_PER_SCOPE {
                set.insert(full_key.to_owned());
            }
        }
        self.register_repo(repo);
    }

    pub(crate) fn register_repo(&self, repo: &Repository) {
        let mut repos = self
            .repo_evictors
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if repos.len() < 16 && !repos.iter().any(|r| r.name() == repo.name()) {
            repos.push(repo.clone());
        }
    }

    pub(crate) fn forget_tracked_repo_key(&self, scope: &str, full_key: &str) {
        let mut tracked = self
            .repo_tracked_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(set) = tracked.get_mut(scope) {
            set.remove(full_key);
        }
    }

    pub(crate) fn register_store_evictor<S: Store + 'static>(&self, inner: &Arc<S>) {
        let weak = Arc::downgrade(inner);
        let evictor: PhysicalKeyEvictor = Arc::new(move |scope: String, keys: Vec<String>| {
            let store = weak.upgrade()?;
            Some(Box::pin(async move {
                let k_ep = key_epoch_storage_key(&scope);
                let l_ep = lock_epoch_storage_key(&scope);
                let _ = store.increment_or_add(&k_ep, 1, EPOCH_TTL).await;
                let _ = store.increment_or_add(&l_ep, 1, EPOCH_TTL).await;
                for k in keys {
                    let _ = store.forget(&k).await;
                }
            }))
        });
        let mut guard = self
            .store_evictors
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.push(evictor);
    }

    /// Increment `scope`'s local cache key epoch by at least 1 (or advance to `min_epoch`) and
    /// return any tracked physical keys written through `TenantedCacheStore`.
    pub(crate) fn bump_keys(&self, scope: &str, min_epoch: Option<u64>) -> Vec<String> {
        {
            let mut epochs = self.key_epochs.write().unwrap_or_else(|e| e.into_inner());
            let entry = epochs.entry(scope.to_owned()).or_insert(0);
            let next = entry.wrapping_add(1).max(1);
            *entry = min_epoch.map_or(next, |m| m.max(next));
        }
        let mut tracked = self
            .store_tracked_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        tracked
            .remove(scope)
            .map(|set| set.into_iter().collect())
            .unwrap_or_default()
    }

    /// Increment BOTH key and lock epochs for `scope` (locally AND in every registered backing
    /// store so invalidation survives restarts and propagates across nodes) and eagerly delete
    /// every tracked physical key directly on the underlying stores/repositories.
    pub(crate) async fn evict_all(&self, scope: &str) {
        {
            let mut lock_ep = self.lock_epochs.write().unwrap_or_else(|e| e.into_inner());
            let entry = lock_ep.entry(scope.to_owned()).or_insert(0);
            *entry = entry.wrapping_add(1).max(1);
        }
        let store_keys = self.bump_keys(scope, None);
        let repo_keys: Vec<String> = {
            let mut tracked = self
                .repo_tracked_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            tracked
                .remove(scope)
                .map(|set| set.into_iter().collect())
                .unwrap_or_default()
        };

        let futs: Vec<BoxFutureUnit> = {
            let mut evictors = self
                .store_evictors
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut live = Vec::with_capacity(evictors.len());
            let mut out = Vec::new();
            for ev in evictors.drain(..) {
                if let Some(fut) = ev(scope.to_owned(), store_keys.clone()) {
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

        let repos: Vec<Repository> = self
            .repo_evictors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if !repos.is_empty() {
            let k_ep = key_epoch_storage_key(scope);
            for repo in repos {
                let _ = repo.increment_or_add(&k_ep, 1, EPOCH_TTL).await;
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
    /// Optional name of another configured cache store (e.g. `"__tenanted_backing"`, `"redis"`,
    /// or `"database"`) to wrap instead of creating an isolated in-memory store.
    pub backing_store: Option<String>,
}

impl Default for TenantedCacheSettings {
    fn default() -> Self {
        Self {
            context_key: "tenant".into(),
            allow_landlord: false,
            backing_store: None,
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

    /// Wrap an existing named cache store (such as `"redis"`, `"database"`, or `"failover"`)
    /// instead of using an in-memory backend.
    pub fn backing_store(mut self, store_name: impl Into<String>) -> Self {
        self.backing_store = Some(store_name.into());
        self
    }
}

/// Adapter that wraps any named `laravel::cache::Repository` (such as `"database"`, `"redis"`,
/// `"failover"`, or a custom driver) as a `laravel::cache::Store`, so [`TenantedCacheStore`] can
/// transparently isolate ANY configured Laravel cache backend!
pub struct RepositoryBackingStore {
    cache: Arc<CacheManager>,
    store_name: String,
}

impl RepositoryBackingStore {
    pub fn new(cache: Arc<CacheManager>, store_name: impl Into<String>) -> Self {
        Self {
            cache,
            store_name: store_name.into(),
        }
    }

    fn repo(&self) -> laravel::Result<Repository> {
        self.cache.store(&self.store_name)
    }

    fn lock_storage_key(name: &str) -> String {
        format!("__tenanted_lock:{name}")
    }
}

fn decode_value_to_store_json(value: String) -> serde_json::Value {
    serde_json::from_str::<serde_json::Value>(&value).unwrap_or(serde_json::Value::String(value))
}

fn encode_value_from_repo(value: serde_json::Value) -> laravel::Result<String> {
    Ok(serde_json::to_string(&value)?)
}

impl Store for RepositoryBackingStore {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        let repo = self.repo()?;
        match repo.get::<serde_json::Value>(key).await? {
            Some(v) => Ok(Some(encode_value_from_repo(v)?)),
            None => Ok(None),
        }
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        let repo = self.repo()?;
        repo.put(key, decode_value_to_store_json(value), ttl).await
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        let repo = self.repo()?;
        repo.add(key, decode_value_to_store_json(value), ttl).await
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        self.repo()?.increment(key, by).await
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        self.repo()?.forget(key).await
    }

    async fn flush(&self) -> laravel::Result<()> {
        // TenantedCacheStore never calls inner.flush() for single-tenant flushes (it advances
        // the backing epoch + deletes tracked keys instead).
        self.repo()?.flush().await
    }

    async fn increment_or_add(&self, key: &str, by: i64, ttl: Duration) -> laravel::Result<i64> {
        self.repo()?.increment_or_add(key, by, ttl).await
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        current: Option<&str>,
        new: String,
        ttl: Duration,
    ) -> laravel::Result<bool> {
        let repo = self.repo()?;
        let lock = repo.lock(&format!("__tenanted_cas:{key}"), Duration::from_secs(5));
        let swapped = lock
            .block(Duration::from_secs(2))
            .get(|| async {
                let existing = match repo.get::<serde_json::Value>(key).await? {
                    Some(v) => Some(encode_value_from_repo(v)?),
                    None => None,
                };
                let matches = match (existing.as_deref(), current) {
                    (None, None) => true,
                    (Some(a), Some(b)) => a == b,
                    _ => false,
                };
                if !matches {
                    return Ok(false);
                }
                repo.put(key, decode_value_to_store_json(new), ttl).await?;
                Ok(true)
            })
            .await?;
        Ok(swapped)
    }

    async fn touch(&self, key: &str, ttl: Duration) -> laravel::Result<bool> {
        self.repo()?.touch(key, ttl).await
    }

    async fn many(&self, keys: &[String]) -> laravel::Result<Vec<Option<String>>> {
        let repo = self.repo()?;
        let vals = repo.many::<serde_json::Value>(keys).await?;
        vals.into_iter()
            .map(|opt| opt.map(encode_value_from_repo).transpose())
            .collect()
    }

    async fn put_many(&self, values: Vec<(String, String)>, ttl: Duration) -> laravel::Result<()> {
        let repo = self.repo()?;
        let encoded: Vec<(String, serde_json::Value)> = values
            .into_iter()
            .map(|(k, v)| (k, decode_value_to_store_json(v)))
            .collect();
        repo.put_many(encoded, ttl).await
    }

    async fn prune(&self) -> laravel::Result<bool> {
        self.repo()?.prune().await
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        let repo = self.repo()?;
        let lk = Self::lock_storage_key(name);
        repo.add(&lk, owner, ttl).await
    }

    async fn release_lock(&self, name: &str, owner: &str) -> laravel::Result<bool> {
        let repo = self.repo()?;
        let lk = Self::lock_storage_key(name);
        let current = repo.get::<String>(&lk).await?;
        if current.as_deref() == Some(owner) {
            return repo.forget(&lk).await;
        }
        Ok(false)
    }

    async fn force_release_lock(&self, name: &str) -> laravel::Result<()> {
        let repo = self.repo()?;
        let lk = Self::lock_storage_key(name);
        let _ = repo.forget(&lk).await?;
        Ok(())
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        let repo = self.repo()?;
        let lk = Self::lock_storage_key(name);
        let current = repo.get::<String>(&lk).await?;
        if current.as_deref() == Some(owner) {
            return repo.touch(&lk, ttl).await;
        }
        Ok(false)
    }

    async fn lock_owner(&self, name: &str) -> laravel::Result<Option<String>> {
        let repo = self.repo()?;
        let lk = Self::lock_storage_key(name);
        repo.get::<String>(&lk).await
    }
}

/// Dynamic backing enum used by the `"tenanted"` cache driver so a single registered driver can
/// back onto either native [`MemoryStore`] or [`RepositoryBackingStore`] (Redis / Database /
/// Failover / Custom).
pub(crate) enum AnyBackingStore {
    Memory(MemoryStore),
    Repository(RepositoryBackingStore),
}

impl Store for AnyBackingStore {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        match self {
            Self::Memory(m) => m.get(key).await,
            Self::Repository(r) => r.get(key).await,
        }
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        match self {
            Self::Memory(m) => m.put(key, value, ttl).await,
            Self::Repository(r) => r.put(key, value, ttl).await,
        }
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.add(key, value, ttl).await,
            Self::Repository(r) => r.add(key, value, ttl).await,
        }
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        match self {
            Self::Memory(m) => m.increment(key, by).await,
            Self::Repository(r) => r.increment(key, by).await,
        }
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.forget(key).await,
            Self::Repository(r) => r.forget(key).await,
        }
    }

    async fn flush(&self) -> laravel::Result<()> {
        match self {
            Self::Memory(m) => m.flush().await,
            Self::Repository(r) => r.flush().await,
        }
    }

    async fn increment_or_add(&self, key: &str, by: i64, ttl: Duration) -> laravel::Result<i64> {
        match self {
            Self::Memory(m) => m.increment_or_add(key, by, ttl).await,
            Self::Repository(r) => r.increment_or_add(key, by, ttl).await,
        }
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        current: Option<&str>,
        new: String,
        ttl: Duration,
    ) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.compare_and_swap(key, current, new, ttl).await,
            Self::Repository(r) => r.compare_and_swap(key, current, new, ttl).await,
        }
    }

    async fn touch(&self, key: &str, ttl: Duration) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.touch(key, ttl).await,
            Self::Repository(r) => r.touch(key, ttl).await,
        }
    }

    async fn many(&self, keys: &[String]) -> laravel::Result<Vec<Option<String>>> {
        match self {
            Self::Memory(m) => m.many(keys).await,
            Self::Repository(r) => r.many(keys).await,
        }
    }

    async fn put_many(&self, values: Vec<(String, String)>, ttl: Duration) -> laravel::Result<()> {
        match self {
            Self::Memory(m) => m.put_many(values, ttl).await,
            Self::Repository(r) => r.put_many(values, ttl).await,
        }
    }

    async fn prune(&self) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.prune().await,
            Self::Repository(r) => r.prune().await,
        }
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.acquire_lock(name, owner, ttl).await,
            Self::Repository(r) => r.acquire_lock(name, owner, ttl).await,
        }
    }

    async fn release_lock(&self, name: &str, owner: &str) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.release_lock(name, owner).await,
            Self::Repository(r) => r.release_lock(name, owner).await,
        }
    }

    async fn force_release_lock(&self, name: &str) -> laravel::Result<()> {
        match self {
            Self::Memory(m) => m.force_release_lock(name).await,
            Self::Repository(r) => r.force_release_lock(name).await,
        }
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        match self {
            Self::Memory(m) => m.refresh_lock(name, owner, ttl).await,
            Self::Repository(r) => r.refresh_lock(name, owner, ttl).await,
        }
    }

    async fn lock_owner(&self, name: &str) -> laravel::Result<Option<String>> {
        match self {
            Self::Memory(m) => m.lock_owner(name).await,
            Self::Repository(r) => r.lock_owner(name).await,
        }
    }
}

/// Native `laravel::cache::Store` that namespaces every cache key and lock under `tenant:{id}:`
/// and persists per-tenant invalidation epochs in the backing store so `flush()` and
/// `TenantManager::delete()` invalidate across nodes and restarts.
///
/// Fail-closed by default: calling cache operations (including `flush()`) without an active tenant
/// returns [`TenantedError::NoTenant`] (except for `laravel-rust`'s internal `rate_limit:`,
/// `laravel:debounce:`, and `framework/schedule-` keys, which safely fall back to `central:`).
/// Call [`Self::allow_untenanted`] to namespace all non-tenant calls under `central:` instead.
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

    fn current_scope_for_key(&self, key: Option<&str>) -> laravel::Result<String> {
        match active_tenant_checked(&self.context_key)? {
            Some(raw) => Ok(sanitize_tenant_id(&raw)?),
            None if self.allow_landlord => Ok(CENTRAL_SCOPE.to_owned()),
            None if key.is_some_and(is_framework_internal_key) => Ok(CENTRAL_SCOPE.to_owned()),
            None => Err(TenantedError::NoTenant.into()),
        }
    }

    async fn resolve_key_epoch(&self, scope: &str) -> laravel::Result<u64> {
        let ep_key = key_epoch_storage_key(scope);
        let backing = self
            .inner
            .get(&ep_key)
            .await?
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        Ok(self.epochs.sync_key_epoch(scope, backing))
    }

    async fn resolve_lock_epoch(&self, scope: &str) -> laravel::Result<u64> {
        let ep_key = lock_epoch_storage_key(scope);
        let backing = self
            .inner
            .get(&ep_key)
            .await?
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        Ok(self.epochs.sync_lock_epoch(scope, backing))
    }

    async fn scoped_key(&self, key: &str) -> laravel::Result<(String, String)> {
        let scope = self.current_scope_for_key(Some(key))?;
        let epoch = self.resolve_key_epoch(&scope).await?;
        let full = TenantCacheEpochs::format_key_with_epoch(&scope, epoch, key);
        Ok((scope, full))
    }

    async fn scoped_lock_key(&self, name: &str) -> laravel::Result<String> {
        let scope = self.current_scope_for_key(Some(name))?;
        let epoch = self.resolve_lock_epoch(&scope).await?;
        Ok(TenantCacheEpochs::format_lock_key_with_epoch(&scope, epoch, name))
    }
}

impl<S: Store + 'static> Store for TenantedCacheStore<S> {
    async fn get(&self, key: &str) -> laravel::Result<Option<String>> {
        let (_, k) = self.scoped_key(key).await?;
        self.inner.get(&k).await
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<()> {
        let (scope, k) = self.scoped_key(key).await?;
        self.inner.put(&k, value, ttl).await?;
        self.epochs.record_key(&scope, &k);
        Ok(())
    }

    async fn add(&self, key: &str, value: String, ttl: Duration) -> laravel::Result<bool> {
        let (scope, k) = self.scoped_key(key).await?;
        let inserted = self.inner.add(&k, value, ttl).await?;
        if inserted {
            self.epochs.record_key(&scope, &k);
        }
        Ok(inserted)
    }

    async fn increment(&self, key: &str, by: i64) -> laravel::Result<Option<i64>> {
        let (_, k) = self.scoped_key(key).await?;
        self.inner.increment(&k, by).await
    }

    async fn forget(&self, key: &str) -> laravel::Result<bool> {
        let (scope, k) = self.scoped_key(key).await?;
        self.epochs.forget_tracked_key(&scope, &k);
        self.inner.forget(&k).await
    }

    async fn flush(&self) -> laravel::Result<()> {
        let scope = self.current_scope_for_key(None)?;
        let ep_key = key_epoch_storage_key(&scope);
        let new_backing = self
            .inner
            .increment_or_add(&ep_key, 1, EPOCH_TTL)
            .await
            .ok()
            .and_then(|v| u64::try_from(v).ok());
        let old_keys = self.epochs.bump_keys(&scope, new_backing);
        for k in old_keys {
            let _ = self.inner.forget(&k).await;
        }
        Ok(())
    }

    async fn increment_or_add(&self, key: &str, by: i64, ttl: Duration) -> laravel::Result<i64> {
        let (scope, k) = self.scoped_key(key).await?;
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
        let (scope, k) = self.scoped_key(key).await?;
        let swapped = self.inner.compare_and_swap(&k, current, new, ttl).await?;
        if swapped {
            self.epochs.record_key(&scope, &k);
        }
        Ok(swapped)
    }

    async fn touch(&self, key: &str, ttl: Duration) -> laravel::Result<bool> {
        let (_, k) = self.scoped_key(key).await?;
        self.inner.touch(&k, ttl).await
    }

    async fn many(&self, keys: &[String]) -> laravel::Result<Vec<Option<String>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let all_internal = keys.iter().all(|k| is_framework_internal_key(k));
        let scope = self.current_scope_for_key(if all_internal {
            Some(keys[0].as_str())
        } else {
            None
        })?;
        let epoch = self.resolve_key_epoch(&scope).await?;
        let scoped: Vec<String> = keys
            .iter()
            .map(|k| TenantCacheEpochs::format_key_with_epoch(&scope, epoch, k))
            .collect();
        self.inner.many(&scoped).await
    }

    async fn put_many(&self, values: Vec<(String, String)>, ttl: Duration) -> laravel::Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let all_internal = values.iter().all(|(k, _)| is_framework_internal_key(k));
        let scope = self.current_scope_for_key(if all_internal {
            Some(values[0].0.as_str())
        } else {
            None
        })?;
        let epoch = self.resolve_key_epoch(&scope).await?;
        let scoped: Vec<(String, String)> = values
            .into_iter()
            .map(|(k, v)| (TenantCacheEpochs::format_key_with_epoch(&scope, epoch, &k), v))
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
        let k = self.scoped_lock_key(name).await?;
        self.inner.acquire_lock(&k, owner, ttl).await
    }

    async fn release_lock(&self, name: &str, owner: &str) -> laravel::Result<bool> {
        let k = self.scoped_lock_key(name).await?;
        self.inner.release_lock(&k, owner).await
    }

    async fn force_release_lock(&self, name: &str) -> laravel::Result<()> {
        let k = self.scoped_lock_key(name).await?;
        self.inner.force_release_lock(&k).await
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> laravel::Result<bool> {
        let k = self.scoped_lock_key(name).await?;
        self.inner.refresh_lock(&k, owner, ttl).await
    }

    async fn lock_owner(&self, name: &str) -> laravel::Result<Option<String>> {
        let k = self.scoped_lock_key(name).await?;
        self.inner.lock_owner(&k).await
    }
}

/// Tenant-scoped wrapper around any existing `laravel::cache::Repository` (such as `"redis"`,
/// `"database"`, `"memory"`, or `"tenanted"`).
///
/// Automatically detects when `repo` is already backed by [`TenantedCacheStore`] (preventing
/// double-prefixing!) and otherwise prefixes every key with `tenant:{id}:k:v{epoch}:` using
/// backing-store-persisted epochs, failing closed with [`TenantedError::NoTenant`] if no tenant
/// is active.
pub struct TenantedCache {
    repo: Repository,
    tenant: String,
    epochs: Option<Arc<TenantCacheEpochs>>,
    already_tenanted: bool,
}

impl TenantedCache {
    /// Wrap `repo` scoped to the currently active tenant (errors with [`TenantedError::NoTenant`]
    /// if no tenant is active or [`TenantedError::TenantContextMismatch`] on scope divergence).
    pub fn for_current(repo: Repository, context_key: &str) -> laravel::Result<Self> {
        let raw = active_tenant_checked(context_key)?.ok_or(TenantedError::NoTenant)?;
        let tenant = sanitize_tenant_id(&raw)?;
        let already_tenanted = is_already_tenanted_store(repo.name());
        Ok(Self {
            repo,
            tenant,
            epochs: None,
            already_tenanted,
        })
    }

    pub(crate) fn for_current_with_epochs(
        repo: Repository,
        context_key: &str,
        epochs: Arc<TenantCacheEpochs>,
    ) -> laravel::Result<Self> {
        let raw = active_tenant_checked(context_key)?.ok_or(TenantedError::NoTenant)?;
        let tenant = sanitize_tenant_id(&raw)?;
        let already_tenanted = is_already_tenanted_store(repo.name());
        if !already_tenanted {
            epochs.register_repo(&repo);
        }
        Ok(Self {
            repo,
            tenant,
            epochs: Some(epochs),
            already_tenanted,
        })
    }

    async fn resolve_key(&self, key: &str) -> laravel::Result<String> {
        if self.already_tenanted {
            return Ok(key.to_owned());
        }
        let ep_key = key_epoch_storage_key(&self.tenant);
        let backing = self
            .repo
            .get::<u64>(&ep_key)
            .await
            .ok()
            .flatten()
            .unwrap_or(0);
        let epoch = if let Some(ref epochs) = self.epochs {
            epochs.sync_key_epoch(&self.tenant, backing)
        } else {
            backing
        };
        Ok(TenantCacheEpochs::format_key_with_epoch(&self.tenant, epoch, key))
    }

    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> laravel::Result<Option<T>> {
        let k = self.resolve_key(key).await?;
        self.repo.get(&k).await
    }

    pub async fn has(&self, key: &str) -> laravel::Result<bool> {
        let k = self.resolve_key(key).await?;
        self.repo.has(&k).await
    }

    pub async fn put(
        &self,
        key: &str,
        value: impl Serialize,
        ttl: impl Into<ZonedDateTimeArithmetic>,
    ) -> laravel::Result<()> {
        let k = self.resolve_key(key).await?;
        self.repo.put(&k, value, ttl).await?;
        if !self.already_tenanted
            && let Some(ref epochs) = self.epochs
        {
            epochs.record_repo_key(&self.tenant, &k, &self.repo);
        }
        Ok(())
    }

    pub async fn forget(&self, key: &str) -> laravel::Result<bool> {
        let k = self.resolve_key(key).await?;
        if !self.already_tenanted
            && let Some(ref epochs) = self.epochs
        {
            epochs.forget_tracked_repo_key(&self.tenant, &k);
        }
        self.repo.forget(&k).await
    }

    pub async fn pull<T: DeserializeOwned>(&self, key: &str) -> laravel::Result<Option<T>> {
        let k = self.resolve_key(key).await?;
        if !self.already_tenanted
            && let Some(ref epochs) = self.epochs
        {
            epochs.forget_tracked_repo_key(&self.tenant, &k);
        }
        self.repo.pull(&k).await
    }

    /// Invalidate all keys for this tenant on this cache store without affecting sibling tenants.
    pub async fn flush(&self) -> laravel::Result<()> {
        if self.already_tenanted {
            return self.repo.flush().await;
        }
        let ep_key = key_epoch_storage_key(&self.tenant);
        let next = self
            .repo
            .increment_or_add(&ep_key, 1, EPOCH_TTL)
            .await
            .ok()
            .and_then(|v| u64::try_from(v).ok());
        if let Some(ref epochs) = self.epochs {
            let _ = epochs.bump_keys(&self.tenant, next);
        }
        Ok(())
    }
}

fn is_already_tenanted_store(store_name: &str) -> bool {
    if Context::current().is_some() {
        let cfg = laravel::config();
        if let Some(handles) = cfg.get::<crate::provider::TenantedRuntimeHandles>()
            && handles.wrapped_cache_stores.contains(store_name)
        {
            return true;
        }
        if let Some(store_cfg) = cfg.cache.stores.get(store_name)
            && store_cfg.driver().eq_ignore_ascii_case("tenanted")
        {
            return true;
        }
    }
    store_name == "tenanted"
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::CURRENT_TENANT;

    #[tokio::test]
    async fn evict_all_deletes_physical_keys_and_persists_epoch_across_restarts() {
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
            inner
                .get("tenant:acme:k:v0:profile")
                .await
                .unwrap()
                .as_deref(),
            Some("secret-acme")
        );

        // Evict outside any tenant scope — deletes acme's physical key AND persists epoch=1 in inner!
        epochs.evict_all("acme").await;

        assert_eq!(inner.get("tenant:acme:k:v0:profile").await.unwrap(), None);
        assert_eq!(
            inner.get("__tenanted_epoch:k:acme").await.unwrap().as_deref(),
            Some("1")
        );

        // Simulate a brand-new node / restart with empty local epochs sharing the same backing store
        // AND suppose an old key still existed in Redis on v0:
        inner
            .put(
                "tenant:acme:k:v0:stale",
                "resurrected".into(),
                Duration::from_secs(60),
            )
            .await
            .unwrap();

        let restarted_epochs = Arc::new(TenantCacheEpochs::new());
        let restarted_store = TenantedCacheStore {
            inner: Arc::clone(&inner),
            context_key: "tenant".into(),
            allow_landlord: false,
            epochs: restarted_epochs,
        };

        CURRENT_TENANT
            .scope(Some("acme".to_string()), async {
                // Must read from v1 (persisted in backing store), NEVER resurrect v0!
                assert_eq!(restarted_store.get("stale").await.unwrap(), None);
                restarted_store
                    .put("fresh", "new-val".into(), Duration::from_secs(60))
                    .await
                    .unwrap();
            })
            .await;

        assert_eq!(
            inner
                .get("tenant:acme:k:v1:fresh")
                .await
                .unwrap()
                .as_deref(),
            Some("new-val")
        );
        // Beta remains completely untouched on v0!
        assert_eq!(
            inner
                .get("tenant:beta:k:v0:profile")
                .await
                .unwrap()
                .as_deref(),
            Some("secret-beta")
        );
    }
}
