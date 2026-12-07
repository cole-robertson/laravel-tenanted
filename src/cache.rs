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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use laravel::cache::{CacheManager, MemoryStore, Repository, Store};
use laravel::context::Context;
use laravel::db::{AnyConnection, DatabaseManager, Driver, col};
use laravel::time::ZonedDateTimeArithmetic;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{NO_TENANT_CONNECTION, TenantedError, sanitize_tenant_id};
use crate::manager::active_tenant_checked;

const CENTRAL_SCOPE: &str = "__central__";
const MAX_TRACKED_KEYS_PER_SCOPE: usize = 32_768;
const EPOCH_TTL: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// Table created automatically on the central/landlord database to store monotonic per-tenant
/// cache key & lock epochs durably (immune to Redis `allkeys-lru` eviction).
pub(crate) const DURABLE_EPOCHS_TABLE: &str = "_tenanted_cache_epochs";

fn key_epoch_storage_key(scope: &str) -> String {
    format!("__tenanted_epoch:k:{scope}")
}

fn lock_epoch_storage_key(scope: &str) -> String {
    format!("__tenanted_epoch:l:{scope}")
}

fn is_lower_hex(s: &str, exact_len: usize) -> bool {
    s.len() == exact_len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Returns `true` ONLY for exact `laravel-rust` framework-internal cache keys (`Throttle` /
/// `rate_limit`, `Queue::debounce`, `Schedule` mutex locks) that must keep functioning on public
/// routes like `/login` or outside a tenant scope when `TenantedCacheStore` is the default store.
///
/// Tightly validates the exact key formats emitted by `laravel-rust 0.2.0` so arbitrary
/// application keys (such as `"rate_limit:user_secret"` or `"framework/schedule-custom"`) cannot
/// bypass fail-closed [`TenantedError::NoTenant`] isolation.
pub(crate) fn is_framework_internal_key(raw_key: &str) -> bool {
    let unprefixed = if Context::current().is_some() {
        let prefix = &laravel::config().cache.prefix;
        raw_key.strip_prefix(prefix.as_str()).unwrap_or(raw_key)
    } else {
        raw_key
    };

    // `laravel::rate_limit` (`Throttle` middleware): `rate_limit:<32 lowercase hex chars>`
    // (16-byte truncated SHA-256 hex digest).
    if let Some(digest) = unprefixed.strip_prefix("rate_limit:") {
        return is_lower_hex(digest, 32);
    }

    // `laravel::schedule`: `framework/schedule-<64 lowercase hex chars>` with optional
    // `:overlap` or `:<unix_minute>` suffix.
    if let Some(rest) = unprefixed.strip_prefix("framework/schedule-") {
        let (digest, suffix) = match rest.split_once(':') {
            Some((h, s)) => (h, Some(s)),
            None => (rest, None),
        };
        if !is_lower_hex(digest, 64) {
            return false;
        }
        return match suffix {
            None | Some("overlap") => true,
            Some(minute) => {
                let digits = minute.strip_prefix('-').unwrap_or(minute);
                !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
            }
        };
    }

    // `laravel::queue` debounce: `laravel:debounce:{job}:{id}` / `laravel:debounce-wait:{job}:{id}`
    if let Some(rest) = unprefixed
        .strip_prefix("laravel:debounce:")
        .or_else(|| unprefixed.strip_prefix("laravel:debounce-wait:"))
    {
        if rest.is_empty() || rest.len() > 256 {
            return false;
        }
        let Some((job, id)) = rest.rsplit_once(':') else {
            return false;
        };
        return !job.is_empty()
            && !id.is_empty()
            && !job.chars().any(|c| c.is_whitespace() || c.is_control())
            && !id.chars().any(char::is_control);
    }

    false
}

/// Durable landlord/central database store for per-tenant cache epochs (`key_epoch`, `lock_epoch`).
///
/// Persisting epochs in the central relational database (SQLite, PostgreSQL, or MySQL/MariaDB)
/// guarantees that `flush()` and `TenantManager::delete()` invalidations survive Redis
/// `allkeys-lru` eviction, Redis restarts, and cold-starting application nodes without ever
/// resurrecting stale keys from earlier tenant incarnations.
pub(crate) struct DurableEpochStore {
    db: Arc<DatabaseManager>,
    connection_name: String,
    table_ready: AtomicBool,
    init_lock: tokio::sync::Mutex<()>,
    warned_unavailable: AtomicBool,
}

impl DurableEpochStore {
    pub(crate) fn new(db: Arc<DatabaseManager>, connection_name: String) -> Self {
        Self {
            db,
            connection_name,
            table_ready: AtomicBool::new(false),
            init_lock: tokio::sync::Mutex::new(()),
            warned_unavailable: AtomicBool::new(false),
        }
    }

    fn connection(&self) -> laravel::Result<AnyConnection> {
        if self.connection_name.is_empty() || self.connection_name == NO_TENANT_CONNECTION {
            return Err(laravel::Error::msg("no central/landlord database connection configured"));
        }
        let conn = self.db.connection(&self.connection_name)?;
        // On Postgres/MySQL, run epoch persistence outside any caller transaction so an enclosing
        // rollback can never undo a cache invalidation bump. On SQLite (single writer), join the
        // connection normally to avoid self-deadlock.
        Ok(match conn.driver() {
            Driver::Sqlite => conn,
            _ => conn.outside_transaction(),
        })
    }

    pub(crate) fn warn_unavailable_once(&self, reason: &str) {
        if !self.warned_unavailable.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                connection = %self.connection_name,
                reason = %reason,
                "laravel-tenanted: external cache store is configured without a usable durable central/landlord DB for `_tenanted_cache_epochs`; falling back to backing-store + in-memory cache epochs. Configure a reachable central DB connection so Redis `allkeys-lru` eviction cannot reset tenant cache epochs."
            );
        }
    }

    pub(crate) async fn probe(&self) -> laravel::Result<()> {
        let conn = self.connection()?;
        self.ensure_table(&conn).await
    }

    async fn ensure_table(&self, conn: &AnyConnection) -> laravel::Result<()> {
        if self.table_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        let _guard = self.init_lock.lock().await;
        if self.table_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        if !conn.schema().has_table(DURABLE_EPOCHS_TABLE).await?
            && let Err(err) = conn
                .schema()
                .create(DURABLE_EPOCHS_TABLE, |table| {
                    table.string("scope").primary();
                    table.big_integer("key_epoch");
                    table.big_integer("lock_epoch");
                })
                .await
            && !conn
                .schema()
                .has_table(DURABLE_EPOCHS_TABLE)
                .await
                .unwrap_or(false)
        {
            return Err(err);
        }
        self.table_ready.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) async fn get_epochs(&self, scope: &str, is_external: bool) -> Option<(u64, u64)> {
        let conn = match self.connection() {
            Ok(c) => c,
            Err(err) => {
                if is_external {
                    self.warn_unavailable_once(&err.to_string());
                }
                return None;
            }
        };
        if let Err(err) = self.ensure_table(&conn).await {
            if is_external {
                self.warn_unavailable_once(&err.to_string());
            }
            return None;
        }
        match conn
            .table(DURABLE_EPOCHS_TABLE)
            .select(["key_epoch", "lock_epoch"])
            .filter(col("scope").eq(scope))
            .into_query()
            .use_write_connection()
            .select_one_as::<(i64, i64)>()
            .await
        {
            Ok(Some((k, l))) => Some((u64::try_from(k).unwrap_or(0), u64::try_from(l).unwrap_or(0))),
            Ok(None) => Some((0, 0)),
            Err(err) => {
                if is_external {
                    self.warn_unavailable_once(&err.to_string());
                }
                None
            }
        }
    }

    pub(crate) async fn bump_epochs(
        &self,
        scope: &str,
        bump_key: bool,
        bump_lock: bool,
        min_key: u64,
        min_lock: u64,
        is_external: bool,
    ) -> Option<(u64, u64)> {
        match self
            .bump_epochs_inner(scope, bump_key, bump_lock, min_key, min_lock)
            .await
        {
            Ok(epochs) => Some(epochs),
            Err(err) => {
                if is_external {
                    self.warn_unavailable_once(&err.to_string());
                }
                None
            }
        }
    }

    async fn bump_epochs_inner(
        &self,
        scope: &str,
        bump_key: bool,
        bump_lock: bool,
        min_key: u64,
        min_lock: u64,
    ) -> laravel::Result<(u64, u64)> {
        let conn = self.connection()?;
        self.ensure_table(&conn).await?;

        let mut tx = conn.begin().await?;
        let driver = tx.driver();

        let (insert_sql, select_sql, update_sql) = match driver {
            Driver::Postgres => (
                "INSERT INTO _tenanted_cache_epochs (scope, key_epoch, lock_epoch) VALUES ($1, 0, 0) ON CONFLICT (scope) DO NOTHING",
                "SELECT key_epoch, lock_epoch FROM _tenanted_cache_epochs WHERE scope = $1 FOR UPDATE",
                "UPDATE _tenanted_cache_epochs SET key_epoch = $1, lock_epoch = $2 WHERE scope = $3",
            ),
            Driver::Sqlite => (
                "INSERT OR IGNORE INTO _tenanted_cache_epochs (scope, key_epoch, lock_epoch) VALUES (?, 0, 0)",
                "SELECT key_epoch, lock_epoch FROM _tenanted_cache_epochs WHERE scope = ?",
                "UPDATE _tenanted_cache_epochs SET key_epoch = ?, lock_epoch = ? WHERE scope = ?",
            ),
            Driver::MySql | Driver::MariaDb => (
                "INSERT IGNORE INTO _tenanted_cache_epochs (scope, key_epoch, lock_epoch) VALUES (?, 0, 0)",
                "SELECT key_epoch, lock_epoch FROM _tenanted_cache_epochs WHERE scope = ? FOR UPDATE",
                "UPDATE _tenanted_cache_epochs SET key_epoch = ?, lock_epoch = ? WHERE scope = ?",
            ),
        };

        tx.query(insert_sql).bind(scope).statement().await?;

        let row = tx
            .query(select_sql)
            .bind(scope)
            .select_one_as::<(i64, i64)>()
            .await?;
        let (cur_k_i, cur_l_i) = row.unwrap_or((0, 0));
        let cur_k = u64::try_from(cur_k_i).unwrap_or(0);
        let cur_l = u64::try_from(cur_l_i).unwrap_or(0);

        let next_k = if bump_key {
            cur_k.max(min_key).saturating_add(1)
        } else {
            cur_k.max(min_key)
        };
        let next_l = if bump_lock {
            cur_l.max(min_lock).saturating_add(1)
        } else {
            cur_l.max(min_lock)
        };

        tx.query(update_sql)
            .bind(i64::try_from(next_k).unwrap_or(i64::MAX))
            .bind(i64::try_from(next_l).unwrap_or(i64::MAX))
            .bind(scope)
            .update()
            .await?;

        tx.commit().await?;
        Ok((next_k, next_l))
    }
}

type BoxFutureUnit = Pin<Box<dyn Future<Output = ()> + Send>>;
type PhysicalKeyEvictor =
    Arc<dyn Fn(String, u64, u64, Vec<String>) -> Option<BoxFutureUnit> + Send + Sync>;

/// Shared per-tenant cache generation epochs so `flush()` invalidates only cache keys for the
/// active tenant (without breaking active atomic locks), while `TenantManager::delete()`
/// invalidates BOTH cache keys and locks in O(1) — persisted durably in the central/landlord DB
/// (`_tenanted_cache_epochs`) AND mirrored into every registered backing cache store so
/// invalidations survive restarts, multi-node deployments, and Redis `allkeys-lru` eviction
/// without touching any other tenant.
#[derive(Default)]
pub(crate) struct TenantCacheEpochs {
    key_epochs: RwLock<HashMap<String, u64>>,
    lock_epochs: RwLock<HashMap<String, u64>>,
    /// Durable central/landlord DB epoch store (immune to Redis LRU eviction).
    durable_store: RwLock<Option<Arc<DurableEpochStore>>>,
    /// Scopes whose epochs have been hydrated from `durable_store` at least once on this node.
    durable_loaded_scopes: RwLock<HashSet<String>>,
    /// Tracks whether we already warned once about an external cache lacking a durable DB store.
    warned_no_durable_store: AtomicBool,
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

    pub(crate) fn attach_durable_store(&self, store: Arc<DurableEpochStore>) {
        *self
            .durable_store
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(store);
        self.durable_loaded_scopes
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub(crate) fn durable_store(&self) -> Option<Arc<DurableEpochStore>> {
        self.durable_store
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn warn_no_durable_store_once(&self) {
        if !self.warned_no_durable_store.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "laravel-tenanted: external cache store is running without a durable central/landlord DB epoch store; falling back to backing-store + in-memory epochs. Configure a central database connection so Redis `allkeys-lru` eviction cannot reset tenant cache epochs."
            );
        }
    }

    /// Resolve the monotonic maximum of `(local RAM, durable DB, backing cache store)` for
    /// `scope`, hydrating from the durable central DB on cold start or whenever the backing store
    /// key is missing/lower (e.g. after Redis LRU eviction).
    pub(crate) async fn resolve_epoch_with_durable(
        &self,
        scope: &str,
        backing_observed: Option<u64>,
        is_lock: bool,
        is_external: bool,
    ) -> u64 {
        let local = if is_lock {
            self.lock_epoch(scope)
        } else {
            self.key_epoch(scope)
        };
        let backing = backing_observed.unwrap_or(0);
        let already_loaded = self
            .durable_loaded_scopes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains(scope);

        if !already_loaded || backing_observed.is_none() || backing < local {
            if let Some(store) = self.durable_store() {
                if let Some((dk, dl)) = store.get_epochs(scope, is_external).await {
                    self.sync_key_epoch(scope, dk);
                    self.sync_lock_epoch(scope, dl);
                    self.durable_loaded_scopes
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(scope.to_owned());
                }
            } else if is_external {
                self.warn_no_durable_store_once();
            }
        }

        if is_lock {
            self.sync_lock_epoch(scope, backing)
        } else {
            self.sync_key_epoch(scope, backing)
        }
    }

    /// Persist a monotonic key-epoch bump in the durable central DB first (if available) and
    /// return the resulting durable epoch (or `None` when falling back to backing + local RAM).
    pub(crate) async fn bump_durable_key_epoch(
        &self,
        scope: &str,
        is_external: bool,
    ) -> Option<u64> {
        let min_k = self.key_epoch(scope);
        let min_l = self.lock_epoch(scope);
        if let Some(store) = self.durable_store() {
            if let Some((dk, dl)) = store
                .bump_epochs(scope, true, false, min_k, min_l, is_external)
                .await
            {
                self.sync_lock_epoch(scope, dl);
                self.durable_loaded_scopes
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(scope.to_owned());
                return Some(self.sync_key_epoch(scope, dk));
            }
        } else if is_external {
            self.warn_no_durable_store_once();
        }
        None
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
        let evictor: PhysicalKeyEvictor = Arc::new(
            move |scope: String, target_k: u64, target_l: u64, keys: Vec<String>| {
                let store = weak.upgrade()?;
                Some(Box::pin(async move {
                    let k_ep = key_epoch_storage_key(&scope);
                    let l_ep = lock_epoch_storage_key(&scope);
                    let cur_k = store
                        .get(&k_ep)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .unwrap_or(0);
                    let cur_l = store
                        .get(&l_ep)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .unwrap_or(0);
                    let next_k = target_k.max(cur_k.saturating_add(1));
                    let next_l = target_l.max(cur_l.saturating_add(1));
                    let _ = store.put(&k_ep, next_k.to_string(), EPOCH_TTL).await;
                    let _ = store.put(&l_ep, next_l.to_string(), EPOCH_TTL).await;
                    for k in keys {
                        let _ = store.forget(&k).await;
                    }
                }))
            },
        );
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
            let next = entry.saturating_add(1).max(1);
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

    /// Increment BOTH key and lock epochs for `scope` — persisting durably in the central/landlord
    /// DB FIRST, then advancing local RAM epochs and mirroring BOTH key and lock epochs into every
    /// registered backing store and repository — and eagerly delete every tracked physical key.
    pub(crate) async fn evict_all(&self, scope: &str) {
        let local_k = self.key_epoch(scope);
        let local_l = self.lock_epoch(scope);

        // 1. Persist monotonic key + lock epoch bump durably in the central DB FIRST so even if
        //    Redis subsequently evicts `__tenanted_epoch:*` via `allkeys-lru`, cold nodes and
        //    restarts NEVER regress below the bumped epoch.
        let durable_next = if let Some(store) = self.durable_store() {
            let bumped = store
                .bump_epochs(scope, true, true, local_k, local_l, false)
                .await;
            if bumped.is_some() {
                self.durable_loaded_scopes
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(scope.to_owned());
            }
            bumped
        } else {
            None
        };

        let target_l = {
            let mut lock_ep = self.lock_epochs.write().unwrap_or_else(|e| e.into_inner());
            let entry = lock_ep.entry(scope.to_owned()).or_insert(0);
            let next = entry.saturating_add(1).max(1);
            *entry = durable_next.map_or(next, |(_, dl)| dl.max(next));
            *entry
        };
        let store_keys = self.bump_keys(scope, durable_next.map(|(dk, _)| dk));
        let target_k = self.key_epoch(scope);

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
                if let Some(fut) = ev(scope.to_owned(), target_k, target_l, store_keys.clone()) {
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
            let l_ep = lock_epoch_storage_key(scope);
            for repo in repos {
                let cur_k = repo.get::<u64>(&k_ep).await.ok().flatten().unwrap_or(0);
                let cur_l = repo.get::<u64>(&l_ep).await.ok().flatten().unwrap_or(0);
                let next_k = target_k.max(cur_k.saturating_add(1));
                let next_l = target_l.max(cur_l.saturating_add(1));
                let _ = repo.put(&k_ep, next_k, EPOCH_TTL).await;
                let _ = repo.put(&l_ep, next_l, EPOCH_TTL).await;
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
    /// Optional name of another configured cache store (e.g. `"__tenanted_backing_redis"`,
    /// `"redis"`, or `"database"`) to wrap instead of creating an isolated in-memory store.
    pub backing_store: Option<String>,
    /// Whether the wrapped backing store is an external/shared store (e.g. Redis, Database,
    /// Failover, or Custom) rather than process-local memory.
    pub is_external_backing: bool,
}

impl Default for TenantedCacheSettings {
    fn default() -> Self {
        Self {
            context_key: "tenant".into(),
            allow_landlord: false,
            backing_store: None,
            is_external_backing: false,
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

    pub(crate) fn external_backing(mut self, external: bool) -> Self {
        self.is_external_backing = external;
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
    is_external_backing: bool,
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
            is_external_backing: false,
            epochs,
        }
    }

    pub(crate) fn with_epochs(mut self, epochs: Arc<TenantCacheEpochs>) -> Self {
        epochs.register_store_evictor(&self.inner);
        self.epochs = epochs;
        self
    }

    pub(crate) fn with_external_backing(mut self, external: bool) -> Self {
        self.is_external_backing = external;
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
        let backing_opt = self
            .inner
            .get(&ep_key)
            .await?
            .and_then(|s| s.trim().parse::<u64>().ok());
        let resolved = self
            .epochs
            .resolve_epoch_with_durable(scope, backing_opt, false, self.is_external_backing)
            .await;
        if resolved > backing_opt.unwrap_or(0) {
            let _ = self
                .inner
                .put(&ep_key, resolved.to_string(), EPOCH_TTL)
                .await;
        }
        Ok(resolved)
    }

    async fn resolve_lock_epoch(&self, scope: &str) -> laravel::Result<u64> {
        let ep_key = lock_epoch_storage_key(scope);
        let backing_opt = self
            .inner
            .get(&ep_key)
            .await?
            .and_then(|s| s.trim().parse::<u64>().ok());
        let resolved = self
            .epochs
            .resolve_epoch_with_durable(scope, backing_opt, true, self.is_external_backing)
            .await;
        if resolved > backing_opt.unwrap_or(0) {
            let _ = self
                .inner
                .put(&ep_key, resolved.to_string(), EPOCH_TTL)
                .await;
        }
        Ok(resolved)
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

        // 1. Persist monotonic key-epoch bump in durable central DB FIRST.
        let durable_next = self
            .epochs
            .bump_durable_key_epoch(&scope, self.is_external_backing)
            .await;

        // 2. Mirror monotonic epoch into backing cache store for fast cross-node visibility.
        let target = if let Some(dn) = durable_next {
            let cur_backing = self
                .inner
                .get(&ep_key)
                .await
                .ok()
                .flatten()
                .and_then(|s| s.trim().parse::<u64>().ok())
                .unwrap_or(0);
            let next = dn.max(cur_backing.saturating_add(1));
            let _ = self.inner.put(&ep_key, next.to_string(), EPOCH_TTL).await;
            Some(next)
        } else {
            let next_backing = self
                .inner
                .increment_or_add(&ep_key, 1, EPOCH_TTL)
                .await
                .ok()
                .and_then(|v| u64::try_from(v).ok());
            let local_next = self.epochs.key_epoch(&scope).saturating_add(1);
            let target = next_backing.map_or(local_next, |b| b.max(local_next));
            if next_backing.is_none_or(|b| b < target) {
                let _ = self.inner.put(&ep_key, target.to_string(), EPOCH_TTL).await;
            }
            Some(target)
        };

        let old_keys = self.epochs.bump_keys(&scope, target);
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
        let backing_opt = self.repo.get::<u64>(&ep_key).await.ok().flatten();
        let epoch = if let Some(ref epochs) = self.epochs {
            let resolved = epochs
                .resolve_epoch_with_durable(&self.tenant, backing_opt, false, true)
                .await;
            if resolved > backing_opt.unwrap_or(0) {
                let _ = self.repo.put(&ep_key, resolved, EPOCH_TTL).await;
            }
            resolved
        } else {
            backing_opt.unwrap_or(0)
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
        let durable_next = if let Some(ref epochs) = self.epochs {
            epochs.bump_durable_key_epoch(&self.tenant, true).await
        } else {
            None
        };
        let target = if let Some(dn) = durable_next {
            let cur_backing = self.repo.get::<u64>(&ep_key).await.ok().flatten().unwrap_or(0);
            let next = dn.max(cur_backing.saturating_add(1));
            let _ = self.repo.put(&ep_key, next, EPOCH_TTL).await;
            Some(next)
        } else {
            self.repo
                .increment_or_add(&ep_key, 1, EPOCH_TTL)
                .await
                .ok()
                .and_then(|v| u64::try_from(v).ok())
        };
        if let Some(ref epochs) = self.epochs {
            let _ = epochs.bump_keys(&self.tenant, target);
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
            is_external_backing: false,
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
            is_external_backing: false,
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
