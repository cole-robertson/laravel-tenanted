//! Tenant-isolated file storage wrapping any `laravel::storage::Disk` (`"local"`, `"s3"`,
//! `"laravel_cloud"`, or `"read_through"`).
//!
//! Every path is automatically prefixed with `tenants/{tenant_id}/` (configurable via
//! `TenantConfig::storage_prefix`), strictly rejects path traversal (`..`, `\`, null bytes) AND
//! intra-disk local symlinks escaping the tenant root, refuses publicly-mounted disks like
//! `"public"` unless explicitly opted in via `TenantConfig::allow_public_disk()`, strips the
//! tenant prefix when listing files/directories, and fails closed with [`TenantedError::NoTenant`]
//! (or [`TenantedError::TenantContextMismatch`]) when called outside a consistent tenant scope.
//!
//! > **Upstream `laravel-rust 0.2.0` note**: `laravel::config::filesystems::DiskConfig` is a closed
//! > enum with no custom disk driver registration hook, so raw `laravel::storage::put/get` calls
//! > cannot be transparently intercepted. Always access tenant files through
//! > `laravel_tenanted::storage()` / `laravel_tenanted::storage_disk(...)`.
//!
//! ```rust,ignore
//! // Inside any tenant request, queued job, or `using_tenant("acme", ...)`:
//! let storage = laravel_tenanted::storage()?; // default disk, scoped to `tenants/acme/`
//! storage.put("invoices/inv-001.pdf", pdf_bytes).await?;
//!
//! // Or target a specific private disk (e.g. `"s3"` or `"local"`):
//! let s3 = laravel_tenanted::storage_disk("s3")?;
//! let bytes = s3.get("avatars/avatar.png").await?;
//!
//! // Path traversal and intra-disk symlink escapes are strictly blocked:
//! assert!(s3.get("../globex/avatars/avatar.png").await.is_err());
//! ```

use std::path::PathBuf;
use std::time::SystemTime;

use futures_util::{Stream, TryStreamExt};
use laravel::config::filesystems::DiskConfig;
use laravel::context::Context;
use laravel::http::UploadedFile;
use laravel::storage::{Bytes, Contents, Disk, FileResponse, Metadata, ReadFile, SignedRequest};
use laravel::time::Moment;
use serde::de::DeserializeOwned;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::active_tenant_checked;

/// Tenant-scoped wrapper around any `laravel::storage::Disk`.
///
/// Automatically namespaces every read, write, upload, copy, move, list, URL, temporary URL,
/// download, and delete operation under `{prefix}/{tenant}/` (default `tenants/{tenant}/`),
/// rejects path traversal and intra-disk symlink escapes on local disks, and refuses publicly
/// mounted disks unless opted in.
#[derive(Clone)]
pub struct TenantedStorage {
    disk: Disk,
    tenant: String,
    prefix: String,
    local_root: Option<PathBuf>,
}

impl TenantedStorage {
    /// Wrap `disk` strictly scoped to the currently active tenant (fails closed with
    /// [`TenantedError::NoTenant`] when no tenant is active or
    /// [`TenantedError::TenantContextMismatch`] on split-brain context).
    pub fn for_current(
        disk: Disk,
        context_key: &str,
        prefix: impl Into<String>,
    ) -> laravel::Result<Self> {
        let raw = active_tenant_checked(context_key)?.ok_or(TenantedError::NoTenant)?;
        let tenant = sanitize_tenant_id(&raw)?;
        let prefix = sanitize_prefix(&prefix.into())?;
        Ok(Self {
            disk,
            tenant,
            prefix,
            local_root: None,
        })
    }

    /// Wrap `disk` explicitly scoped to `tenant_id` (useful in CLI/admin scripts).
    pub fn for_tenant(
        disk: Disk,
        tenant_id: &str,
        prefix: impl Into<String>,
    ) -> laravel::Result<Self> {
        let tenant = sanitize_tenant_id(tenant_id)?;
        let prefix = sanitize_prefix(&prefix.into())?;
        Ok(Self {
            disk,
            tenant,
            prefix,
            local_root: None,
        })
    }

    /// Attach a local filesystem root directory to enforce symlink containment checks under
    /// `{local_root}/{prefix}/{tenant}` on every operation.
    pub fn with_local_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.local_root = Some(root.into());
        self
    }

    /// Resolve a named disk from `laravel::storage::disk(disk_name)` for the currently active
    /// tenant, rejecting `"public"` or publicly-mounted disks unless `allow_public_disk` is `true`
    /// and automatically wiring local symlink containment checks when the disk is local.
    pub(crate) fn for_current_named_disk(
        disk_name: &str,
        context_key: &str,
        prefix: impl Into<String>,
        allow_public_disk: bool,
    ) -> laravel::Result<Self> {
        let raw = active_tenant_checked(context_key)?.ok_or(TenantedError::NoTenant)?;
        Self::for_tenant_named_disk(disk_name, &raw, prefix, allow_public_disk)
    }

    /// Resolve a named disk from `laravel::storage::disk(disk_name)` for an explicit `tenant_id`,
    /// enforcing the public-disk guard and wiring local symlink containment checks.
    pub(crate) fn for_tenant_named_disk(
        disk_name: &str,
        tenant_id: &str,
        prefix: impl Into<String>,
        allow_public_disk: bool,
    ) -> laravel::Result<Self> {
        let tenant = sanitize_tenant_id(tenant_id)?;
        let prefix = sanitize_prefix(&prefix.into())?;

        let (is_public, local_root) = inspect_configured_disk(disk_name);
        if is_public && !allow_public_disk {
            return Err(TenantedError::PublicStorageDiskDisallowed {
                disk: disk_name.to_owned(),
            }
            .into());
        }

        let disk = laravel::storage::disk(disk_name)?;
        Ok(Self {
            disk,
            tenant,
            prefix,
            local_root,
        })
    }

    /// Return the validated tenant ID this storage handle is scoped to.
    #[must_use]
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Return the root prefix on the underlying disk (e.g. `"tenants/acme"`).
    #[must_use]
    pub fn root_prefix(&self) -> String {
        if self.prefix.is_empty() {
            self.tenant.clone()
        } else {
            format!("{}/{}", self.prefix, self.tenant)
        }
    }

    /// Resolve a tenant-relative path into its validated underlying disk path (e.g.
    /// `"avatars/1.png"` -> `"tenants/acme/avatars/1.png"`), rejecting traversal attempts and
    /// intra-disk local symlink escapes.
    pub fn resolve_path(&self, path: &str) -> laravel::Result<String> {
        let rel = sanitize_relative_path(path, false)?;
        let full = format!("{}/{rel}", self.root_prefix());
        self.verify_local_containment(&full)?;
        Ok(full)
    }

    /// Resolve a tenant-relative directory path (`""` or `"/"` resolves to `"tenants/acme"`),
    /// rejecting traversal attempts and intra-disk local symlink escapes.
    pub fn resolve_dir(&self, path: &str) -> laravel::Result<String> {
        let rel = sanitize_relative_path(path, true)?;
        let full = if rel.is_empty() {
            self.root_prefix()
        } else {
            format!("{}/{rel}", self.root_prefix())
        };
        self.verify_local_containment(&full)?;
        Ok(full)
    }

    fn verify_local_containment(&self, resolved_rel: &str) -> laravel::Result<()> {
        let Some(ref disk_root) = self.local_root else {
            return Ok(());
        };
        let Ok(canon_disk) = std::fs::canonicalize(disk_root) else {
            // Disk root does not exist on disk yet (or disk is faked elsewhere).
            return Ok(());
        };

        let root_prefix = self.root_prefix();
        let expected_tenant_root = canon_disk.join(&root_prefix);

        // 1. Ensure no prefix component (`tenants` or `tenants/{tenant}`) is itself a symlink
        //    redirecting outside `expected_tenant_root`.
        let mut cur = canon_disk.clone();
        for seg in root_prefix.split('/').filter(|s| !s.is_empty()) {
            cur.push(seg);
            match std::fs::symlink_metadata(&cur) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(laravel::Error::msg(format!(
                        "tenant storage root component `{}` cannot be a symbolic link",
                        cur.display()
                    )));
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(_) => break,
            }
        }

        // 2. Walk every segment of `resolved_rel` under `canon_disk` and reject any symbolic link
        //    that escapes `expected_tenant_root` or is dangling (so writes cannot follow a dangling
        //    symlink into another tenant's directory).
        let mut walk = canon_disk;
        for seg in resolved_rel.split('/').filter(|s| !s.is_empty()) {
            walk.push(seg);
            match std::fs::symlink_metadata(&walk) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        match std::fs::canonicalize(&walk) {
                            Ok(target) => {
                                if !target.starts_with(&expected_tenant_root) {
                                    return Err(laravel::Error::msg(format!(
                                        "tenant storage symlink escape blocked for `{resolved_rel}`"
                                    )));
                                }
                            }
                            Err(_) => {
                                return Err(laravel::Error::msg(format!(
                                    "dangling symbolic link blocked in tenant storage path `{resolved_rel}`"
                                )));
                            }
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(_) => break,
            }
        }

        // 3. If the final path already exists, confirm its canonical target stays strictly inside
        //    `expected_tenant_root`.
        if let Ok(canon_final) = std::fs::canonicalize(&walk)
            && !canon_final.starts_with(&expected_tenant_root)
        {
            return Err(laravel::Error::msg(format!(
                "tenant storage path escape blocked for `{resolved_rel}`"
            )));
        }

        Ok(())
    }

    fn strip_root(&self, raw: String) -> String {
        let root_slash = format!("{}/", self.root_prefix());
        raw.strip_prefix(&root_slash)
            .map(ToOwned::to_owned)
            .unwrap_or(raw)
    }

    /// Write `contents` to `path` inside the tenant's prefix.
    pub async fn put(&self, path: &str, contents: impl Contents) -> laravel::Result<()> {
        let full = self.resolve_path(path)?;
        self.disk.put(&full, contents).await
    }

    /// Stream `stream` to `path` inside the tenant's prefix.
    pub async fn write_stream<S, E>(&self, path: &str, stream: S) -> laravel::Result<()>
    where
        S: Stream<Item = Result<Bytes, E>> + Send + 'static,
        E: Into<laravel::Error> + 'static,
    {
        let full = self.resolve_path(path)?;
        self.disk.write_stream(&full, stream).await
    }

    /// Store an uploaded file in `directory` under a random name inside the tenant's prefix,
    /// returning the clean tenant-relative path.
    pub async fn put_file(&self, directory: &str, file: &UploadedFile) -> laravel::Result<String> {
        let full_dir = self.resolve_dir(directory)?;
        let stored = self.disk.put_file(&full_dir, file).await?;
        Ok(self.strip_root(stored))
    }

    /// Store an uploaded file at `directory/name` inside the tenant's prefix, returning the clean
    /// tenant-relative path.
    pub async fn put_file_as(
        &self,
        directory: &str,
        file: &UploadedFile,
        name: &str,
    ) -> laravel::Result<String> {
        let clean_name = sanitize_relative_path(name, false)?;
        let rel = if directory.trim().is_empty() || directory.trim() == "/" {
            clean_name.clone()
        } else {
            let clean_dir = sanitize_relative_path(directory, true)?;
            format!("{clean_dir}/{clean_name}")
        };
        let _ = self.resolve_path(&rel)?;
        let full_dir = self.resolve_dir(directory)?;
        let stored = self.disk.put_file_as(&full_dir, file, &clean_name).await?;
        Ok(self.strip_root(stored))
    }

    /// Read a file (up to 8 MiB) from the tenant's prefix.
    pub async fn get(&self, path: &str) -> laravel::Result<Bytes> {
        let full = self.resolve_path(path)?;
        self.disk.get(&full).await
    }

    /// Read a file up to `limit` bytes from the tenant's prefix.
    pub async fn get_with_limit(&self, path: &str, limit: u64) -> laravel::Result<Bytes> {
        let full = self.resolve_path(path)?;
        self.disk.get_with_limit(&full, limit).await
    }

    /// Read and deserialize a JSON file from the tenant's prefix.
    pub async fn json<T: DeserializeOwned>(&self, path: &str) -> laravel::Result<T> {
        let full = self.resolve_path(path)?;
        self.disk.json(&full).await
    }

    /// Open a file stream inside the tenant's prefix.
    pub async fn read_stream(&self, path: &str) -> laravel::Result<ReadFile> {
        let full = self.resolve_path(path)?;
        self.disk.read_stream(&full).await
    }

    /// Check whether `path` exists inside the tenant's prefix.
    pub async fn exists(&self, path: &str) -> laravel::Result<bool> {
        let full = self.resolve_path(path)?;
        self.disk.exists(&full).await
    }

    /// Check whether `path` is missing inside the tenant's prefix.
    pub async fn missing(&self, path: &str) -> laravel::Result<bool> {
        let full = self.resolve_path(path)?;
        self.disk.missing(&full).await
    }

    /// Return file metadata inside the tenant's prefix.
    pub async fn metadata(&self, path: &str) -> laravel::Result<Metadata> {
        let full = self.resolve_path(path)?;
        self.disk.metadata(&full).await
    }

    /// Return file size in bytes inside the tenant's prefix.
    pub async fn size(&self, path: &str) -> laravel::Result<u64> {
        let full = self.resolve_path(path)?;
        self.disk.size(&full).await
    }

    /// Return file modification timestamp inside the tenant's prefix.
    pub async fn last_modified(&self, path: &str) -> laravel::Result<Option<SystemTime>> {
        let full = self.resolve_path(path)?;
        self.disk.last_modified(&full).await
    }

    /// Return file MIME type inside the tenant's prefix.
    pub async fn mime_type(&self, path: &str) -> laravel::Result<Option<String>> {
        let full = self.resolve_path(path)?;
        self.disk.mime_type(&full).await
    }

    /// Delete `path` inside the tenant's prefix.
    pub async fn delete(&self, path: &str) -> laravel::Result<()> {
        let full = self.resolve_path(path)?;
        self.disk.delete(&full).await
    }

    /// Copy a file from `path` to `destination` (both strictly scoped inside this tenant's prefix).
    pub async fn copy(&self, path: &str, destination: &str) -> laravel::Result<()> {
        let src = self.resolve_path(path)?;
        let dst = self.resolve_path(destination)?;
        self.disk.copy(&src, &dst).await
    }

    /// Move/rename a file from `path` to `destination` (both strictly scoped inside this tenant's prefix).
    pub async fn move_to(&self, path: &str, destination: &str) -> laravel::Result<()> {
        let src = self.resolve_path(path)?;
        let dst = self.resolve_path(destination)?;
        self.disk.move_to(&src, &dst).await
    }

    /// List files directly inside `dir` (returning clean tenant-relative paths).
    pub async fn files(&self, dir: &str) -> laravel::Result<Vec<String>> {
        let full = self.resolve_dir(dir)?;
        let entries: Vec<String> = self.disk.files(&full).try_collect().await?;
        Ok(entries.into_iter().map(|e| self.strip_root(e)).collect())
    }

    /// Recursively list all files inside `dir` (returning clean tenant-relative paths).
    pub async fn all_files(&self, dir: &str) -> laravel::Result<Vec<String>> {
        let full = self.resolve_dir(dir)?;
        let entries: Vec<String> = self.disk.all_files(&full).try_collect().await?;
        Ok(entries.into_iter().map(|e| self.strip_root(e)).collect())
    }

    /// List immediate subdirectories inside `dir` (returning clean tenant-relative paths).
    pub async fn directories(&self, dir: &str) -> laravel::Result<Vec<String>> {
        let full = self.resolve_dir(dir)?;
        let entries: Vec<String> = self.disk.directories(&full).try_collect().await?;
        Ok(entries.into_iter().map(|e| self.strip_root(e)).collect())
    }

    /// Recursively list all subdirectories inside `dir` (returning clean tenant-relative paths).
    pub async fn all_directories(&self, dir: &str) -> laravel::Result<Vec<String>> {
        let full = self.resolve_dir(dir)?;
        let entries: Vec<String> = self.disk.all_directories(&full).try_collect().await?;
        Ok(entries.into_iter().map(|e| self.strip_root(e)).collect())
    }

    /// Create a directory inside the tenant's prefix.
    pub async fn make_directory(&self, dir: &str) -> laravel::Result<()> {
        let full = self.resolve_dir(dir)?;
        self.disk.make_directory(&full).await
    }

    /// Check whether a directory exists inside the tenant's prefix.
    pub async fn directory_exists(&self, dir: &str) -> laravel::Result<bool> {
        let full = self.resolve_dir(dir)?;
        self.disk.directory_exists(&full).await
    }

    /// Delete a subdirectory inside the tenant's prefix.
    ///
    /// Rejects empty / root paths (use [`Self::delete_tenant_root`] to explicitly wipe the entire
    /// tenant directory).
    pub async fn delete_directory(&self, dir: &str) -> laravel::Result<()> {
        let full = self.resolve_path(dir)?;
        self.disk.delete_directory(&full).await
    }

    /// Delete the entire tenant root directory (`tenants/{id}`) on this disk.
    pub async fn delete_tenant_root(&self) -> laravel::Result<()> {
        let root = self.root_prefix();
        self.verify_local_containment(&root)?;
        self.disk.delete_directory(&root).await
    }

    /// Return the public URL for `path` inside the tenant's prefix.
    pub async fn url(&self, path: &str) -> laravel::Result<String> {
        let full = self.resolve_path(path)?;
        self.disk.url(&full).await
    }

    /// Return a signed temporary download URL for `path` inside the tenant's prefix.
    pub async fn temporary_url(
        &self,
        path: &str,
        expiration: impl Into<Moment>,
    ) -> laravel::Result<String> {
        let full = self.resolve_path(path)?;
        self.disk.temporary_url(&full, expiration).await
    }

    /// Return a signed temporary upload request for `path` inside the tenant's prefix.
    pub async fn temporary_upload_url(
        &self,
        path: &str,
        expiration: impl Into<Moment>,
    ) -> laravel::Result<SignedRequest> {
        let full = self.resolve_path(path)?;
        self.disk.temporary_upload_url(&full, expiration).await
    }

    /// Build a file download response for `path` inside the tenant's prefix.
    pub fn download(&self, path: &str) -> laravel::Result<FileResponse> {
        let full = self.resolve_path(path)?;
        self.disk.download(&full)
    }

    /// Build an inline file HTTP response for `path` inside the tenant's prefix.
    pub fn response(&self, path: &str) -> laravel::Result<FileResponse> {
        let full = self.resolve_path(path)?;
        self.disk.response(&full)
    }
}

fn inspect_configured_disk(disk_name: &str) -> (bool, Option<PathBuf>) {
    let name_is_public = disk_name.eq_ignore_ascii_case("public");
    if Context::current().is_none() {
        return (name_is_public, None);
    }
    let cfg = laravel::config();
    let Some(disk_cfg) = cfg.filesystems.disks.get(disk_name) else {
        return (name_is_public, None);
    };
    inspect_disk_config(
        disk_name,
        disk_cfg,
        &cfg.filesystems.disks,
        &cfg.app.base_path,
        0,
    )
}

fn inspect_disk_config(
    disk_name: &str,
    disk_cfg: &DiskConfig,
    all_disks: &std::collections::BTreeMap<String, DiskConfig>,
    base_path: &std::path::Path,
    depth: u8,
) -> (bool, Option<PathBuf>) {
    let name_is_public = disk_name.eq_ignore_ascii_case("public");
    if depth > 8 {
        return (name_is_public, None);
    }
    match disk_cfg {
        DiskConfig::Local(local) => {
            let root = if local.root.is_absolute() {
                local.root.clone()
            } else {
                base_path.join(&local.root)
            };
            (name_is_public || local.public, Some(root))
        }
        DiskConfig::S3(_) | DiskConfig::LaravelCloud(_) => (name_is_public, None),
        DiskConfig::ReadThrough(rt) => {
            let (p_pub, p_root) = all_disks
                .get(&rt.primary)
                .map(|c| inspect_disk_config(&rt.primary, c, all_disks, base_path, depth + 1))
                .unwrap_or((false, None));
            let (f_pub, f_root) = all_disks
                .get(&rt.fallback)
                .map(|c| inspect_disk_config(&rt.fallback, c, all_disks, base_path, depth + 1))
                .unwrap_or((false, None));
            (name_is_public || p_pub || f_pub, p_root.or(f_root))
        }
    }
}

fn sanitize_prefix(raw: &str) -> laravel::Result<String> {
    sanitize_relative_path(raw, true)
}

fn sanitize_relative_path(raw: &str, allow_empty: bool) -> laravel::Result<String> {
    if raw.contains('\0') || raw.contains('\\') {
        return Err(laravel::Error::msg(format!(
            "invalid tenant storage path `{raw}`: null bytes and backslashes are not allowed"
        )));
    }
    let mut clean_segments = Vec::new();
    for seg in raw.split('/') {
        if seg.is_empty() {
            continue;
        }
        if seg == "." || seg == ".." {
            return Err(laravel::Error::msg(format!(
                "invalid tenant storage path `{raw}`: path traversal segments (`.` / `..`) are not allowed"
            )));
        }
        clean_segments.push(seg);
    }
    if clean_segments.is_empty() && !allow_empty {
        return Err(laravel::Error::msg("tenant storage path cannot be empty"));
    }
    Ok(clean_segments.join("/"))
}
