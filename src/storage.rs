//! Tenant-isolated file storage wrapping any `laravel::storage::Disk` (`"local"`, `"public"`,
//! `"s3"`, `"laravel_cloud"`, or `"read_through"`).
//!
//! Every path is automatically prefixed with `tenants/{tenant_id}/` (configurable via
//! `TenantConfig::storage_prefix`), strictly rejects path traversal (`..`, `\`, null bytes),
//! strips the tenant prefix when listing files/directories, and fails closed with
//! [`TenantedError::NoTenant`] when called outside an active tenant scope.
//!
//! ```rust,ignore
//! // Inside any tenant request, queued job, or `using_tenant("acme", ...)`:
//! let storage = laravel_tenanted::storage()?; // default disk, scoped to `tenants/acme/`
//! storage.put("invoices/inv-001.pdf", pdf_bytes).await?;
//!
//! // Or target a specific disk (e.g. `"s3"` or `"public"`):
//! let s3 = laravel_tenanted::storage_disk("s3")?;
//! let bytes = s3.get("avatars/avatar.png").await?;
//!
//! // Path traversal is strictly blocked:
//! assert!(s3.get("../globex/avatars/avatar.png").await.is_err());
//! ```

use std::time::SystemTime;

use futures_util::TryStreamExt;
use laravel::storage::{Bytes, Contents, Disk, FileResponse, Metadata, ReadFile};
use serde::de::DeserializeOwned;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::active_tenant;

/// Tenant-scoped wrapper around any `laravel::storage::Disk`.
///
/// Automatically namespaces every read, write, copy, move, list, URL, download, and delete
/// operation under `{prefix}/{tenant}/` (default `tenants/{tenant}/`) and rejects path traversal.
#[derive(Clone)]
pub struct TenantedStorage {
    disk: Disk,
    tenant: String,
    prefix: String,
}

impl TenantedStorage {
    /// Wrap `disk` strictly scoped to the currently active tenant (fails closed with
    /// [`TenantedError::NoTenant`] when no tenant is active).
    pub fn for_current(disk: Disk, context_key: &str, prefix: impl Into<String>) -> laravel::Result<Self> {
        let raw = active_tenant(context_key).ok_or(TenantedError::NoTenant)?;
        let tenant = sanitize_tenant_id(&raw)?;
        let prefix = sanitize_prefix(&prefix.into())?;
        Ok(Self {
            disk,
            tenant,
            prefix,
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
    /// `"avatars/1.png"` -> `"tenants/acme/avatars/1.png"`), rejecting traversal attempts.
    pub fn resolve_path(&self, path: &str) -> laravel::Result<String> {
        let rel = sanitize_relative_path(path, false)?;
        Ok(format!("{}/{rel}", self.root_prefix()))
    }

    /// Resolve a tenant-relative directory path (`""` or `"/"` resolves to `"tenants/acme"`).
    pub fn resolve_dir(&self, path: &str) -> laravel::Result<String> {
        let rel = sanitize_relative_path(path, true)?;
        if rel.is_empty() {
            Ok(self.root_prefix())
        } else {
            Ok(format!("{}/{rel}", self.root_prefix()))
        }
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
        self.disk.delete_directory(&self.root_prefix()).await
    }

    /// Return the public URL for `path` inside the tenant's prefix.
    pub async fn url(&self, path: &str) -> laravel::Result<String> {
        let full = self.resolve_path(path)?;
        self.disk.url(&full).await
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
