//! Fail-closed, tenant-scoped broadcasting, WebSocket/Reverb channels, and SSE/pubsub topic
//! helpers.
//!
//! Prevents cross-tenant realtime leaks (such as `live-volume.1` colliding between Tenant A and
//! Tenant B, presence `user_id` collisions on `terminate_user("1")`, or an authenticated user in
//! Tenant A subscribing to Tenant B's private channel on `POST /broadcasting/auth`) by:
//!
//! 1. Prefixing every channel/topic with `tenant.<tenant_id>.` (or `cache-tenant.<tenant_id>.` for
//!    private/presence cache channels), enforcing Reverb's **164-byte** maximum wire channel length
//!    and a strict character allowlist, and failing closed with [`crate::TenantedError::NoTenant`]
//!    if called outside an active tenant scope.
//! 2. Refusing public (unauthenticated) tenant channels by default unless explicitly opted in via
//!    `.allow_public_broadcast_channel()`.
//! 3. Extending `laravel::broadcast::Channels` with [`TenantedChannelsExt::tenanted_private`],
//!    [`TenantedChannelsExt::tenanted_presence`], [`TenantedChannelsExt::tenanted_private_cache`],
//!    and [`TenantedChannelsExt::tenanted_presence_cache`], which automatically:
//!    - register `tenant.{_tenanted_id}.<pattern>` (or `cache-tenant.{_tenanted_id}.<pattern>`),
//!    - extract & sanitize `<tenant_id>` from the incoming channel name,
//!    - run the application's configured tenant authorizer (`t.authorize_tenant(...)`, or the
//!      signed-session match when `.trust_signed_session()` is set) BEFORE opening the target
//!      tenant's database or running your channel handler, failing closed with `403` / `500` on
//!      unauthorized or missing authorizer,
//!    - run your channel handler inside `TenantManager::run(&tenant, ...)` so `Tenant`, models,
//!      and Route Model Binding automatically query THAT tenant's database, and
//!    - automatically prefix presence `Member` IDs with `"{tenant}:{raw_member_id}"` (via
//!      [`TenantedBroadcastMiddleware`], installed automatically by
//!      [`crate::TenantedServiceProvider`]) so `terminate_user("1")` in Tenant A can never
//!      disconnect user `"1"` in Tenant B.
//!
//! # Sub-Tenant / Resource-Scoped Grants on Tenant-Wide Channels
//!
//! [`TenantedChannelsExt::tenanted_private`] runs your application's `t.authorize_tenant(...)`
//! gate before entering the tenant DB. If your application also supports **resource-scoped**
//! users (e.g. a site-scoped or project-scoped grantee who may enter `acme` to view Site 1 only,
//! not Site 2), `authorize_tenant` must admit them to `acme` — which means a tenant-wide channel
//! registered with `ch.tenanted_private("events", || async { true })` would also admit them.
//! For tenant-wide channels, explicitly verify org-wide membership/role inside the handler (or
//! broadcast on per-resource channels such as `sites.{site_id}` and check resource access there).
//!
//! # Long-Lived SSE (`EventStream`) Connections
//!
//! HTTP middleware runs `t.authorize_tenant(...)` only when an SSE request opens; once the handler
//! returns `EventStream`, the connection can stay open for hours. Wrap open SSE loops in
//! [`TenantedSseGuard`] so revoking a user's membership/grant, narrowing a sub-tenant scope
//! (`SseAccess::Scoped`), blocking a user, or deleting a tenant immediately narrows or terminates
//! the stream.
//!
//! # Disconnecting Tenant Connections on Revocation / Deletion
//!
//! Note that `laravel-rust-reverb 0.2.0` tracks `user_id` only on **presence** channel
//! subscriptions (`POST /apps/{app}/users/{user_id}/terminate_connections`). Private-only WebSocket
//! connections without a presence subscription cannot be forcibly terminated by user ID via
//! Reverb's HTTP API in `0.2.0` — for immediate revocation, also subscribe authenticated browser
//! clients to a tenant-scoped presence channel (e.g. `presence-tenant.<id>.session`) and call
//! [`terminate_tenant_user`] or [`terminate_tenant_presence_connections`].

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use laravel::axum::response::IntoResponse;
use laravel::broadcast::{Channel, ChannelHandler, ChannelKind, Channels, Member};
use laravel::config::broadcasting::{ConnectionConfig, Reverb as ReverbConnection};
use laravel::context::Context;
use laravel::routing::CurrentRoute;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{TenantedError, sanitize_tenant_id};
use crate::manager::{TenantManager, active_tenant_checked, resolve_manager};
use crate::provider::TenantedRuntimeHandles;

/// Reserved channel capture name used by [`TenantedChannelsExt`].
pub const TENANT_CHANNEL_PARAM: &str = "_tenanted_id";

/// Maximum wire channel name length accepted by Reverb (`laravel-rust-reverb` enforces 164 bytes,
/// including `private-`, `presence-`, `private-cache-`, and `presence-cache-` prefixes).
pub const MAX_REVERB_CHANNEL_LENGTH: usize = 164;

const HIDDEN_PRESENCE_AUTH_KEY: &str = "__laravel_tenanted_presence_auth";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingPresenceRewrite {
    tenant: String,
    socket_id: Option<String>,
    channel_name: Option<String>,
}

/// Validate a channel/topic suffix segment against strict InfoSec rules:
/// - non-empty, no leading/trailing `.`, no consecutive `..`
/// - no whitespace, control chars, `\r`, `\n`, `*`, `/`, `\`
/// - allowlist: `[A-Za-z0-9_.\-=@,;:]` (when `allow_colon` is `true`, for SSE/pubsub topics) or
///   `[A-Za-z0-9_.\-=@,;]` (matching Pusher/Reverb `Channel` rules).
fn validate_channel_suffix(name: &str, allow_colon: bool) -> laravel::Result<&str> {
    if name.is_empty() || name.starts_with('.') || name.ends_with('.') || name.contains("..") {
        return Err(laravel::Error::msg(
            "broadcast channel/topic name must be non-empty, cannot start/end with `.`, and cannot contain `..`",
        ));
    }
    let valid = name.bytes().all(|b| {
        b.is_ascii_alphanumeric()
            || matches!(b, b'_' | b'.' | b'-' | b'=' | b'@' | b',' | b';')
            || (allow_colon && b == b':')
    });
    if !valid {
        return Err(laravel::Error::msg(format!(
            "broadcast channel/topic name `{}` contains disallowed characters (allowed: [A-Za-z0-9_.\\-=@,;{}], no whitespace, control chars, or `*`)",
            name.escape_debug(),
            if allow_colon { ":" } else { "" }
        )));
    }
    Ok(name)
}

fn ensure_wire_length(wire: &str) -> laravel::Result<()> {
    if wire.len() > MAX_REVERB_CHANNEL_LENGTH {
        return Err(laravel::Error::msg(format!(
            "broadcast channel `{wire}` is {} bytes, exceeding Reverb's {MAX_REVERB_CHANNEL_LENGTH}-byte maximum",
            wire.len()
        )));
    }
    Ok(())
}

fn public_channels_allowed() -> bool {
    if Context::current().is_some()
        && let Some(handles) = laravel::config().get::<TenantedRuntimeHandles>()
    {
        return handles.allow_public_broadcast_channel;
    }
    crate::global_manager().is_some_and(|m| m.config.allow_public_broadcast_channel)
}

/// Build a fail-closed, tenant-prefixed channel name (`tenant.<current_tenant>.<name>`).
///
/// Enforces Reverb's 164-byte maximum length and strict character allowlist, and fails closed with
/// [`TenantedError::NoTenant`] when called outside an active tenant scope.
pub fn channel_name(name: &str) -> laravel::Result<String> {
    let tid = crate::require()?;
    channel_name_for(&tid, name)
}

/// Build a fail-closed, tenant-prefixed pubsub / SSE topic (`tenant.<current_tenant>.<name>`),
/// ensuring numeric IDs like `live-volume.1` in Tenant A can never collide with Tenant B.
///
/// Fails closed with [`TenantedError::NoTenant`] when called outside an active tenant scope.
pub fn topic(name: &str) -> laravel::Result<String> {
    channel_name(name)
}

/// Build a fail-closed, tenant-prefixed private `laravel::broadcast::Channel`
/// (`private-tenant.<current_tenant>.<name>`).
///
/// Enforces Reverb's 164-byte wire length limit (including `private-`) and strict character
/// allowlist. Fails closed with [`TenantedError::NoTenant`] outside an active tenant scope.
pub fn private(name: &str) -> laravel::Result<Channel> {
    let tid = crate::require()?;
    private_for(&tid, name)
}

/// Build a fail-closed, tenant-prefixed presence `laravel::broadcast::Channel`
/// (`presence-tenant.<current_tenant>.<name>`).
///
/// Enforces Reverb's 164-byte wire length limit (including `presence-`) and strict character
/// allowlist. Fails closed with [`TenantedError::NoTenant`] outside an active tenant scope.
pub fn presence(name: &str) -> laravel::Result<Channel> {
    let tid = crate::require()?;
    presence_for(&tid, name)
}

/// Build a fail-closed, tenant-prefixed private cache `laravel::broadcast::Channel`
/// (`private-cache-tenant.<current_tenant>.<name>`).
///
/// Pair with [`TenantedChannelsExt::tenanted_private_cache`] on `POST /broadcasting/auth`.
/// Enforces Reverb's 164-byte wire length limit (including `private-cache-`) and fails closed
/// outside an active tenant scope.
pub fn private_cache(name: &str) -> laravel::Result<Channel> {
    let tid = crate::require()?;
    private_cache_for(&tid, name)
}

/// Build a fail-closed, tenant-prefixed presence cache `laravel::broadcast::Channel`
/// (`presence-cache-tenant.<current_tenant>.<name>`).
///
/// Pair with [`TenantedChannelsExt::tenanted_presence_cache`] on `POST /broadcasting/auth`.
pub fn presence_cache(name: &str) -> laravel::Result<Channel> {
    let tid = crate::require()?;
    presence_cache_for(&tid, name)
}

/// Build a tenant-prefixed **public** `laravel::broadcast::Channel` (`tenant.<current_tenant>.<name>`).
///
/// **Fail-closed by default:** public broadcast channels require NO authentication on Reverb, so
/// anyone who knows the tenant slug can subscribe and read every event. This helper refuses with
/// [`TenantedError::PublicBroadcastChannelDisallowed`] unless you explicitly opted in via
/// `.allow_public_broadcast_channel()`. Prefer [`private`] or [`presence`].
pub fn public(name: &str) -> laravel::Result<Channel> {
    let tid = crate::require()?;
    public_for(&tid, name)
}

/// Build a tenant-prefixed channel name (`tenant.<tenant>.<name>`) for an explicit tenant slug,
/// validating `tenant` via [`sanitize_tenant_id`], enforcing the strict character allowlist, and
/// checking Reverb's 164-byte length limit.
pub fn channel_name_for(tenant: &str, name: &str) -> laravel::Result<String> {
    let tid = sanitize_tenant_id(tenant)?;
    let suffix = validate_channel_suffix(name, true)?;
    let full = format!("tenant.{tid}.{suffix}");
    ensure_wire_length(&full)?;
    Ok(full)
}

/// Build a tenant-prefixed pubsub / SSE topic (`tenant.<tenant>.<name>`) for an explicit tenant
/// slug, validating `tenant` via [`sanitize_tenant_id`].
pub fn topic_for(tenant: &str, name: &str) -> laravel::Result<String> {
    channel_name_for(tenant, name)
}

/// Build a tenant-prefixed private `laravel::broadcast::Channel` (`private-tenant.<tenant>.<name>`)
/// for an explicit tenant slug, validating `tenant` via [`sanitize_tenant_id`] and enforcing
/// Reverb's 164-byte wire length limit.
pub fn private_for(tenant: &str, name: &str) -> laravel::Result<Channel> {
    let tid = sanitize_tenant_id(tenant)?;
    let suffix = validate_channel_suffix(name, false)?;
    let logical = format!("tenant.{tid}.{suffix}");
    ensure_wire_length(&format!("private-{logical}"))?;
    Channel::private(logical)
}

/// Build a tenant-prefixed presence `laravel::broadcast::Channel`
/// (`presence-tenant.<tenant>.<name>`) for an explicit tenant slug, validating `tenant` via
/// [`sanitize_tenant_id`] and enforcing Reverb's 164-byte wire length limit.
pub fn presence_for(tenant: &str, name: &str) -> laravel::Result<Channel> {
    let tid = sanitize_tenant_id(tenant)?;
    let suffix = validate_channel_suffix(name, false)?;
    let logical = format!("tenant.{tid}.{suffix}");
    ensure_wire_length(&format!("presence-{logical}"))?;
    Channel::presence(logical)
}

/// Build a tenant-prefixed private cache `laravel::broadcast::Channel`
/// (`private-cache-tenant.<tenant>.<name>`) for an explicit tenant slug.
pub fn private_cache_for(tenant: &str, name: &str) -> laravel::Result<Channel> {
    let tid = sanitize_tenant_id(tenant)?;
    let suffix = validate_channel_suffix(name, false)?;
    let logical = format!("cache-tenant.{tid}.{suffix}");
    ensure_wire_length(&format!("private-{logical}"))?;
    Channel::private(logical)
}

/// Build a tenant-prefixed presence cache `laravel::broadcast::Channel`
/// (`presence-cache-tenant.<tenant>.<name>`) for an explicit tenant slug.
pub fn presence_cache_for(tenant: &str, name: &str) -> laravel::Result<Channel> {
    let tid = sanitize_tenant_id(tenant)?;
    let suffix = validate_channel_suffix(name, false)?;
    let logical = format!("cache-tenant.{tid}.{suffix}");
    ensure_wire_length(&format!("presence-{logical}"))?;
    Channel::presence(logical)
}

/// Build a tenant-prefixed **public** `laravel::broadcast::Channel` (`tenant.<tenant>.<name>`).
///
/// Fails closed with [`TenantedError::PublicBroadcastChannelDisallowed`] unless
/// `.allow_public_broadcast_channel()` was explicitly enabled.
pub fn public_for(tenant: &str, name: &str) -> laravel::Result<Channel> {
    let tid = sanitize_tenant_id(tenant)?;
    let suffix = validate_channel_suffix(name, false)?;
    let logical = format!("tenant.{tid}.{suffix}");
    ensure_wire_length(&logical)?;
    if !public_channels_allowed() {
        return Err(TenantedError::PublicBroadcastChannelDisallowed { channel: logical }.into());
    }
    Channel::public(logical)
}

/// Return the Pusher/Reverb wire name of a [`Channel`]
/// (`""` for public, `"private-"` for private, `"presence-"` for presence).
#[must_use]
pub fn wire_name(channel: &Channel) -> String {
    let prefix = match channel.kind() {
        ChannelKind::Public => "",
        ChannelKind::Private => "private-",
        ChannelKind::Presence => "presence-",
    };
    format!("{prefix}{}", channel.name())
}

/// Verify that a `laravel::broadcast::Channel` is safe to publish in a multi-tenant app:
/// - Rejects [`ChannelKind::Public`] unless `.allow_public_broadcast_channel()` is enabled.
/// - Enforces Reverb's 164-byte wire length limit.
/// - Requires the channel name to be scoped to the currently active tenant (`tenant.<id>.` or
///   `cache-tenant.<id>.`), failing closed with [`TenantedError::NoTenant`] if no tenant is active.
pub fn guard_channel(channel: &Channel) -> laravel::Result<()> {
    let wire = wire_name(channel);
    ensure_wire_length(&wire)?;
    if channel.kind() == ChannelKind::Public && !public_channels_allowed() {
        return Err(TenantedError::PublicBroadcastChannelDisallowed { channel: wire }.into());
    }
    let tid = crate::require()?;
    let expected_prefix = format!("tenant.{tid}.");
    let expected_cache_prefix = format!("cache-tenant.{tid}.");
    if !channel.name().starts_with(&expected_prefix)
        && !channel.name().starts_with(&expected_cache_prefix)
    {
        return Err(laravel::Error::msg(format!(
            "refusing to broadcast on unscoped or cross-tenant channel `{wire}` while active tenant is `{tid}`"
        )));
    }
    Ok(())
}

/// Format a globally unique, tenant-scoped presence member ID (`"{tenant}:{raw_user_id}"`) so
/// Reverb's `terminate_user` API can never collide between user `"1"` in Tenant A and user `"1"` in
/// Tenant B.
///
/// Idempotent: if `raw_user_id` already starts with `"{clean_tenant}:"`, returns it unchanged.
pub fn tenanted_member_id(tenant: &str, raw_user_id: impl AsRef<str>) -> laravel::Result<String> {
    let tid = sanitize_tenant_id(tenant)?;
    let raw = raw_user_id.as_ref().trim();
    if raw.is_empty() || raw.chars().any(char::is_control) {
        return Err(laravel::Error::msg(
            "presence member user_id must be non-empty and contain no control characters",
        ));
    }
    let prefix = format!("{tid}:");
    if raw.starts_with(&prefix) {
        Ok(raw.to_owned())
    } else {
        Ok(format!("{prefix}{raw}"))
    }
}

/// Construct a tenant-scoped presence [`Member`] for the currently active tenant, automatically
/// prefixing `user_id` with `"{tenant}:{user_id}"`.
pub fn member(user_id: impl AsRef<str>, info: impl Serialize) -> laravel::Result<Member> {
    let tid = crate::require()?;
    member_for(&tid, user_id, info)
}

/// Construct a tenant-scoped presence [`Member`] for an explicit `tenant`, automatically prefixing
/// `user_id` with `"{tenant}:{user_id}"`.
pub fn member_for(
    tenant: &str,
    user_id: impl AsRef<str>,
    info: impl Serialize,
) -> laravel::Result<Member> {
    let scoped_id = tenanted_member_id(tenant, user_id)?;
    Member::new(scoped_id, info)
}

/// Terminate all active Reverb WebSocket connections for `user_id` inside `tenant` using Reverb's
/// signed HTTP API (`POST /apps/{app_id}/users/{tenant}:{user_id}/terminate_connections`).
///
/// Uses the application's configured Reverb broadcast connection (`config.broadcasting.default` if
/// it is a Reverb connection, otherwise `"reverb"`).
///
/// **Note:** In `laravel-rust-reverb 0.2.0`, `terminate_connections` closes connections that have
/// joined at least one presence channel with the matching tenant-prefixed `user_id`.
pub async fn terminate_tenant_user(tenant: &str, user_id: impl AsRef<str>) -> laravel::Result<()> {
    let settings = resolve_reverb_connection(None)?;
    let scoped_user = tenanted_member_id(tenant, user_id)?;
    reverb_terminate_raw_user(&settings, &scoped_user).await
}

/// Terminate all active Reverb WebSocket connections for `user_id` inside `tenant` on a specific
/// named broadcast connection from `config.broadcasting.connections`.
pub async fn terminate_tenant_user_on(
    connection_name: &str,
    tenant: &str,
    user_id: impl AsRef<str>,
) -> laravel::Result<()> {
    let settings = resolve_reverb_connection(Some(connection_name))?;
    let scoped_user = tenanted_member_id(tenant, user_id)?;
    reverb_terminate_raw_user(&settings, &scoped_user).await
}

/// Query Reverb for all occupied presence channels belonging to `tenant`
/// (`presence-tenant.{tenant}.*` and `presence-cache-tenant.{tenant}.*`) and terminate every
/// subscribed presence member's WebSocket connection.
///
/// Returns the number of unique presence members terminated. No-ops with `Ok(0)` if no Reverb
/// connection with valid credentials is configured.
pub async fn terminate_tenant_presence_connections(tenant: &str) -> laravel::Result<usize> {
    let tid = sanitize_tenant_id(tenant)?;
    let Ok(settings) = resolve_reverb_connection(None) else {
        return Ok(0);
    };
    if settings.app_id.is_empty() || settings.key.is_empty() || settings.secret.is_empty() {
        return Ok(0);
    }

    let mut terminated = std::collections::HashSet::new();
    for prefix in [
        format!("presence-tenant.{tid}."),
        format!("presence-cache-tenant.{tid}."),
    ] {
        let channels = reverb_list_channels(&settings, &prefix).await?;
        for channel in channels {
            let users = reverb_list_channel_users(&settings, &channel).await?;
            for uid in users {
                if terminated.insert(uid.clone()) {
                    reverb_terminate_raw_user(&settings, &uid).await?;
                }
            }
        }
    }
    Ok(terminated.len())
}

fn resolve_reverb_connection(explicit_name: Option<&str>) -> laravel::Result<ReverbConnection> {
    if Context::current().is_none() {
        return Err(laravel::Error::msg(
            "Reverb HTTP API calls require an active laravel::Application context",
        ));
    }
    let cfg = laravel::config();
    let name = explicit_name.unwrap_or_else(|| {
        if matches!(
            cfg.broadcasting.connections.get(&cfg.broadcasting.default),
            Some(ConnectionConfig::Reverb(_))
        ) {
            cfg.broadcasting.default.as_str()
        } else {
            "reverb"
        }
    });
    match cfg.broadcasting.connections.get(name) {
        Some(ConnectionConfig::Reverb(settings))
            if !settings.app_id.is_empty()
                && !settings.key.is_empty()
                && !settings.secret.is_empty() =>
        {
            Ok(settings.clone())
        }
        Some(ConnectionConfig::Reverb(_)) => Err(laravel::Error::msg(format!(
            "Reverb broadcast connection `{name}` is missing REVERB_APP_ID, REVERB_APP_KEY, or REVERB_APP_SECRET"
        ))),
        Some(_) => Err(laravel::Error::msg(format!(
            "broadcast connection `{name}` is not a Reverb connection"
        ))),
        None => Err(laravel::Error::msg(format!(
            "broadcast connection `{name}` is not configured"
        ))),
    }
}

fn percent_encode_path_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn reverb_signed_query(
    settings: &ReverbConnection,
    method: &str,
    path: &str,
    extra_params: &[(&str, String)],
    timestamp: i64,
) -> Vec<(String, String)> {
    let mut params = std::collections::BTreeMap::<String, String>::new();
    params.insert("auth_key".into(), settings.key.clone());
    params.insert("auth_timestamp".into(), timestamp.to_string());
    params.insert("auth_version".into(), "1.0".into());
    for (k, v) in extra_params {
        params.insert((*k).to_owned(), v.clone());
    }
    let canonical = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let string_to_sign = format!("{method}\n{path}\n{canonical}");
    let signature = hmac_sha256_hex(settings.secret.as_bytes(), string_to_sign.as_bytes());

    let mut out: Vec<(String, String)> = params.into_iter().collect();
    out.push(("auth_signature".into(), signature));
    out
}

async fn reverb_terminate_raw_user(
    settings: &ReverbConnection,
    raw_user_id: &str,
) -> laravel::Result<()> {
    let encoded_user = percent_encode_path_segment(raw_user_id);
    let path = format!(
        "/apps/{}/users/{encoded_user}/terminate_connections",
        settings.app_id
    );
    let url = format!("{}{path}", settings.endpoint.trim_end_matches('/'));
    let now = laravel::now().timestamp().as_second();
    let query = reverb_signed_query(settings, "POST", &path, &[], now);

    let client = laravel::http::client::Client::new();
    let resp = client
        .post(&url)
        .query(query)
        .timeout(*settings.timeout)
        .send()
        .await
        .map_err(|e| {
            laravel::Error::msg(format!("Reverb terminate_connections request failed: {e}"))
        })?;
    if !resp.successful() {
        return Err(laravel::Error::msg(format!(
            "Reverb terminate_connections returned HTTP {}",
            resp.status().as_u16()
        )));
    }
    Ok(())
}

async fn reverb_list_channels(
    settings: &ReverbConnection,
    filter_prefix: &str,
) -> laravel::Result<Vec<String>> {
    let path = format!("/apps/{}/channels", settings.app_id);
    let url = format!("{}{path}", settings.endpoint.trim_end_matches('/'));
    let now = laravel::now().timestamp().as_second();
    let query = reverb_signed_query(
        settings,
        "GET",
        &path,
        &[("filter_by_prefix", filter_prefix.to_owned())],
        now,
    );

    let client = laravel::http::client::Client::new();
    let resp = client
        .get(&url)
        .query(query)
        .timeout(*settings.timeout)
        .send()
        .await
        .map_err(|e| laravel::Error::msg(format!("Reverb list channels request failed: {e}")))?;
    if !resp.successful() {
        return Err(laravel::Error::msg(format!(
            "Reverb list channels returned HTTP {}",
            resp.status().as_u16()
        )));
    }
    let body: Value = resp
        .json()
        .map_err(|e| laravel::Error::msg(format!("invalid Reverb channels response JSON: {e}")))?;
    let names = body
        .get("channels")
        .and_then(Value::as_object)
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default();
    Ok(names)
}

async fn reverb_list_channel_users(
    settings: &ReverbConnection,
    channel: &str,
) -> laravel::Result<Vec<String>> {
    let encoded_ch = percent_encode_path_segment(channel);
    let path = format!("/apps/{}/channels/{encoded_ch}/users", settings.app_id);
    let url = format!("{}{path}", settings.endpoint.trim_end_matches('/'));
    let now = laravel::now().timestamp().as_second();
    let query = reverb_signed_query(settings, "GET", &path, &[], now);

    let client = laravel::http::client::Client::new();
    let resp = client
        .get(&url)
        .query(query)
        .timeout(*settings.timeout)
        .send()
        .await
        .map_err(|e| laravel::Error::msg(format!("Reverb channel users request failed: {e}")))?;
    if resp.status().as_u16() == 404 {
        return Ok(Vec::new());
    }
    if !resp.successful() {
        return Err(laravel::Error::msg(format!(
            "Reverb channel users returned HTTP {}",
            resp.status().as_u16()
        )));
    }
    let body: Value = resp
        .json()
        .map_err(|e| laravel::Error::msg(format!("invalid Reverb channel users JSON: {e}")))?;
    let users = body
        .get("users")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| match item.get("id") {
                    Some(Value::String(s)) => Some(s.clone()),
                    Some(v) if !v.is_null() => Some(v.to_string()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(users)
}

fn is_broadcast_auth_path(path: &str) -> bool {
    path.trim_end_matches('/') == "/broadcasting/auth"
}

fn validate_wire_channel_name(wire: &str) -> bool {
    if wire.is_empty() || wire.len() > MAX_REVERB_CHANNEL_LENGTH {
        return false;
    }
    if wire.starts_with('.') || wire.ends_with('.') || wire.contains("..") {
        return false;
    }
    wire.bytes().all(|b| {
        b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'=' | b'@' | b',' | b';')
    })
}

/// Returns `true` if `channel_name` matches an explicitly allowlisted unscoped pattern
/// (exact wire match, trailing `.*` prefix match, or dot-separated `{param}` pattern).
pub(crate) fn matches_unscoped_channel_pattern(pattern: &str, channel_name: &str) -> bool {
    let pattern = pattern.trim();
    if pattern.is_empty() {
        return false;
    }
    if pattern == channel_name {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix(".*")
        && !prefix.is_empty()
    {
        return channel_name
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_prefix('.'))
            .is_some_and(|rest| !rest.is_empty());
    }
    let pat_segs: Vec<&str> = pattern.split('.').collect();
    let ch_segs: Vec<&str> = channel_name.split('.').collect();
    if pat_segs.len() != ch_segs.len() {
        return false;
    }
    pat_segs.iter().zip(ch_segs.iter()).all(|(p, c)| {
        if let Some(param) = p.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
            !param.is_empty() && !c.is_empty()
        } else {
            p == c
        }
    })
}

fn channel_matches_active_tenant(channel_name: &str, active_tenant: &str) -> bool {
    for prefix in [
        format!("private-tenant.{active_tenant}."),
        format!("presence-tenant.{active_tenant}."),
        format!("private-cache-tenant.{active_tenant}."),
        format!("presence-cache-tenant.{active_tenant}."),
    ] {
        if let Some(suffix) = channel_name.strip_prefix(&prefix) {
            return validate_channel_suffix(suffix, false).is_ok();
        }
    }
    false
}

/// Extract and validate `<tenant_id>` from a tenant-prefixed Reverb wire channel name
/// (`private-tenant.<tid>.<suffix>`, `presence-tenant.<tid>.<suffix>`,
/// `private-cache-tenant.<tid>.<suffix>`, `presence-cache-tenant.<tid>.<suffix>`).
/// Returns `None` for unscoped channels or malformed tenant/suffix segments.
fn extract_tenanted_channel_tenant(channel_name: &str) -> Option<String> {
    for prefix in [
        "private-tenant.",
        "presence-tenant.",
        "private-cache-tenant.",
        "presence-cache-tenant.",
    ] {
        if let Some(rest) = channel_name.strip_prefix(prefix) {
            let (raw_tid, suffix) = rest.split_once('.')?;
            let tid = sanitize_tenant_id(raw_tid).ok()?;
            validate_channel_suffix(suffix, false).ok()?;
            return Some(tid);
        }
    }
    None
}

/// Extract `channel_name` from a loaded `POST /broadcasting/auth` request, rejecting ambiguous
/// duplicate `channel_name` form fields to prevent HTTP parameter pollution.
fn extract_requested_channel_name(request: &laravel::http::Request) -> Result<Option<String>, ()> {
    let Some(bytes) = request.content() else {
        // `request.load_input().await` was already called; `content()` is `None` only for
        // `multipart/form-data`, which Reverb/Pusher auth never uses — fail closed!
        return Err(());
    };
    if bytes.is_empty() {
        return Ok(None);
    }
    if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(bytes) {
        return match map.get("channel_name") {
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(_) => Err(()),
            None => Ok(None),
        };
    }
    if let Ok(text) = std::str::from_utf8(bytes) {
        let mut found: Option<String> = None;
        for pair in text.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && percent_decode(k) == "channel_name"
            {
                let decoded = percent_decode(v);
                if let Some(ref prev) = found
                    && prev != &decoded
                {
                    return Err(());
                }
                found = Some(decoded);
            }
        }
        return Ok(found);
    }
    Err(())
}

fn broadcast_runtime_policy() -> (String, bool, Vec<String>, bool) {
    if Context::current().is_some()
        && let Some(handles) = laravel::config().get::<TenantedRuntimeHandles>()
    {
        return (
            handles.context_key.clone(),
            handles.allow_unscoped_broadcast_channels,
            handles.allowed_unscoped_broadcast_channels.clone(),
            handles.uses_path_prefix,
        );
    }
    if let Some(mgr) = crate::global_manager() {
        return (
            mgr.config.context_key.clone(),
            mgr.config.allow_unscoped_broadcast_channels,
            mgr.config.allowed_unscoped_broadcast_channels.clone(),
            false,
        );
    }
    ("tenant".into(), false, Vec::new(), false)
}

/// Middleware automatically registered by [`crate::TenantedServiceProvider`] that enforces
/// fail-closed tenant channel scoping on `POST /broadcasting/auth` AND rewrites presence
/// `channel_data.user_id` to `"{tenant}:{raw_user_id}"` (re-signing the Reverb auth grant).
///
/// On `POST /broadcasting/auth` (both `application/x-www-form-urlencoded` and `application/json`):
/// - Rejects any channel exceeding Reverb's 164-byte wire limit or invalid charset with `403`.
/// - Unless explicitly allowlisted via `.allow_unscoped_broadcast_channel(...)` or
///   `.allow_unscoped_broadcast_channels()`, fails closed with `403 Forbidden` if no active tenant
///   is resolved OR if `channel_name` does not start with one of the active tenant's exact
///   prefixes (`private-tenant.{id}.`, `presence-tenant.{id}.`, `private-cache-tenant.{id}.`,
///   `presence-cache-tenant.{id}.`).
///
/// Zero body-loading overhead on non-broadcasting requests.
#[derive(Debug, Clone, Default)]
pub struct TenantedBroadcastMiddleware;

impl laravel::http::Middleware for TenantedBroadcastMiddleware {
    async fn handle(
        &self,
        request: laravel::http::Request,
        next: laravel::http::Next,
    ) -> laravel::Result<laravel::http::Response> {
        if *request.method() == laravel::axum::http::Method::POST
            && is_broadcast_auth_path(request.path())
        {
            return Box::pin(handle_broadcast_auth(request, next)).await;
        }

        let response = next.run(request).await;

        if Context::current().is_some()
            && let Some(pending) =
                laravel::context::get_hidden::<PendingPresenceRewrite>(HIDDEN_PRESENCE_AUTH_KEY)
        {
            laravel::context::forget_hidden(HIDDEN_PRESENCE_AUTH_KEY);
            return Box::pin(rewrite_presence_response(response, pending)).await;
        }

        Ok(response)
    }
}

async fn handle_broadcast_auth(
    mut request: laravel::http::Request,
    next: laravel::http::Next,
) -> laravel::Result<laravel::http::Response> {
    request.load_input().await?;
    let channel_name = match extract_requested_channel_name(&request) {
        Ok(opt) => opt,
        Err(()) => return Err(laravel::abort(403)),
    };

    if let Some(channel_name) = channel_name {
        if !validate_wire_channel_name(&channel_name) {
            return Err(laravel::abort(403));
        }

        let (ctx_key, allow_all_unscoped, allowlist, uses_path_prefix) = broadcast_runtime_policy();
        let is_allowlisted = allow_all_unscoped
            || allowlist
                .iter()
                .any(|pat| matches_unscoped_channel_pattern(pat, &channel_name));

        if !is_allowlisted {
            match active_tenant_checked(&ctx_key).map_err(|_| laravel::abort(403))? {
                Some(active) => {
                    let tid = sanitize_tenant_id(&active).map_err(|_| laravel::abort(403))?;
                    if !channel_matches_active_tenant(&channel_name, &tid) {
                        return Err(laravel::abort(403));
                    }
                }
                None if uses_path_prefix => {
                    // Path-prefix apps (`/{prefix}/{tenant}/...`) cannot carry a path
                    // prefix on Reverb's fixed `POST /broadcasting/auth` endpoint.
                    // Fail closed unless the wire channel is strictly tenant-prefixed AND
                    // the app's configured tenant authorizer admits this caller BEFORE
                    // any channel handler or tenant DB runs.
                    let tid = extract_tenanted_channel_tenant(&channel_name)
                        .ok_or_else(|| laravel::abort(403))?;
                    let manager = resolve_manager().await.map_err(|_| laravel::abort(403))?;
                    match manager.authorize_request(&request, &tid).await {
                        Ok(None) => {}
                        Ok(Some(early)) => return Ok(early),
                        Err(_) => return Err(laravel::abort(403)),
                    }
                }
                None => return Err(laravel::abort(403)),
            }
        }
    }

    let response = next.run(request).await;

    if Context::current().is_some()
        && let Some(pending) =
            laravel::context::get_hidden::<PendingPresenceRewrite>(HIDDEN_PRESENCE_AUTH_KEY)
    {
        laravel::context::forget_hidden(HIDDEN_PRESENCE_AUTH_KEY);
        return rewrite_presence_response(response, pending).await;
    }

    Ok(response)
}

async fn rewrite_presence_response(
    response: laravel::http::Response,
    pending: PendingPresenceRewrite,
) -> laravel::Result<laravel::http::Response> {
    let http_resp = response.into_http();
    if !http_resp.status().is_success() {
        return Ok(laravel::http::Response::from_http(http_resp));
    }

    let (mut parts, body) = http_resp.into_parts();
    let bytes = laravel::axum::body::to_bytes(body, 256 * 1024)
        .await
        .map_err(|e| laravel::Error::msg(format!("failed reading broadcast auth response: {e}")))?;

    let mut grant: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(_) => {
            return Ok(laravel::http::Response::from_http(
                laravel::axum::http::Response::from_parts(
                    parts,
                    laravel::axum::body::Body::from(bytes),
                ),
            ));
        }
    };

    let Some(channel_data_str) = grant.get("channel_data").and_then(Value::as_str) else {
        return Ok(laravel::http::Response::from_http(
            laravel::axum::http::Response::from_parts(
                parts,
                laravel::axum::body::Body::from(bytes),
            ),
        ));
    };

    let mut channel_data: Value = serde_json::from_str(channel_data_str)
        .map_err(|e| laravel::Error::msg(format!("invalid presence channel_data JSON: {e}")))?;

    let raw_id = match channel_data.get("user_id") {
        Some(Value::String(s)) => s.clone(),
        Some(other) if !other.is_null() => other.to_string(),
        _ => {
            return Err(laravel::Error::msg(
                "presence channel_data is missing user_id",
            ));
        }
    };

    let prefixed_id = tenanted_member_id(&pending.tenant, &raw_id)?;
    if prefixed_id == raw_id {
        // Already prefixed by `broadcast::member(...)` — preserve original signed response.
        return Ok(laravel::http::Response::from_http(
            laravel::axum::http::Response::from_parts(
                parts,
                laravel::axum::body::Body::from(bytes),
            ),
        ));
    }

    channel_data["user_id"] = Value::String(prefixed_id);
    let new_channel_data = serde_json::to_string(&channel_data)?;

    let auth_header = grant
        .get("auth")
        .and_then(Value::as_str)
        .ok_or_else(|| laravel::Error::msg("presence grant missing auth signature"))?;
    let (auth_key, _) = auth_header
        .split_once(':')
        .ok_or_else(|| laravel::Error::msg("malformed presence auth grant"))?;

    let socket_id = pending.socket_id.as_deref().ok_or_else(|| {
        laravel::Error::msg("missing socket_id while re-signing tenanted presence grant")
    })?;
    let channel_name = pending.channel_name.as_deref().ok_or_else(|| {
        laravel::Error::msg("missing channel_name while re-signing tenanted presence grant")
    })?;

    let settings = find_reverb_settings_by_key(auth_key).ok_or_else(|| {
        laravel::Error::msg(format!(
            "unable to re-sign tenanted presence grant: no configured Reverb connection matches key `{auth_key}`"
        ))
    })?;

    let signed = format!("{socket_id}:{channel_name}:{new_channel_data}");
    let signature = hmac_sha256_hex(settings.secret.as_bytes(), signed.as_bytes());
    grant["auth"] = Value::String(format!("{}:{signature}", settings.key));
    grant["channel_data"] = Value::String(new_channel_data);

    let new_bytes = serde_json::to_vec(&grant)?;
    parts
        .headers
        .remove(laravel::axum::http::header::CONTENT_LENGTH);
    Ok(laravel::http::Response::from_http(
        laravel::axum::http::Response::from_parts(
            parts,
            laravel::axum::body::Body::from(new_bytes),
        ),
    ))
}

fn find_reverb_settings_by_key(key: &str) -> Option<ReverbConnection> {
    let cfg = laravel::config();
    if let Some(ConnectionConfig::Reverb(settings)) =
        cfg.broadcasting.connections.get(&cfg.broadcasting.default)
        && settings.key == key
    {
        return Some(settings.clone());
    }
    for conn in cfg.broadcasting.connections.values() {
        if let ConnectionConfig::Reverb(settings) = conn
            && settings.key == key
        {
            return Some(settings.clone());
        }
    }
    None
}

#[doc(hidden)]
pub struct TenantedChannelMarker;

struct TenantedChannelHandler<H, T, D> {
    inner: H,
    is_presence: bool,
    _marker: PhantomData<fn(T) -> D>,
}

impl<H: Clone, T, D> Clone for TenantedChannelHandler<H, T, D> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            is_presence: self.is_presence,
            _marker: PhantomData,
        }
    }
}

impl<H, T, D> ChannelHandler<(TenantedChannelMarker, T), D> for TenantedChannelHandler<H, T, D>
where
    H: ChannelHandler<T, D>,
    T: 'static,
    D: Send + 'static,
{
    fn call(
        self,
        raw: laravel::axum::extract::Request,
    ) -> BoxFuture<'static, Result<D, laravel::axum::response::Response>> {
        Box::pin(async move {
            // 1. Extract and strictly validate the tenant slug captured from `tenant.{_tenanted_id}.*`.
            let raw_tenant = raw
                .extensions()
                .get::<CurrentRoute>()
                .and_then(|route| route.param(TENANT_CHANNEL_PARAM))
                .map(str::to_owned)
                .ok_or_else(|| {
                    laravel::Error::from(TenantedError::MissingTenant).into_response()
                })?;
            let tid = sanitize_tenant_id(&raw_tenant)
                .map_err(|e| laravel::Error::from(e).into_response())?;

            // 2. Enforce the app's configured TenantAuthorizer / authorization policy on the
            //    central connection BEFORE opening the target tenant's DB or calling the handler!
            let manager = resolve_manager()
                .await
                .map_err(|e| laravel::Error::from(e).into_response())?;
            let request = laravel::http::Request::from_http(raw);

            // Capture socket_id and channel_name from already-loaded auth input (if presence) so
            // `TenantedBroadcastMiddleware` can prefix `user_id` with `"{tenant}:"` and re-sign.
            let pending_rewrite = if self.is_presence {
                let (socket_id, channel_name) = extract_broadcast_auth_fields(&request);
                // Also enforce Reverb's 164-byte channel length on incoming auth requests!
                if let Some(ref ch) = channel_name
                    && ch.len() > MAX_REVERB_CHANNEL_LENGTH
                {
                    return Err(laravel::abort_with(
                        400,
                        "Broadcast channel name exceeds Reverb's 164-byte limit.",
                    )
                    .into_response());
                }
                Some(PendingPresenceRewrite {
                    tenant: tid.clone(),
                    socket_id,
                    channel_name,
                })
            } else {
                let (_, channel_name) = extract_broadcast_auth_fields(&request);
                if let Some(ref ch) = channel_name
                    && ch.len() > MAX_REVERB_CHANNEL_LENGTH
                {
                    return Err(laravel::abort_with(
                        400,
                        "Broadcast channel name exceeds Reverb's 164-byte limit.",
                    )
                    .into_response());
                }
                None
            };

            match manager.authorize_request(&request, &tid).await {
                Ok(None) => {}
                Ok(Some(early_response)) => return Err(early_response.into_http()),
                // `laravel::broadcast` answers every denied subscription with `403` (it even maps
                // extractor `404`s to `403`), so a tenant denial keeps that status here rather
                // than the `404` it renders as on HTTP routes.
                Err(err)
                    if matches!(
                        err.downcast_ref::<TenantedError>(),
                        Some(TenantedError::UnauthorizedTenant { .. })
                    ) =>
                {
                    return Err(laravel::abort(403).into_response());
                }
                Err(err) => return Err(err.into_response()),
            }
            let raw = request.into_http();

            // 3. Only AFTER tenant authorization succeeds, enter `manager.run(&tid, ...)` and
            //    execute the user's channel handler so models, Route Model Binding, and `Tenant`
            //    extractors automatically target THAT tenant's database.
            let inner = self.inner;
            let outcome = manager
                .run(&tid, async move { Ok(inner.call(raw).await) })
                .await
                .map_err(IntoResponse::into_response)?;

            if outcome.is_ok()
                && let Some(pending) = pending_rewrite
                && Context::current().is_some()
            {
                laravel::context::add_hidden(HIDDEN_PRESENCE_AUTH_KEY, pending);
            }

            outcome
        })
    }
}

fn extract_broadcast_auth_fields(
    request: &laravel::http::Request,
) -> (Option<String>, Option<String>) {
    let Some(bytes) = request.content() else {
        return (None, None);
    };
    if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(bytes) {
        let socket = map
            .get("socket_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let channel = map
            .get("channel_name")
            .and_then(Value::as_str)
            .map(str::to_owned);
        return (socket, channel);
    }
    if let Ok(text) = std::str::from_utf8(bytes) {
        let mut socket = None;
        let mut channel = None;
        for pair in text.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                let decoded_k = percent_decode(k);
                let decoded_v = percent_decode(v);
                if decoded_k == "socket_id" {
                    socket = Some(decoded_v);
                } else if decoded_k == "channel_name" {
                    channel = Some(decoded_v);
                }
            }
        }
        return (socket, channel);
    }
    (None, None)
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((h << 4) | l);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn assert_valid_pattern(pattern: &str) {
    assert!(
        !pattern.is_empty()
            && !pattern.starts_with('.')
            && !pattern.ends_with('.')
            && !pattern.contains(".."),
        "invalid tenanted broadcast channel pattern `{pattern}`"
    );
}

/// Extension trait adding automatic tenant-prefixed, fail-closed channel authorization directly onto
/// `laravel::broadcast::Channels`.
///
/// Inside a `tenanted_private`, `tenanted_presence`, `tenanted_private_cache`, or
/// `tenanted_presence_cache` handler, you can extract:
/// - `tenant: laravel_tenanted::Tenant` (the authorized tenant slug),
/// - Route Model Binding (e.g. `invoice: Invoice` — automatically queries that tenant's DB!),
/// - `Params<MyStruct>` (e.g. `#[derive(Deserialize)] struct SiteParams { site_id: u64 }`),
///   `Params<HashMap<String, String>>`, or `Params<(String, u64)>` (first element is `_tenanted_id`),
/// - `laravel::http::Request`, `Inject<T>`, session, etc.
pub trait TenantedChannelsExt {
    /// Register a tenant-scoped private channel under `tenant.{_tenanted_id}.<pattern>`.
    #[track_caller]
    fn tenanted_private<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, bool>,
        T: 'static;

    /// Register a tenant-scoped presence channel under `tenant.{_tenanted_id}.<pattern>`.
    ///
    /// Automatically prefixes the returned [`Member`]'s `user_id` with `"{tenant}:{raw_id}"`
    /// (preventing cross-tenant `terminate_user` collisions!).
    #[track_caller]
    fn tenanted_presence<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, Option<Member>>,
        T: 'static;

    /// Register a tenant-scoped private cache channel under `cache-tenant.{_tenanted_id}.<pattern>`
    /// (wire name `private-cache-tenant.<id>.<pattern>`).
    #[track_caller]
    fn tenanted_private_cache<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, bool>,
        T: 'static;

    /// Register a tenant-scoped presence cache channel under
    /// `cache-tenant.{_tenanted_id}.<pattern>` (wire name `presence-cache-tenant.<id>.<pattern>`).
    #[track_caller]
    fn tenanted_presence_cache<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, Option<Member>>,
        T: 'static;
}

impl TenantedChannelsExt for Channels {
    #[track_caller]
    fn tenanted_private<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, bool>,
        T: 'static,
    {
        assert_valid_pattern(pattern);
        let prefixed = format!("tenant.{{{TENANT_CHANNEL_PARAM}}}.{pattern}");
        self.private(
            &prefixed,
            TenantedChannelHandler::<H, T, bool> {
                inner: handler,
                is_presence: false,
                _marker: PhantomData,
            },
        )
    }

    #[track_caller]
    fn tenanted_presence<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, Option<Member>>,
        T: 'static,
    {
        assert_valid_pattern(pattern);
        let prefixed = format!("tenant.{{{TENANT_CHANNEL_PARAM}}}.{pattern}");
        self.presence(
            &prefixed,
            TenantedChannelHandler::<H, T, Option<Member>> {
                inner: handler,
                is_presence: true,
                _marker: PhantomData,
            },
        )
    }

    #[track_caller]
    fn tenanted_private_cache<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, bool>,
        T: 'static,
    {
        assert_valid_pattern(pattern);
        let prefixed = format!("cache-tenant.{{{TENANT_CHANNEL_PARAM}}}.{pattern}");
        self.private(
            &prefixed,
            TenantedChannelHandler::<H, T, bool> {
                inner: handler,
                is_presence: false,
                _marker: PhantomData,
            },
        )
    }

    #[track_caller]
    fn tenanted_presence_cache<H, T>(&mut self, pattern: &str, handler: H) -> &mut Self
    where
        H: ChannelHandler<T, Option<Member>>,
        T: 'static,
    {
        assert_valid_pattern(pattern);
        let prefixed = format!("cache-tenant.{{{TENANT_CHANNEL_PARAM}}}.{pattern}");
        self.presence(
            &prefixed,
            TenantedChannelHandler::<H, T, Option<Member>> {
                inner: handler,
                is_presence: true,
                _marker: PhantomData,
            },
        )
    }
}

/// Inspect a [`Channels`] registry and return any channel patterns that were NOT registered through
/// [`TenantedChannelsExt`] (`tenant.{_tenanted_id}.*` or `cache-tenant.{_tenanted_id}.*`).
pub fn non_tenanted_channel_patterns(channels: &Channels) -> Vec<String> {
    let debug = format!("{channels:?}");
    let required_prefix = format!("tenant.{{{TENANT_CHANNEL_PARAM}}}.");
    let required_cache_prefix = format!("cache-tenant.{{{TENANT_CHANNEL_PARAM}}}.");
    let mut findings = Vec::new();

    // `Channels` formats `routes: [(Private, "pattern"), (Presence, "pattern")]`.
    if let Some(start) = debug.find("routes: [") {
        let rest = &debug[start + "routes: [".len()..];
        let mut cursor = rest;
        while let Some(open_paren) = cursor.find('(') {
            let after_open = &cursor[open_paren + 1..];
            let Some(first_quote) = after_open.find('"') else {
                break;
            };
            let kind = after_open[..first_quote]
                .trim()
                .trim_end_matches(',')
                .trim();
            let after_first_quote = &after_open[first_quote + 1..];
            let Some(second_quote) = after_first_quote.find('"') else {
                break;
            };
            let pattern = &after_first_quote[..second_quote];
            if !pattern.starts_with(&required_prefix)
                && !pattern.starts_with(&required_cache_prefix)
            {
                findings.push(format!("{kind}: {pattern}"));
            }
            cursor = &after_first_quote[second_quote + 1..];
            if cursor.starts_with(")],") || cursor.starts_with(")]") {
                break;
            }
        }
    }

    findings
}

// ---------------------------------------------------------------------------
// Long-lived SSE (`EventStream`) live tenant & sub-resource revocation guard
// ---------------------------------------------------------------------------

/// Live access decision for a long-lived tenant-scoped SSE (`EventStream`) connection.
///
/// Returned by the caller's re-authorization closure passed to [`TenantedSseGuard`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseAccess<S = ()> {
    /// Access was revoked, the user was blocked/deleted, or the tenant is no longer accessible.
    /// [`TenantedSseGuard::check`] returns `false` and the stream must terminate immediately.
    Denied,
    /// Full tenant-wide access — every event published on this tenant's topic is visible.
    TenantWide,
    /// Restricted sub-tenant scope (for example `HashSet<i64>` of allowed site or project IDs).
    /// Events are forwarded ONLY when [`TenantedSseGuard::allows`] returns `true` for the scope.
    Scoped(S),
}

/// Configuration for [`TenantedSseGuard`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SseGuardConfig {
    /// Minimum interval between re-authorization checks on high-frequency streams (default: `5s`).
    pub recheck_interval: Duration,
    /// When `true`, run the re-authorization check on every single matching event regardless of
    /// `recheck_interval` (recommended for low-frequency channels like org events/notifications).
    pub recheck_every_event: bool,
    /// Also verify that the tenant still exists in [`TenantManager`] on each re-check so deleting
    /// a tenant terminates open SSE connections even if the caller's closure only checks user grants
    /// (default: `true`).
    pub verify_tenant_exists: bool,
}

impl Default for SseGuardConfig {
    fn default() -> Self {
        Self {
            recheck_interval: Duration::from_secs(5),
            recheck_every_event: false,
            verify_tenant_exists: true,
        }
    }
}

impl SseGuardConfig {
    /// Preset for low-frequency SSE streams (e.g. org events or notifications): re-checks access
    /// on every forwarded event as well as every heartbeat tick.
    pub fn low_frequency() -> Self {
        Self {
            recheck_every_event: true,
            ..Self::default()
        }
    }

    /// Preset for high-frequency SSE streams (e.g. live telemetry/previews): re-checks access
    /// at most once per `interval` during event bursts and always on forced heartbeat checks.
    pub fn high_frequency(interval: Duration) -> Self {
        Self {
            recheck_interval: interval,
            recheck_every_event: false,
            verify_tenant_exists: true,
        }
    }

    /// Disable the automatic `TenantManager::exists_async` check (for example in unit tests or
    /// single-tenant edge appliances that do not maintain a dynamic tenant directory).
    pub fn without_tenant_existence_check(mut self) -> Self {
        self.verify_tenant_exists = false;
        self
    }
}

/// Fail-closed live authorization & sub-resource scoping guard for long-lived tenant SSE streams.
///
/// HTTP middleware (`ResolveTenantMiddleware`) runs `t.authorize_tenant(...)` only when an SSE
/// connection is opened. Wrap your `EventStream` loop in `TenantedSseGuard` so revoking a user's
/// org/site/workspace grant, narrowing a sub-tenant scope, blocking/deleting a user, or deleting
/// the tenant immediately narrows or terminates active SSE connections.
///
/// Captures the active [`TenantManager`] at construction time (inside the HTTP request handler),
/// so tenant existence checks keep working even after the stream moves onto a background task.
pub struct TenantedSseGuard<S, F, Fut>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = laravel::Result<SseAccess<S>>>,
{
    tenant: String,
    manager: Option<Arc<TenantManager>>,
    config: SseGuardConfig,
    current: SseAccess<S>,
    last_checked: Instant,
    revoked: bool,
    recheck: F,
}

impl<S, F, Fut> TenantedSseGuard<S, F, Fut>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = laravel::Result<SseAccess<S>>>,
{
    /// Construct a new SSE guard for an explicit `tenant` slug (validated via [`sanitize_tenant_id`]).
    ///
    /// Call this inside the HTTP handler (before moving into `EventStream::channel`) so the
    /// current application's [`TenantManager`] is captured for background tenant-existence checks.
    ///
    /// When `config.verify_tenant_exists` is `true` (the default):
    /// - Fails closed with an error if no [`TenantManager`] is available.
    /// - Immediately checks `exists_async(&tenant)` at construction time so a race with tenant
    ///   deletion never forwards events during the initial `recheck_interval` window (marking the
    ///   guard revoked with [`SseAccess::Denied`] if the tenant is already absent).
    pub async fn new(
        tenant: &str,
        initial: SseAccess<S>,
        config: SseGuardConfig,
        recheck: F,
    ) -> laravel::Result<Self> {
        let manager = if config.verify_tenant_exists {
            Some(resolve_manager().await?)
        } else {
            resolve_manager().await.ok()
        };
        Self::build_with_optional_manager(tenant, manager, initial, config, recheck).await
    }

    /// Construct a new SSE guard bound to an explicit [`TenantManager`] (useful outside an
    /// `Application` context or in unit tests).
    pub async fn new_with_manager(
        manager: Arc<TenantManager>,
        tenant: &str,
        initial: SseAccess<S>,
        config: SseGuardConfig,
        recheck: F,
    ) -> laravel::Result<Self> {
        Self::build_with_optional_manager(tenant, Some(manager), initial, config, recheck).await
    }

    async fn build_with_optional_manager(
        tenant: &str,
        manager: Option<Arc<TenantManager>>,
        mut initial: SseAccess<S>,
        config: SseGuardConfig,
        recheck: F,
    ) -> laravel::Result<Self> {
        let tid = sanitize_tenant_id(tenant)?;
        let mut revoked = matches!(initial, SseAccess::Denied);
        if !revoked && config.verify_tenant_exists {
            let Some(ref mgr) = manager else {
                return Err(TenantedError::NotConfigured.into());
            };
            if !mgr.exists_async(&tid).await? {
                revoked = true;
                initial = SseAccess::Denied;
            }
        }
        Ok(Self {
            tenant: tid,
            manager,
            config,
            current: initial,
            last_checked: Instant::now(),
            revoked,
            recheck,
        })
    }

    /// Construct a new SSE guard bound to the currently active tenant scope, failing closed with
    /// [`TenantedError::NoTenant`] if called outside a tenant scope.
    pub async fn for_current_tenant(
        initial: SseAccess<S>,
        config: SseGuardConfig,
        recheck: F,
    ) -> laravel::Result<Self> {
        let tid = crate::require()?;
        Self::new(&tid, initial, config, recheck).await
    }

    /// Re-verify access if `force` is `true` (e.g. on heartbeat ticks), if
    /// `config.recheck_every_event` is `true`, or if `config.recheck_interval` has elapsed.
    ///
    /// Returns `true` if the stream remains authorized and `false` if the stream MUST terminate.
    /// Fails closed on `SseAccess::Denied`, deleted tenants, missing [`TenantManager`] when
    /// `verify_tenant_exists` is enabled, or any re-check error.
    pub async fn check(&mut self, force: bool) -> bool {
        if self.revoked {
            return false;
        }
        if !force
            && !self.config.recheck_every_event
            && self.last_checked.elapsed() < self.config.recheck_interval
        {
            return true;
        }

        if self.config.verify_tenant_exists {
            let Some(ref mgr) = self.manager else {
                self.revoked = true;
                self.current = SseAccess::Denied;
                return false;
            };
            match mgr.exists_async(&self.tenant).await {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    self.revoked = true;
                    self.current = SseAccess::Denied;
                    return false;
                }
            }
        }

        match (self.recheck)().await {
            Ok(SseAccess::Denied) | Err(_) => {
                self.revoked = true;
                self.current = SseAccess::Denied;
                false
            }
            Ok(next) => {
                self.current = next;
                self.last_checked = Instant::now();
                true
            }
        }
    }

    /// Evaluate whether an outgoing SSE event is visible under the current access decision:
    /// - `SseAccess::Denied` (or revoked) → `false`
    /// - `SseAccess::TenantWide` → `true`
    /// - `SseAccess::Scoped(scope)` → `predicate(scope)`
    pub fn allows<P>(&self, predicate: P) -> bool
    where
        P: FnOnce(&S) -> bool,
    {
        if self.revoked {
            return false;
        }
        match &self.current {
            SseAccess::Denied => false,
            SseAccess::TenantWide => true,
            SseAccess::Scoped(scope) => predicate(scope),
        }
    }

    /// The sanitized tenant slug this guard is bound to.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Current live [`SseAccess`] state.
    pub fn current(&self) -> &SseAccess<S> {
        &self.current
    }

    /// Returns `true` once access has been revoked or failed closed.
    pub fn is_revoked(&self) -> bool {
        self.revoked
    }
}

// ---------------------------------------------------------------------------
// Zero-dependency FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 for Reverb signing
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).next_multiple_of(64));
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in w.iter_mut().take(16).enumerate() {
            let j = i * 4;
            *word = u32::from_be_bytes([chunk[j], chunk[j + 1], chunk[j + 2], chunk[j + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub(crate) fn hmac_sha256_hex(key: &[u8], msg: &[u8]) -> String {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }

    let mut inner = Vec::with_capacity(64 + msg.len());
    for b in k_block {
        inner.push(b ^ 0x36);
    }
    inner.extend_from_slice(msg);
    let inner_hash = sha256(&inner);

    let mut outer = [0u8; 64 + 32];
    for (i, b) in k_block.iter().enumerate() {
        outer[i] = b ^ 0x5c;
    }
    outer[64..].copy_from_slice(&inner_hash);
    let mac = sha256(&outer);

    let mut hex = String::with_capacity(64);
    for b in mac {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_rfc4231_test_vector_2() {
        let mac = hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            mac,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn enforces_164_byte_reverb_limit_and_strict_allowlist() {
        // 164 bytes exact for private channel: "private-" (8) + "tenant.acme." (12) + 144 = 164
        let ok_suffix = "a".repeat(144);
        assert_eq!(
            wire_name(&private_for("acme", &ok_suffix).unwrap()).len(),
            164
        );
        // 165 bytes -> rejected
        let too_long = "a".repeat(145);
        assert!(private_for("acme", &too_long).is_err());

        // private-cache-tenant.acme. is 26 bytes -> 138 bytes suffix fits, 139 fails
        let ok_cache = "b".repeat(138);
        assert_eq!(
            wire_name(&private_cache_for("acme", &ok_cache).unwrap()).len(),
            164
        );
        assert!(private_cache_for("acme", &"b".repeat(139)).is_err());

        // Rejects traversal, whitespace, control chars, wildcards, CRLF
        for bad in [
            "",
            ".orders",
            "orders.",
            "orders..1",
            "orders 1",
            "orders*",
            "orders\r\n1",
            "orders/1",
            "orders\\1",
            "orders\0",
        ] {
            assert!(
                channel_name_for("acme", bad).is_err(),
                "should reject `{bad:?}`"
            );
            assert!(
                private_for("acme", bad).is_err(),
                "private_for should reject `{bad:?}`"
            );
        }
    }

    #[test]
    fn tenanted_member_id_is_scoped_and_idempotent() {
        assert_eq!(tenanted_member_id("acme", "42").unwrap(), "acme:42");
        assert_eq!(tenanted_member_id("acme", "acme:42").unwrap(), "acme:42");
        assert_ne!(
            tenanted_member_id("acme", "1").unwrap(),
            tenanted_member_id("globex", "1").unwrap()
        );
        assert!(tenanted_member_id("acme", "").is_err());
        assert!(tenanted_member_id("acme", "bad\nid").is_err());
    }

    #[test]
    fn detects_non_tenanted_channel_patterns() {
        let mut ch = Channels::default();
        ch.tenanted_private("orders.{id}", || async { true });
        ch.tenanted_private_cache("prices.{id}", || async { true });
        assert!(non_tenanted_channel_patterns(&ch).is_empty());

        ch.private("orders.{id}", || async { true });
        let bad = non_tenanted_channel_patterns(&ch);
        assert_eq!(bad, vec!["Private: orders.{id}"]);
    }
}
