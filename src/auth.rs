// SPDX-License-Identifier: MIT

//! Async client for the Xynthex account and API-key endpoints (`/auth/*`)
//! plus the [`bootstrap_guest`] convenience helper.
//!
//! Two authentication modes are supported:
//!
//! - **Session mode**: an `HttpOnly` `xynthex_session` cookie captured in memory from
//!   `POST /auth/guest` (and refreshed on `POST /auth/gateway-token`, cleared on
//!   `POST /auth/logout`).
//! - **API key mode**: `Authorization: Bearer <api_key>` with the `account` scope.
//!   Supports `me`, `update_account`, `deposit`, `list_api_keys`, `create_api_key`,
//!   and `revoke_api_key`. Does not support `gateway_token`, which is session-only.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, COOKIE, HeaderValue, RETRY_AFTER, SET_COOKIE};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::RwLock;

use crate::error::{Error, Result};
use crate::rest::RestClient;
use crate::types::{
    ClientConfig, DEFAULT_FIX_PORT, DEFAULT_HOST, DEFAULT_REST_ORIGIN, DEFAULT_SBE_MD_PORT,
    DEFAULT_SBE_OE_PORT, DEFAULT_WS_URL,
};

/// Maximum deposit amount accepted by `POST /auth/deposit` for either `cash` or `base` (`10^15`).
pub const MAX_DEPOSIT_QUANTA: i64 = 1_000_000_000_000_000;

/// Name of the `HttpOnly` session cookie managed by `/auth/*`.
pub const SESSION_COOKIE_NAME: &str = "xynthex_session";

const DEFAULT_TIMEOUT_SECS: u64 = 10;
const MAX_ERROR_BODY_SNIPPET_BYTES: usize = 256;
const DEFAULT_BOOTSTRAP_LABEL: &str = "client-bootstrap";

/// Trading role assigned to an account or API key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AccountRole {
    /// Standard retail trading role (`"retail"`).
    Retail,
    /// Market-maker trading role (`"market_maker"`).
    MarketMaker,
    /// Operator/administrator role (`"admin"`; never the role of an API key).
    Admin,
}

/// Permission scope granted to an Ed25519 API key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KeyScope {
    /// Access to trading gateways: REST, WebSocket, FIX 4.4, and SBE (`"trade"`).
    Trade,
    /// Access to account routes under `/auth/*` via Bearer authentication (`"account"`).
    Account,
}

/// Kind of user account on Xynthex.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum UserKind {
    /// Persistent Google OIDC account (`"google"`).
    Google,
    /// Temporary 24-hour guest account (`"guest"`).
    Guest,
}

/// Response from `GET /auth/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Health {
    /// Service health status (always `"ok"` when healthy).
    pub status: String,
}

/// Response from `GET /auth/config`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PublicConfig {
    /// Whether Google OIDC sign-in is enabled.
    #[serde(default)]
    pub google_enabled: bool,
    /// Whether temporary 24-hour guest accounts are enabled.
    #[serde(default)]
    pub guest_enabled: bool,
    /// REST and WebSocket origin, or empty string for same-origin.
    #[serde(default)]
    pub api_origin: String,
    /// Public FIX 4.4 TLS endpoint (`host:port`).
    #[serde(default)]
    pub fix_endpoint: String,
    /// Public SBE Order Entry TLS endpoint (`host:port`).
    #[serde(default)]
    pub sbe_oe_endpoint: String,
    /// Public SBE Market Data TLS endpoint (`host:port`).
    #[serde(default)]
    pub sbe_md_endpoint: String,
}

/// Gateway endpoints embedded in [`CreatedApiKey`].
///
/// Wire field names are `snake_case`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PublicEndpoints {
    /// Dedicated REST/WS TLS origin, or empty string for same-origin.
    #[serde(default)]
    pub api_origin: String,
    /// Public FIX 4.4 TLS endpoint (`host:port`).
    #[serde(default)]
    pub fix_endpoint: String,
    /// Public SBE Order Entry TLS endpoint (`host:port`).
    #[serde(default)]
    pub sbe_oe_endpoint: String,
    /// Public SBE Market Data TLS endpoint (`host:port`).
    #[serde(default)]
    pub sbe_md_endpoint: String,
}

/// Signed-in user and trading account profile returned by `POST /auth/guest`,
/// `GET /auth/me`, and `PATCH /auth/account`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct UserView {
    /// Internal user identifier.
    pub id: String,
    /// Numeric trading account identifier (never reused).
    pub account_id: u32,
    /// FIX `SenderCompID` of the account (for example `"ACC100000"`).
    pub sender_comp_id: String,
    /// Account kind (`google` or `guest`).
    pub kind: UserKind,
    /// Verified email address for a Google user, or `None` for a guest.
    #[serde(default)]
    pub email: Option<String>,
    /// Display name, if set.
    #[serde(default)]
    pub display_name: Option<String>,
    /// Active trading role.
    pub role: AccountRole,
    /// Whether open orders are cancelled when a session disconnects.
    pub cancel_on_disconnect: bool,
    /// Whether the user has administrator privileges.
    pub is_admin: bool,
    /// Guest expiry as Unix seconds, or `None` for a Google account.
    #[serde(default)]
    pub expires_at: Option<u64>,
}

fn default_key_scopes() -> Vec<KeyScope> {
    vec![KeyScope::Trade]
}

/// Stored API key metadata returned by `GET /auth/api-keys` and inside [`CreatedApiKey`].
///
/// Never contains the full secret token. Wire field names are `snake_case`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ApiKeyRecord {
    /// Key identifier (matches the Ed25519 token `jti`).
    pub id: String,
    /// Owning user UUID.
    pub user_id: String,
    /// Human-readable key label.
    pub label: String,
    /// Short non-secret prefix for display.
    pub prefix: String,
    /// Last four characters of the token for disambiguation (may be empty for legacy keys).
    pub suffix: String,
    /// Role encoded in the token.
    pub role: AccountRole,
    /// Permitted key scopes (defaults to `[KeyScope::Trade]` if omitted by the server).
    #[serde(default = "default_key_scopes")]
    pub scopes: Vec<KeyScope>,
    /// Expiration Unix timestamp in seconds.
    pub expires_at: u64,
    /// Revocation Unix timestamp in seconds, if revoked.
    #[serde(default)]
    pub revoked_at: Option<u64>,
    /// Creation Unix timestamp in seconds.
    pub created_at: u64,
}

/// Response from `GET /auth/api-keys`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ApiKeyList {
    /// The user's API keys (never containing secret tokens).
    #[serde(default)]
    pub keys: Vec<ApiKeyRecord>,
}

/// Response from `POST /auth/api-keys`: the new key record and its one-time secret token.
///
/// The [`Self::token`] field is redacted in [`fmt::Debug`] output.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CreatedApiKey {
    /// Stored metadata for the newly created key (`snake_case` on wire).
    pub key: ApiKeyRecord,
    /// Ed25519 bearer token (shown only once in this response; redacted in `Debug`).
    pub token: String,
    /// FIX `SenderCompID` of the owning account.
    pub sender_comp_id: String,
    /// Public trading gateway endpoints (`snake_case` on wire).
    pub endpoints: PublicEndpoints,
    /// Whether the key's lifetime was shortened below the requested `ttl_days`.
    pub capped: bool,
}

impl fmt::Debug for CreatedApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreatedApiKey")
            .field("key", &self.key)
            .field("token", &"<redacted>")
            .field("sender_comp_id", &self.sender_comp_id)
            .field("endpoints", &self.endpoints)
            .field("capped", &self.capped)
            .finish()
    }
}

/// Response from `POST /auth/gateway-token`: a short-lived (15-minute) web bearer token.
///
/// The [`Self::token`] field is redacted in [`fmt::Debug`] output.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct GatewayToken {
    /// Short-lived Ed25519 bearer token (redacted in `Debug`).
    pub token: String,
    /// Numeric trading account identifier.
    pub account_id: u32,
    /// FIX `SenderCompID` of the owning account.
    pub sender_comp_id: String,
    /// Token expiration Unix timestamp in seconds.
    pub expires_at: u64,
}

impl fmt::Debug for GatewayToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayToken")
            .field("token", &"<redacted>")
            .field("account_id", &self.account_id)
            .field("sender_comp_id", &self.sender_comp_id)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Response from `POST /auth/deposit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct DepositAccepted {
    /// Always `true` when the venue accepted the adjustment.
    pub accepted: bool,
    /// Numeric trading account identifier.
    pub account_id: u32,
    /// Cash deposited in quanta.
    pub cash: i64,
    /// Base asset (XYZ) deposited in quanta.
    pub base: i64,
}

/// Response from `POST /auth/logout`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LoggedOut {
    /// Always `true` when sign-out succeeded.
    pub ok: bool,
}

/// Response from `DELETE /auth/api-keys/{id}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Revoked {
    /// Always `true` when revocation succeeded.
    pub revoked: bool,
}

/// Request body for `PATCH /auth/account`.
///
/// Unset fields are omitted from JSON so existing preferences are preserved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct UpdateAccountBody {
    /// New trading role (`retail` or `market_maker`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<AccountRole>,
    /// New cancel-on-disconnect preference.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_on_disconnect: Option<bool>,
}

/// Request body for `POST /auth/api-keys`.
///
/// Unset optional fields are omitted from JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateApiKeyBody {
    /// Human-readable label (1 to 64 characters after trimming).
    pub label: String,
    /// Optional role override; defaults to the account's role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<AccountRole>,
    /// Optional lifetime in days (clamped to 1 hour through 365 days; default 90).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_days: Option<u64>,
    /// Optional scopes; defaults to `[KeyScope::Trade]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<KeyScope>>,
}

/// Request body for `POST /auth/deposit`.
///
/// Both amounts must be in `0..=MAX_DEPOSIT_QUANTA` (`10^15`) and at least one must be positive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DepositBody {
    /// Cash amount in quanta (`10^-6` USDC on the public venue).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cash: Option<i64>,
    /// Base asset (XYZ) amount in quanta.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<i64>,
}

impl DepositBody {
    /// Validates that both amounts are within `0..=MAX_DEPOSIT_QUANTA` and at least one is positive.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if either amount is negative, exceeds
    /// [`MAX_DEPOSIT_QUANTA`], or both are zero.
    pub fn validate(&self) -> Result<()> {
        let cash = self.cash.unwrap_or(0);
        let base = self.base.unwrap_or(0);
        if !(0..=MAX_DEPOSIT_QUANTA).contains(&cash) {
            return Err(Error::InvalidConfig(format!(
                "invalid cash deposit quanta {cash}: expected 0..={MAX_DEPOSIT_QUANTA}"
            )));
        }
        if !(0..=MAX_DEPOSIT_QUANTA).contains(&base) {
            return Err(Error::InvalidConfig(format!(
                "invalid base deposit quanta {base}: expected 0..={MAX_DEPOSIT_QUANTA}"
            )));
        }
        if cash == 0 && base == 0 {
            return Err(Error::InvalidConfig(
                "deposit must have at least one positive cash or base amount".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
struct AuthErrorBody {
    error: String,
}

/// Async client for the Xynthex account and API-key endpoints (`/auth/*`).
///
/// Stores an optional Bearer API key and an in-memory `xynthex_session` cookie.
/// Both credentials are redacted in [`fmt::Debug`] output.
#[derive(Clone)]
pub struct AuthClient {
    base_url: String,
    http: reqwest::Client,
    api_key: Option<HeaderValue>,
    session_cookie: Arc<RwLock<Option<String>>>,
}

impl fmt::Debug for AuthClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthClient")
            .field("base_url", &self.base_url)
            .field("has_api_key", &self.api_key.is_some())
            .field("session_cookie", &"<redacted>")
            .finish()
    }
}

impl AuthClient {
    /// Creates an unauthenticated [`AuthClient`] for `base_url`
    /// (for example `"https://xynthex.quantstratum.com"`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `base_url` is empty, or [`Error::Http`] if the
    /// underlying HTTP client cannot be constructed.
    pub fn new(base_url: impl Into<String>) -> Result<Self> {
        Self::build(
            base_url,
            None,
            None,
            Duration::from_secs(DEFAULT_TIMEOUT_SECS),
        )
    }

    /// Creates an unauthenticated [`AuthClient`] targeting [`DEFAULT_REST_ORIGIN`]
    /// (`https://xynthex.quantstratum.com`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`] if the underlying HTTP client cannot be constructed.
    pub fn with_default_url() -> Result<Self> {
        Self::new(DEFAULT_REST_ORIGIN)
    }

    /// Creates an unauthenticated [`AuthClient`] with a custom request timeout.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `base_url` is empty, or [`Error::Http`] if the
    /// underlying HTTP client cannot be constructed.
    pub fn with_timeout(base_url: impl Into<String>, timeout: Duration) -> Result<Self> {
        Self::build(base_url, None, None, timeout)
    }

    /// Creates an [`AuthClient`] authenticated with an `account`-scoped Bearer API key.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `base_url` is empty or `api_key` is empty or
    /// contains invalid HTTP header bytes, or [`Error::Http`] if the HTTP client fails.
    pub fn with_api_key(base_url: impl Into<String>, api_key: impl Into<String>) -> Result<Self> {
        let key = api_key.into();
        if key.is_empty() {
            return Err(Error::InvalidConfig("api_key must not be empty".to_owned()));
        }
        Self::build(
            base_url,
            Some(key),
            None,
            Duration::from_secs(DEFAULT_TIMEOUT_SECS),
        )
    }

    /// Creates an [`AuthClient`] initialized with an existing `xynthex_session` cookie value.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `base_url` is empty or `cookie` is empty or
    /// contains invalid HTTP header bytes, or [`Error::Http`] if the HTTP client fails.
    pub fn with_session_cookie(
        base_url: impl Into<String>,
        cookie: impl Into<String>,
    ) -> Result<Self> {
        let value = cookie.into();
        if value.is_empty() {
            return Err(Error::InvalidConfig("cookie must not be empty".to_owned()));
        }
        Self::build(
            base_url,
            None,
            Some(value),
            Duration::from_secs(DEFAULT_TIMEOUT_SECS),
        )
    }

    fn build(
        base_url: impl Into<String>,
        api_key: Option<String>,
        session_cookie: Option<String>,
        timeout: Duration,
    ) -> Result<Self> {
        let trimmed = base_url.into().trim_end_matches('/').to_owned();
        if trimmed.is_empty() {
            return Err(Error::InvalidConfig(
                "base_url must not be empty".to_owned(),
            ));
        }

        let api_key_header = match api_key {
            Some(key) => {
                let mut value = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| {
                    Error::InvalidConfig("invalid bearer api_key header characters".to_owned())
                })?;
                value.set_sensitive(true);
                Some(value)
            }
            None => None,
        };

        if let Some(ref cookie) = session_cookie {
            let _ = format_cookie_header(cookie)?;
        }

        let http = reqwest::Client::builder().timeout(timeout).build()?;

        Ok(Self {
            base_url: trimmed,
            http,
            api_key: api_key_header,
            session_cookie: Arc::new(RwLock::new(session_cookie)),
        })
    }

    /// Returns the normalized base URL configured on this client.
    #[must_use]
    #[inline]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Returns `true` if this client currently holds an in-memory `xynthex_session` cookie.
    #[must_use]
    pub async fn has_session_cookie(&self) -> bool {
        self.session_cookie.read().await.is_some()
    }

    /// Fetches `GET /auth/health` (public liveness check).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`], or [`Error::Json`].
    pub async fn health(&self) -> Result<Health> {
        let url = format!("{}/auth/health", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_json(resp).await
    }

    /// Fetches `GET /auth/config` (public sign-in capabilities and gateway endpoints).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`], or [`Error::Json`].
    pub async fn config(&self) -> Result<PublicConfig> {
        let url = format!("{}/auth/config", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_json(resp).await
    }

    /// Fetches `GET /auth/openapi.json` (public OpenAPI 3.1 document).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`], or [`Error::Json`].
    pub async fn openapi(&self) -> Result<Value> {
        let url = format!("{}/auth/openapi.json", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_json(resp).await
    }

    /// Creates a temporary 24-hour guest account via `POST /auth/guest` and stores
    /// the returned `xynthex_session` cookie in memory.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`] (for example `403` when guests are disabled),
    /// or [`Error::Json`].
    pub async fn create_guest(&self) -> Result<UserView> {
        let url = format!("{}/auth/guest", self.base_url);
        let resp = self.http.post(url).send().await?;
        let cookie_update = extract_session_cookie(&resp);
        let user: UserView = Self::parse_json(resp).await?;
        if let Some(update) = cookie_update {
            self.apply_cookie_update(update).await;
        }
        Ok(user)
    }

    /// Ends the current session via `POST /auth/logout` and clears the in-memory
    /// `xynthex_session` cookie.
    ///
    /// **Important**: logging out a temporary guest account deletes the guest account
    /// immediately and revokes all API keys minted under it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`] (on `500`, the cookie is retained), or
    /// [`Error::Json`].
    pub async fn logout(&self) -> Result<LoggedOut> {
        let url = format!("{}/auth/logout", self.base_url);
        let req = self.attach_session_only(self.http.post(url)).await?;
        let resp = req.send().await?;
        let out: LoggedOut = Self::parse_json(resp).await?;
        *self.session_cookie.write().await = None;
        Ok(out)
    }

    /// Fetches the authenticated user and trading account via `GET /auth/me`.
    ///
    /// Accepts either a session cookie or an `account`-scoped API key.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`] (`401`, `403`, `429`), or [`Error::Json`].
    pub async fn me(&self) -> Result<UserView> {
        let url = format!("{}/auth/me", self.base_url);
        let req = self.attach_auth(self.http.get(url)).await?;
        let resp = req.send().await?;
        Self::parse_json(resp).await
    }

    /// Updates account preferences (`role` and/or `cancel_on_disconnect`) via
    /// `PATCH /auth/account`.
    ///
    /// Accepts either a session cookie or an `account`-scoped API key.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`] (`400`, `401`, `403`, `415`, `429`), or
    /// [`Error::Json`].
    pub async fn update_account(&self, body: &UpdateAccountBody) -> Result<UserView> {
        let url = format!("{}/auth/account", self.base_url);
        let req = self.attach_auth(self.http.patch(url).json(body)).await?;
        let resp = req.send().await?;
        Self::parse_json(resp).await
    }

    /// Deposits test cash and/or base (XYZ) quanta into the trading account via
    /// `POST /auth/deposit`.
    ///
    /// Validates locally that `cash` and `base` are within `0..=MAX_DEPOSIT_QUANTA`
    /// and that at least one is positive before sending the HTTP request.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] on invalid deposit amounts, or [`Error::Http`],
    /// [`Error::Auth`] (`400`, `401`, `403`, `429`, `502`), or [`Error::Json`].
    pub async fn deposit(&self, body: &DepositBody) -> Result<DepositAccepted> {
        body.validate()?;
        let url = format!("{}/auth/deposit", self.base_url);
        let req = self.attach_auth(self.http.post(url).json(body)).await?;
        let resp = req.send().await?;
        Self::parse_json(resp).await
    }

    /// Lists the user's API keys via `GET /auth/api-keys`.
    ///
    /// Accepts either a session cookie or an `account`-scoped API key.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`] (`401`, `403`, `429`), or [`Error::Json`].
    pub async fn list_api_keys(&self) -> Result<ApiKeyList> {
        let url = format!("{}/auth/api-keys", self.base_url);
        let req = self.attach_auth(self.http.get(url)).await?;
        let resp = req.send().await?;
        Self::parse_json(resp).await
    }

    /// Mints a new Ed25519 API key via `POST /auth/api-keys`.
    ///
    /// Accepts either a session cookie or an `account`-scoped API key.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`] (`400`, `401`, `403`, `415`, `429`), or
    /// [`Error::Json`].
    pub async fn create_api_key(&self, body: &CreateApiKeyBody) -> Result<CreatedApiKey> {
        let url = format!("{}/auth/api-keys", self.base_url);
        let req = self.attach_auth(self.http.post(url).json(body)).await?;
        let resp = req.send().await?;
        Self::parse_json(resp).await
    }

    /// Revokes an API key by `id` via `DELETE /auth/api-keys/{id}`.
    ///
    /// When authenticating with the same API key being revoked, set `allow_self = true`
    /// to pass `?allow_self=true`; otherwise the server refuses with `409 Conflict`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `id` is empty or contains path-separator
    /// characters, or [`Error::Http`], [`Error::Auth`] (`401`, `403`, `404`, `409`, `429`),
    /// or [`Error::Json`].
    pub async fn revoke_api_key(&self, id: &str, allow_self: bool) -> Result<Revoked> {
        if id.is_empty() || id.contains('/') || id.contains('?') || id.contains('#') {
            return Err(Error::InvalidConfig(format!("invalid api key id: {id:?}")));
        }
        let url = format!("{}/auth/api-keys/{id}", self.base_url);
        let mut req = self.http.delete(url);
        if allow_self {
            req = req.query(&[("allow_self", "true")]);
        }
        let req = self.attach_auth(req).await?;
        let resp = req.send().await?;
        Self::parse_json(resp).await
    }

    /// Mints a short-lived (15-minute) web gateway bearer token via `POST /auth/gateway-token`.
    ///
    /// This endpoint requires a session cookie (`xynthex_session`); API keys are not accepted.
    /// For guest sessions, any refreshed `Set-Cookie: xynthex_session=...` header is stored.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Auth`] (`401`, `429`, `500`), or [`Error::Json`].
    pub async fn gateway_token(&self) -> Result<GatewayToken> {
        let url = format!("{}/auth/gateway-token", self.base_url);
        let req = self.attach_session_only(self.http.post(url)).await?;
        let resp = req.send().await?;
        let cookie_update = extract_session_cookie(&resp);
        let token: GatewayToken = Self::parse_json(resp).await?;
        if let Some(update) = cookie_update {
            self.apply_cookie_update(update).await;
        }
        Ok(token)
    }

    async fn attach_auth(
        &self,
        mut req: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder> {
        if let Some(ref auth) = self.api_key {
            req = req.header(AUTHORIZATION, auth.clone());
        }
        let cookie = self.session_cookie.read().await.clone();
        if let Some(value) = cookie {
            req = req.header(COOKIE, format_cookie_header(&value)?);
        }
        Ok(req)
    }

    async fn attach_session_only(
        &self,
        mut req: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder> {
        let cookie = self.session_cookie.read().await.clone();
        if let Some(value) = cookie {
            req = req.header(COOKIE, format_cookie_header(&value)?);
        }
        Ok(req)
    }

    async fn apply_cookie_update(&self, update: CookieUpdate) {
        let mut guard = self.session_cookie.write().await;
        match update {
            CookieUpdate::Set(value) => *guard = Some(value),
            CookieUpdate::Clear => *guard = None,
        }
    }

    async fn parse_json<T: serde::de::DeserializeOwned>(resp: reqwest::Response) -> Result<T> {
        let status = resp.status();
        let retry_after = resp
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let body = resp.text().await?;
        if !status.is_success() {
            let message = serde_json::from_str::<AuthErrorBody>(&body)
                .map(|e| e.error)
                .unwrap_or_else(|_| {
                    let snippet = truncate_utf8(&body, MAX_ERROR_BODY_SNIPPET_BYTES);
                    let trimmed = snippet.trim();
                    if trimmed.is_empty() {
                        status.canonical_reason().unwrap_or("http error").to_owned()
                    } else {
                        trimmed.to_owned()
                    }
                });
            return Err(Error::Auth {
                status: status.as_u16(),
                message,
                retry_after,
            });
        }
        let parsed = serde_json::from_str::<T>(&body)?;
        Ok(parsed)
    }
}

/// Options for [`bootstrap_guest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GuestBootstrapOptions {
    /// Optional trading role to apply via `PATCH /auth/account`.
    pub role: Option<AccountRole>,
    /// Optional cancel-on-disconnect preference to apply via `PATCH /auth/account`.
    pub cancel_on_disconnect: Option<bool>,
    /// Optional cash deposit in quanta (`0..=MAX_DEPOSIT_QUANTA`).
    pub cash: Option<i64>,
    /// Optional base (XYZ) deposit in quanta (`0..=MAX_DEPOSIT_QUANTA`).
    pub base: Option<i64>,
    /// Optional API key label (defaults to `"client-bootstrap"`).
    pub label: Option<String>,
    /// Optional API key TTL in days.
    pub ttl_days: Option<u64>,
    /// Optional API key scopes (defaults to `[KeyScope::Trade, KeyScope::Account]`).
    pub scopes: Option<Vec<KeyScope>>,
}

/// Bundle returned by [`bootstrap_guest`] containing the active guest [`AuthClient`],
/// account profile, minted API key, ready-to-use [`RestClient`], and [`ClientConfig`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GuestSession {
    /// Guest [`AuthClient`] holding the active `xynthex_session` cookie.
    /// Call `auth.logout().await` when done to delete the temporary guest account.
    pub auth: AuthClient,
    /// Guest account profile (reflecting any role or cancel-on-disconnect update).
    pub user: UserView,
    /// Newly minted Ed25519 API key (its secret token is redacted in `Debug` output).
    pub api_key: CreatedApiKey,
    /// Ready-to-use [`RestClient`] configured with the minted API key token.
    pub rest: RestClient,
    /// [`ClientConfig`] populated with `account_id`, `token`, and gateway endpoints
    /// for REST, WebSocket, FIX 4.4, SBE-OE, and SBE-MD.
    pub client_config: ClientConfig,
}

/// Creates a temporary guest account, applies optional preferences and deposit,
/// mints a scoped API key, and returns a ready-to-use [`GuestSession`].
///
/// Steps performed:
/// 1. `POST /auth/guest` to create the guest account and capture `xynthex_session`.
/// 2. Optional `PATCH /auth/account` if `role` or `cancel_on_disconnect` is specified.
/// 3. Optional `POST /auth/deposit` if `cash` or `base` is positive.
/// 4. `POST /auth/api-keys` (default label `"client-bootstrap"`, default scopes
///    `[KeyScope::Trade, KeyScope::Account]`).
/// 5. Constructs a [`RestClient`] and [`ClientConfig`] configured with the new key.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] on invalid base URL or deposit bounds, or any
/// [`Error::Http`], [`Error::Auth`], or [`Error::Json`] returned by `/auth/*`.
pub async fn bootstrap_guest(
    base_url: impl Into<String>,
    opts: &GuestBootstrapOptions,
) -> Result<GuestSession> {
    let base_url_str = base_url.into();
    let deposit_body = build_optional_deposit(opts.cash, opts.base)?;

    let auth = AuthClient::new(&base_url_str)?;
    let mut user = auth.create_guest().await?;

    if opts.role.is_some() || opts.cancel_on_disconnect.is_some() {
        let update = UpdateAccountBody {
            role: opts.role,
            cancel_on_disconnect: opts.cancel_on_disconnect,
        };
        user = auth.update_account(&update).await?;
    }

    if let Some(deposit) = deposit_body {
        let _ = auth.deposit(&deposit).await?;
    }

    let key_body = CreateApiKeyBody {
        label: opts
            .label
            .clone()
            .unwrap_or_else(|| DEFAULT_BOOTSTRAP_LABEL.to_owned()),
        role: opts.role,
        ttl_days: opts.ttl_days,
        scopes: Some(
            opts.scopes
                .clone()
                .unwrap_or_else(|| vec![KeyScope::Trade, KeyScope::Account]),
        ),
    };
    let api_key = auth.create_api_key(&key_body).await?;

    let client_config = build_client_config(auth.base_url(), &user, &api_key);
    let rest = RestClient::new(&client_config.rest_origin, Some(&api_key.token))?;

    Ok(GuestSession {
        auth,
        user,
        api_key,
        rest,
        client_config,
    })
}

fn build_optional_deposit(cash: Option<i64>, base: Option<i64>) -> Result<Option<DepositBody>> {
    if cash.is_none() && base.is_none() {
        return Ok(None);
    }
    let cash_val = cash.unwrap_or(0);
    let base_val = base.unwrap_or(0);
    if !(0..=MAX_DEPOSIT_QUANTA).contains(&cash_val) {
        return Err(Error::InvalidConfig(format!(
            "invalid cash deposit quanta {cash_val}: expected 0..={MAX_DEPOSIT_QUANTA}"
        )));
    }
    if !(0..=MAX_DEPOSIT_QUANTA).contains(&base_val) {
        return Err(Error::InvalidConfig(format!(
            "invalid base deposit quanta {base_val}: expected 0..={MAX_DEPOSIT_QUANTA}"
        )));
    }
    if cash_val == 0 && base_val == 0 {
        return Ok(None);
    }
    Ok(Some(DepositBody { cash, base }))
}

fn build_client_config(
    fallback_base_url: &str,
    user: &UserView,
    api_key: &CreatedApiKey,
) -> ClientConfig {
    let rest_origin = if api_key.endpoints.api_origin.is_empty() {
        fallback_base_url.to_owned()
    } else {
        api_key
            .endpoints
            .api_origin
            .trim_end_matches('/')
            .to_owned()
    };

    let ws_url = derive_ws_url(&rest_origin);

    let (fix_host, fix_port) = parse_host_port(&api_key.endpoints.fix_endpoint)
        .unwrap_or_else(|| (DEFAULT_HOST.to_owned(), DEFAULT_FIX_PORT));
    let sbe_oe_port =
        parse_host_port(&api_key.endpoints.sbe_oe_endpoint).map_or(DEFAULT_SBE_OE_PORT, |(_, p)| p);
    let sbe_md_port =
        parse_host_port(&api_key.endpoints.sbe_md_endpoint).map_or(DEFAULT_SBE_MD_PORT, |(_, p)| p);

    ClientConfig {
        rest_origin,
        ws_url,
        host: fix_host,
        fix_port,
        sbe_oe_port,
        sbe_md_port,
        account_id: Some(user.account_id),
        token: Some(api_key.token.clone()),
        timeout: Duration::from_secs(DEFAULT_TIMEOUT_SECS),
    }
}

fn derive_ws_url(rest_origin: &str) -> String {
    if let Some(rest) = rest_origin.strip_prefix("https://") {
        format!("wss://{rest}/ws")
    } else if let Some(rest) = rest_origin.strip_prefix("http://") {
        format!("ws://{rest}/ws")
    } else {
        DEFAULT_WS_URL.to_owned()
    }
}

fn parse_host_port(endpoint: &str) -> Option<(String, u16)> {
    let trimmed = endpoint.trim();
    let (host, port_str) = trimmed.rsplit_once(':')?;
    if host.is_empty() {
        return None;
    }
    let port = port_str.parse::<u16>().ok()?;
    Some((host.to_owned(), port))
}

#[derive(Debug, PartialEq, Eq)]
enum CookieUpdate {
    Set(String),
    Clear,
}

fn extract_session_cookie(resp: &reqwest::Response) -> Option<CookieUpdate> {
    let prefix = format!("{SESSION_COOKIE_NAME}=");
    let mut result = None;
    for raw in resp.headers().get_all(SET_COOKIE) {
        let Ok(header_str) = raw.to_str() else {
            continue;
        };
        let first_pair = header_str.split(';').next().map(str::trim).unwrap_or("");
        if let Some(value) = first_pair.strip_prefix(&prefix) {
            if value.is_empty() {
                result = Some(CookieUpdate::Clear);
            } else {
                result = Some(CookieUpdate::Set(value.to_owned()));
            }
        }
    }
    result
}

fn format_cookie_header(cookie: &str) -> Result<HeaderValue> {
    let mut value = HeaderValue::from_str(&format!("{SESSION_COOKIE_NAME}={cookie}"))
        .map_err(|_| Error::InvalidConfig("invalid session cookie header characters".to_owned()))?;
    value.set_sensitive(true);
    Ok(value)
}

fn truncate_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = 0;
    for (idx, ch) in input.char_indices() {
        let Some(next) = idx.checked_add(ch.len_utf8()) else {
            break;
        };
        if next > max_bytes {
            break;
        }
        end = next;
    }
    input.get(..end).unwrap_or("")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    struct MockResponse {
        status_line: &'static str,
        content_type: &'static str,
        extra_headers: Vec<(&'static str, &'static str)>,
        body: String,
    }

    impl MockResponse {
        fn json(status_line: &'static str, body: impl Into<String>) -> Self {
            Self {
                status_line,
                content_type: "application/json",
                extra_headers: Vec::new(),
                body: body.into(),
            }
        }

        fn with_header(mut self, name: &'static str, value: &'static str) -> Self {
            self.extra_headers.push((name, value));
            self
        }
    }

    async fn read_http_request(socket: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let mut expected_total: Option<usize> = None;
        loop {
            let n = socket.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if expected_total.is_none()
                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
            {
                let header_end = pos + 4;
                let headers = String::from_utf8_lossy(&buf[..header_end]);
                let content_len = headers
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        if k.eq_ignore_ascii_case("content-length") {
                            v.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                expected_total = Some(header_end + content_len);
            }
            if let Some(total) = expected_total
                && buf.len() >= total
            {
                break;
            }
        }
        String::from_utf8_lossy(&buf).into_owned()
    }

    async fn spawn_mock_sequence(
        responses: Vec<MockResponse>,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut captured = Vec::with_capacity(responses.len());
            for resp in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let req = read_http_request(&mut socket).await;
                captured.push(req);

                let mut raw = format!(
                    "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                    resp.status_line,
                    resp.content_type,
                    resp.body.len()
                );
                for (name, value) in resp.extra_headers {
                    raw.push_str(&format!("{name}: {value}\r\n"));
                }
                raw.push_str("\r\n");
                raw.push_str(&resp.body);
                socket.write_all(raw.as_bytes()).await.unwrap();
                let _ = socket.shutdown().await;
            }
            captured
        });
        (format!("http://{addr}"), handle)
    }

    fn sample_user_json(role: &str, cod: bool) -> String {
        format!(
            r#"{{"id":"usr-1","accountId":100001,"senderCompId":"ACC100001","kind":"guest","email":null,"displayName":"Guest 100001","role":"{role}","cancelOnDisconnect":{cod},"isAdmin":false,"expiresAt":1800000000}}"#
        )
    }

    fn sample_created_key_json(capped: bool) -> String {
        format!(
            r#"{{"key":{{"id":"key-1","user_id":"usr-1","label":"bot-1","prefix":"xy_","suffix":"9z8y","role":"market_maker","scopes":["trade","account"],"expires_at":1800000000,"revoked_at":null,"created_at":1799900000}},"token":"secret-ed25519-token-xyz","senderCompId":"ACC100001","endpoints":{{"api_origin":"","fix_endpoint":"xynthex.quantstratum.com:9878","sbe_oe_endpoint":"xynthex.quantstratum.com:9879","sbe_md_endpoint":"xynthex.quantstratum.com:9880"}},"capped":{capped}}}"#
        )
    }

    #[tokio::test]
    async fn public_endpoints_health_config_and_openapi() {
        let (base, handle) = spawn_mock_sequence(vec![
            MockResponse::json("200 OK", r#"{"status":"ok"}"#),
            MockResponse::json(
                "200 OK",
                r#"{"googleEnabled":true,"guestEnabled":true,"apiOrigin":"","fixEndpoint":"xynthex.quantstratum.com:9878","sbeOeEndpoint":"xynthex.quantstratum.com:9879","sbeMdEndpoint":"xynthex.quantstratum.com:9880"}"#,
            ),
            MockResponse::json(
                "200 OK",
                r#"{"openapi":"3.1.0","info":{"title":"Xynthex account API","version":"1.2.60"}}"#,
            ),
        ])
        .await;

        let client = AuthClient::new(base).unwrap();
        let health = client.health().await.unwrap();
        assert_eq!(health.status, "ok");

        let cfg = client.config().await.unwrap();
        assert!(cfg.google_enabled);
        assert!(cfg.guest_enabled);
        assert_eq!(cfg.fix_endpoint, "xynthex.quantstratum.com:9878");
        assert_eq!(cfg.sbe_oe_endpoint, "xynthex.quantstratum.com:9879");
        assert_eq!(cfg.sbe_md_endpoint, "xynthex.quantstratum.com:9880");

        let spec = client.openapi().await.unwrap();
        assert_eq!(spec["openapi"], "3.1.0");
        assert_eq!(spec["info"]["version"], "1.2.60");

        let reqs = handle.await.unwrap();
        assert!(reqs[0].starts_with("GET /auth/health "));
        assert!(reqs[1].starts_with("GET /auth/config "));
        assert!(reqs[2].starts_with("GET /auth/openapi.json "));
    }

    #[tokio::test]
    async fn session_cookie_capture_refresh_and_clear_on_logout() {
        let (base, handle) = spawn_mock_sequence(vec![
            MockResponse::json("201 Created", sample_user_json("retail", true)).with_header(
                "Set-Cookie",
                "xynthex_session=sess-initial-123; HttpOnly; SameSite=Lax; Path=/",
            ),
            MockResponse::json("200 OK", sample_user_json("retail", true)),
            MockResponse::json(
                "200 OK",
                r#"{"token":"gw-short-lived-secret","accountId":100001,"senderCompId":"ACC100001","expiresAt":1800000900}"#,
            )
            .with_header(
                "Set-Cookie",
                "xynthex_session=sess-refreshed-456; HttpOnly; Max-Age=86400; Path=/",
            ),
            MockResponse::json("200 OK", r#"{"ok":true}"#).with_header(
                "Set-Cookie",
                "xynthex_session=; HttpOnly; Max-Age=0; Path=/",
            ),
        ])
        .await;

        let client = AuthClient::new(base).unwrap();
        assert!(!client.has_session_cookie().await);

        let guest = client.create_guest().await.unwrap();
        assert_eq!(guest.account_id, 100_001);
        assert_eq!(guest.kind, UserKind::Guest);
        assert!(client.has_session_cookie().await);

        let me = client.me().await.unwrap();
        assert_eq!(me.sender_comp_id, "ACC100001");

        let gw = client.gateway_token().await.unwrap();
        assert_eq!(gw.account_id, 100_001);
        assert_eq!(gw.expires_at, 1_800_000_900);
        let gw_debug = format!("{gw:?}");
        assert!(!gw_debug.contains("gw-short-lived-secret"));
        assert!(gw_debug.contains("<redacted>"));

        let out = client.logout().await.unwrap();
        assert!(out.ok);
        assert!(!client.has_session_cookie().await);

        let reqs = handle.await.unwrap();
        assert!(reqs[0].starts_with("POST /auth/guest "));
        assert!(
            reqs[1]
                .to_ascii_lowercase()
                .contains("cookie: xynthex_session=sess-initial-123")
        );
        assert!(
            reqs[2]
                .to_ascii_lowercase()
                .contains("cookie: xynthex_session=sess-initial-123")
        );
        assert!(
            reqs[3]
                .to_ascii_lowercase()
                .contains("cookie: xynthex_session=sess-refreshed-456")
        );
    }

    #[tokio::test]
    async fn api_key_crud_wire_casing_and_capped_flag() {
        let list_body = r#"{"keys":[{"id":"key-legacy","user_id":"usr-1","label":"legacy","prefix":"xy_","suffix":"","role":"retail","expires_at":1800000000,"revoked_at":null,"created_at":1799000000},{"id":"key-1","user_id":"usr-1","label":"bot-1","prefix":"xy_","suffix":"9z8y","role":"market_maker","scopes":["trade","account"],"expires_at":1800000000,"revoked_at":null,"created_at":1799900000}]}"#;
        let (base, handle) = spawn_mock_sequence(vec![
            MockResponse::json("200 OK", sample_user_json("market_maker", false)),
            MockResponse::json(
                "200 OK",
                r#"{"accepted":true,"accountId":100001,"cash":5000000000,"base":1000}"#,
            ),
            MockResponse::json("201 Created", sample_created_key_json(true)),
            MockResponse::json("200 OK", list_body),
            MockResponse::json("200 OK", r#"{"revoked":true}"#),
        ])
        .await;

        let client = AuthClient::with_api_key(base, "my-account-scoped-key").unwrap();

        let updated = client
            .update_account(&UpdateAccountBody {
                role: Some(AccountRole::MarketMaker),
                cancel_on_disconnect: Some(false),
            })
            .await
            .unwrap();
        assert_eq!(updated.role, AccountRole::MarketMaker);
        assert!(!updated.cancel_on_disconnect);

        let dep = client
            .deposit(&DepositBody {
                cash: Some(5_000_000_000),
                base: Some(1_000),
            })
            .await
            .unwrap();
        assert!(dep.accepted);
        assert_eq!(dep.account_id, 100_001);
        assert_eq!(dep.cash, 5_000_000_000);
        assert_eq!(dep.base, 1_000);

        let created = client
            .create_api_key(&CreateApiKeyBody {
                label: "bot-1".to_owned(),
                role: Some(AccountRole::MarketMaker),
                ttl_days: Some(999),
                scopes: Some(vec![KeyScope::Trade, KeyScope::Account]),
            })
            .await
            .unwrap();
        assert!(created.capped);
        assert_eq!(created.key.user_id, "usr-1");
        assert_eq!(
            created.endpoints.fix_endpoint,
            "xynthex.quantstratum.com:9878"
        );
        assert_eq!(created.sender_comp_id, "ACC100001");

        let listed = client.list_api_keys().await.unwrap();
        assert_eq!(listed.keys.len(), 2);
        // Omitted `scopes` defaults to `[KeyScope::Trade]`
        assert_eq!(listed.keys[0].scopes, vec![KeyScope::Trade]);
        assert_eq!(
            listed.keys[1].scopes,
            vec![KeyScope::Trade, KeyScope::Account]
        );

        let revoked = client.revoke_api_key("key-1", true).await.unwrap();
        assert!(revoked.revoked);

        let reqs = handle.await.unwrap();
        // Verify Bearer header and snake_case JSON payloads
        assert!(
            reqs[0]
                .to_ascii_lowercase()
                .contains("authorization: bearer my-account-scoped-key")
        );
        assert!(reqs[0].contains(r#""role":"market_maker""#));
        assert!(reqs[0].contains(r#""cancel_on_disconnect":false"#));
        assert!(reqs[1].contains(r#""cash":5000000000"#));
        assert!(reqs[1].contains(r#""base":1000"#));
        assert!(reqs[2].contains(r#""ttl_days":999"#));
        assert!(reqs[2].contains(r#""scopes":["trade","account"]"#));
        assert!(reqs[4].starts_with("DELETE /auth/api-keys/key-1?allow_self=true "));
    }

    #[tokio::test]
    async fn error_handling_409_403_400_429_and_non_json_502() {
        let (base, _handle) = spawn_mock_sequence(vec![
            MockResponse::json(
                "409 Conflict",
                r#"{"error":"this request is authenticated with that key; pass allow_self=true to revoke it"}"#,
            ),
            MockResponse::json(
                "403 Forbidden",
                r#"{"error":"api key lacks the account scope"}"#,
            ),
            MockResponse::json("400 Bad Request", r#"{"error":"deposit must be positive"}"#),
            MockResponse::json("429 Too Many Requests", r#"{"error":"rate limited"}"#)
                .with_header("Retry-After", "42"),
            MockResponse {
                status_line: "502 Bad Gateway",
                content_type: "text/html",
                extra_headers: Vec::new(),
                body: "<html><body><h1>502 Bad Gateway</h1><p>nginx</p></body></html>".to_owned(),
            },
        ])
        .await;

        let client = AuthClient::with_api_key(base, "some-key").unwrap();

        let err_409 = client.revoke_api_key("key-self", false).await.unwrap_err();
        match err_409 {
            Error::Auth {
                status,
                message,
                retry_after,
            } => {
                assert_eq!(status, 409);
                assert!(message.contains("allow_self=true"));
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Auth 409, got {other:?}"),
        }

        let err_403 = client.me().await.unwrap_err();
        match err_403 {
            Error::Auth {
                status,
                message,
                retry_after,
            } => {
                assert_eq!(status, 403);
                assert_eq!(message, "api key lacks the account scope");
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Auth 403, got {other:?}"),
        }

        let err_400 = client
            .deposit(&DepositBody {
                cash: Some(1),
                base: None,
            })
            .await
            .unwrap_err();
        match err_400 {
            Error::Auth {
                status, message, ..
            } => {
                assert_eq!(status, 400);
                assert_eq!(message, "deposit must be positive");
            }
            other => panic!("expected Error::Auth 400, got {other:?}"),
        }

        let err_429 = client.list_api_keys().await.unwrap_err();
        match err_429 {
            Error::Auth {
                status,
                message,
                retry_after,
            } => {
                assert_eq!(status, 429);
                assert_eq!(message, "rate limited");
                assert_eq!(retry_after, Some(42));
            }
            other => panic!("expected Error::Auth 429, got {other:?}"),
        }

        let err_502 = client.health().await.unwrap_err();
        match err_502 {
            Error::Auth {
                status,
                message,
                retry_after,
            } => {
                assert_eq!(status, 502);
                assert!(message.contains("502 Bad Gateway"));
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Auth 502, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn client_side_deposit_validation_rejects_invalid_amounts_before_network() {
        let client = AuthClient::new("http://127.0.0.1:1").unwrap();

        for invalid in [
            DepositBody {
                cash: None,
                base: None,
            },
            DepositBody {
                cash: Some(0),
                base: Some(0),
            },
            DepositBody {
                cash: Some(-1),
                base: Some(10),
            },
            DepositBody {
                cash: Some(10),
                base: Some(-5),
            },
            DepositBody {
                cash: Some(MAX_DEPOSIT_QUANTA + 1),
                base: None,
            },
            DepositBody {
                cash: None,
                base: Some(MAX_DEPOSIT_QUANTA + 1),
            },
        ] {
            let err = client.deposit(&invalid).await.unwrap_err();
            assert!(
                matches!(err, Error::InvalidConfig(_)),
                "expected InvalidConfig for {invalid:?}, got {err:?}"
            );
        }

        // Exact boundary 10^15 passes local validation
        assert!(
            DepositBody {
                cash: Some(MAX_DEPOSIT_QUANTA),
                base: Some(0),
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn debug_redacts_tokens_and_cookies() {
        let auth_key =
            AuthClient::with_api_key("https://example.com", "super-secret-api-key").unwrap();
        let rendered_key = format!("{auth_key:?}");
        assert!(!rendered_key.contains("super-secret-api-key"));
        assert!(rendered_key.contains("<redacted>"));

        let auth_cookie =
            AuthClient::with_session_cookie("https://example.com", "super-secret-cookie").unwrap();
        let rendered_cookie = format!("{auth_cookie:?}");
        assert!(!rendered_cookie.contains("super-secret-cookie"));
        assert!(rendered_cookie.contains("<redacted>"));

        let created: CreatedApiKey = serde_json::from_str(&sample_created_key_json(false)).unwrap();
        let rendered_created = format!("{created:?}");
        assert!(!rendered_created.contains("secret-ed25519-token-xyz"));
        assert!(rendered_created.contains("<redacted>"));

        let gw = GatewayToken {
            token: "secret-gateway-jwt".to_owned(),
            account_id: 42,
            sender_comp_id: "ACC42".to_owned(),
            expires_at: 1_800_000_000,
        };
        let rendered_gw = format!("{gw:?}");
        assert!(!rendered_gw.contains("secret-gateway-jwt"));
        assert!(rendered_gw.contains("<redacted>"));
    }

    #[tokio::test]
    async fn bootstrap_guest_chains_guest_update_deposit_and_api_key() {
        let (base, handle) = spawn_mock_sequence(vec![
            MockResponse::json("201 Created", sample_user_json("retail", true)).with_header(
                "Set-Cookie",
                "xynthex_session=boot-sess-999; HttpOnly; SameSite=Lax",
            ),
            MockResponse::json("200 OK", sample_user_json("market_maker", false)),
            MockResponse::json(
                "200 OK",
                r#"{"accepted":true,"accountId":100001,"cash":10000000000,"base":0}"#,
            ),
            MockResponse::json("201 Created", sample_created_key_json(true)),
        ])
        .await;

        let session = bootstrap_guest(
            &base,
            &GuestBootstrapOptions {
                role: Some(AccountRole::MarketMaker),
                cancel_on_disconnect: Some(false),
                cash: Some(10_000_000_000),
                base: None,
                label: Some("ci-smoke".to_owned()),
                ttl_days: Some(7),
                scopes: None,
            },
        )
        .await
        .unwrap();

        assert!(session.auth.has_session_cookie().await);
        assert_eq!(session.user.account_id, 100_001);
        assert_eq!(session.user.role, AccountRole::MarketMaker);
        assert!(!session.user.cancel_on_disconnect);
        assert!(session.api_key.capped);
        assert_eq!(session.client_config.account_id, Some(100_001));
        assert_eq!(
            session.client_config.token.as_deref(),
            Some("secret-ed25519-token-xyz")
        );
        assert_eq!(session.client_config.rest_origin, base);
        assert_eq!(session.client_config.host, "xynthex.quantstratum.com");
        assert_eq!(session.client_config.fix_port, 9878);
        assert_eq!(session.client_config.sbe_oe_port, 9879);
        assert_eq!(session.client_config.sbe_md_port, 9880);

        let session_debug = format!("{session:?}");
        assert!(!session_debug.contains("secret-ed25519-token-xyz"));
        assert!(!session_debug.contains("boot-sess-999"));

        let reqs = handle.await.unwrap();
        assert_eq!(reqs.len(), 4);
        assert!(reqs[0].starts_with("POST /auth/guest "));
        assert!(reqs[1].starts_with("PATCH /auth/account "));
        assert!(reqs[2].starts_with("POST /auth/deposit "));
        assert!(reqs[3].starts_with("POST /auth/api-keys "));
        assert!(reqs[3].contains(r#""label":"ci-smoke""#));
        assert!(reqs[3].contains(r#""scopes":["trade","account"]"#));
    }
}
