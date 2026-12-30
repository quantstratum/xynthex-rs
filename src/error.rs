// SPDX-License-Identifier: MIT

//! Typed error definitions for `xynthex-rs`.

use std::time::Duration;

use thiserror::Error;

/// Convenience result alias using [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// All errors returned by `xynthex-rs` clients and wire codecs.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    /// Underlying I/O error.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),

    /// TLS configuration or DNS server name error.
    #[error("tls error: {0}")]
    Tls(String),

    /// HTTP transport error from `reqwest`.
    #[error("http transport error: {0}")]
    Http(#[from] reqwest::Error),

    /// Error response returned by the Xynthex REST gateway or WebSocket handshake.
    #[error("{}", format_api_error(*status, reason, text.as_deref()))]
    #[non_exhaustive]
    Api {
        /// HTTP status code, or `401` for WebSocket `NotAuthorized` handshake
        /// refusals and `0` for other WebSocket errors where no HTTP status was sent.
        status: u16,
        /// Server reason string (for example `"NotAuthorized"` or `"NotAuthorized:expired"`)
        /// or raw response body if the payload is not structured JSON.
        reason: String,
        /// Optional extra detail text (for example from `reports[0].text` on REST
        /// or `detail`/`param` on a WebSocket error frame).
        text: Option<String>,
        /// Optional numeric book rejection sub-code (for example from `reports[0].subCode`).
        sub_code: Option<u16>,
        /// Optional `Retry-After` delay in seconds parsed from a REST `429 Too Many Requests`
        /// response header. Always `None` for non-`429` HTTP responses, WebSocket errors, or
        /// when the header is absent or not a whole non-negative integer.
        retry_after: Option<u64>,
    },

    /// HTTP error response returned by the Xynthex account and auth API (`/auth/*`).
    #[error("auth error (status {status}): {message}")]
    #[non_exhaustive]
    Auth {
        /// HTTP status code.
        status: u16,
        /// Server error message (`{"error": "..."}`) or bounded response body snippet.
        message: String,
        /// Optional `Retry-After` delay in seconds (for example on `429 Too Many Requests`).
        retry_after: Option<u64>,
    },

    /// JSON serialization or deserialization error.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    /// WebSocket transport error.
    #[error("websocket error: {0}")]
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),

    /// Remote peer closed the connection unexpectedly.
    #[error("connection closed by peer")]
    ConnectionClosed,

    /// Unread WebSocket message queue reached its configured limit and the connection was closed.
    #[error("websocket slow consumer: unread message queue exceeded limit ({limit})")]
    #[non_exhaustive]
    SlowConsumer {
        /// Configured maximum number of unread messages.
        limit: usize,
    },

    /// No message or heartbeat arrived from the server within the session liveness limit
    /// and the session was closed.
    #[error("heartbeat timeout: no data arrived from server for {limit_ms} ms")]
    #[non_exhaustive]
    HeartbeatTimeout {
        /// Liveness limit in milliseconds (three heartbeat or keepalive intervals).
        limit_ms: u64,
    },

    /// Connecting to the server or completing the initial session handshake timed out.
    #[error("{}", format_connect_timeout(*timeout, stage))]
    #[non_exhaustive]
    ConnectTimeout {
        /// Configured connect/handshake timeout duration.
        timeout: Duration,
        /// Handshake stage that did not complete before the deadline (for example
        /// `"tcp"`, `"tls"`, `"fixp-negotiate"`, `"fixp-establish"`, `"sbe-md-logon"`,
        /// `"ws-upgrade"`, `"ws-welcome"`, or `"fix-logon"`).
        stage: &'static str,
    },

    /// Operation timed out.
    #[error("operation timed out")]
    Timeout,

    /// Invalid configuration or URL.
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),

    /// FIX 4.4 wire framing, checksum, or field error.
    #[error("fix protocol error: {0}")]
    FixProtocol(String),

    /// SBE framing, header, buffer bounds, or template error.
    #[error("sbe codec error: {0}")]
    SbeCodec(String),

    /// FIXP session handshake or lifecycle rejection.
    #[error("{}", format_fixp_reject(step, *code, *code_name, reason))]
    #[non_exhaustive]
    FixpReject {
        /// FIXP handshake step that was rejected (for example `"Negotiate"` or `"Establish"`).
        step: &'static str,
        /// FIXP reject or terminate code.
        code: u8,
        /// Named FIXP enumeration variant for `code`, if known.
        code_name: Option<&'static str>,
        /// Server-supplied reason string.
        reason: String,
    },

    /// SBE market data logon or subscription rejection.
    #[error("sbe market data reject (reason code {reason})")]
    #[non_exhaustive]
    SbeMdReject {
        /// Numeric S1 or gateway reject code.
        reason: u16,
    },

    /// Checked integer arithmetic overflow or length conversion failure.
    #[error("arithmetic overflow: {0}")]
    Overflow(&'static str),
}

impl From<tokio_tungstenite::tungstenite::Error> for Error {
    fn from(value: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(value))
    }
}

fn format_api_error(status: u16, reason: &str, text: Option<&str>) -> String {
    match text {
        Some(t) if !t.is_empty() => format!("api error (status {status}): {reason} ({t})"),
        _ => format!("api error (status {status}): {reason}"),
    }
}

fn format_connect_timeout(timeout: Duration, stage: &str) -> String {
    format!(
        "connect timeout during {stage} after {} ms",
        timeout.as_millis()
    )
}

fn format_fixp_reject(step: &str, code: u8, code_name: Option<&str>, reason: &str) -> String {
    let detail = match code_name {
        Some(name) => format!("{name}, code {code}"),
        None => format!("code {code}"),
    };
    if reason.is_empty() {
        format!("fixp {step} rejected ({detail})")
    } else {
        format!("fixp {step} rejected ({detail}): {reason}")
    }
}
