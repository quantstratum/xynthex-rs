// SPDX-License-Identifier: MIT

//! Typed error definitions for `xynthex-rs`.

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

    /// HTTP error response returned by the Xynthex REST gateway.
    #[error("api error (status {status}): {reason}")]
    Api {
        /// HTTP status code.
        status: u16,
        /// Server reason string or response body.
        reason: String,
    },

    /// HTTP error response returned by the Xynthex account and auth API (`/auth/*`).
    #[error("auth error (status {status}): {message}")]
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
    #[error("fixp session error (code {code}): {reason}")]
    FixpReject {
        /// FIXP reject or terminate code.
        code: u8,
        /// Server-supplied reason string.
        reason: String,
    },

    /// SBE market data logon or subscription rejection.
    #[error("sbe market data reject (reason code {reason})")]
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
