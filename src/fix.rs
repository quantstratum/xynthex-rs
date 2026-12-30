// SPDX-License-Identifier: MIT

//! Async FIX 4.4 client over TLS (`xynthex.quantstratum.com:9878`) and
//! SOH-delimited FIX 4.4 encoder/decoder.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::client::TlsStream;

use crate::error::{Error, Result};
use crate::types::{
    DEFAULT_CONNECT_TIMEOUT, ExecInst, FixOrdType, Lots, MassCancelScope, PositionSide, Side, Tif,
    TriggerSource, connect_tls_with_deadline, read_frame_with_deadline, read_frame_with_liveness,
};

/// FIX 4.4 BeginString value (`8=FIX.4.4`).
pub const FIX_BEGIN_STRING: &str = "FIX.4.4";

/// Xynthex TargetCompID (`56=XYNTHEX`).
pub const FIX_TARGET_COMP_ID: &str = "XYNTHEX";

/// ASCII Start-Of-Header delimiter (`0x01`).
pub const SOH: u8 = 0x01;

/// Default FIX 4.4 heartbeat interval in seconds used before logon negotiation.
pub const DEFAULT_FIX_HEARTBEAT_SECS: u64 = 30;

const FIX_LIVENESS_MULTIPLIER: u64 = 3;

/// Parsed FIX 4.4 message type (`MsgType`, tag 35).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FixMsgType {
    /// `0`: Heartbeat.
    Heartbeat,
    /// `1`: TestRequest.
    TestRequest,
    /// `2`: ResendRequest.
    ResendRequest,
    /// `3`: Session-level Reject.
    Reject,
    /// `4`: SequenceReset.
    SequenceReset,
    /// `5`: Logout.
    Logout,
    /// `A`: Logon.
    Logon,
    /// `8`: ExecutionReport.
    ExecutionReport,
    /// `9`: OrderCancelReject.
    OrderCancelReject,
    /// `r`: OrderMassCancelReport.
    OrderMassCancelReport,
    /// `j`: BusinessMessageReject.
    BusinessMessageReject,
    /// `y`: SecurityList.
    SecurityList,
    /// `f`: SecurityStatus.
    SecurityStatus,
    /// `U2`: AccountReportStatus.
    AccountReportStatus,
    /// `U3`: LiquidationReport.
    LiquidationReport,
    /// Any other message type string.
    Other(String),
}

impl FixMsgType {
    /// Parses a tag 35 `MsgType` string into [`FixMsgType`].
    #[must_use]
    pub fn parse(s: &str) -> Self {
        match s {
            "0" => Self::Heartbeat,
            "1" => Self::TestRequest,
            "2" => Self::ResendRequest,
            "3" => Self::Reject,
            "4" => Self::SequenceReset,
            "5" => Self::Logout,
            "A" => Self::Logon,
            "8" => Self::ExecutionReport,
            "9" => Self::OrderCancelReject,
            "r" => Self::OrderMassCancelReport,
            "j" => Self::BusinessMessageReject,
            "y" => Self::SecurityList,
            "f" => Self::SecurityStatus,
            "U2" => Self::AccountReportStatus,
            "U3" => Self::LiquidationReport,
            other => Self::Other(other.to_owned()),
        }
    }
}

/// A decoded FIX 4.4 message with ordered `(tag, value)` fields.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FixMessage {
    /// Parsed `MsgType (35)`.
    pub msg_type: FixMsgType,
    /// Parsed `MsgSeqNum (34)`.
    pub seq_num: u64,
    /// All tag-value pairs in wire order.
    pub fields: Vec<(u32, String)>,
}

impl FixMessage {
    /// Returns the first value matching `tag`, if present.
    #[must_use]
    pub fn get(&self, tag: u32) -> Option<&str> {
        self.fields
            .iter()
            .find(|(t, _)| *t == tag)
            .map(|(_, v)| v.as_str())
    }

    /// Returns all values matching `tag` in wire order (useful for repeating groups).
    #[must_use]
    pub fn get_all(&self, tag: u32) -> Vec<&str> {
        self.fields
            .iter()
            .filter(|(t, _)| *t == tag)
            .map(|(_, v)| v.as_str())
            .collect()
    }

    /// Returns the raw `PositionEffect (77)` tag value (`"O"` or `"C"`), if present.
    #[must_use]
    #[inline]
    pub fn position_effect(&self) -> Option<&str> {
        self.get(77)
    }

    /// Derives the hedge-mode [`PositionSide`] from `Side (54)` and `PositionEffect (77)`.
    ///
    /// Returns `None` when tag `54` or tag `77` is absent or unrecognized.
    #[must_use]
    pub fn position_side(&self) -> Option<PositionSide> {
        let side = match self.get(54)? {
            "1" => Side::Buy,
            "2" => Side::Sell,
            _ => return None,
        };
        let effect = self.get(77)?;
        PositionSide::from_fix_side_and_effect(side, effect)
    }

    /// Returns the iceberg visible quantity from `MaxFloor (111)` in lots, if present and valid.
    #[must_use]
    #[inline]
    pub fn max_floor(&self) -> Option<Lots> {
        self.get(111)?.parse::<u64>().ok().map(Lots)
    }
}

/// Formats the current UTC wall-clock time as FIX `YYYYMMDD-HH:MM:SS.sss`.
#[must_use]
pub fn utc_timestamp_now() -> String {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format_utc_timestamp(dur.as_secs(), dur.subsec_millis())
}

/// Formats Unix seconds and milliseconds as FIX `YYYYMMDD-HH:MM:SS.sss`.
#[must_use]
pub fn format_utc_timestamp(unix_secs: u64, millis: u32) -> String {
    let days = unix_secs / 86_400;
    let secs_of_day = unix_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}{month:02}{day:02}-{hour:02}:{minute:02}:{second:02}.{:03}",
        millis % 1_000
    )
}

/// Howard Hinnant's civil-from-days algorithm for non-negative Unix days.
#[must_use]
const fn civil_from_days(days_since_epoch: u64) -> (u64, u64, u64) {
    let z = days_since_epoch + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year, m, d)
}

/// Computes the FIX 4.4 modulo-256 checksum over `bytes`.
#[must_use]
pub fn compute_checksum(bytes: &[u8]) -> u8 {
    let mut sum: u32 = 0;
    for &b in bytes {
        sum = sum.wrapping_add(u32::from(b));
    }
    (sum & 0xFF) as u8
}

/// Encodes a complete FIX 4.4 frame with `8=FIX.4.4`, `9=<BodyLength>`, standard
/// header tags (`35`, `34`, `49`, `52`, `56`), custom body fields, and `10=<CheckSum>`.
#[must_use]
pub fn encode_message(
    msg_type: &str,
    seq_num: u64,
    sender_comp_id: &str,
    target_comp_id: &str,
    sending_time: &str,
    body_fields: &[(u32, String)],
) -> Vec<u8> {
    let mut body = Vec::with_capacity(256);
    append_field(&mut body, 35, msg_type);
    append_field(&mut body, 34, &seq_num.to_string());
    append_field(&mut body, 49, sender_comp_id);
    append_field(&mut body, 52, sending_time);
    append_field(&mut body, 56, target_comp_id);
    for (tag, val) in body_fields {
        append_field(&mut body, *tag, val);
    }

    let mut frame = Vec::with_capacity(body.len().saturating_add(40));
    append_field(&mut frame, 8, FIX_BEGIN_STRING);
    append_field(&mut frame, 9, &body.len().to_string());
    frame.extend_from_slice(&body);

    let csum = compute_checksum(&frame);
    append_field(&mut frame, 10, &format!("{csum:03}"));
    frame
}

fn append_field(buf: &mut Vec<u8>, tag: u32, value: &str) {
    buf.extend_from_slice(tag.to_string().as_bytes());
    buf.push(b'=');
    buf.extend_from_slice(value.as_bytes());
    buf.push(SOH);
}

/// Decodes and validates a single FIX 4.4 message frame (BeginString, BodyLength, CheckSum).
///
/// # Errors
///
/// Returns [`Error::FixProtocol`] if framing, UTF-8, `BodyLength (9)`, `CheckSum (10)`,
/// `MsgType (35)`, or `MsgSeqNum (34)` is invalid.
pub fn decode_message(raw: &[u8]) -> Result<FixMessage> {
    let text = std::str::from_utf8(raw)
        .map_err(|e| Error::FixProtocol(format!("invalid utf-8 in fix frame: {e}")))?;

    let csum_marker = "\x0110=";
    let csum_pos = text
        .rfind(csum_marker)
        .ok_or_else(|| Error::FixProtocol("missing trailer checksum tag 10".to_owned()))?;
    let body_end_incl_soh = csum_pos
        .checked_add(1)
        .ok_or(Error::Overflow("fix checksum position"))?;
    let checksum_slice = raw
        .get(..body_end_incl_soh)
        .ok_or_else(|| Error::FixProtocol("truncated frame before checksum".to_owned()))?;
    let expected_csum = compute_checksum(checksum_slice);

    let mut fields = Vec::new();
    for part in text.split(char::from(SOH)) {
        if part.is_empty() {
            continue;
        }
        let (tag_str, val_str) = part
            .split_once('=')
            .ok_or_else(|| Error::FixProtocol(format!("malformed fix field: {part}")))?;
        let tag = tag_str
            .parse::<u32>()
            .map_err(|_| Error::FixProtocol(format!("invalid numeric tag: {tag_str}")))?;
        fields.push((tag, val_str.to_owned()));
    }

    let first = fields
        .first()
        .ok_or_else(|| Error::FixProtocol("empty fix message".to_owned()))?;
    if first.0 != 8 || first.1 != FIX_BEGIN_STRING {
        return Err(Error::FixProtocol(format!(
            "invalid BeginString: tag {} = {}",
            first.0, first.1
        )));
    }

    let second = fields
        .get(1)
        .ok_or_else(|| Error::FixProtocol("missing BodyLength tag 9".to_owned()))?;
    if second.0 != 9 {
        return Err(Error::FixProtocol(format!(
            "expected tag 9 second, got {}",
            second.0
        )));
    }
    let declared_len: usize = second
        .1
        .parse()
        .map_err(|_| Error::FixProtocol(format!("invalid BodyLength: {}", second.1)))?;

    let prefix_end = text
        .find("\x019=")
        .and_then(|p| {
            let after_9 = text.get(p.checked_add(1)?..)?;
            let soh_rel = after_9.find(char::from(SOH))?;
            p.checked_add(1)?.checked_add(soh_rel)?.checked_add(1)
        })
        .ok_or_else(|| Error::FixProtocol("malformed tag 9 prefix".to_owned()))?;
    let actual_len = body_end_incl_soh
        .checked_sub(prefix_end)
        .ok_or_else(|| Error::FixProtocol("invalid body boundaries".to_owned()))?;
    if actual_len != declared_len {
        return Err(Error::FixProtocol(format!(
            "body length mismatch: declared {declared_len}, actual {actual_len}"
        )));
    }

    let last = fields
        .last()
        .ok_or_else(|| Error::FixProtocol("missing trailer".to_owned()))?;
    if last.0 != 10 {
        return Err(Error::FixProtocol(format!(
            "expected tag 10 last, got {}",
            last.0
        )));
    }
    let got_csum: u8 = last
        .1
        .parse()
        .map_err(|_| Error::FixProtocol(format!("invalid checksum value: {}", last.1)))?;
    if got_csum != expected_csum {
        return Err(Error::FixProtocol(format!(
            "checksum mismatch: expected {expected_csum:03}, got {got_csum:03}"
        )));
    }

    let msg_type_str = fields
        .iter()
        .find(|(t, _)| *t == 35)
        .map(|(_, v)| v.as_str())
        .ok_or_else(|| Error::FixProtocol("missing MsgType tag 35".to_owned()))?;
    let seq_num = fields
        .iter()
        .find(|(t, _)| *t == 34)
        .map(|(_, v)| v.as_str())
        .ok_or_else(|| Error::FixProtocol("missing MsgSeqNum tag 34".to_owned()))?
        .parse::<u64>()
        .map_err(|_| Error::FixProtocol("invalid MsgSeqNum tag 34".to_owned()))?;

    Ok(FixMessage {
        msg_type: FixMsgType::parse(msg_type_str),
        seq_num,
        fields,
    })
}

/// Extracts one complete FIX 4.4 frame from `buf` if available.
///
/// # Errors
///
/// Returns [`Error::FixProtocol`] if the buffer begins with a malformed header.
pub fn try_extract_frame(buf: &mut BytesMut) -> Result<Option<Vec<u8>>> {
    if buf.is_empty() {
        return Ok(None);
    }
    let prefix = b"8=FIX.4.4\x019=";
    if buf.len() < prefix.len() {
        if !prefix.starts_with(buf.as_ref()) {
            return Err(Error::FixProtocol(
                "stream does not start with 8=FIX.4.4\\x019=".to_owned(),
            ));
        }
        return Ok(None);
    }
    if buf.get(..prefix.len()) != Some(prefix.as_slice()) {
        return Err(Error::FixProtocol(
            "invalid fix frame prefix (expected 8=FIX.4.4\\x019=)".to_owned(),
        ));
    }

    let rest = buf
        .get(prefix.len()..)
        .ok_or(Error::Overflow("fix prefix slice"))?;
    let Some(soh_rel) = rest.iter().position(|&b| b == SOH) else {
        if rest.len() > 16 {
            return Err(Error::FixProtocol(
                "unterminated BodyLength field".to_owned(),
            ));
        }
        return Ok(None);
    };

    let len_bytes = rest
        .get(..soh_rel)
        .ok_or(Error::Overflow("fix body length slice"))?;
    let len_str = std::str::from_utf8(len_bytes)
        .map_err(|_| Error::FixProtocol("non-utf8 BodyLength".to_owned()))?;
    let body_len: usize = len_str
        .parse()
        .map_err(|_| Error::FixProtocol(format!("invalid BodyLength: {len_str}")))?;

    // Header up to end of `9=<len>\x01` + body_len + `10=NNN\x01` (7 bytes).
    let total_len = prefix
        .len()
        .checked_add(soh_rel)
        .and_then(|v| v.checked_add(1))
        .and_then(|v| v.checked_add(body_len))
        .and_then(|v| v.checked_add(7))
        .ok_or(Error::Overflow("fix total frame length"))?;

    if buf.len() < total_len {
        return Ok(None);
    }
    let frame = buf.split_to(total_len).to_vec();
    Ok(Some(frame))
}

/// Async FIX 4.4 client over TLS (`xynthex.quantstratum.com:9878`).
pub struct FixClient<S = TlsStream<TcpStream>> {
    stream: S,
    read_buf: BytesMut,
    account_id: u32,
    sender_comp_id: String,
    token: String,
    next_seq_num: u64,
    connect_timeout: Duration,
    logon_deadline: Option<Instant>,
    connect_timed_out: bool,
    liveness_timeout: Duration,
    last_rx: Instant,
    heartbeat_timeout_ms: Option<u64>,
    closed: bool,
}

impl<S> fmt::Debug for FixClient<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FixClient")
            .field("account_id", &self.account_id)
            .field("sender_comp_id", &self.sender_comp_id)
            .field("next_seq_num", &self.next_seq_num)
            .field("connect_timeout", &self.connect_timeout)
            .field("connect_timed_out", &self.connect_timed_out)
            .field("liveness_timeout", &self.liveness_timeout)
            .field("heartbeat_timeout_ms", &self.heartbeat_timeout_ms)
            .field("closed", &self.closed)
            .field("token", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl FixClient<TlsStream<TcpStream>> {
    /// Connects over TLS to `host:port` for `account_id` with Ed25519 `token`.
    ///
    /// Enforces [`DEFAULT_CONNECT_TIMEOUT`] (10 seconds) across TCP connect and
    /// TLS handshake, and also uses the same limit when waiting for the server's
    /// FIX `Logon (35=A)` response after [`FixClient::logon`]. Use
    /// [`Self::connect_with_timeout`] to configure a custom deadline.
    ///
    /// Call [`FixClient::logon`] immediately after connecting.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectTimeout`], [`Error::Io`], or [`Error::Tls`].
    pub async fn connect(
        host: &str,
        port: u16,
        account_id: u32,
        token: impl Into<String>,
    ) -> Result<Self> {
        Self::connect_with_timeout(host, port, account_id, token, DEFAULT_CONNECT_TIMEOUT).await
    }

    /// Connects over TLS to `host:port` for `account_id` with Ed25519 `token`,
    /// enforcing `timeout` across TCP connect and TLS handshake, and storing
    /// `timeout` as the logon-response deadline enforced after [`FixClient::logon`].
    ///
    /// On timeout, the underlying socket is dropped immediately and
    /// [`Error::ConnectTimeout`] is returned.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `timeout` is zero,
    /// [`Error::ConnectTimeout`] if TCP connect or the TLS handshake exceeds
    /// `timeout`, or [`Error::Io`] / [`Error::Tls`].
    pub async fn connect_with_timeout(
        host: &str,
        port: u16,
        account_id: u32,
        token: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::InvalidConfig(
                "connect timeout must be greater than zero".to_owned(),
            ));
        }
        let deadline = Instant::now() + timeout;
        let stream = connect_tls_with_deadline(host, port, deadline, timeout).await?;
        Ok(Self::from_stream_with_timeout(
            stream, account_id, token, timeout,
        ))
    }
}

impl<S> FixClient<S> {
    #[cfg(test)]
    fn from_stream(stream: S, account_id: u32, token: impl Into<String>) -> Self {
        Self::from_stream_with_timeout(stream, account_id, token, DEFAULT_CONNECT_TIMEOUT)
    }

    fn from_stream_with_timeout(
        stream: S,
        account_id: u32,
        token: impl Into<String>,
        connect_timeout: Duration,
    ) -> Self {
        Self {
            stream,
            read_buf: BytesMut::with_capacity(8192),
            account_id,
            sender_comp_id: format!("ACC{account_id}"),
            token: token.into(),
            next_seq_num: 1,
            connect_timeout,
            logon_deadline: None,
            connect_timed_out: false,
            liveness_timeout: Duration::from_secs(
                DEFAULT_FIX_HEARTBEAT_SECS.saturating_mul(FIX_LIVENESS_MULTIPLIER),
            ),
            last_rx: Instant::now(),
            heartbeat_timeout_ms: None,
            closed: false,
        }
    }

    /// Returns the `SenderCompID` (`ACC<account_id>`).
    #[must_use]
    pub fn sender_comp_id(&self) -> &str {
        &self.sender_comp_id
    }

    /// Returns the configured connect and logon handshake timeout (default 10 s).
    #[must_use]
    #[inline]
    pub const fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    /// Returns the silent-cut liveness limit (`3 * HeartBtInt`, defaulting to 90 s).
    #[must_use]
    #[inline]
    pub const fn liveness_timeout(&self) -> Duration {
        self.liveness_timeout
    }

    /// Overrides the silent-cut liveness limit enforced by [`Self::next_message`].
    #[inline]
    pub const fn set_liveness_timeout(&mut self, timeout: Duration) {
        self.liveness_timeout = timeout;
    }

    fn closed_error(&self) -> Option<Error> {
        if self.connect_timed_out {
            return Some(Error::ConnectTimeout {
                timeout: self.connect_timeout,
                stage: "fix-logon",
            });
        }
        if let Some(limit_ms) = self.heartbeat_timeout_ms {
            return Some(Error::HeartbeatTimeout { limit_ms });
        }
        if self.closed {
            return Some(Error::ConnectionClosed);
        }
        None
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> FixClient<S> {
    /// Sends a FIX 4.4 `Logon (A)` message with `ResetSeqNumFlag (141)=Y`,
    /// `Username (553)`, `Password (554)`, and optional `CancelOnDisconnect (20001)`.
    ///
    /// Arms the logon handshake deadline ([`Self::connect_timeout`], default 10 s)
    /// so that subsequent [`Self::next_message`] calls waiting for the server's
    /// `Logon (35=A)` response fail with [`Error::ConnectTimeout`] rather than
    /// waiting for the full `3 * HeartBtInt` session liveness window. Once the
    /// server's `Logon (35=A)` arrives, normal liveness detection applies.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectTimeout`], [`Error::ConnectionClosed`], [`Error::Io`],
    /// or [`Error::InvalidConfig`] if `heartbeat_secs` is not in `1..=120`.
    pub async fn logon(&mut self, heartbeat_secs: u16, cod: Option<bool>) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if !(1..=120).contains(&heartbeat_secs) {
            return Err(Error::InvalidConfig(format!(
                "FIX HeartBtInt must be 1..=120, got {heartbeat_secs}"
            )));
        }
        self.liveness_timeout =
            Duration::from_secs(u64::from(heartbeat_secs).saturating_mul(FIX_LIVENESS_MULTIPLIER));
        self.last_rx = Instant::now();
        self.next_seq_num = 1;
        let deadline = Instant::now() + self.connect_timeout;
        let mut body = vec![
            (98, "0".to_owned()),
            (108, heartbeat_secs.to_string()),
            (141, "Y".to_owned()),
            (553, self.account_id.to_string()),
            (554, self.token.clone()),
        ];
        if let Some(flag) = cod {
            body.push((20001, if flag { "Y" } else { "N" }.to_owned()));
        }
        match tokio::time::timeout_at(deadline, self.send_raw("A", &body)).await {
            Ok(Ok(())) => {
                self.logon_deadline = Some(deadline);
                Ok(())
            }
            Ok(Err(err)) => Err(err),
            Err(_) => {
                self.closed = true;
                self.connect_timed_out = true;
                self.logon_deadline = None;
                let _ =
                    tokio::time::timeout(Duration::from_millis(50), self.stream.shutdown()).await;
                Err(Error::ConnectTimeout {
                    timeout: self.connect_timeout,
                    stage: "fix-logon",
                })
            }
        }
    }

    /// Sends a FIX 4.4 `Logout (5)` message.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`] or [`Error::Io`].
    pub async fn logout(&mut self, text: Option<&str>) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let mut body = Vec::new();
        if let Some(t) = text {
            body.push((58, t.to_owned()));
        }
        self.send_raw("5", &body).await
    }

    /// Sends a FIX 4.4 `Heartbeat (0)` message, optionally echoing `TestReqID (112)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`] or [`Error::Io`].
    pub async fn heartbeat(&mut self, test_req_id: Option<&str>) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let mut body = Vec::new();
        if let Some(id) = test_req_id {
            body.push((112, id.to_owned()));
        }
        self.send_raw("0", &body).await
    }

    /// Sends a FIX 4.4 `TestRequest (1)` message with `TestReqID (112)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`] or [`Error::Io`].
    pub async fn test_request(&mut self, test_req_id: &str) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        self.send_raw("1", &[(112, test_req_id.to_owned())]).await
    }

    /// Sends a FIX 4.4 `NewOrderSingle (D)` message (without `MaxFloor (111)`).
    ///
    /// `price` and `stop_px` are exact decimal USDC strings (multiples of `tick`).
    /// `exec_inst` encodes `ExecInst (18)` (`"6"` post-only, `"E"` reduce-only, `"6 E"` both).
    /// `oco_group` encodes `OcoGroup (20021)` on conditional trigger orders when `Some(g)` (`g != 0`).
    /// `position_side` encodes `PositionEffect (77)` (`"O"` or `"C"`) right after `Side (54)`
    /// when `Some(leg)`, and omits tag `77` when `None`.
    ///
    /// Use [`Self::new_order_single_with_max_floor`] to submit an iceberg order with `MaxFloor (111)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], or [`Error::InvalidConfig`]
    /// if `cl_ord_id == 0` or neither `symbol` nor `security_id` is supplied.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_order_single(
        &mut self,
        cl_ord_id: u64,
        symbol: Option<&str>,
        security_id: Option<u32>,
        side: Side,
        qty: Lots,
        ord_type: FixOrdType,
        price: Option<&str>,
        stop_px: Option<&str>,
        tif: Option<Tif>,
        exec_inst: ExecInst,
        trigger_source: Option<TriggerSource>,
        oco_group: Option<u64>,
        position_side: Option<PositionSide>,
    ) -> Result<()> {
        self.new_order_single_with_max_floor(
            cl_ord_id,
            symbol,
            security_id,
            side,
            qty,
            ord_type,
            price,
            stop_px,
            tif,
            exec_inst,
            trigger_source,
            oco_group,
            position_side,
            None,
        )
        .await
    }

    /// Sends a FIX 4.4 `NewOrderSingle (D)` message with an optional iceberg `MaxFloor (111)`.
    ///
    /// When `max_floor` is `Some(lots)`, encodes `111=<lots>`; when `None`, tag `111` is omitted.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`], [`Error::Io`], or
    /// [`Error::InvalidConfig`] if `cl_ord_id == 0` or neither `symbol` nor `security_id` is supplied.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_order_single_with_max_floor(
        &mut self,
        cl_ord_id: u64,
        symbol: Option<&str>,
        security_id: Option<u32>,
        side: Side,
        qty: Lots,
        ord_type: FixOrdType,
        price: Option<&str>,
        stop_px: Option<&str>,
        tif: Option<Tif>,
        exec_inst: ExecInst,
        trigger_source: Option<TriggerSource>,
        oco_group: Option<u64>,
        position_side: Option<PositionSide>,
        max_floor: Option<Lots>,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let body = build_new_order_single_body(
            self.account_id,
            cl_ord_id,
            symbol,
            security_id,
            side,
            qty,
            ord_type,
            price,
            stop_px,
            tif,
            exec_inst,
            trigger_source,
            oco_group,
            position_side,
            max_floor,
            &utc_timestamp_now(),
        )?;
        self.send_raw("D", &body).await
    }

    /// Sends a FIX 4.4 `OrderMassCancelRequest (q)` message.
    ///
    /// When `scope` is [`MassCancelScope::Instrument`] (`530=1`), either `symbol` (`55`)
    /// or `security_id` (`48` + `22=8`) must be provided. When `scope` is
    /// [`MassCancelScope::All`] (`530=7`), all open orders and triggers for the session
    /// (optionally narrowed by `side`) are cancelled.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], or [`Error::InvalidConfig`]
    /// if `cl_ord_id == 0` or if `scope == MassCancelScope::Instrument` without `symbol`
    /// or `security_id`.
    pub async fn mass_cancel_request(
        &mut self,
        cl_ord_id: u64,
        scope: MassCancelScope,
        symbol: Option<&str>,
        security_id: Option<u32>,
        side: Option<Side>,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let body = build_mass_cancel_request_body(
            cl_ord_id,
            scope,
            symbol,
            security_id,
            side,
            &utc_timestamp_now(),
        )?;
        self.send_raw("q", &body).await
    }

    /// Sends a FIX 4.4 `OrderCancelRequest (F)` message.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], or [`Error::InvalidConfig`]
    /// if `cl_ord_id == 0`.
    #[allow(clippy::too_many_arguments)]
    pub async fn cancel_order(
        &mut self,
        cl_ord_id: u64,
        orig_cl_ord_id: u64,
        order_id: Option<u64>,
        symbol: Option<&str>,
        security_id: Option<u32>,
        side: Side,
        qty: Option<Lots>,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if cl_ord_id == 0 {
            return Err(Error::InvalidConfig("ClOrdID (11) must be >= 1".to_owned()));
        }
        let mut body = Vec::with_capacity(10);
        body.push((11, cl_ord_id.to_string()));
        body.push((41, orig_cl_ord_id.to_string()));
        if let Some(oid) = order_id {
            body.push((37, oid.to_string()));
        }
        body.push((1, self.account_id.to_string()));
        if let Some(sym) = symbol {
            body.push((55, sym.to_owned()));
        }
        if let Some(sec_id) = security_id {
            body.push((48, sec_id.to_string()));
            body.push((22, "8".to_owned()));
        }
        body.push((54, side.to_fix().to_owned()));
        body.push((60, utc_timestamp_now()));
        if let Some(q) = qty {
            body.push((38, q.as_u64().to_string()));
        }
        self.send_raw("F", &body).await
    }

    /// Sends a FIX 4.4 `OrderCancelReplaceRequest (G)` message (without `MaxFloor (111)`).
    ///
    /// Use [`Self::replace_order_with_max_floor`] to restate `MaxFloor (111)` on an iceberg order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], or [`Error::InvalidConfig`]
    /// if `cl_ord_id == 0`.
    #[allow(clippy::too_many_arguments)]
    pub async fn replace_order(
        &mut self,
        cl_ord_id: u64,
        orig_cl_ord_id: u64,
        order_id: Option<u64>,
        symbol: Option<&str>,
        security_id: Option<u32>,
        side: Side,
        qty: Lots,
        price: &str,
    ) -> Result<()> {
        self.replace_order_with_max_floor(
            cl_ord_id,
            orig_cl_ord_id,
            order_id,
            symbol,
            security_id,
            side,
            qty,
            price,
            None,
        )
        .await
    }

    /// Sends a FIX 4.4 `OrderCancelReplaceRequest (G)` message with an optional
    /// restated `MaxFloor (111)` (which may restate an iceberg order's display quantity,
    /// not change it).
    ///
    /// # Errors
    ///
    /// Returns [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`], [`Error::Io`],
    /// or [`Error::InvalidConfig`] if `cl_ord_id == 0`.
    #[allow(clippy::too_many_arguments)]
    pub async fn replace_order_with_max_floor(
        &mut self,
        cl_ord_id: u64,
        orig_cl_ord_id: u64,
        order_id: Option<u64>,
        symbol: Option<&str>,
        security_id: Option<u32>,
        side: Side,
        qty: Lots,
        price: &str,
        max_floor: Option<Lots>,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if cl_ord_id == 0 {
            return Err(Error::InvalidConfig("ClOrdID (11) must be >= 1".to_owned()));
        }
        let mut body = Vec::with_capacity(13);
        body.push((11, cl_ord_id.to_string()));
        body.push((41, orig_cl_ord_id.to_string()));
        if let Some(oid) = order_id {
            body.push((37, oid.to_string()));
        }
        body.push((1, self.account_id.to_string()));
        if let Some(sym) = symbol {
            body.push((55, sym.to_owned()));
        }
        if let Some(sec_id) = security_id {
            body.push((48, sec_id.to_string()));
            body.push((22, "8".to_owned()));
        }
        body.push((54, side.to_fix().to_owned()));
        body.push((60, utc_timestamp_now()));
        body.push((38, qty.as_u64().to_string()));
        body.push((40, "2".to_owned()));
        body.push((44, price.to_owned()));
        body.push((59, "1".to_owned()));
        if let Some(mf) = max_floor {
            body.push((111, mf.as_u64().to_string()));
        }
        self.send_raw("G", &body).await
    }

    /// Sends a FIX 4.4 `SecurityListRequest (x)` message (`559=4`).
    ///
    /// `subscription_type`: `Some(0)` snapshot, `Some(1)` snapshot + updates, or `None`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`] or [`Error::Io`].
    pub async fn security_list_request(
        &mut self,
        security_req_id: &str,
        subscription_type: Option<u8>,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let mut body = vec![(320, security_req_id.to_owned()), (559, "4".to_owned())];
        if let Some(sub) = subscription_type {
            body.push((263, sub.to_string()));
        }
        self.send_raw("x", &body).await
    }

    /// Sends a custom Xynthex `AccountReportRequest (U1)` message (`20003`, `20004`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`] or [`Error::Io`].
    pub async fn account_report_request(
        &mut self,
        req_id: &str,
        from_account_seq: u64,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let body = vec![
            (20003, req_id.to_owned()),
            (20004, from_account_seq.to_string()),
        ];
        self.send_raw("U1", &body).await
    }

    /// Reads and decodes the next FIX 4.4 message from the TLS stream.
    ///
    /// Cancellation safe: buffered bytes and the last receive timestamp live on
    /// the client struct, so cancelling this future in `tokio::select!` (for
    /// example on a periodic heartbeat tick) neither loses bytes nor resets the
    /// liveness window.
    ///
    /// While waiting for the server's `Logon (35=A)` answer after [`Self::logon`],
    /// enforces [`Self::connect_timeout`] (default 10 s) and returns
    /// [`Error::ConnectTimeout`] on expiry. Once `Logon (35=A)` is received,
    /// enforces the negotiated liveness limit (`3 * HeartBtInt`, defaulting to 90 s).
    /// If nothing arrives within that window, marks the session closed and returns
    /// [`Error::HeartbeatTimeout`]; every subsequent read or send also returns
    /// [`Error::HeartbeatTimeout`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectTimeout`], [`Error::HeartbeatTimeout`],
    /// [`Error::ConnectionClosed`], [`Error::Io`], or [`Error::FixProtocol`].
    pub async fn next_message(&mut self) -> Result<FixMessage> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let raw = if let Some(deadline) = self.logon_deadline {
            match read_frame_with_deadline(
                &mut self.stream,
                &mut self.read_buf,
                deadline,
                self.connect_timeout,
                "fix-logon",
                &mut self.closed,
                try_extract_frame,
            )
            .await
            {
                Ok(raw) => {
                    self.last_rx = Instant::now();
                    raw
                }
                Err(Error::ConnectTimeout { timeout, stage }) => {
                    self.connect_timed_out = true;
                    self.logon_deadline = None;
                    let _ = tokio::time::timeout(Duration::from_millis(50), self.stream.shutdown())
                        .await;
                    return Err(Error::ConnectTimeout { timeout, stage });
                }
                Err(err) => {
                    self.logon_deadline = None;
                    return Err(err);
                }
            }
        } else {
            read_frame_with_liveness(
                &mut self.stream,
                &mut self.read_buf,
                &mut self.last_rx,
                self.liveness_timeout,
                &mut self.heartbeat_timeout_ms,
                &mut self.closed,
                try_extract_frame,
            )
            .await?
        };
        let msg = decode_message(&raw)?;
        if msg.msg_type == FixMsgType::Logon {
            self.logon_deadline = None;
            if let Some(hb_str) = msg.get(108)
                && let Ok(hb_secs) = hb_str.parse::<u64>()
                && hb_secs > 0
            {
                self.liveness_timeout =
                    Duration::from_secs(hb_secs.saturating_mul(FIX_LIVENESS_MULTIPLIER));
            }
        }
        if msg.msg_type == FixMsgType::Logout {
            self.logon_deadline = None;
            self.closed = true;
        }
        Ok(msg)
    }

    async fn send_raw(&mut self, msg_type: &str, body: &[(u32, String)]) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let seq = self.next_seq_num;
        let next = seq.checked_add(1).ok_or(Error::Overflow("fix seq_num"))?;
        let ts = utc_timestamp_now();
        let frame = encode_message(
            msg_type,
            seq,
            &self.sender_comp_id,
            FIX_TARGET_COMP_ID,
            &ts,
            body,
        );
        if let Err(err) = self.stream.write_all(&frame).await {
            if err.kind() != std::io::ErrorKind::TimedOut {
                self.closed = true;
            }
            return Err(err.into());
        }
        if let Err(err) = self.stream.flush().await {
            if err.kind() != std::io::ErrorKind::TimedOut {
                self.closed = true;
            }
            return Err(err.into());
        }
        self.next_seq_num = next;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn build_new_order_single_body(
    account_id: u32,
    cl_ord_id: u64,
    symbol: Option<&str>,
    security_id: Option<u32>,
    side: Side,
    qty: Lots,
    ord_type: FixOrdType,
    price: Option<&str>,
    stop_px: Option<&str>,
    tif: Option<Tif>,
    exec_inst: ExecInst,
    trigger_source: Option<TriggerSource>,
    oco_group: Option<u64>,
    position_side: Option<PositionSide>,
    max_floor: Option<Lots>,
    transact_time: &str,
) -> Result<Vec<(u32, String)>> {
    if cl_ord_id == 0 {
        return Err(Error::InvalidConfig("ClOrdID (11) must be >= 1".to_owned()));
    }
    if symbol.is_none() && security_id.is_none() {
        return Err(Error::InvalidConfig(
            "either symbol (55) or security_id (48) is required".to_owned(),
        ));
    }

    let mut body = Vec::with_capacity(18);
    body.push((11, cl_ord_id.to_string()));
    body.push((1, account_id.to_string()));
    if let Some(sym) = symbol {
        body.push((55, sym.to_owned()));
    }
    if let Some(sec_id) = security_id {
        body.push((48, sec_id.to_string()));
        body.push((22, "8".to_owned()));
    }
    body.push((54, side.to_fix().to_owned()));
    if let Some(leg) = position_side {
        body.push((77, leg.to_fix_position_effect_str(side).to_owned()));
    }
    body.push((60, transact_time.to_owned()));
    body.push((38, qty.as_u64().to_string()));
    body.push((40, ord_type.to_fix().to_owned()));
    if let Some(px) = price {
        body.push((44, px.to_owned()));
    }
    if let Some(spx) = stop_px {
        body.push((99, spx.to_owned()));
    }
    if let Some(t) = tif {
        body.push((59, t.to_fix().to_owned()));
    }
    if let Some(inst) = exec_inst.to_fix() {
        body.push((18, inst.to_owned()));
    }
    if let Some(mf) = max_floor {
        body.push((111, mf.as_u64().to_string()));
    }
    if let Some(src) = trigger_source {
        body.push((20019, src.to_fix().to_owned()));
    }
    if let Some(oco) = oco_group
        && oco != 0
    {
        body.push((20021, oco.to_string()));
    }
    Ok(body)
}

fn build_mass_cancel_request_body(
    cl_ord_id: u64,
    scope: MassCancelScope,
    symbol: Option<&str>,
    security_id: Option<u32>,
    side: Option<Side>,
    transact_time: &str,
) -> Result<Vec<(u32, String)>> {
    if cl_ord_id == 0 {
        return Err(Error::InvalidConfig("ClOrdID (11) must be >= 1".to_owned()));
    }
    if scope == MassCancelScope::Instrument && symbol.is_none() && security_id.is_none() {
        return Err(Error::InvalidConfig(
            "symbol (55) or security_id (48) is required when MassCancelRequestType (530) is 1"
                .to_owned(),
        ));
    }

    let mut body = Vec::with_capacity(7);
    body.push((11, cl_ord_id.to_string()));
    body.push((530, scope.to_fix().to_owned()));
    if let Some(sym) = symbol {
        body.push((55, sym.to_owned()));
    }
    if let Some(sec_id) = security_id {
        body.push((48, sec_id.to_string()));
        body.push((22, "8".to_owned()));
    }
    if let Some(s) = side {
        body.push((54, s.to_fix().to_owned()));
    }
    body.push((60, transact_time.to_owned()));
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[test]
    fn fix_message_encodes_body_length_and_checksum_and_round_trips() {
        let body = vec![
            (98, "0".to_owned()),
            (108, "30".to_owned()),
            (141, "Y".to_owned()),
            (553, "42".to_owned()),
            (554, "tok.sig".to_owned()),
        ];
        let raw = encode_message(
            "A",
            1,
            "ACC42",
            FIX_TARGET_COMP_ID,
            "20261215-06:00:00.000",
            &body,
        );
        let decoded = decode_message(&raw).unwrap();
        assert_eq!(decoded.msg_type, FixMsgType::Logon);
        assert_eq!(decoded.seq_num, 1);
        assert_eq!(decoded.get(49), Some("ACC42"));
        assert_eq!(decoded.get(56), Some("XYNTHEX"));
        assert_eq!(decoded.get(553), Some("42"));
        assert_eq!(decoded.get(554), Some("tok.sig"));
    }

    #[test]
    fn fix_decoder_rejects_corrupted_checksum() {
        let mut raw = encode_message(
            "0",
            2,
            "ACC42",
            FIX_TARGET_COMP_ID,
            "20261215-06:00:00.000",
            &[],
        );
        // Flip a digit in the checksum trailer.
        let idx = raw.len() - 2;
        raw[idx] = if raw[idx] == b'0' { b'1' } else { b'0' };
        let err = decode_message(&raw).unwrap_err();
        assert!(matches!(err, Error::FixProtocol(_)));
    }

    #[test]
    fn fix_stream_extractor_handles_partial_and_concatenated_frames() {
        let f1 = encode_message(
            "8",
            5,
            FIX_TARGET_COMP_ID,
            "ACC42",
            "20261215-06:00:00.000",
            &[(37, "100".to_owned()), (11, "1".to_owned())],
        );
        let f2 = encode_message(
            "U2",
            6,
            FIX_TARGET_COMP_ID,
            "ACC42",
            "20261215-06:00:00.001",
            &[(20003, "req1".to_owned())],
        );
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&f1[..15]);
        assert!(try_extract_frame(&mut buf).unwrap().is_none());
        buf.extend_from_slice(&f1[15..]);
        buf.extend_from_slice(&f2);

        let e1 = try_extract_frame(&mut buf).unwrap().unwrap();
        let m1 = decode_message(&e1).unwrap();
        assert_eq!(m1.msg_type, FixMsgType::ExecutionReport);
        assert_eq!(m1.get(37), Some("100"));

        let e2 = try_extract_frame(&mut buf).unwrap().unwrap();
        let m2 = decode_message(&e2).unwrap();
        assert_eq!(m2.msg_type, FixMsgType::AccountReportStatus);
        assert_eq!(m2.get(20003), Some("req1"));
        assert!(buf.is_empty());
    }

    #[test]
    fn fix_new_order_single_encodes_exec_inst_and_oco_group() {
        let body = build_new_order_single_body(
            42,
            1001,
            Some("XYZ-PERP"),
            Some(1),
            Side::Buy,
            Lots(10),
            FixOrdType::Limit,
            Some("100.50"),
            None,
            Some(Tif::Gtc),
            ExecInst {
                post_only: true,
                reduce_only: true,
                position_side: None,
            },
            None,
            Some(77),
            None,
            None,
            "20261215-06:00:00.000",
        )
        .unwrap();
        let raw = encode_message(
            "D",
            2,
            "ACC42",
            FIX_TARGET_COMP_ID,
            "20261215-06:00:00.000",
            &body,
        );
        let msg = decode_message(&raw).unwrap();
        assert_eq!(msg.get(18), Some("6 E"));
        assert_eq!(msg.get(20021), Some("77"));
        assert_eq!(msg.get(77), None);
        assert_eq!(msg.get(111), None);
        assert_eq!(msg.max_floor(), None);

        let post_only_body = build_new_order_single_body(
            42,
            1002,
            Some("XYZ-PERP"),
            None,
            Side::Sell,
            Lots(5),
            FixOrdType::Limit,
            Some("101.00"),
            None,
            Some(Tif::Gtc),
            ExecInst::POST_ONLY,
            None,
            Some(0),
            None,
            None,
            "20261215-06:00:00.000",
        )
        .unwrap();
        let post_only_raw = encode_message(
            "D",
            3,
            "ACC42",
            FIX_TARGET_COMP_ID,
            "20261215-06:00:00.000",
            &post_only_body,
        );
        let post_only_msg = decode_message(&post_only_raw).unwrap();
        assert_eq!(post_only_msg.get(18), Some("6"));
        assert_eq!(post_only_msg.get(20021), None);
        assert_eq!(post_only_msg.get(77), None);
    }

    #[tokio::test]
    async fn fix_max_floor_tag_111_encodes_on_d_and_g_and_decodes_on_exec_report() {
        // NewOrderSingle (D) with MaxFloor (111)
        let iceberg_body = build_new_order_single_body(
            42,
            3001,
            Some("XYZ-PERP"),
            None,
            Side::Buy,
            Lots(10),
            FixOrdType::Limit,
            Some("3001"),
            None,
            Some(Tif::Gtc),
            ExecInst::NONE,
            None,
            None,
            None,
            Some(Lots(2)),
            "20261228-12:00:00.000",
        )
        .unwrap();
        let raw_d = encode_message(
            "D",
            1,
            "ACC42",
            FIX_TARGET_COMP_ID,
            "20261228-12:00:00.000",
            &iceberg_body,
        );
        let decoded_d = decode_message(&raw_d).unwrap();
        assert_eq!(decoded_d.get(111), Some("2"));
        assert_eq!(decoded_d.max_floor(), Some(Lots(2)));

        // ExecutionReport (8) carrying MaxFloor (111)
        let exec_raw = encode_message(
            "8",
            2,
            FIX_TARGET_COMP_ID,
            "ACC42",
            "20261228-12:00:00.000",
            &[
                (37, "5001".to_owned()),
                (11, "3001".to_owned()),
                (150, "0".to_owned()),
                (39, "0".to_owned()),
                (54, "1".to_owned()),
                (38, "10".to_owned()),
                (111, "2".to_owned()),
            ],
        );
        let exec_msg = decode_message(&exec_raw).unwrap();
        assert_eq!(exec_msg.msg_type, FixMsgType::ExecutionReport);
        assert_eq!(exec_msg.max_floor(), Some(Lots(2)));

        // OrderCancelReplaceRequest (G) via FixClient::replace_order_with_max_floor
        let (client_io, mut server_io) = tokio::io::duplex(4096);
        let mut client = FixClient::from_stream(client_io, 42, "tok");
        client
            .replace_order_with_max_floor(
                3002,
                3001,
                Some(5001),
                Some("XYZ-PERP"),
                None,
                Side::Buy,
                Lots(12),
                "3002",
                Some(Lots(2)),
            )
            .await
            .unwrap();
        client
            .replace_order(
                3003,
                3002,
                Some(5001),
                Some("XYZ-PERP"),
                None,
                Side::Buy,
                Lots(12),
                "3003",
            )
            .await
            .unwrap();
        drop(client);

        let mut buf = Vec::new();
        server_io.read_to_end(&mut buf).await.unwrap();
        let mut bm = BytesMut::from(buf.as_slice());
        let g1 = decode_message(&try_extract_frame(&mut bm).unwrap().unwrap()).unwrap();
        assert_eq!(g1.get(35), Some("G"));
        assert_eq!(g1.get(111), Some("2"));
        assert_eq!(g1.max_floor(), Some(Lots(2)));

        let g2 = decode_message(&try_extract_frame(&mut bm).unwrap().unwrap()).unwrap();
        assert_eq!(g2.get(35), Some("G"));
        assert_eq!(g2.get(111), None);
        assert_eq!(g2.max_floor(), None);
    }

    #[test]
    fn fix_position_effect_tag_77_encodes_and_decodes_all_hedge_legs() {
        let cases = [
            (Side::Buy, PositionSide::Long, "O"),
            (Side::Buy, PositionSide::Short, "C"),
            (Side::Sell, PositionSide::Long, "C"),
            (Side::Sell, PositionSide::Short, "O"),
        ];
        for (idx, (side, leg, expected_77)) in cases.into_iter().enumerate() {
            let body = build_new_order_single_body(
                42,
                2000 + u64::try_from(idx).unwrap(),
                Some("XYZ-PERP"),
                None,
                side,
                Lots(2),
                FixOrdType::Market,
                None,
                None,
                None,
                ExecInst::NONE,
                None,
                None,
                Some(leg),
                None,
                "20261215-06:00:00.000",
            )
            .unwrap();
            // Tag 77 must appear immediately after Side (54).
            let pos_54 = body.iter().position(|(t, _)| *t == 54).unwrap();
            assert_eq!(body[pos_54 + 1], (77, expected_77.to_owned()));

            let raw = encode_message(
                "D",
                10 + u64::try_from(idx).unwrap(),
                "ACC42",
                FIX_TARGET_COMP_ID,
                "20261215-06:00:00.000",
                &body,
            );
            let msg = decode_message(&raw).unwrap();
            assert_eq!(msg.position_effect(), Some(expected_77));
            assert_eq!(msg.position_side(), Some(leg));

            // Decode ExecutionReport (8) carrying tag 54 + tag 77.
            let er_raw = encode_message(
                "8",
                20 + u64::try_from(idx).unwrap(),
                FIX_TARGET_COMP_ID,
                "ACC42",
                "20261215-06:00:00.001",
                &[
                    (37, "900".to_owned()),
                    (11, "2000".to_owned()),
                    (54, side.to_fix().to_owned()),
                    (77, expected_77.to_owned()),
                ],
            );
            let er = decode_message(&er_raw).unwrap();
            assert_eq!(er.msg_type, FixMsgType::ExecutionReport);
            assert_eq!(er.position_effect(), Some(expected_77));
            assert_eq!(er.position_side(), Some(leg));
        }

        // One-way ExecutionReport without tag 77 returns None.
        let one_way_er = encode_message(
            "8",
            30,
            FIX_TARGET_COMP_ID,
            "ACC42",
            "20261215-06:00:00.002",
            &[(37, "901".to_owned()), (54, "1".to_owned())],
        );
        let decoded_one_way = decode_message(&one_way_er).unwrap();
        assert_eq!(decoded_one_way.position_effect(), None);
        assert_eq!(decoded_one_way.position_side(), None);
    }

    #[test]
    fn fix_mass_cancel_request_and_report_round_trip() {
        let q_body = build_mass_cancel_request_body(
            500,
            MassCancelScope::Instrument,
            Some("XYZ-PERP"),
            Some(1),
            Some(Side::Buy),
            "20261215-06:00:00.000",
        )
        .unwrap();
        let q_raw = encode_message(
            "q",
            4,
            "ACC42",
            FIX_TARGET_COMP_ID,
            "20261215-06:00:00.000",
            &q_body,
        );
        let q_msg = decode_message(&q_raw).unwrap();
        assert_eq!(q_msg.msg_type, FixMsgType::Other("q".to_owned()));
        assert_eq!(q_msg.get(11), Some("500"));
        assert_eq!(q_msg.get(530), Some("1"));
        assert_eq!(q_msg.get(55), Some("XYZ-PERP"));
        assert_eq!(q_msg.get(48), Some("1"));
        assert_eq!(q_msg.get(22), Some("8"));
        assert_eq!(q_msg.get(54), Some("1"));

        let q_all = build_mass_cancel_request_body(
            501,
            MassCancelScope::All,
            None,
            None,
            None,
            "20261215-06:00:00.000",
        )
        .unwrap();
        assert!(q_all.iter().any(|(t, v)| *t == 530 && v == "7"));

        let missing_inst = build_mass_cancel_request_body(
            502,
            MassCancelScope::Instrument,
            None,
            None,
            None,
            "20261215-06:00:00.000",
        );
        assert!(matches!(missing_inst, Err(Error::InvalidConfig(_))));

        let r_raw = encode_message(
            "r",
            10,
            FIX_TARGET_COMP_ID,
            "ACC42",
            "20261215-06:00:00.001",
            &[
                (11, "500".to_owned()),
                (37, "NONE".to_owned()),
                (530, "1".to_owned()),
                (531, "1".to_owned()),
                (533, "3".to_owned()),
                (20002, "44".to_owned()),
            ],
        );
        let r_msg = decode_message(&r_raw).unwrap();
        assert_eq!(r_msg.msg_type, FixMsgType::OrderMassCancelReport);
        assert_eq!(r_msg.get(37), Some("NONE"));
        assert_eq!(r_msg.get(531), Some("1"));
        assert_eq!(r_msg.get(533), Some("3"));
    }

    #[test]
    fn format_utc_timestamp_formats_known_epoch_correctly() {
        assert_eq!(format_utc_timestamp(0, 0), "19700101-00:00:00.000");
        assert_eq!(
            format_utc_timestamp(1_700_000_000, 123),
            "20231114-22:13:20.123"
        );
    }

    #[tokio::test]
    async fn fix_first_send_after_peer_close_returns_connection_closed() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0, "expected logon frame before eof");
            }
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = FixClient::from_stream(stream, 42, "tok.test");
        client.logon(30, None).await.unwrap();

        let read_err = client.next_message().await.unwrap_err();
        assert!(matches!(read_err, Error::ConnectionClosed));

        let send_err = client
            .new_order_single(
                1001,
                Some("XYZ-PERP"),
                None,
                Side::Buy,
                Lots(1),
                FixOrdType::Limit,
                Some("100.00"),
                None,
                Some(Tif::Gtc),
                ExecInst::NONE,
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(send_err, Error::ConnectionClosed));

        let hb_err = client.heartbeat(None).await.unwrap_err();
        assert!(matches!(hb_err, Error::ConnectionClosed));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn fix_first_send_after_server_logout_returns_connection_closed() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let done = Arc::new(Notify::new());
        let server_done = Arc::clone(&done);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0, "expected logon frame before eof");
            }

            let logout = encode_message(
                "5",
                1,
                FIX_TARGET_COMP_ID,
                "ACC42",
                "20261226-12:00:00.000",
                &[(58, "run ended".to_owned())],
            );
            sock.write_all(&logout).await.unwrap();
            sock.flush().await.unwrap();

            // Keep socket open while client verifies no bytes are written.
            server_done.notified().await;
            let mut trailing = [0u8; 64];
            let n = sock.read(&mut trailing).await.unwrap();
            assert_eq!(n, 0, "closed client must not write to socket after logout");
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = FixClient::from_stream(stream, 42, "tok.test");
        client.logon(30, None).await.unwrap();

        let msg = client.next_message().await.unwrap();
        assert_eq!(msg.msg_type, FixMsgType::Logout);

        let send_err = client
            .new_order_single(
                1001,
                Some("XYZ-PERP"),
                None,
                Side::Buy,
                Lots(1),
                FixOrdType::Limit,
                Some("100.00"),
                None,
                Some(Tif::Gtc),
                ExecInst::NONE,
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(send_err, Error::ConnectionClosed));

        drop(client);
        done.notify_one();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fix_silent_network_cut_returns_heartbeat_timeout_on_read_and_send() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold_open = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold_open);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }

            let logon_ack = encode_message(
                "A",
                1,
                FIX_TARGET_COMP_ID,
                "ACC42",
                "20261226-12:00:00.000",
                &[(98, "0".to_owned()), (108, "5".to_owned())],
            );
            sock.write_all(&logon_ack).await.unwrap();
            sock.flush().await.unwrap();

            // Stay silent while keeping the TCP connection open.
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = FixClient::from_stream(stream, 42, "tok.test");
        client.logon(5, None).await.unwrap();
        let ack = client.next_message().await.unwrap();
        assert_eq!(ack.msg_type, FixMsgType::Logon);
        assert_eq!(client.liveness_timeout(), Duration::from_secs(15));

        // Shorten liveness limit to 150ms (3 * 50ms) for fast loopback verification.
        client.set_liveness_timeout(Duration::from_millis(150));

        let read_err = tokio::time::timeout(Duration::from_secs(1), client.next_message())
            .await
            .expect("pending FIX read must return within liveness limit")
            .unwrap_err();
        assert!(
            matches!(read_err, Error::HeartbeatTimeout { limit_ms: 150 }),
            "expected HeartbeatTimeout(150), got {read_err:?}"
        );

        let send_err = client
            .new_order_single(
                1001,
                Some("XYZ-PERP"),
                None,
                Side::Buy,
                Lots(1),
                FixOrdType::Limit,
                Some("100.00"),
                None,
                Some(Tif::Gtc),
                ExecInst::NONE,
                None,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(send_err, Error::HeartbeatTimeout { limit_ms: 150 }),
            "expected HeartbeatTimeout(150) on send, got {send_err:?}"
        );

        hold_open.notify_one();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fix_quiet_healthy_session_with_heartbeats_stays_alive() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }

            let logon_ack = encode_message(
                "A",
                1,
                FIX_TARGET_COMP_ID,
                "ACC42",
                "20261226-12:00:00.000",
                &[(98, "0".to_owned()), (108, "5".to_owned())],
            );
            sock.write_all(&logon_ack).await.unwrap();
            sock.flush().await.unwrap();

            // Send 5 heartbeats spaced 50ms apart (>4 intervals, total ~250ms > 150ms limit).
            for seq in 2u64..=6 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let hb = encode_message(
                    "0",
                    seq,
                    FIX_TARGET_COMP_ID,
                    "ACC42",
                    "20261226-12:00:00.000",
                    &[],
                );
                sock.write_all(&hb).await.unwrap();
                sock.flush().await.unwrap();
            }

            // Expect a client heartbeat confirming the session remained open.
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Heartbeat);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = FixClient::from_stream(stream, 42, "tok.test");
        client.logon(5, None).await.unwrap();
        let ack = client.next_message().await.unwrap();
        assert_eq!(ack.msg_type, FixMsgType::Logon);

        client.set_liveness_timeout(Duration::from_millis(150));

        for _ in 0..5 {
            let msg = client.next_message().await.unwrap();
            assert_eq!(msg.msg_type, FixMsgType::Heartbeat);
        }

        // Session is still healthy and accepts sends.
        client.heartbeat(None).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fix_select_heartbeat_loop_detects_silent_cut() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold_open = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold_open);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }

            let logon_ack = encode_message(
                "A",
                1,
                FIX_TARGET_COMP_ID,
                "ACC42",
                "20261226-12:00:00.000",
                &[(98, "0".to_owned()), (108, "5".to_owned())],
            );
            sock.write_all(&logon_ack).await.unwrap();
            sock.flush().await.unwrap();

            // Stay silent while keeping the TCP connection open.
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = FixClient::from_stream(stream, 42, "tok.test");
        client.logon(5, None).await.unwrap();
        let ack = client.next_message().await.unwrap();
        assert_eq!(ack.msg_type, FixMsgType::Logon);

        let limit = Duration::from_millis(120);
        let hb_interval = Duration::from_millis(40);
        client.set_liveness_timeout(limit);

        let start = Instant::now();
        let mut hb_timer = tokio::time::interval(hb_interval);
        hb_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        hb_timer.tick().await;

        let mut sent_hbs = 0u32;
        let read_err = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                tokio::select! {
                    _ = hb_timer.tick() => {
                        client.heartbeat(None).await.unwrap();
                        sent_hbs += 1;
                    }
                    res = client.next_message() => {
                        break res.unwrap_err();
                    }
                }
            }
        })
        .await
        .expect("select loop must detect silent cut instead of resetting timeout");

        let elapsed = start.elapsed();
        assert!(
            matches!(read_err, Error::HeartbeatTimeout { limit_ms: 120 }),
            "expected HeartbeatTimeout(120), got {read_err:?}"
        );
        assert!(
            sent_hbs >= 2,
            "expected at least 2 heartbeats cancelling next_message, got {sent_hbs}"
        );
        assert!(
            elapsed <= limit + hb_interval + Duration::from_millis(80),
            "expected detection near limit ({limit:?} + {hb_interval:?}), took {elapsed:?}"
        );

        let send_err = client.heartbeat(None).await.unwrap_err();
        assert!(
            matches!(send_err, Error::HeartbeatTimeout { limit_ms: 120 }),
            "expected HeartbeatTimeout(120) on subsequent send, got {send_err:?}"
        );

        hold_open.notify_one();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fix_application_pause_longer_than_limit_does_not_close_live_session() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }

            let logon_ack = encode_message(
                "A",
                1,
                FIX_TARGET_COMP_ID,
                "ACC42",
                "20261226-12:00:00.000",
                &[(98, "0".to_owned()), (108, "5".to_owned())],
            );
            sock.write_all(&logon_ack).await.unwrap();
            sock.flush().await.unwrap();

            // Keep sending heartbeats while the client pauses reading for > limit.
            for seq in 2u64..=8 {
                tokio::time::sleep(Duration::from_millis(40)).await;
                let hb = encode_message(
                    "0",
                    seq,
                    FIX_TARGET_COMP_ID,
                    "ACC42",
                    "20261226-12:00:00.000",
                    &[],
                );
                sock.write_all(&hb).await.unwrap();
                sock.flush().await.unwrap();
            }

            // Confirm the client can still submit an order after the pause.
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Other("D".to_owned()));
                    assert_eq!(msg.get(11), Some("4001"));
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = FixClient::from_stream(stream, 42, "tok.test");
        client.logon(5, None).await.unwrap();
        let ack = client.next_message().await.unwrap();
        assert_eq!(ack.msg_type, FixMsgType::Logon);

        client.set_liveness_timeout(Duration::from_millis(120));

        // Pause reading longer than the 120ms liveness limit while server stays live.
        tokio::time::sleep(Duration::from_millis(220)).await;

        let msg = client.next_message().await.unwrap();
        assert_eq!(msg.msg_type, FixMsgType::Heartbeat);

        client
            .new_order_single(
                4001,
                Some("XYZ-PERP"),
                None,
                Side::Buy,
                Lots(1),
                FixOrdType::Limit,
                Some("100.00"),
                None,
                Some(Tif::Gtc),
                ExecInst::NONE,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fix_connect_times_out_against_silent_tls_listener_and_closes_socket() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        });

        let timeout = Duration::from_millis(200);
        let start = Instant::now();
        let err =
            FixClient::connect_with_timeout("127.0.0.1", addr.port(), 42, "tok.test", timeout)
                .await
                .unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            matches!(
                err,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "tls",
                } if t == timeout
            ),
            "expected ConnectTimeout(tls), got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "expected connect timeout within 1s, took {elapsed:?}"
        );
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .expect("client must close socket on connect timeout")
            .unwrap();
    }

    #[tokio::test]
    async fn fix_logon_wait_times_out_within_connect_timeout_not_heartbeat_liveness() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }
            // Stay silent (never answer Logon); expect client to shut down socket.
            let mut tail = [0u8; 64];
            let n = sock.read(&mut tail).await.unwrap();
            assert_eq!(
                n, 0,
                "expected client to shut down socket on fix-logon timeout"
            );
        });

        let timeout = Duration::from_millis(200);
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = FixClient::from_stream_with_timeout(stream, 42, "tok.test", timeout);
        assert_eq!(client.connect_timeout(), timeout);

        // Request 30s heartbeat (90s liveness), but logon wait must still fail at 200ms!
        client.logon(30, None).await.unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_secs(90));

        let start = Instant::now();
        let err = client.next_message().await.unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            matches!(
                err,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "fix-logon",
                } if t == timeout
            ),
            "expected ConnectTimeout(fix-logon), got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "expected logon timeout within 1s (not 90s), took {elapsed:?}"
        );

        // Subsequent send must also return ConnectTimeout.
        let send_err = client.heartbeat(None).await.unwrap_err();
        assert!(
            matches!(
                send_err,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "fix-logon",
                } if t == timeout
            ),
            "expected ConnectTimeout(fix-logon) on subsequent send, got {send_err:?}"
        );

        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .expect("client must close socket on fix-logon timeout")
            .unwrap();
    }

    #[tokio::test]
    async fn fix_logon_success_switches_back_to_normal_liveness_detection() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            loop {
                if let Some(raw) = try_extract_frame(&mut buf).unwrap() {
                    let msg = decode_message(&raw).unwrap();
                    assert_eq!(msg.msg_type, FixMsgType::Logon);
                    break;
                }
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
            }
            let logon_ack = encode_message(
                "A",
                1,
                FIX_TARGET_COMP_ID,
                "ACC42",
                "20261226-12:00:00.000",
                &[(98, "0".to_owned()), (108, "5".to_owned())],
            );
            sock.write_all(&logon_ack).await.unwrap();
            sock.flush().await.unwrap();

            // Stay silent after Logon ack.
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client =
            FixClient::from_stream_with_timeout(stream, 42, "tok.test", Duration::from_millis(500));
        client.logon(5, None).await.unwrap();
        let ack = client.next_message().await.unwrap();
        assert_eq!(ack.msg_type, FixMsgType::Logon);
        assert_eq!(client.liveness_timeout(), Duration::from_secs(15));

        // After Logon succeeds, normal liveness detection applies (HeartbeatTimeout, not ConnectTimeout).
        client.set_liveness_timeout(Duration::from_millis(150));
        let err = tokio::time::timeout(Duration::from_secs(1), client.next_message())
            .await
            .expect("liveness timeout must fire")
            .unwrap_err();
        assert!(
            matches!(err, Error::HeartbeatTimeout { limit_ms: 150 }),
            "expected HeartbeatTimeout(150), got {err:?}"
        );
        hold.notify_one();
        server.await.unwrap();
    }
}
