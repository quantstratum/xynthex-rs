// SPDX-License-Identifier: MIT

//! Async WebSocket client (`wss://xynthex.quantstratum.com/ws`) and typed JSON
//! wire frames for market data, order entry, and account state.

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::stream::SplitSink;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::{Error as TungsteniteError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::error::{Error, Result};
use crate::rest::{
    BookLevel, ClosedTotals, EquityPoint, Liquidation, MarkGreeks, OpenOrder, OpenOrderStatus,
    PositionView, SettledRow, UnderlyingGreeks,
};
use crate::types::{
    CashQuanta, CodMode, DEFAULT_CONNECT_TIMEOUT, Lots, OrderLookupBy, OrderType, PositionMode,
    PositionModeRejectReason, PositionSide, Side, Ticks, Tif, TriggerOp, TriggerSource, str_num,
};

/// WebSocket protocol version sent in `hello`.
pub const WS_PROTOCOL_VERSION: u32 = 1;

/// Maximum serialized UTF-8 byte length of a single outgoing WebSocket text frame (64 KiB).
///
/// Outgoing messages exceeding this limit are rejected locally by [`WsClient::send_message`]
/// (and all typed send helpers such as [`WsClient::subscribe`]) with [`Error::InvalidConfig`]
/// before writing anything to the socket, keeping the connection open.
pub const WS_MAX_MESSAGE_BYTES: usize = 65_536;

/// Default maximum number of unread incoming WebSocket messages buffered by
/// [`WsClient`] before closing the connection with [`Error::SlowConsumer`].
pub const DEFAULT_WS_MAX_QUEUE: usize = 4096;

/// Default WebSocket heartbeat interval in milliseconds used when `welcome.heartbeatMs`
/// is absent or zero.
pub const DEFAULT_WS_HEARTBEAT_MS: u64 = 5_000;

const WS_LIVENESS_MULTIPLIER: u64 = 3;
const WS_CLOSE_FLUSH_TIMEOUT: Duration = Duration::from_millis(100);

fn ws_liveness_limit_ms(welcome: &Value) -> u64 {
    let hb_ms = welcome
        .get("heartbeatMs")
        .and_then(Value::as_u64)
        .filter(|&ms| ms > 0)
        .unwrap_or(DEFAULT_WS_HEARTBEAT_MS);
    hb_ms.saturating_mul(WS_LIVENESS_MULTIPLIER)
}

fn ws_handshake_error(payload: &Value) -> Error {
    let reason = payload
        .get("reason")
        .and_then(Value::as_str)
        .map_or_else(|| payload.to_string(), str::to_owned);
    let status = if reason == "NotAuthorized" || reason.starts_with("NotAuthorized:") {
        401
    } else {
        0
    };
    let param = payload
        .get("param")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let detail = payload
        .get("detail")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let text = match (param, detail) {
        (Some(p), Some(d)) => Some(format!("param: {p}, detail: {d}")),
        (Some(p), None) => Some(format!("param: {p}")),
        (None, Some(d)) => Some(d.to_owned()),
        (None, None) => None,
    };
    Error::Api {
        status,
        reason,
        text,
        sub_code: None,
        retry_after: None,
    }
}

#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_false(v: &bool) -> bool {
    !*v
}

const fn default_true() -> bool {
    true
}

/// Subscription scope for WebSocket `subscribe` and `unsubscribe` frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WsScope {
    /// Specific instruments listed in `instruments`.
    Instruments,
    /// All instruments on the exchange.
    All,
    /// Reference prices (index, option forwards, fixings, settlements).
    Reference,
    /// Instrument definitions and status updates only.
    Definitions,
    /// Account-private snapshots and reports (`subscribe` only).
    Account,
}

/// All client-to-server WebSocket JSON frames (tagged by `"type"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ClientMessage {
    /// Initial authentication handshake frame (must be sent within 5s).
    Hello {
        /// Protocol version (`1`).
        protocol: u32,
        /// Ed25519 API or session token.
        token: String,
    },
    /// Subscribe to market data or account updates.
    Subscribe {
        /// Client-chosen request identifier.
        id: u32,
        /// Subscription scope.
        scope: WsScope,
        /// Instrument IDs (only included when `scope == WsScope::Instruments`).
        #[serde(skip_serializing_if = "Option::is_none")]
        instruments: Option<Vec<u32>>,
        /// Request Black-76 option Greeks on `mark` (`instruments`/`all`) or `collateral` /
        /// `accountSnapshot` (`account`) frames. Omitted on the wire when `false`.
        #[serde(default, skip_serializing_if = "is_false")]
        greeks: bool,
        /// Request per-level resting order queues on `bookSnapshot` and `bookDelta` frames
        /// (`instruments` or `all` scope). Omitted on the wire when `false`.
        #[serde(default, skip_serializing_if = "is_false")]
        orders: bool,
    },
    /// Unsubscribe from a market data scope.
    Unsubscribe {
        /// Client-chosen request identifier.
        id: u32,
        /// Subscription scope.
        scope: WsScope,
        /// Instrument IDs (only included when `scope == WsScope::Instruments`).
        #[serde(skip_serializing_if = "Option::is_none")]
        instruments: Option<Vec<u32>>,
    },
    /// Open an order-entry session on this WebSocket connection.
    OpenSession {
        /// Client-chosen request identifier.
        id: u32,
        /// Cancel-on-disconnect policy.
        cod: CodMode,
        /// Replace an existing active order-entry session for this account (omitted when false).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        takeover: bool,
    },
    /// Close the active order-entry session cleanly.
    CloseSession,
    /// Submit a new limit or market order.
    NewOrder {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Unique client order ID (`>= 1`).
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        cl_ord_id: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Order side.
        side: Side,
        /// Order quantity in lots.
        qty: Lots,
        /// Order type (`limit` or `market`).
        ord_type: OrderType,
        /// Limit price in ticks (`Ticks(0)` for market orders).
        price: Ticks,
        /// Time-in-force policy.
        tif: Tif,
        /// Post-only constraint (omitted when false).
        #[serde(default, skip_serializing_if = "is_false")]
        post_only: bool,
        /// Reduce-only constraint (omitted when false).
        #[serde(default, skip_serializing_if = "is_false")]
        reduce_only: bool,
        /// Optional position leg in hedge mode (`long` or `short`; omitted when `None`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        position_side: Option<PositionSide>,
        /// Optional visible display quantity in lots for an iceberg order (omitted when `None`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_qty: Option<Lots>,
    },
    /// Cancel open orders (and optionally triggers) matching scope and side.
    MassCancel {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Optional instrument filter (`None` cancels across all instruments).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instrument: Option<u32>,
        /// Optional side filter (`None` cancels both sides).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        side: Option<Side>,
        /// Whether to also cancel matching conditional triggers.
        #[serde(default, skip_serializing_if = "is_false")]
        triggers: bool,
    },
    /// Cancel an active order by `orderId` or `clOrdId`.
    CancelOrder {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Reference selector (`orderId` or `clOrdId`).
        by: OrderLookupBy,
        /// Exchange order ID (`0` when cancelling by `clOrdId`).
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        order_id: u64,
        /// Client order ID (`0` when cancelling by `orderId`).
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        cl_ord_id: u64,
    },
    /// Replace price and/or quantity of a resting limit order.
    ReplaceOrder {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Reference selector (`orderId` or `clOrdId`).
        by: OrderLookupBy,
        /// Exchange order ID (`0` when replacing by `clOrdId`).
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        order_id: u64,
        /// Client order ID (`0` when replacing by `orderId`).
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        cl_ord_id: u64,
        /// New limit price in ticks.
        price: Ticks,
        /// New quantity in lots.
        qty: Lots,
    },
    /// Request replay of account execution reports starting at `from` (`acctSeq`).
    ReportReplayRequest {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Starting `acctSeq` to replay from.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        from: u64,
    },
    /// Place a conditional trigger order (stop / take-profit).
    PlaceTrigger {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Client order ID for the trigger (`>= 1`).
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        cl_ord_id: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Order side when fired.
        side: Side,
        /// Quantity in lots.
        qty: Lots,
        /// Trigger price source (`last`, `mark`, `index`).
        source: TriggerSource,
        /// Trigger comparison operator (`atOrAbove`, `atOrBelow`).
        op: TriggerOp,
        /// Trigger activation level in ticks.
        level: Ticks,
        /// Child order type (`limit` or `market`).
        ord_type: OrderType,
        /// Child limit price in ticks (`Ticks(0)` for market).
        price: Ticks,
        /// Child TIF (`"gtc"`, `"ioc"`, `"fok"`, or `""` for market).
        tif: String,
        /// Reduce-only constraint flag.
        reduce_only: bool,
        /// Shared OCO group identifier across linked trigger legs (`0` if none).
        /// Manually cancelling one leg does not cancel the other leg.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        oco: u64,
        /// Optional position leg in hedge mode (`long` or `short`; omitted when `None`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        position_side: Option<PositionSide>,
    },
    /// Cancel an active conditional trigger by `clOrdId`.
    CancelTrigger {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Client order ID of the trigger to cancel.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        cl_ord_id: u64,
    },
    /// Change the account's position mode (`oneWay` or `hedge`).
    SetPositionMode {
        /// Client request correlation ID.
        #[serde(
            serialize_with = "str_num::serialize_u64",
            deserialize_with = "str_num::deserialize_u64"
        )]
        req_id: u64,
        /// Target position mode (`oneWay` or `hedge`).
        mode: PositionMode,
    },
}

/// All server-to-client WebSocket JSON frames (tagged by `"type"`).
///
/// Each variant carries the decoded JSON object payload (`serde_json::Value`)
/// so forward-compatible fields never break deserialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ServerMessage {
    /// Handshake acknowledgement (`welcome`).
    Welcome(Value),
    /// Gateway or protocol error (`error`).
    Error(Value),
    /// Subscription acknowledgement (`subscribed`).
    Subscribed(Value),
    /// End of initial instrument definitions snapshot (`definitionsEnd`).
    DefinitionsEnd(Value),
    /// Instrument definition (`instrumentDefinition`).
    InstrumentDefinition(Value),
    /// Instrument status update (`instrumentStatus`).
    InstrumentStatus(Value),
    /// Full or chunked L2 order book snapshot (`bookSnapshot`).
    BookSnapshot(Value),
    /// Incremental L2 order book delta (`bookDelta`).
    BookDelta(Value),
    /// Public trade print (`trade`).
    Trade(Value),
    /// Instrument mark price update (`mark`).
    Mark(Value),
    /// Perpetual funding rate update (`fundingRate`).
    FundingRate(Value),
    /// Underlying index value (`indexValue`).
    IndexValue(Value),
    /// Option forward price (`optionForward`).
    OptionForward(Value),
    /// Settlement fixing sample (`fixing`).
    Fixing(Value),
    /// Final expiry settlement price (`settlement`).
    Settlement(Value),
    /// Reference data snapshot (`refSnapshot`).
    RefSnapshot(Value),
    /// Logical release batch boundary (`releaseEnd`).
    ReleaseEnd(Value),
    /// Server heartbeat (`heartbeat`).
    Heartbeat(Value),
    /// Exchange run status update (`runStatus`).
    RunStatus(Value),
    /// Exchange run ended notification (`runEnded`).
    RunEnded(Value),
    /// Order-entry session info (`sessionInfo`).
    SessionInfo(Value),
    /// Order accepted report (`orderAccepted`).
    OrderAccepted(Value),
    /// Order rejected report (`orderRejected`).
    OrderRejected(Value),
    /// Execution fill report (`fill`).
    Fill(Value),
    /// Order terminal state report (`orderDone`).
    OrderDone(Value),
    /// Order replaced report (`orderReplaced`).
    OrderReplaced(Value),
    /// Order replace rejected report (`replaceRejected`).
    ReplaceRejected(Value),
    /// Order cancel rejected report (`cancelRejected`).
    CancelRejected(Value),
    /// Mass cancel applied report (`massCancelReport`).
    MassCancelReport(Value),
    /// Mass cancel rejected report (`massCancelRejected`).
    MassCancelRejected(Value),
    /// Edge-level pre-core rejection (`edgeReject`).
    EdgeReject(Value),
    /// Account report replay gap notice (`replayGap`).
    ReplayGap(Value),
    /// Account report replay completion notice (`replayComplete`).
    ReplayComplete(Value),
    /// Order session closed notice (`sessionClosed`).
    ///
    /// Known `closeReason` values include `"takenOver"` when another connection
    /// opens an order-entry session with `takeover: true`.
    SessionClosed(Value),
    /// Conditional trigger accepted (`triggerAccepted`).
    TriggerAccepted(Value),
    /// Conditional trigger rejected (`triggerRejected`).
    TriggerRejected(Value),
    /// Conditional trigger fired (`triggerFired`).
    TriggerFired(Value),
    /// Conditional trigger cancelled (`triggerCancelled`).
    TriggerCancelled(Value),
    /// Conditional trigger deferred (`triggerDeferred`).
    TriggerDeferred(Value),
    /// Auto-deleveraging close report (`adlClose`).
    AdlClose(Value),
    /// Liquidation status report (`liquidationStatus`).
    LiquidationStatus(Value),
    /// Account snapshot (`accountSnapshot`).
    AccountSnapshot(Value),
    /// Open order in account snapshot (`openOrder`).
    OpenOrder(Value),
    /// Open trigger in account snapshot (`openTrigger`).
    OpenTrigger(Value),
    /// Position update (`position`).
    Position(Value),
    /// Expiry settlement cashflow (`settled`).
    Settled(Value),
    /// Collateral / cash balance update (`collateral`).
    Collateral(Value),
    /// Account position mode changed report (`positionModeChanged`).
    PositionModeChanged(Value),
    /// Account position mode change rejected report (`positionModeRejected`).
    PositionModeRejected(Value),
}

/// Typed view of a server WebSocket `error` frame ([`ServerMessage::Error`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsErrorFrame {
    /// Server reason string (for example `"NotAuthorized"` or `"Unsupported"`).
    pub reason: String,
    /// Optional request identifier (`id`) for `subscribe`, `unsubscribe`, or `openSession` errors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u32>,
    /// Optional instrument identifier on a refused `subscribe`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<u32>,
    /// Optional client request correlation ID (`reqId`), serialized as a decimal string.
    #[serde(
        default,
        rename = "reqId",
        skip_serializing_if = "Option::is_none",
        serialize_with = "str_num::serialize_opt_u64",
        deserialize_with = "str_num::deserialize_opt_u64"
    )]
    pub req_id: Option<u64>,
    /// Optional client order ID (`clOrdId`), serialized as a decimal string.
    #[serde(
        default,
        rename = "clOrdId",
        skip_serializing_if = "Option::is_none",
        serialize_with = "str_num::serialize_opt_u64",
        deserialize_with = "str_num::deserialize_opt_u64"
    )]
    pub cl_ord_id: Option<u64>,
}

/// Typed view of a server WebSocket `positionModeChanged` report
/// ([`ServerMessage::PositionModeChanged`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsPositionModeChanged {
    /// Per-account monotonic sequence number (`acctSeq`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub acct_seq: Option<u64>,
    /// Core input sequence number (`seq`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub seq: Option<u64>,
    /// Output index within the core input (`index`).
    #[serde(default)]
    pub index: Option<u32>,
    /// Logical timestamp in nanoseconds (`t`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub t: Option<u64>,
    /// Owner session ID (`0` for account-wide position mode changes).
    #[serde(default)]
    pub session: Option<u32>,
    /// Whether this report was replayed.
    #[serde(default)]
    pub replayed: Option<bool>,
    /// Originating request correlation ID (`reqRef`).
    #[serde(
        default,
        rename = "reqRef",
        skip_serializing_if = "Option::is_none",
        with = "str_num::opt_u64_serde"
    )]
    pub req_ref: Option<u64>,
    /// Originating session ID (`reqSession`).
    #[serde(
        default,
        rename = "reqSession",
        skip_serializing_if = "Option::is_none"
    )]
    pub req_session: Option<u32>,
    /// Active account position mode (`oneWay` or `hedge`).
    pub mode: PositionMode,
}

/// Typed view of a server WebSocket `positionModeRejected` report
/// ([`ServerMessage::PositionModeRejected`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsPositionModeRejected {
    /// Per-account monotonic sequence number (`acctSeq`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub acct_seq: Option<u64>,
    /// Core input sequence number (`seq`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub seq: Option<u64>,
    /// Output index within the core input (`index`).
    #[serde(default)]
    pub index: Option<u32>,
    /// Logical timestamp in nanoseconds (`t`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub t: Option<u64>,
    /// Owner session ID.
    #[serde(default)]
    pub session: Option<u32>,
    /// Whether this report was replayed.
    #[serde(default)]
    pub replayed: Option<bool>,
    /// Originating request correlation ID (`reqRef`).
    #[serde(
        default,
        rename = "reqRef",
        skip_serializing_if = "Option::is_none",
        with = "str_num::opt_u64_serde"
    )]
    pub req_ref: Option<u64>,
    /// Originating session ID (`reqSession`).
    #[serde(
        default,
        rename = "reqSession",
        skip_serializing_if = "Option::is_none"
    )]
    pub req_session: Option<u32>,
    /// Structured rejection reason (`OpenPosition`, `LiveOrder`, `OpenTrigger`, `UnknownAccount`).
    pub reason: PositionModeRejectReason,
}

/// Predicted funding rate details attached to a perpetual WebSocket `mark` frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsPredictedFunding {
    /// Predicted funding rate as an exact decimal string.
    pub rate: String,
    /// Premium component as an exact decimal string.
    pub premium: String,
    /// Interest component as an exact decimal string.
    pub interest: String,
    /// Logical timestamp of the next funding settlement in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub next_funding_t: u64,
}

/// Typed view of a server WebSocket `mark` frame ([`ServerMessage::Mark`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsMark {
    /// Market data feed sequence number (`feedSeq`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub feed_seq: Option<u64>,
    /// Logical release timestamp in nanoseconds (`releaseT`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub release_t: Option<u64>,
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Per-instrument sequence number (`instSeq`).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub inst_seq: u64,
    /// Logical event timestamp in nanoseconds (`eventT`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub event_t: Option<u64>,
    /// Mark price as an exact decimal string.
    pub value: String,
    /// Open interest in lots (`None` for spot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_interest: Option<Lots>,
    /// Optional predicted funding rate (perpetuals only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicted_funding: Option<WsPredictedFunding>,
    /// Optional Black-76 option Greeks per unit of the underlying (options only,
    /// when subscribed with `greeks: true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub greeks: Option<MarkGreeks>,
}

/// Per-instrument margin contribution on a WebSocket `collateral` frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsInstrumentMargin {
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Initial margin contribution in cash quanta.
    pub im: CashQuanta,
    /// Maintenance margin contribution in cash quanta.
    pub mm: CashQuanta,
}

/// Typed view of a server WebSocket `collateral` frame ([`ServerMessage::Collateral`])
/// or the embedded `collateral` object in [`WsAccountSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsCollateral {
    /// Collateral view sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub seq: u64,
    /// Logical timestamp in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub t: u64,
    /// USDC cash balance in cash quanta.
    pub cash: CashQuanta,
    /// Base asset balance in `xyzQuantum` units.
    #[serde(
        serialize_with = "str_num::serialize_i128",
        deserialize_with = "str_num::deserialize_i128"
    )]
    pub xyz: i128,
    /// Account equity at marks in cash quanta.
    pub equity: CashQuanta,
    /// Collateral after haircuts in cash quanta.
    pub collateral: CashQuanta,
    /// Initial margin requirement in cash quanta.
    pub im: CashQuanta,
    /// Maintenance margin requirement in cash quanta.
    pub mm: CashQuanta,
    /// Optional per-instrument margin breakdown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margins: Option<Vec<WsInstrumentMargin>>,
    /// Optional open position rows (each option row carries `greeks` when subscribed with `greeks: true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub positions: Option<Vec<PositionView>>,
    /// Optional cumulative realised PnL, fees, and funding from closed positions in the current run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed: Option<ClosedTotals>,
    /// Optional portfolio-level Greeks summed per underlying (present when subscribed with `greeks: true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub greeks: Option<Vec<UnderlyingGreeks>>,
}

/// Typed view of a server WebSocket `bookSnapshot` or `bookDelta` frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsBookUpdate {
    /// Market data feed sequence number (`feedSeq`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub feed_seq: Option<u64>,
    /// Logical release timestamp in nanoseconds (`releaseT`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub release_t: Option<u64>,
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Per-instrument sequence number (`instSeq`).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub inst_seq: u64,
    /// Part index (`0`-based).
    #[serde(default)]
    pub part: u32,
    /// Whether this is the final part of the snapshot or delta.
    #[serde(default = "default_true")]
    pub last_part: bool,
    /// Price levels (each optionally carrying `orders` when subscribed with `orders: true`).
    #[serde(default)]
    pub levels: Vec<BookLevel>,
}

/// Typed view of a server WebSocket `orderAccepted` frame ([`ServerMessage::OrderAccepted`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsOrderAccepted {
    /// Per-account monotonic sequence number (`acctSeq`).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub acct_seq: u64,
    /// Core input sequence number (`seq`).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub seq: u64,
    /// Output index within the core input (`index`).
    pub index: u32,
    /// Logical timestamp in nanoseconds (`t`).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub t: u64,
    /// Owner session identifier.
    pub session: u32,
    /// Whether this report was replayed.
    pub replayed: bool,
    /// Exchange order identifier.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub order_id: u64,
    /// Client order identifier within its session.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub cl_ord_id: u64,
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Order side (`buy` or `sell`).
    pub side: Side,
    /// Cumulative filled quantity in lots.
    pub cum_qty: Lots,
    /// Cumulative filled cash in quanta.
    pub cum_cash: CashQuanta,
    /// Remaining open quantity in lots.
    pub leaves: Lots,
    /// Order status string (for example `"new"`).
    pub status: String,
    /// Originating request reference (`reqRef`).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub req_ref: u64,
    /// Originating session identifier (`reqSession`).
    pub req_session: u32,
    /// Accepted limit price in ticks.
    pub limit: Ticks,
    /// Optional hedge-mode position leg (`long` or `short`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Optional visible display quantity in lots for an iceberg order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_qty: Option<Lots>,
}

/// Typed view of a server WebSocket `openOrder` frame ([`ServerMessage::OpenOrder`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsOpenOrder {
    /// Account snapshot sequence number (`seq`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub seq: Option<u64>,
    /// Logical timestamp in nanoseconds (`t`).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub t: Option<u64>,
    /// Exchange order identifier.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub order_id: u64,
    /// Client order identifier within its session.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub cl_ord_id: u64,
    /// Owner session identifier (`0` for venue liquidation orders).
    pub session: u32,
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Order side (`buy` or `sell`).
    pub side: Side,
    /// Optional hedge-mode position leg (`long` or `short`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Optional visible display quantity in lots for an iceberg order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_qty: Option<Lots>,
    /// Limit price in ticks.
    pub price: Ticks,
    /// Remaining open quantity in lots.
    pub leaves: Lots,
    /// Cumulative filled quantity in lots.
    pub cum_qty: Lots,
    /// Current open order status (`new` or `partiallyFilled`).
    pub status: OpenOrderStatus,
}

/// Typed view of a server WebSocket `accountSnapshot` frame ([`ServerMessage::AccountSnapshot`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WsAccountSnapshot {
    /// Request identifier echoed from the `subscribe` frame.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u32>,
    /// Snapshot sequence number.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub seq: Option<u64>,
    /// Snapshot logical timestamp in nanoseconds.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub t: Option<u64>,
    /// Open orders in the account snapshot.
    #[serde(default)]
    pub orders: Vec<Value>,
    /// Open positions in the account snapshot.
    #[serde(default)]
    pub positions: Vec<Value>,
    /// Open conditional triggers in the account snapshot.
    #[serde(default)]
    pub triggers: Vec<Value>,
    /// Optional collateral snapshot (carries position and portfolio Greeks when subscribed with `greeks: true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collateral: Option<WsCollateral>,
    /// Optional liquidation status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liquidation: Option<Liquidation>,
    /// Optional equity history points.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub equity_history: Option<Vec<EquityPoint>>,
    /// Optional expiry-settled rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled: Option<Vec<SettledRow>>,
    /// Optional active account position mode (`oneWay` or `hedge`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_mode: Option<PositionMode>,
}

impl WsAccountSnapshot {
    /// Decodes [`Self::orders`] into typed [`OpenOrder`] rows (including optional
    /// `display_qty` and `position_side`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if any order entry does not match [`OpenOrder`].
    pub fn open_orders(&self) -> Result<Vec<OpenOrder>> {
        self.orders
            .iter()
            .map(|v| serde_json::from_value::<OpenOrder>(v.clone()).map_err(Error::from))
            .collect()
    }
}

impl ServerMessage {
    /// Parses a [`ServerMessage::Error`] payload into a typed [`WsErrorFrame`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::Error`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the error payload does not match [`WsErrorFrame`].
    pub fn as_error_frame(&self) -> Option<Result<WsErrorFrame>> {
        match self {
            Self::Error(val) => Some(serde_json::from_value(val.clone()).map_err(Error::from)),
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::PositionModeChanged`] payload into a typed
    /// [`WsPositionModeChanged`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::PositionModeChanged`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsPositionModeChanged`].
    pub fn as_position_mode_changed(&self) -> Option<Result<WsPositionModeChanged>> {
        match self {
            Self::PositionModeChanged(val) => {
                Some(serde_json::from_value(val.clone()).map_err(Error::from))
            }
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::PositionModeRejected`] payload into a typed
    /// [`WsPositionModeRejected`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::PositionModeRejected`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsPositionModeRejected`].
    pub fn as_position_mode_rejected(&self) -> Option<Result<WsPositionModeRejected>> {
        match self {
            Self::PositionModeRejected(val) => {
                Some(serde_json::from_value(val.clone()).map_err(Error::from))
            }
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::Mark`] payload into a typed [`WsMark`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::Mark`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsMark`].
    pub fn as_mark(&self) -> Option<Result<WsMark>> {
        match self {
            Self::Mark(val) => Some(serde_json::from_value(val.clone()).map_err(Error::from)),
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::Collateral`] payload into a typed [`WsCollateral`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::Collateral`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsCollateral`].
    pub fn as_collateral(&self) -> Option<Result<WsCollateral>> {
        match self {
            Self::Collateral(val) => Some(serde_json::from_value(val.clone()).map_err(Error::from)),
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::AccountSnapshot`] payload into a typed
    /// [`WsAccountSnapshot`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::AccountSnapshot`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsAccountSnapshot`].
    pub fn as_account_snapshot(&self) -> Option<Result<WsAccountSnapshot>> {
        match self {
            Self::AccountSnapshot(val) => {
                Some(serde_json::from_value(val.clone()).map_err(Error::from))
            }
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::BookSnapshot`] payload into a typed [`WsBookUpdate`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::BookSnapshot`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsBookUpdate`].
    pub fn as_book_snapshot(&self) -> Option<Result<WsBookUpdate>> {
        match self {
            Self::BookSnapshot(val) => {
                Some(serde_json::from_value(val.clone()).map_err(Error::from))
            }
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::BookDelta`] payload into a typed [`WsBookUpdate`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::BookDelta`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsBookUpdate`].
    pub fn as_book_delta(&self) -> Option<Result<WsBookUpdate>> {
        match self {
            Self::BookDelta(val) => Some(serde_json::from_value(val.clone()).map_err(Error::from)),
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::OrderAccepted`] payload into a typed [`WsOrderAccepted`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::OrderAccepted`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsOrderAccepted`].
    pub fn as_order_accepted(&self) -> Option<Result<WsOrderAccepted>> {
        match self {
            Self::OrderAccepted(val) => {
                Some(serde_json::from_value(val.clone()).map_err(Error::from))
            }
            _ => None,
        }
    }

    /// Parses a [`ServerMessage::OpenOrder`] payload into a typed [`WsOpenOrder`].
    ///
    /// Returns `None` if `self` is not [`ServerMessage::OpenOrder`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if the payload does not match [`WsOpenOrder`].
    pub fn as_open_order(&self) -> Option<Result<WsOpenOrder>> {
        match self {
            Self::OpenOrder(val) => Some(serde_json::from_value(val.clone()).map_err(Error::from)),
            _ => None,
        }
    }
}

/// Close frame metadata received from the server when a WebSocket connection closes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WsCloseInfo {
    /// WebSocket close status code (for example `4003`).
    pub code: u16,
    /// UTF-8 close reason string sent by the server (for example `"NotAuthorized:revoked"`).
    pub reason: String,
}

/// Optional flags for [`WsClient::subscribe_with_options`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SubscribeOptions {
    /// Request Black-76 option Greeks on `mark` (`instruments`/`all`) or
    /// `collateral` / `accountSnapshot` (`account`) frames.
    pub greeks: bool,
    /// Request per-level resting order queues on `bookSnapshot` and `bookDelta`
    /// frames (`instruments` or `all` scope).
    pub orders: bool,
}

/// Parameters for [`WsClient::new_order`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewOrderRequest {
    /// Client request correlation ID.
    pub req_id: u64,
    /// Unique client order ID (`>= 1`).
    pub cl_ord_id: u64,
    /// Numeric instrument ID.
    pub instrument: u32,
    /// Order side.
    pub side: Side,
    /// Order quantity in lots.
    pub qty: Lots,
    /// Order type (`limit` or `market`).
    pub ord_type: OrderType,
    /// Limit price in ticks (`Ticks(0)` for market orders).
    pub price: Ticks,
    /// Time-in-force policy.
    pub tif: Tif,
    /// Post-only constraint (omitted on the wire when false).
    pub post_only: bool,
    /// Reduce-only constraint (omitted on the wire when false).
    pub reduce_only: bool,
    /// Optional position leg in hedge mode (`long` or `short`; omitted on the wire when `None`).
    pub position_side: Option<PositionSide>,
    /// Optional visible display quantity in lots for an iceberg order (omitted when `None`).
    pub display_qty: Option<Lots>,
}

/// Parameters for [`WsClient::place_trigger`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaceTriggerParams {
    /// Client request correlation ID.
    pub req_id: u64,
    /// Client order ID (`>= 1`).
    pub cl_ord_id: u64,
    /// Numeric instrument ID.
    pub instrument: u32,
    /// Side when fired.
    pub side: Side,
    /// Quantity in lots.
    pub qty: Lots,
    /// Price source (`last`, `mark`, `index`).
    pub source: TriggerSource,
    /// Comparison operator (`atOrAbove`, `atOrBelow`).
    pub op: TriggerOp,
    /// Trigger activation price in ticks.
    pub level: Ticks,
    /// Child order type (`limit` or `market`).
    pub ord_type: OrderType,
    /// Child limit price in ticks (`Ticks(0)` for market).
    pub price: Ticks,
    /// Child TIF (`None` for market orders, which serializes as `""`).
    pub tif: Option<Tif>,
    /// Reduce-only flag.
    pub reduce_only: bool,
    /// Shared OCO group identifier across linked trigger legs (`0` if none).
    /// Manually cancelling one leg does not cancel the other leg.
    pub oco: u64,
    /// Optional position leg in hedge mode (`long` or `short`; omitted on the wire when `None`).
    pub position_side: Option<PositionSide>,
}

type WsSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

struct QueueState {
    items: VecDeque<Result<ServerMessage>>,
    closed: bool,
    slow_consumer: bool,
    heartbeat_timeout_ms: Option<u64>,
}

async fn push_or_overflow(
    queue: &Mutex<QueueState>,
    notify: &Notify,
    writer: &Mutex<WsSink>,
    slow_consumer: &AtomicBool,
    closed: &AtomicBool,
    max_queue: usize,
    item: Result<ServerMessage>,
) -> bool {
    let overflowed = {
        let mut state = queue.lock().await;
        if state.items.len() >= max_queue {
            state.items.clear();
            state.items.shrink_to_fit();
            state.slow_consumer = true;
            state.closed = true;
            slow_consumer.store(true, Ordering::Release);
            closed.store(true, Ordering::Release);
            true
        } else {
            state.items.push_back(item);
            false
        }
    };
    notify.notify_one();
    if overflowed {
        let mut w = writer.lock().await;
        let _ = w.close().await;
    }
    overflowed
}

/// Async WebSocket client for Xynthex (`/ws`).
///
/// On connect, `WsClient` splits the underlying WebSocket stream and spawns a
/// background reader task that continuously reads incoming frames, answers
/// server `Ping` frames with `Pong` even while the application is not calling
/// [`Self::next_message`], queues decoded [`ServerMessage`] frames up to the
/// configured maximum queue size ([`DEFAULT_WS_MAX_QUEUE`] by default), and
/// marks the connection closed as soon as the peer closes it so subsequent
/// sends return [`Error::ConnectionClosed`].
///
/// If unread messages reach the configured limit and another frame arrives,
/// `WsClient` clears the queue, closes the connection, and returns
/// [`Error::SlowConsumer`] on the next [`Self::next_message`] call and on
/// every subsequent send.
pub struct WsClient {
    writer: Arc<Mutex<WsSink>>,
    queue: Arc<Mutex<QueueState>>,
    notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
    slow_consumer: Arc<AtomicBool>,
    heartbeat_timeout_ms: Arc<AtomicU64>,
    close_info: Arc<std::sync::Mutex<Option<WsCloseInfo>>>,
    max_queue: usize,
    liveness_limit_ms: u64,
    reader_task: Option<JoinHandle<()>>,
    welcome: Value,
}

impl Drop for WsClient {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        if let Some(handle) = self.reader_task.take() {
            handle.abort();
        }
    }
}

impl fmt::Debug for WsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsClient")
            .field("welcome", &self.welcome)
            .field("max_queue", &self.max_queue)
            .field("liveness_limit_ms", &self.liveness_limit_ms)
            .field("closed", &self.closed.load(Ordering::Acquire))
            .field("slow_consumer", &self.slow_consumer.load(Ordering::Acquire))
            .field(
                "heartbeat_timeout_ms",
                &self.heartbeat_timeout_ms.load(Ordering::Acquire),
            )
            .field("close_info", &self.close_reason())
            .finish_non_exhaustive()
    }
}

impl WsClient {
    /// Connects to `url` (e.g. `"wss://xynthex.quantstratum.com/ws"`), sends the
    /// `hello` handshake with `token`, and waits for the `welcome` frame.
    ///
    /// Uses [`DEFAULT_WS_MAX_QUEUE`] as the unread message queue limit and
    /// [`DEFAULT_CONNECT_TIMEOUT`] (10 seconds) as the overall deadline across
    /// TCP connect, TLS handshake, HTTP `101 Switching Protocols` upgrade, and the
    /// `hello -> welcome` exchange. Use [`Self::connect_with_timeout`],
    /// [`Self::connect_with_max_queue`], or [`Self::connect_with_max_queue_and_timeout`]
    /// to customize these limits.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectTimeout`] if the connection, upgrade, or `welcome`
    /// handshake exceeds [`DEFAULT_CONNECT_TIMEOUT`], or [`Error::WebSocket`],
    /// [`Error::Json`], [`Error::ConnectionClosed`], [`Error::SlowConsumer`], or
    /// [`Error::Api`] if the server responds with an `error` frame before `welcome`.
    /// For handshake `error` frames, `reason` holds the server's plain-text reason
    /// string (for example `"NotAuthorized"` or `"NotAuthorized:expired"`), `status`
    /// is `401` for `"NotAuthorized"` (including `"NotAuthorized:*"` variants) and `0`
    /// for other WebSocket errors where the server sent no HTTP status, and any extra
    /// `detail` or `param` field is preserved in `text`.
    pub async fn connect(url: &str, token: &str) -> Result<Self> {
        Self::connect_with_max_queue_and_timeout(
            url,
            token,
            DEFAULT_WS_MAX_QUEUE,
            DEFAULT_CONNECT_TIMEOUT,
        )
        .await
    }

    /// Connects to `url` with a custom overall handshake `timeout`, sends the
    /// `hello` handshake with `token`, and waits for the `welcome` frame.
    ///
    /// Uses [`DEFAULT_WS_MAX_QUEUE`] as the unread message queue limit. The single
    /// `timeout` deadline bounds TCP connect, TLS handshake, HTTP `101` upgrade,
    /// and waiting for the `welcome` frame. On timeout, the socket is dropped
    /// immediately and [`Error::ConnectTimeout`] is returned.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `timeout` is zero, [`Error::ConnectTimeout`]
    /// if the connection or handshake does not complete within `timeout`, or
    /// [`Error::WebSocket`], [`Error::Json`], [`Error::ConnectionClosed`], or
    /// [`Error::Api`].
    pub async fn connect_with_timeout(url: &str, token: &str, timeout: Duration) -> Result<Self> {
        Self::connect_with_max_queue_and_timeout(url, token, DEFAULT_WS_MAX_QUEUE, timeout).await
    }

    /// Connects to `url` with a custom unread message queue limit `max_queue`,
    /// sends the `hello` handshake with `token`, and waits for the `welcome` frame.
    ///
    /// Enforces [`DEFAULT_CONNECT_TIMEOUT`] (10 seconds) across TCP connect, TLS
    /// handshake, HTTP `101` upgrade, and the `hello -> welcome` exchange. If the
    /// number of unread incoming frames reaches `max_queue` and another frame
    /// arrives, `WsClient` clears the queue, closes the connection, and returns
    /// [`Error::SlowConsumer`] on the next [`Self::next_message`] and on every
    /// subsequent send.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `max_queue` is `0`, [`Error::ConnectTimeout`]
    /// if the connection or handshake exceeds [`DEFAULT_CONNECT_TIMEOUT`], or
    /// [`Error::WebSocket`], [`Error::Json`], [`Error::ConnectionClosed`],
    /// [`Error::SlowConsumer`], or [`Error::Api`] if the server responds with an
    /// `error` frame before `welcome`. For handshake `error` frames, `reason`
    /// holds the server's plain-text reason string, `status` is `401` for
    /// `"NotAuthorized"` (including `"NotAuthorized:*"` variants) and `0` for
    /// other WebSocket errors where no HTTP status was sent, and any extra
    /// `detail` or `param` field is preserved in `text`.
    pub async fn connect_with_max_queue(url: &str, token: &str, max_queue: usize) -> Result<Self> {
        Self::connect_with_max_queue_and_timeout(url, token, max_queue, DEFAULT_CONNECT_TIMEOUT)
            .await
    }

    /// Connects to `url` with both a custom unread message queue limit `max_queue`
    /// and a custom overall connect/handshake `timeout`.
    ///
    /// The single `timeout` deadline bounds TCP connect, TLS handshake, HTTP `101`
    /// upgrade, sending `hello`, and receiving `welcome`. On timeout, the socket is
    /// dropped immediately and [`Error::ConnectTimeout`] is returned.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `max_queue` is `0` or `timeout` is zero,
    /// [`Error::ConnectTimeout`] if the connection or handshake does not complete
    /// within `timeout`, or [`Error::WebSocket`], [`Error::Json`],
    /// [`Error::ConnectionClosed`], or [`Error::Api`].
    pub async fn connect_with_max_queue_and_timeout(
        url: &str,
        token: &str,
        max_queue: usize,
        timeout: Duration,
    ) -> Result<Self> {
        if max_queue == 0 {
            return Err(Error::InvalidConfig(
                "websocket max_queue must be at least 1".to_owned(),
            ));
        }
        if timeout.is_zero() {
            return Err(Error::InvalidConfig(
                "connect timeout must be greater than zero".to_owned(),
            ));
        }

        let hello = ClientMessage::Hello {
            protocol: WS_PROTOCOL_VERSION,
            token: token.to_owned(),
        };
        let hello_text = serde_json::to_string(&hello)?;
        if hello_text.len() > WS_MAX_MESSAGE_BYTES {
            return Err(Error::InvalidConfig(format!(
                "WebSocket message size {} bytes exceeds limit of {} bytes",
                hello_text.len(),
                WS_MAX_MESSAGE_BYTES
            )));
        }

        let deadline = Instant::now() + timeout;

        let (mut ws_stream, _) = tokio::time::timeout_at(deadline, connect_async(url))
            .await
            .map_err(|_| Error::ConnectTimeout {
                timeout,
                stage: "ws-upgrade",
            })??;

        let welcome = tokio::time::timeout_at(deadline, async {
            ws_stream.send(Message::Text(hello_text.into())).await?;
            loop {
                match ws_stream.next().await {
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<ServerMessage>(text.as_str())? {
                            ServerMessage::Welcome(w) => return Ok(w),
                            ServerMessage::Error(e) => return Err(ws_handshake_error(&e)),
                            other => {
                                return Err(Error::InvalidConfig(format!(
                                    "expected welcome frame after hello, got {other:?}"
                                )));
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        ws_stream.send(Message::Pong(payload)).await?;
                    }
                    Some(Ok(Message::Pong(_) | Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_))) | None => return Err(Error::ConnectionClosed),
                    Some(Ok(Message::Binary(_))) => {
                        return Err(Error::InvalidConfig(
                            "unexpected binary frame on json websocket".to_owned(),
                        ));
                    }
                    Some(Err(
                        TungsteniteError::ConnectionClosed
                        | TungsteniteError::AlreadyClosed
                        | TungsteniteError::Protocol(ProtocolError::ResetWithoutClosingHandshake),
                    )) => return Err(Error::ConnectionClosed),
                    Some(Err(err)) => return Err(Error::from(err)),
                }
            }
        })
        .await
        .map_err(|_| Error::ConnectTimeout {
            timeout,
            stage: "ws-welcome",
        })??;

        let liveness_limit_ms = ws_liveness_limit_ms(&welcome);
        let (sink, mut stream) = ws_stream.split();
        let writer = Arc::new(Mutex::new(sink));
        let closed = Arc::new(AtomicBool::new(false));
        let slow_consumer = Arc::new(AtomicBool::new(false));
        let heartbeat_timeout_ms = Arc::new(AtomicU64::new(0));
        let close_info = Arc::new(std::sync::Mutex::new(None));
        let queue = Arc::new(Mutex::new(QueueState {
            items: VecDeque::new(),
            closed: false,
            slow_consumer: false,
            heartbeat_timeout_ms: None,
        }));
        let notify = Arc::new(Notify::new());

        let reader_writer = Arc::clone(&writer);
        let reader_closed = Arc::clone(&closed);
        let reader_slow_consumer = Arc::clone(&slow_consumer);
        let reader_heartbeat_timeout_ms = Arc::clone(&heartbeat_timeout_ms);
        let reader_close_info = Arc::clone(&close_info);
        let reader_queue = Arc::clone(&queue);
        let reader_notify = Arc::clone(&notify);
        let reader_task = tokio::spawn(async move {
            loop {
                let next_item = match tokio::time::timeout(
                    Duration::from_millis(liveness_limit_ms),
                    stream.next(),
                )
                .await
                {
                    Ok(Some(item)) => item,
                    Ok(None) => break,
                    Err(_) => {
                        reader_heartbeat_timeout_ms.store(liveness_limit_ms, Ordering::Release);
                        reader_closed.store(true, Ordering::Release);
                        {
                            let mut state = reader_queue.lock().await;
                            state.heartbeat_timeout_ms = Some(liveness_limit_ms);
                            state.closed = true;
                        }
                        reader_notify.notify_one();
                        let mut w = reader_writer.lock().await;
                        let _ = tokio::time::timeout(WS_CLOSE_FLUSH_TIMEOUT, w.close()).await;
                        return;
                    }
                };
                match next_item {
                    Ok(Message::Text(text)) => {
                        let parsed = serde_json::from_str::<ServerMessage>(text.as_str())
                            .map_err(Error::from);
                        if push_or_overflow(
                            &reader_queue,
                            &reader_notify,
                            &reader_writer,
                            &reader_slow_consumer,
                            &reader_closed,
                            max_queue,
                            parsed,
                        )
                        .await
                        {
                            return;
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        let mut w = reader_writer.lock().await;
                        if let Err(err) = w.send(Message::Pong(payload)).await {
                            reader_closed.store(true, Ordering::Release);
                            {
                                let mut state = reader_queue.lock().await;
                                if state.items.len() < max_queue {
                                    state.items.push_back(Err(Error::from(err)));
                                }
                                state.closed = true;
                            }
                            reader_notify.notify_one();
                            return;
                        }
                    }
                    Ok(Message::Pong(_) | Message::Frame(_)) => {}
                    Ok(Message::Close(maybe_frame)) => {
                        if let Some(frame) = maybe_frame {
                            let mut guard = reader_close_info
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            *guard = Some(WsCloseInfo {
                                code: frame.code.into(),
                                reason: frame.reason.to_string(),
                            });
                        }
                        reader_closed.store(true, Ordering::Release);
                        {
                            let mut state = reader_queue.lock().await;
                            state.closed = true;
                        }
                        reader_notify.notify_one();
                        return;
                    }
                    Ok(Message::Binary(_)) => {
                        let err = Err(Error::InvalidConfig(
                            "unexpected binary frame on json websocket".to_owned(),
                        ));
                        if push_or_overflow(
                            &reader_queue,
                            &reader_notify,
                            &reader_writer,
                            &reader_slow_consumer,
                            &reader_closed,
                            max_queue,
                            err,
                        )
                        .await
                        {
                            return;
                        }
                    }
                    Err(
                        TungsteniteError::ConnectionClosed
                        | TungsteniteError::AlreadyClosed
                        | TungsteniteError::Protocol(ProtocolError::ResetWithoutClosingHandshake),
                    ) => {
                        reader_closed.store(true, Ordering::Release);
                        {
                            let mut state = reader_queue.lock().await;
                            state.closed = true;
                        }
                        reader_notify.notify_one();
                        return;
                    }
                    Err(err) => {
                        reader_closed.store(true, Ordering::Release);
                        {
                            let mut state = reader_queue.lock().await;
                            if state.items.len() < max_queue {
                                state.items.push_back(Err(Error::from(err)));
                            }
                            state.closed = true;
                        }
                        reader_notify.notify_one();
                        return;
                    }
                }
            }
            reader_closed.store(true, Ordering::Release);
            {
                let mut state = reader_queue.lock().await;
                state.closed = true;
            }
            reader_notify.notify_one();
        });

        Ok(Self {
            writer,
            queue,
            notify,
            closed,
            slow_consumer,
            heartbeat_timeout_ms,
            close_info,
            max_queue,
            liveness_limit_ms,
            reader_task: Some(reader_task),
            welcome,
        })
    }

    /// Returns the `welcome` payload received during the handshake.
    #[inline]
    #[must_use]
    pub fn welcome(&self) -> &Value {
        &self.welcome
    }

    /// Returns the configured maximum number of unread incoming messages.
    #[inline]
    #[must_use]
    pub const fn max_queue(&self) -> usize {
        self.max_queue
    }

    /// Returns the silent-cut liveness limit (`3 * welcome.heartbeatMs`, defaulting
    /// to `15_000 ms` when `heartbeatMs` is absent or zero).
    #[inline]
    #[must_use]
    pub const fn liveness_timeout(&self) -> Duration {
        Duration::from_millis(self.liveness_limit_ms)
    }

    /// Returns the close code and reason sent by the server in a WebSocket
    /// `Close` frame, if any.
    ///
    /// Returns `None` while the connection is open, if the server sent an empty
    /// `Close` frame without a status code, or if the TCP connection was dropped
    /// without a `Close` frame.
    #[inline]
    #[must_use]
    pub fn close_reason(&self) -> Option<WsCloseInfo> {
        self.close_info
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn closed_error(&self) -> Option<Error> {
        if self.slow_consumer.load(Ordering::Acquire) {
            return Some(Error::SlowConsumer {
                limit: self.max_queue,
            });
        }
        let hb_limit = self.heartbeat_timeout_ms.load(Ordering::Acquire);
        if hb_limit > 0 {
            return Some(Error::HeartbeatTimeout { limit_ms: hb_limit });
        }
        if self.closed.load(Ordering::Acquire) {
            if self.slow_consumer.load(Ordering::Acquire) {
                return Some(Error::SlowConsumer {
                    limit: self.max_queue,
                });
            }
            let hb_limit = self.heartbeat_timeout_ms.load(Ordering::Acquire);
            if hb_limit > 0 {
                return Some(Error::HeartbeatTimeout { limit_ms: hb_limit });
            }
            return Some(Error::ConnectionClosed);
        }
        None
    }

    /// Sends an arbitrary [`ClientMessage`] as a UTF-8 JSON text frame.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the serialized JSON frame exceeds
    /// [`WS_MAX_MESSAGE_BYTES`] (`65,536` bytes), without writing to the socket
    /// or closing the connection. Also returns [`Error::SlowConsumer`] if the
    /// unread queue previously overflowed, [`Error::HeartbeatTimeout`] if the
    /// server went silent past the liveness limit, [`Error::ConnectionClosed`]
    /// if the connection has already closed, or [`Error::Json`] /
    /// [`Error::WebSocket`].
    pub async fn send_message(&mut self, msg: &ClientMessage) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let text = serde_json::to_string(msg)?;
        if text.len() > WS_MAX_MESSAGE_BYTES {
            return Err(Error::InvalidConfig(format!(
                "WebSocket message size {} bytes exceeds limit of {} bytes",
                text.len(),
                WS_MAX_MESSAGE_BYTES
            )));
        }
        let mut w = self.writer.lock().await;
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        if let Err(err) = w.send(Message::Text(text.into())).await {
            if self.slow_consumer.load(Ordering::Acquire) {
                return Err(Error::SlowConsumer {
                    limit: self.max_queue,
                });
            }
            let hb_limit = self.heartbeat_timeout_ms.load(Ordering::Acquire);
            if hb_limit > 0 {
                return Err(Error::HeartbeatTimeout { limit_ms: hb_limit });
            }
            self.closed.store(true, Ordering::Release);
            return Err(err.into());
        }
        Ok(())
    }

    /// Subscribes to a market data or account scope (without option Greeks or order queues).
    ///
    /// Does not include `"greeks"` or `"orders"` on the wire for backward compatibility.
    /// Use [`Self::subscribe_with_options`] (or [`Self::subscribe_with_greeks`]) to opt in
    /// to Black-76 option Greeks and/or per-level resting order queues.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the serialized JSON frame exceeds
    /// [`WS_MAX_MESSAGE_BYTES`] (`65,536` bytes) (for example with an oversized
    /// `instruments` list), without writing to the socket or closing the
    /// connection. Also returns [`Error::SlowConsumer`],
    /// [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`],
    /// [`Error::Json`], or [`Error::WebSocket`].
    pub async fn subscribe(
        &mut self,
        id: u32,
        scope: WsScope,
        instruments: Option<Vec<u32>>,
    ) -> Result<()> {
        self.subscribe_with_options(id, scope, instruments, SubscribeOptions::default())
            .await
    }

    /// Subscribes to a market data or account scope with an explicit `greeks` flag.
    ///
    /// When `greeks` is `true`, serializes `"greeks": true` so the server includes
    /// Black-76 option Greeks on `mark` frames (`WsScope::Instruments` / `WsScope::All`)
    /// or on `collateral` and `accountSnapshot` frames (`WsScope::Account`).
    /// When `greeks` is `false`, `"greeks"` is omitted from the JSON frame.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the serialized JSON frame exceeds
    /// [`WS_MAX_MESSAGE_BYTES`] (`65,536` bytes), without writing to the socket
    /// or closing the connection. Also returns [`Error::SlowConsumer`],
    /// [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`],
    /// [`Error::Json`], or [`Error::WebSocket`].
    pub async fn subscribe_with_greeks(
        &mut self,
        id: u32,
        scope: WsScope,
        instruments: Option<Vec<u32>>,
        greeks: bool,
    ) -> Result<()> {
        self.subscribe_with_options(
            id,
            scope,
            instruments,
            SubscribeOptions {
                greeks,
                orders: false,
            },
        )
        .await
    }

    /// Subscribes to a market data or account scope with explicit [`SubscribeOptions`].
    ///
    /// Any flag left `false` is omitted from the serialized JSON frame for backward
    /// compatibility with older servers.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the serialized JSON frame exceeds
    /// [`WS_MAX_MESSAGE_BYTES`] (`65,536` bytes), without writing to the socket
    /// or closing the connection. Also returns [`Error::SlowConsumer`],
    /// [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`],
    /// [`Error::Json`], or [`Error::WebSocket`].
    pub async fn subscribe_with_options(
        &mut self,
        id: u32,
        scope: WsScope,
        instruments: Option<Vec<u32>>,
        options: SubscribeOptions,
    ) -> Result<()> {
        let inst = if scope == WsScope::Instruments {
            instruments
        } else {
            None
        };
        self.send_message(&ClientMessage::Subscribe {
            id,
            scope,
            instruments: inst,
            greeks: options.greeks,
            orders: options.orders,
        })
        .await
    }

    /// Unsubscribes from a market data scope.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the serialized JSON frame exceeds
    /// [`WS_MAX_MESSAGE_BYTES`] (`65,536` bytes), without writing to the socket
    /// or closing the connection. Also returns [`Error::SlowConsumer`],
    /// [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`],
    /// [`Error::Json`], or [`Error::WebSocket`].
    pub async fn unsubscribe(
        &mut self,
        id: u32,
        scope: WsScope,
        instruments: Option<Vec<u32>>,
    ) -> Result<()> {
        let inst = if scope == WsScope::Instruments {
            instruments
        } else {
            None
        };
        self.send_message(&ClientMessage::Unsubscribe {
            id,
            scope,
            instruments: inst,
        })
        .await
    }

    /// Opens an order-entry session with the given cancel-on-disconnect mode.
    ///
    /// Sends `takeover: false` (omitted on the wire). Use
    /// [`Self::open_session_with_takeover`] to explicitly replace an existing
    /// active session for the account.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn open_session(&mut self, id: u32, cod: CodMode) -> Result<()> {
        self.open_session_with_takeover(id, cod, false).await
    }

    /// Opens an order-entry session with the given cancel-on-disconnect mode and
    /// explicit `takeover` flag.
    ///
    /// When `takeover` is `true`, an existing active order-entry session for the
    /// account is displaced and notified with `sessionClosed` (`"closeReason": "takenOver"`).
    /// When `takeover` is `false`, the field is omitted from the JSON frame.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn open_session_with_takeover(
        &mut self,
        id: u32,
        cod: CodMode,
        takeover: bool,
    ) -> Result<()> {
        self.send_message(&ClientMessage::OpenSession { id, cod, takeover })
            .await
    }

    /// Closes the active order-entry session.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn close_session(&mut self) -> Result<()> {
        self.send_message(&ClientMessage::CloseSession).await
    }

    /// Submits a new order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn new_order(&mut self, req: NewOrderRequest) -> Result<()> {
        self.send_message(&ClientMessage::NewOrder {
            req_id: req.req_id,
            cl_ord_id: req.cl_ord_id,
            instrument: req.instrument,
            side: req.side,
            qty: req.qty,
            ord_type: req.ord_type,
            price: req.price,
            tif: req.tif,
            post_only: req.post_only,
            reduce_only: req.reduce_only,
            position_side: req.position_side,
            display_qty: req.display_qty,
        })
        .await
    }

    /// Cancels open orders (and optionally triggers) matching `instrument` and `side`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn mass_cancel(
        &mut self,
        req_id: u64,
        instrument: Option<u32>,
        side: Option<Side>,
        triggers: bool,
    ) -> Result<()> {
        self.send_message(&ClientMessage::MassCancel {
            req_id,
            instrument,
            side,
            triggers,
        })
        .await
    }

    /// Cancels an active order by `orderId` or `clOrdId`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn cancel_order(
        &mut self,
        req_id: u64,
        by: OrderLookupBy,
        order_id: u64,
        cl_ord_id: u64,
    ) -> Result<()> {
        self.send_message(&ClientMessage::CancelOrder {
            req_id,
            by,
            order_id,
            cl_ord_id,
        })
        .await
    }

    /// Replaces a resting limit order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn replace_order(
        &mut self,
        req_id: u64,
        by: OrderLookupBy,
        order_id: u64,
        cl_ord_id: u64,
        price: Ticks,
        qty: Lots,
    ) -> Result<()> {
        self.send_message(&ClientMessage::ReplaceOrder {
            req_id,
            by,
            order_id,
            cl_ord_id,
            price,
            qty,
        })
        .await
    }

    /// Requests replay of account execution reports starting at `from`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn report_replay_request(&mut self, req_id: u64, from: u64) -> Result<()> {
        self.send_message(&ClientMessage::ReportReplayRequest { req_id, from })
            .await
    }

    /// Places a conditional trigger order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn place_trigger(&mut self, params: PlaceTriggerParams) -> Result<()> {
        let tif_str = match params.tif {
            Some(Tif::Gtc) => "gtc".to_owned(),
            Some(Tif::Ioc) => "ioc".to_owned(),
            Some(Tif::Fok) => "fok".to_owned(),
            None => String::new(),
        };
        self.send_message(&ClientMessage::PlaceTrigger {
            req_id: params.req_id,
            cl_ord_id: params.cl_ord_id,
            instrument: params.instrument,
            side: params.side,
            qty: params.qty,
            source: params.source,
            op: params.op,
            level: params.level,
            ord_type: params.ord_type,
            price: params.price,
            tif: tif_str,
            reduce_only: params.reduce_only,
            oco: params.oco,
            position_side: params.position_side,
        })
        .await
    }

    /// Cancels an active conditional trigger by `clOrdId`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn cancel_trigger(&mut self, req_id: u64, cl_ord_id: u64) -> Result<()> {
        self.send_message(&ClientMessage::CancelTrigger { req_id, cl_ord_id })
            .await
    }

    /// Requests a position mode change (`oneWay` or `hedge`).
    ///
    /// The server responds with [`ServerMessage::PositionModeChanged`] or
    /// [`ServerMessage::PositionModeRejected`] referencing `req_id` in `reqRef`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] or [`Error::WebSocket`].
    pub async fn set_position_mode(&mut self, req_id: u64, mode: PositionMode) -> Result<()> {
        self.send_message(&ClientMessage::SetPositionMode { req_id, mode })
            .await
    }

    /// Reads the next server JSON frame queued by the background reader task.
    ///
    /// Server WebSocket `Ping` frames are answered automatically in the background
    /// even when the application is not awaiting `next_message`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SlowConsumer`] if the unread message queue exceeded the
    /// configured limit, [`Error::HeartbeatTimeout`] if nothing arrived from the
    /// server within `3 * welcome.heartbeatMs`, [`Error::ConnectionClosed`],
    /// [`Error::WebSocket`], or [`Error::Json`].
    pub async fn next_message(&mut self) -> Result<ServerMessage> {
        loop {
            {
                let mut state = self.queue.lock().await;
                if state.slow_consumer {
                    return Err(Error::SlowConsumer {
                        limit: self.max_queue,
                    });
                }
                if let Some(limit_ms) = state.heartbeat_timeout_ms {
                    return Err(Error::HeartbeatTimeout { limit_ms });
                }
                if let Some(item) = state.items.pop_front() {
                    return item;
                }
                if state.closed {
                    return Err(Error::ConnectionClosed);
                }
            }
            self.notify.notified().await;
        }
    }

    /// Sends a WebSocket close frame and stops the background reader task.
    ///
    /// # Errors
    ///
    /// Returns [`Error::WebSocket`].
    pub async fn close(&mut self) -> Result<()> {
        self.closed.store(true, Ordering::Release);
        {
            let mut state = self.queue.lock().await;
            state.closed = true;
            state.items.clear();
        }
        self.notify.notify_one();
        let res = {
            let mut w = self.writer.lock().await;
            w.close().await
        };
        if let Some(handle) = self.reader_task.take() {
            handle.abort();
        }
        res?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_frames_serialize_with_camel_case_and_string_integers() {
        let hello = serde_json::to_value(&ClientMessage::Hello {
            protocol: 1,
            token: "abc.def".to_owned(),
        })
        .unwrap();
        assert_eq!(hello["type"], "hello");
        assert_eq!(hello["protocol"], 1);
        assert_eq!(hello["token"], "abc.def");

        let sub = serde_json::to_value(&ClientMessage::Subscribe {
            id: 7,
            scope: WsScope::All,
            instruments: None,
            greeks: false,
            orders: false,
        })
        .unwrap();
        assert_eq!(sub["type"], "subscribe");
        assert_eq!(sub["scope"], "all");
        assert!(sub.get("instruments").is_none());
        assert!(sub.get("greeks").is_none());
        assert!(sub.get("orders").is_none());

        let sub_orders = serde_json::to_value(&ClientMessage::Subscribe {
            id: 8,
            scope: WsScope::Instruments,
            instruments: Some(vec![42]),
            greeks: false,
            orders: true,
        })
        .unwrap();
        assert_eq!(sub_orders["orders"], true);
        assert!(sub_orders.get("greeks").is_none());

        let new_ord = serde_json::to_value(&ClientMessage::NewOrder {
            req_id: 1,
            cl_ord_id: 42,
            instrument: 3,
            side: Side::Buy,
            qty: Lots(10),
            ord_type: OrderType::Limit,
            price: Ticks(99_500),
            tif: Tif::Gtc,
            post_only: false,
            reduce_only: false,
            position_side: None,
            display_qty: None,
        })
        .unwrap();
        assert_eq!(new_ord["type"], "newOrder");
        assert_eq!(new_ord["reqId"], "1");
        assert_eq!(new_ord["clOrdId"], "42");
        assert_eq!(new_ord["qty"], "10");
        assert_eq!(new_ord["price"], "99500");
        assert_eq!(new_ord["ordType"], "limit");
        assert_eq!(new_ord["tif"], "gtc");
        assert!(new_ord.get("postOnly").is_none());
        assert!(new_ord.get("reduceOnly").is_none());
        assert!(new_ord.get("positionSide").is_none());
        assert!(new_ord.get("displayQty").is_none());

        let flagged_ord = serde_json::to_value(&ClientMessage::NewOrder {
            req_id: 2,
            cl_ord_id: 43,
            instrument: 3,
            side: Side::Sell,
            qty: Lots(5),
            ord_type: OrderType::Limit,
            price: Ticks(100_000),
            tif: Tif::Gtc,
            post_only: true,
            reduce_only: true,
            position_side: Some(PositionSide::Short),
            display_qty: Some(Lots(2)),
        })
        .unwrap();
        assert_eq!(flagged_ord["postOnly"], true);
        assert_eq!(flagged_ord["reduceOnly"], true);
        assert_eq!(flagged_ord["positionSide"], "short");
        assert_eq!(flagged_ord["displayQty"], "2");

        let mc = serde_json::to_value(&ClientMessage::MassCancel {
            req_id: 99,
            instrument: Some(3),
            side: Some(Side::Buy),
            triggers: true,
        })
        .unwrap();
        assert_eq!(mc["type"], "massCancel");
        assert_eq!(mc["reqId"], "99");
        assert_eq!(mc["instrument"], 3);
        assert_eq!(mc["side"], "buy");
        assert_eq!(mc["triggers"], true);

        let mc_all = serde_json::to_value(&ClientMessage::MassCancel {
            req_id: 100,
            instrument: None,
            side: None,
            triggers: false,
        })
        .unwrap();
        assert_eq!(mc_all["type"], "massCancel");
        assert_eq!(mc_all["reqId"], "100");
        assert!(mc_all.get("instrument").is_none());
        assert!(mc_all.get("side").is_none());
        assert!(mc_all.get("triggers").is_none());
    }

    #[test]
    fn server_frames_deserialize_all_major_variants() {
        let samples = [
            r#"{"type":"welcome","protocol":1,"feed":1}"#,
            r#"{"type":"bookSnapshot","instrument":1,"levels":[]}"#,
            r#"{"type":"orderAccepted","orderId":"10","clOrdId":"42"}"#,
            r#"{"type":"fill","tradeId":"5","qty":"2"}"#,
            r#"{"type":"orderDone","orderId":"10","cancelReason":"reduceOnly"}"#,
            r#"{"type":"massCancelReport","acctSeq":"12","seq":"30","index":0,"t":"1000","session":5,"replayed":false,"reqRef":"99","reqSession":5,"instrument":3,"side":"buy","triggers":true,"orders":2,"triggersCancelled":1}"#,
            r#"{"type":"massCancelRejected","acctSeq":"13","seq":"31","index":0,"t":"1001","session":5,"replayed":false,"reqRef":"100","reqSession":5,"instrument":99,"side":null,"triggers":false,"reason":"UnknownInstrument"}"#,
            r#"{"type":"triggerAccepted","triggerId":"7"}"#,
            r#"{"type":"accountSnapshot","account":42}"#,
            r#"{"type":"liquidationStatus","state":"started"}"#,
        ];
        for raw in samples {
            let parsed = serde_json::from_str::<ServerMessage>(raw).unwrap();
            assert!(!format!("{parsed:?}").is_empty());
        }
        assert!(matches!(
            serde_json::from_str::<ServerMessage>(samples[5]).unwrap(),
            ServerMessage::MassCancelReport(_)
        ));
        assert!(matches!(
            serde_json::from_str::<ServerMessage>(samples[6]).unwrap(),
            ServerMessage::MassCancelRejected(_)
        ));
    }

    #[test]
    fn collateral_and_account_snapshot_decode_v1_2_1_positions() {
        let collateral_raw = r#"{
            "type": "collateral",
            "seq": "50",
            "t": "1000",
            "cash": "1000000",
            "xyz": "0",
            "equity": "1000000",
            "collateral": "1000000",
            "im": "0",
            "mm": "0",
            "positions": [
                {
                    "positionId": "1",
                    "instrument": 1,
                    "lots": "5",
                    "basis": "500000",
                    "entryPrice": "100.0",
                    "mark": "101.0",
                    "upnl": "5000",
                    "realised": "0",
                    "fees": "100",
                    "funding": "0"
                }
            ]
        }"#;
        let parsed = serde_json::from_str::<ServerMessage>(collateral_raw).unwrap();
        let ServerMessage::Collateral(val) = parsed else {
            panic!("expected ServerMessage::Collateral");
        };
        let rows: Vec<crate::rest::PositionView> =
            serde_json::from_value(val["positions"].clone()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].position_id, "1");
        assert_eq!(rows[0].im, None);
        assert_eq!(rows[0].greeks, None);
    }

    #[test]
    fn open_session_takeover_and_session_closed_taken_over() {
        let normal = serde_json::to_value(&ClientMessage::OpenSession {
            id: 3,
            cod: CodMode::On,
            takeover: false,
        })
        .unwrap();
        assert_eq!(normal["type"], "openSession");
        assert_eq!(normal["id"], 3);
        assert_eq!(normal["cod"], "on");
        assert!(normal.get("takeover").is_none());

        let takeover_json = serde_json::to_string(&ClientMessage::OpenSession {
            id: 4,
            cod: CodMode::Off,
            takeover: true,
        })
        .unwrap();
        assert!(takeover_json.contains(r#""takeover":true"#));
        let takeover_val: Value = serde_json::from_str(&takeover_json).unwrap();
        assert_eq!(takeover_val["type"], "openSession");
        assert_eq!(takeover_val["id"], 4);
        assert_eq!(takeover_val["cod"], "off");
        assert_eq!(takeover_val["takeover"], true);

        let closed_raw = r#"{"type":"sessionClosed","session":5,"closeReason":"takenOver"}"#;
        let parsed = serde_json::from_str::<ServerMessage>(closed_raw).unwrap();
        let ServerMessage::SessionClosed(val) = parsed else {
            panic!("expected ServerMessage::SessionClosed");
        };
        assert_eq!(val["closeReason"], "takenOver");
    }

    #[test]
    fn ws_error_frame_decodes_optional_req_id_and_cl_ord_id() {
        let with_ids = r#"{"type":"error","reason":"Unsupported","reqId":"77","clOrdId":"1001"}"#;
        let parsed = serde_json::from_str::<ServerMessage>(with_ids).unwrap();
        let err_frame = parsed.as_error_frame().unwrap().unwrap();
        assert_eq!(
            err_frame,
            WsErrorFrame {
                reason: "Unsupported".to_owned(),
                id: None,
                instrument: None,
                req_id: Some(77),
                cl_ord_id: Some(1001),
            }
        );

        let minimal = r#"{"type":"error","reason":"NotAuthorized"}"#;
        let parsed_min = serde_json::from_str::<ServerMessage>(minimal).unwrap();
        let err_min = parsed_min.as_error_frame().unwrap().unwrap();
        assert_eq!(
            err_min,
            WsErrorFrame {
                reason: "NotAuthorized".to_owned(),
                id: None,
                instrument: None,
                req_id: None,
                cl_ord_id: None,
            }
        );
    }

    #[test]
    fn ws_hedge_mode_frames_serialize_and_deserialize() {
        let set_mode = serde_json::to_value(&ClientMessage::SetPositionMode {
            req_id: 77,
            mode: PositionMode::Hedge,
        })
        .unwrap();
        assert_eq!(set_mode["type"], "setPositionMode");
        assert_eq!(set_mode["reqId"], "77");
        assert_eq!(set_mode["mode"], "hedge");

        let changed_raw = r#"{"type":"positionModeChanged","acctSeq":"10","seq":"20","index":0,"t":"1000","session":0,"replayed":false,"reqRef":"77","reqSession":5,"mode":"hedge"}"#;
        let changed = serde_json::from_str::<ServerMessage>(changed_raw).unwrap();
        let parsed_changed = changed.as_position_mode_changed().unwrap().unwrap();
        assert_eq!(parsed_changed.req_ref, Some(77));
        assert_eq!(parsed_changed.req_session, Some(5));
        assert_eq!(parsed_changed.session, Some(0));
        assert_eq!(parsed_changed.mode, PositionMode::Hedge);

        let rejected_raw = r#"{"type":"positionModeRejected","acctSeq":"11","seq":"21","index":0,"t":"1001","session":5,"replayed":false,"reqRef":"78","reqSession":5,"reason":"OpenPosition"}"#;
        let rejected = serde_json::from_str::<ServerMessage>(rejected_raw).unwrap();
        let parsed_rejected = rejected.as_position_mode_rejected().unwrap().unwrap();
        assert_eq!(parsed_rejected.req_ref, Some(78));
        assert_eq!(parsed_rejected.req_session, Some(5));
        assert_eq!(
            parsed_rejected.reason,
            PositionModeRejectReason::OpenPosition
        );

        let snapshot_raw = r#"{"type":"accountSnapshot","account":42,"positionMode":"hedge"}"#;
        let snapshot = serde_json::from_str::<ServerMessage>(snapshot_raw).unwrap();
        let ServerMessage::AccountSnapshot(val) = snapshot else {
            panic!("expected AccountSnapshot");
        };
        let mode: PositionMode = serde_json::from_value(val["positionMode"].clone()).unwrap();
        assert_eq!(mode, PositionMode::Hedge);
    }

    #[tokio::test]
    async fn ws_idle_client_answers_pings_in_background_and_accepts_order() {
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();

            // Expect hello and reply with welcome.
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1,"heartbeatMs":40}"#.into(),
            ))
            .await
            .unwrap();

            // Send 5 pings (exceeding 3 heartbeat intervals) while client is idle.
            let mut missed_pongs = 0u32;
            let mut pongs_received = 0u32;
            for i in 0u8..5 {
                ws.send(Message::Ping(vec![i].into())).await.unwrap();
                match tokio::time::timeout(Duration::from_millis(200), ws.next()).await {
                    Ok(Some(Ok(Message::Pong(p)))) if p.as_ref() == [i] => {
                        missed_pongs = 0;
                        pongs_received += 1;
                    }
                    _ => {
                        missed_pongs += 1;
                        if missed_pongs >= 3 {
                            let _ = ws.close(None).await;
                            panic!("client missed 3 consecutive pongs (HeartbeatTimeout)");
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(35)).await;
            }
            assert_eq!(pongs_received, 5);

            // Now expect the client's newOrder frame and reply with orderAccepted.
            let order_frame = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Text(order_text) = order_frame else {
                panic!("expected Text order frame, got {order_frame:?}");
            };
            let order_val: Value = serde_json::from_str(order_text.as_str()).unwrap();
            assert_eq!(order_val["type"], "newOrder");
            assert_eq!(order_val["clOrdId"], "5001");

            ws.send(Message::Text(
                r#"{"type":"orderAccepted","orderId":"99","clOrdId":"5001"}"#.into(),
            ))
            .await
            .unwrap();
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();

        // Remain idle without calling next_message() for > 3 ping intervals.
        tokio::time::sleep(Duration::from_millis(250)).await;

        client
            .new_order(NewOrderRequest {
                req_id: 1,
                cl_ord_id: 5001,
                instrument: 1,
                side: Side::Buy,
                qty: Lots(10),
                ord_type: OrderType::Limit,
                price: Ticks(10_000),
                tif: Tif::Gtc,
                post_only: false,
                reduce_only: false,
                position_side: None,
                display_qty: None,
            })
            .await
            .unwrap();

        let reply = tokio::time::timeout(Duration::from_secs(2), client.next_message())
            .await
            .unwrap()
            .unwrap();
        let ServerMessage::OrderAccepted(val) = reply else {
            panic!("expected OrderAccepted, got {reply:?}");
        };
        assert_eq!(val["clOrdId"], "5001");

        client.close().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn ws_send_returns_error_after_server_closes_connection() {
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();

            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();

            // Close the connection from the server side.
            ws.close(None).await.unwrap();
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();
        server.await.unwrap();

        // Wait briefly for the background reader to observe the Close frame.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let send_err = client
            .new_order(NewOrderRequest {
                req_id: 2,
                cl_ord_id: 5002,
                instrument: 1,
                side: Side::Buy,
                qty: Lots(1),
                ord_type: OrderType::Limit,
                price: Ticks(10_000),
                tif: Tif::Gtc,
                post_only: false,
                reduce_only: false,
                position_side: None,
                display_qty: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(send_err, Error::ConnectionClosed),
            "expected ConnectionClosed, got {send_err:?}"
        );
    }

    #[tokio::test]
    async fn ws_connect_with_zero_max_queue_is_rejected() {
        let err = WsClient::connect_with_max_queue("ws://127.0.0.1:1/ws", "tok.test", 0)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidConfig(_)),
            "expected InvalidConfig for max_queue=0, got {err:?}"
        );
    }

    #[tokio::test]
    async fn ws_slow_consumer_closes_connection_and_errors_on_read_and_send() {
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let max_queue = 8usize;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();

            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();

            // Wait for the client's subscribe frame before flooding.
            let sub = ws.next().await.unwrap().unwrap();
            assert!(matches!(sub, Message::Text(_)));

            // Flood more than max_queue frames without waiting for the client to read.
            for i in 0..(max_queue * 3) {
                let frame = format!(r#"{{"type":"heartbeat","seq":"{i}"}}"#);
                if ws.send(Message::Text(frame.into())).await.is_err() {
                    break;
                }
            }

            // Confirm the client closes the WebSocket connection.
            let closed = tokio::time::timeout(Duration::from_secs(2), async {
                while let Some(frame) = ws.next().await {
                    match frame {
                        Ok(Message::Close(_)) | Err(_) => return true,
                        Ok(_) => {}
                    }
                }
                true
            })
            .await;
            assert!(
                matches!(closed, Ok(true)),
                "expected server to observe client close after slow consumer overflow"
            );
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect_with_max_queue(&url, "tok.test", max_queue)
            .await
            .unwrap();
        assert_eq!(client.max_queue(), max_queue);
        client.subscribe(1, WsScope::All, None).await.unwrap();

        // Do not read; let the server overflow the unread queue and trigger close.
        server.await.unwrap();

        let read_err = client.next_message().await.unwrap_err();
        assert!(
            matches!(read_err, Error::SlowConsumer { limit } if limit == max_queue),
            "expected SlowConsumer {{ limit: {max_queue} }} on read, got {read_err:?}"
        );

        let send_err = client
            .new_order(NewOrderRequest {
                req_id: 3,
                cl_ord_id: 5003,
                instrument: 1,
                side: Side::Buy,
                qty: Lots(1),
                ord_type: OrderType::Limit,
                price: Ticks(10_000),
                tif: Tif::Gtc,
                post_only: false,
                reduce_only: false,
                position_side: None,
                display_qty: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(send_err, Error::SlowConsumer { limit } if limit == max_queue),
            "expected SlowConsumer {{ limit: {max_queue} }} on send, got {send_err:?}"
        );

        // Subsequent sends continue returning SlowConsumer.
        let send_err_2 = client.close_session().await.unwrap_err();
        assert!(
            matches!(send_err_2, Error::SlowConsumer { limit } if limit == max_queue),
            "expected SlowConsumer {{ limit: {max_queue} }} on second send, got {send_err_2:?}"
        );
    }

    #[tokio::test]
    async fn ws_continuous_reader_handles_more_than_max_queue_messages() {
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let max_queue = 64usize;
        let total_messages = max_queue * 4;
        let in_flight = Arc::new(tokio::sync::Semaphore::new(max_queue / 2));
        let server_in_flight = Arc::clone(&in_flight);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();

            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();

            let sub = ws.next().await.unwrap().unwrap();
            assert!(matches!(sub, Message::Text(_)));

            for i in 0..total_messages {
                // Keep in-flight frames strictly below max_queue so CI scheduling jitter cannot flake.
                let permit = server_in_flight.acquire().await.unwrap();
                permit.forget();
                let frame = format!(r#"{{"type":"heartbeat","seq":"{i}"}}"#);
                ws.send(Message::Text(frame.into())).await.unwrap();
            }

            // Wait for the client to send a final frame confirming the session is still open.
            let frame = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(frame, Message::Text(_)));
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect_with_max_queue(&url, "tok.test", max_queue)
            .await
            .unwrap();
        client.subscribe(1, WsScope::All, None).await.unwrap();

        for i in 0..total_messages {
            let msg = tokio::time::timeout(Duration::from_secs(2), client.next_message())
                .await
                .unwrap()
                .unwrap();
            in_flight.add_permits(1);
            let ServerMessage::Heartbeat(val) = msg else {
                panic!("expected Heartbeat at index {i}, got {msg:?}");
            };
            assert_eq!(val["seq"], i.to_string());
        }

        // Session is still healthy and accepts sends.
        client.close_session().await.unwrap();
        client.close().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn ws_silent_network_cut_returns_heartbeat_timeout_on_read_and_send() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold_open = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold_open);

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1,"heartbeatMs":50}"#.into(),
            ))
            .await
            .unwrap();

            // Stop sending while keeping the TCP connection open.
            server_hold.notified().await;
            drop(ws);
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(150));

        let read_err = tokio::time::timeout(Duration::from_secs(1), client.next_message())
            .await
            .expect("pending read must return within liveness limit")
            .unwrap_err();
        assert!(
            matches!(read_err, Error::HeartbeatTimeout { limit_ms: 150 }),
            "expected HeartbeatTimeout(150), got {read_err:?}"
        );

        let send_err = client
            .new_order(NewOrderRequest {
                req_id: 1,
                cl_ord_id: 6001,
                instrument: 1,
                side: Side::Buy,
                qty: Lots(1),
                ord_type: OrderType::Limit,
                price: Ticks(10_000),
                tif: Tif::Gtc,
                post_only: false,
                reduce_only: false,
                position_side: None,
                display_qty: None,
            })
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
    async fn ws_quiet_healthy_session_with_pings_stays_alive() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1,"heartbeatMs":50}"#.into(),
            ))
            .await
            .unwrap();

            // Send pings every 45ms for 6 intervals (~270ms > 4 * 50ms and > 150ms limit).
            for i in 0u8..6 {
                tokio::time::sleep(Duration::from_millis(45)).await;
                ws.send(Message::Ping(vec![i].into())).await.unwrap();
                let pong = tokio::time::timeout(Duration::from_millis(200), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(matches!(pong, Message::Pong(p) if p.as_ref() == [i]));
            }

            // Send a data frame after >4 intervals to prove the session stayed open.
            ws.send(Message::Text(r#"{"type":"heartbeat","seq":"99"}"#.into()))
                .await
                .unwrap();

            let close_session = tokio::time::timeout(Duration::from_secs(1), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(close_session, Message::Text(_)));
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(150));

        let msg = tokio::time::timeout(Duration::from_secs(2), client.next_message())
            .await
            .unwrap()
            .unwrap();
        let ServerMessage::Heartbeat(val) = msg else {
            panic!("expected Heartbeat, got {msg:?}");
        };
        assert_eq!(val["seq"], "99");

        client.close_session().await.unwrap();
        client.close().await.unwrap();
        server.await.unwrap();
    }

    async fn connect_with_handshake_error(error_frame: &'static str) -> Error {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(error_frame.into())).await.unwrap();
            let _ = ws.close(None).await;
        });

        let url = format!("ws://{addr}/ws");
        let err = WsClient::connect(&url, "tok.test").await.unwrap_err();
        server.await.unwrap();
        err
    }

    #[tokio::test]
    async fn ws_connect_not_authorized_returns_status_401_and_plain_reason() {
        let err =
            connect_with_handshake_error(r#"{"type":"error","reason":"NotAuthorized"}"#).await;
        match err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(status, 401);
                assert_eq!(reason, "NotAuthorized");
                assert_eq!(text, None);
                assert_eq!(sub_code, None);
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn ws_connect_not_authorized_expired_preserves_full_reason_with_status_401() {
        let err =
            connect_with_handshake_error(r#"{"type":"error","reason":"NotAuthorized:expired"}"#)
                .await;
        match err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(status, 401);
                assert_eq!(reason, "NotAuthorized:expired");
                assert_eq!(text, None);
                assert_eq!(sub_code, None);
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn ws_connect_non_auth_error_returns_status_0_and_plain_reason() {
        let err = connect_with_handshake_error(r#"{"type":"error","reason":"RateLimited"}"#).await;
        match err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(status, 0);
                assert_eq!(reason, "RateLimited");
                assert_eq!(text, None);
                assert_eq!(sub_code, None);
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn ws_connect_error_preserves_detail_and_param_in_text_without_altering_reason() {
        let err = connect_with_handshake_error(
            r#"{"type":"error","reason":"BadRequest","param":"protocol","detail":"expected 1"}"#,
        )
        .await;
        match err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(status, 0);
                assert_eq!(reason, "BadRequest");
                assert_eq!(text.as_deref(), Some("param: protocol, detail: expected 1"));
                assert_eq!(sub_code, None);
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn ws_close_frame_with_code_and_reason_is_preserved() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;
        use tokio_tungstenite::tungstenite::protocol::CloseFrame;
        use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::from(4003),
                reason: "NotAuthorized:revoked".into(),
            })))
            .await
            .unwrap();
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();
        let err = client.next_message().await.unwrap_err();
        server.await.unwrap();

        assert!(
            matches!(err, Error::ConnectionClosed),
            "expected ConnectionClosed, got {err:?}"
        );
        let info = client
            .close_reason()
            .expect("expected close_reason to be populated");
        assert_eq!(info.code, 4003);
        assert_eq!(info.reason, "NotAuthorized:revoked");
    }

    #[tokio::test]
    async fn ws_close_frame_without_payload_leaves_close_reason_none() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Close(None)).await.unwrap();
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();
        let err = client.next_message().await.unwrap_err();
        server.await.unwrap();

        assert!(
            matches!(err, Error::ConnectionClosed),
            "expected ConnectionClosed, got {err:?}"
        );
        assert_eq!(client.close_reason(), None);
    }

    #[tokio::test]
    async fn ws_tcp_drop_without_close_frame_leaves_close_reason_none() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();
            // Drop the socket without sending a WebSocket Close frame.
            drop(ws);
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();
        let err = client.next_message().await.unwrap_err();
        server.await.unwrap();

        assert!(
            matches!(err, Error::ConnectionClosed),
            "expected ConnectionClosed, got {err:?}"
        );
        assert_eq!(client.close_reason(), None);
    }

    fn subscribe_instruments_for_exact_len(id: u32, target_bytes: usize) -> Vec<u32> {
        let base_len = serde_json::to_string(&ClientMessage::Subscribe {
            id,
            scope: WsScope::Instruments,
            instruments: Some(Vec::new()),
            greeks: false,
            orders: false,
        })
        .unwrap()
        .len();
        assert!(target_bytes > base_len);
        let payload_bytes = target_bytes - base_len;
        // k elements of `1` serialize to `2*k - 1` bytes (`1,1,...,1`).
        let count = payload_bytes.div_ceil(2);
        let mut instruments = vec![1u32; count];
        let current_len = base_len + (2 * count - 1);
        let diff = target_bytes - current_len;
        // Adjust the last element's digit count (1 -> 1 byte, 10 -> 2 bytes, etc.).
        if diff > 0 {
            let last = instruments.last_mut().unwrap();
            *last = 10u32.pow(u32::try_from(diff).unwrap());
        }
        let serialized = serde_json::to_string(&ClientMessage::Subscribe {
            id,
            scope: WsScope::Instruments,
            instruments: Some(instruments.clone()),
            greeks: false,
            orders: false,
        })
        .unwrap();
        assert_eq!(serialized.len(), target_bytes);
        instruments
    }

    #[tokio::test]
    async fn ws_rejects_oversized_message_locally_allows_exact_limit_and_keeps_connection_usable() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let exact_limit_instruments = subscribe_instruments_for_exact_len(1, WS_MAX_MESSAGE_BYTES);
        let over_limit_instruments =
            subscribe_instruments_for_exact_len(2, WS_MAX_MESSAGE_BYTES + 1);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // Gate so the server checks that no frame arrives while the client attempts the oversized send.
        let oversized_attempted = Arc::new(Notify::new());
        let server_oversized_attempted = Arc::clone(&oversized_attempted);
        let server_checked_silence = Arc::new(Notify::new());
        let client_server_checked_silence = Arc::clone(&server_checked_silence);

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();

            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();

            // 1. Expect the exact 65,536-byte subscribe frame.
            let exact_frame = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Text(exact_text) = exact_frame else {
                panic!("expected Text frame for exact-limit message, got {exact_frame:?}");
            };
            assert_eq!(exact_text.len(), WS_MAX_MESSAGE_BYTES);
            ws.send(Message::Text(
                r#"{"type":"subscribed","id":1,"scope":"instruments"}"#.into(),
            ))
            .await
            .unwrap();

            // 2. Wait until the client has attempted the 65,537-byte send and verify nothing arrived.
            server_oversized_attempted.notified().await;
            let nothing = tokio::time::timeout(Duration::from_millis(100), ws.next()).await;
            assert!(
                nothing.is_err(),
                "expected no frame on wire for 65,537-byte message, got {nothing:?}"
            );
            server_checked_silence.notify_one();

            // 3. Expect the subsequent valid message on the same connection and reply cleanly.
            let followup = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Text(followup_text) = followup else {
                panic!("expected Text frame for follow-up message, got {followup:?}");
            };
            let val: Value = serde_json::from_str(followup_text.as_str()).unwrap();
            assert_eq!(val["type"], "subscribe");
            assert_eq!(val["id"], 3);
            assert_eq!(val["scope"], "all");
            ws.send(Message::Text(
                r#"{"type":"subscribed","id":3,"scope":"all"}"#.into(),
            ))
            .await
            .unwrap();
        });

        let url = format!("ws://{addr}/ws");
        let mut client = WsClient::connect(&url, "tok.test").await.unwrap();

        // 1. Exactly 65,536 bytes succeeds and is received by the server.
        client
            .subscribe(1, WsScope::Instruments, Some(exact_limit_instruments))
            .await
            .unwrap();
        let ack1 = tokio::time::timeout(Duration::from_secs(2), client.next_message())
            .await
            .unwrap()
            .unwrap();
        let ServerMessage::Subscribed(val1) = ack1 else {
            panic!("expected Subscribed for exact-limit message, got {ack1:?}");
        };
        assert_eq!(val1["id"], 1);

        // 2. 65,537 bytes fails locally with Error::InvalidConfig naming both 65537 and 65536.
        let err = client
            .subscribe(2, WsScope::Instruments, Some(over_limit_instruments))
            .await
            .unwrap_err();
        let Error::InvalidConfig(ref msg) = err else {
            panic!("expected Error::InvalidConfig for 65,537-byte message, got {err:?}");
        };
        assert!(
            msg.contains("65537") && msg.contains("65536"),
            "error message must name both 65537 and 65536, got: {msg}"
        );
        oversized_attempted.notify_one();
        client_server_checked_silence.notified().await;

        // 3. The same connection still sends and receives subsequent messages cleanly.
        client.subscribe(3, WsScope::All, None).await.unwrap();
        let ack3 = tokio::time::timeout(Duration::from_secs(2), client.next_message())
            .await
            .unwrap()
            .unwrap();
        let ServerMessage::Subscribed(val3) = ack3 else {
            panic!("expected Subscribed for follow-up message, got {ack3:?}");
        };
        assert_eq!(val3["id"], 3);

        client.close().await.unwrap();
        server.await.unwrap();
    }

    #[test]
    fn golden_ws_subscribe_greeks_encoding() {
        // Default subscribe omits `greeks` completely (matches `subscribe_account` vector).
        let sub_default = serde_json::to_value(&ClientMessage::Subscribe {
            id: 2,
            scope: WsScope::Account,
            instruments: None,
            greeks: false,
            orders: false,
        })
        .unwrap();
        assert_eq!(
            sub_default,
            serde_json::json!({
                "type": "subscribe",
                "id": 2,
                "scope": "account"
            })
        );
        assert!(sub_default.get("greeks").is_none());
        assert!(sub_default.get("orders").is_none());

        // `subscribe_account_greeks` golden vector.
        let sub_account_greeks = serde_json::to_value(&ClientMessage::Subscribe {
            id: 2,
            scope: WsScope::Account,
            instruments: None,
            greeks: true,
            orders: false,
        })
        .unwrap();
        assert_eq!(
            sub_account_greeks,
            serde_json::json!({
                "type": "subscribe",
                "id": 2,
                "scope": "account",
                "greeks": true
            })
        );

        // Market data subscribe with `greeks: true` (`all` and `instruments`).
        let sub_all_greeks = serde_json::to_value(&ClientMessage::Subscribe {
            id: 3,
            scope: WsScope::All,
            instruments: None,
            greeks: true,
            orders: false,
        })
        .unwrap();
        assert_eq!(
            sub_all_greeks,
            serde_json::json!({
                "type": "subscribe",
                "id": 3,
                "scope": "all",
                "greeks": true
            })
        );

        let sub_inst_greeks = serde_json::to_value(&ClientMessage::Subscribe {
            id: 4,
            scope: WsScope::Instruments,
            instruments: Some(vec![42]),
            greeks: true,
            orders: false,
        })
        .unwrap();
        assert_eq!(
            sub_inst_greeks,
            serde_json::json!({
                "type": "subscribe",
                "id": 4,
                "scope": "instruments",
                "instruments": [42],
                "greeks": true
            })
        );
    }

    #[test]
    fn golden_ws_mark_and_collateral_greeks_decoding() {
        // Golden vector: `mark_with_greeks`
        let mark_with_greeks_raw = r#"{
            "feedSeq": "10",
            "releaseT": "10000",
            "type": "mark",
            "instrument": 42,
            "instSeq": "10",
            "eventT": "8",
            "value": "15.96",
            "openInterest": "7",
            "greeks": {
                "forward": "100",
                "iv": "0.80000000001",
                "delta": "0.579259709439",
                "gamma": "0.009776067349",
                "vega": "0.195521346988",
                "theta": "-0.085707987721"
            }
        }"#;
        let msg = serde_json::from_str::<ServerMessage>(mark_with_greeks_raw).unwrap();
        let mark = msg.as_mark().unwrap().unwrap();
        assert_eq!(mark.feed_seq, Some(10));
        assert_eq!(mark.release_t, Some(10_000));
        assert_eq!(mark.instrument, 42);
        assert_eq!(mark.inst_seq, 10);
        assert_eq!(mark.event_t, Some(8));
        assert_eq!(mark.value, "15.96");
        assert_eq!(mark.open_interest, Some(Lots(7)));
        let g = mark.greeks.as_ref().unwrap();
        assert_eq!(g.forward, "100");
        assert_eq!(g.iv.as_deref(), Some("0.80000000001"));
        assert_eq!(g.delta, "0.579259709439");
        assert_eq!(g.gamma, "0.009776067349");
        assert_eq!(g.vega, "0.195521346988");
        assert_eq!(g.theta, "-0.085707987721");

        // Golden vector: `mark_with_intrinsic_greeks` (`iv` absent)
        let mark_intrinsic_raw = r#"{
            "feedSeq": "10",
            "releaseT": "10000",
            "type": "mark",
            "instrument": 42,
            "instSeq": "10",
            "eventT": "8",
            "value": "0",
            "openInterest": "7",
            "greeks": {
                "forward": "100",
                "delta": "0",
                "gamma": "0",
                "vega": "0",
                "theta": "0"
            }
        }"#;
        let msg_intrinsic = serde_json::from_str::<ServerMessage>(mark_intrinsic_raw).unwrap();
        let mark_intrinsic = msg_intrinsic.as_mark().unwrap().unwrap();
        let gi = mark_intrinsic.greeks.as_ref().unwrap();
        assert_eq!(gi.forward, "100");
        assert_eq!(gi.iv, None);
        assert_eq!(gi.delta, "0");
        assert_eq!(gi.gamma, "0");
        assert_eq!(gi.vega, "0");
        assert_eq!(gi.theta, "0");

        // Mark without `greeks`
        let mark_plain_raw = r#"{
            "feedSeq": "10",
            "releaseT": "10000",
            "type": "mark",
            "instrument": 42,
            "instSeq": "10",
            "eventT": "8",
            "value": "1500.123400"
        }"#;
        let mark_plain = serde_json::from_str::<ServerMessage>(mark_plain_raw)
            .unwrap()
            .as_mark()
            .unwrap()
            .unwrap();
        assert_eq!(mark_plain.greeks, None);
        assert_eq!(mark_plain.open_interest, None);

        // Golden vector: `collateral_with_greeks`
        let collateral_with_greeks_raw = r#"{
            "type": "collateral",
            "seq": "130",
            "t": "1806048000000000000",
            "cash": "1000000",
            "xyz": "0",
            "equity": "1000500",
            "collateral": "1000500",
            "im": "0",
            "mm": "0",
            "positions": [
                {
                    "positionId": "9",
                    "instrument": 9,
                    "lots": "30",
                    "basis": "45000000",
                    "entryPrice": "15",
                    "mark": "15.96",
                    "upnl": "2880000",
                    "realised": "0",
                    "fees": "3000",
                    "funding": "0",
                    "greeks": {
                        "forward": "100",
                        "iv": "0.8",
                        "unit": {
                            "delta": "0.579259709439",
                            "gamma": "0.009776067349",
                            "vega": "0.195521346988",
                            "theta": "-0.085707987721"
                        },
                        "position": {
                            "delta": "1.737779128317",
                            "gamma": "0.029328202047",
                            "vega": "0.586564040964",
                            "theta": "-0.257123963163"
                        }
                    }
                }
            ],
            "closed": {
                "realised": "0",
                "fees": "0",
                "funding": "0"
            },
            "greeks": [
                {
                    "underlying": "XYZ",
                    "delta": "1.737779128317",
                    "gamma": "0.029328202047",
                    "vega": "0.586564040964",
                    "theta": "-0.257123963163"
                }
            ]
        }"#;
        let coll = serde_json::from_str::<ServerMessage>(collateral_with_greeks_raw)
            .unwrap()
            .as_collateral()
            .unwrap()
            .unwrap();
        assert_eq!(coll.seq, 130);
        assert_eq!(coll.cash, CashQuanta(1_000_000));
        let positions = coll.positions.as_ref().unwrap();
        assert_eq!(positions.len(), 1);
        let pg = positions[0].greeks.as_ref().unwrap();
        assert_eq!(pg.forward, "100");
        assert_eq!(pg.iv.as_deref(), Some("0.8"));
        assert_eq!(pg.unit.delta, "0.579259709439");
        assert_eq!(pg.position.delta, "1.737779128317");
        let underlyings = coll.greeks.as_ref().unwrap();
        assert_eq!(underlyings.len(), 1);
        assert_eq!(underlyings[0].underlying, "XYZ");
        assert_eq!(underlyings[0].delta, "1.737779128317");
        assert_eq!(underlyings[0].gamma, "0.029328202047");
        assert_eq!(underlyings[0].vega, "0.586564040964");
        assert_eq!(underlyings[0].theta, "-0.257123963163");

        // `accountSnapshot` containing `collateral` with `greeks`
        let snap_raw = serde_json::json!({
            "type": "accountSnapshot",
            "id": 2,
            "seq": "130",
            "t": "1806048000000000000",
            "orders": [],
            "positions": [],
            "collateral": serde_json::from_str::<Value>(collateral_with_greeks_raw).unwrap(),
            "liquidation": null
        })
        .to_string();
        let snap = serde_json::from_str::<ServerMessage>(&snap_raw)
            .unwrap()
            .as_account_snapshot()
            .unwrap()
            .unwrap();
        assert_eq!(snap.id, Some(2));
        let snap_coll = snap.collateral.as_ref().unwrap();
        assert_eq!(snap_coll.greeks.as_ref().unwrap().len(), 1);
        assert_eq!(
            snap_coll.positions.as_ref().unwrap()[0]
                .greeks
                .as_ref()
                .unwrap()
                .position
                .theta,
            "-0.257123963163"
        );
    }

    #[tokio::test]
    async fn ws_subscribe_with_greeks_wire_frames() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let _hello = ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();

            let mut received = Vec::new();
            for _ in 0..3 {
                let Message::Text(txt) = ws.next().await.unwrap().unwrap() else {
                    panic!("expected text frame");
                };
                received.push(serde_json::from_str::<Value>(txt.as_str()).unwrap());
            }
            ws.close(None).await.ok();
            received
        });

        let mut client = WsClient::connect(&format!("ws://{addr}/ws"), "tok.test")
            .await
            .unwrap();
        client.subscribe(1, WsScope::Account, None).await.unwrap();
        client
            .subscribe_with_greeks(2, WsScope::Account, None, true)
            .await
            .unwrap();
        client
            .subscribe_with_greeks(3, WsScope::All, None, true)
            .await
            .unwrap();
        client.close().await.unwrap();

        let frames = server.await.unwrap();
        assert_eq!(frames.len(), 3);
        assert_eq!(
            frames[0],
            serde_json::json!({"type": "subscribe", "id": 1, "scope": "account"})
        );
        assert_eq!(
            frames[1],
            serde_json::json!({"type": "subscribe", "id": 2, "scope": "account", "greeks": true})
        );
        assert_eq!(
            frames[2],
            serde_json::json!({"type": "subscribe", "id": 3, "scope": "all", "greeks": true})
        );
    }

    #[test]
    fn golden_ws_iceberg_vectors_and_book_orders_decoding() {
        // Golden vector: `new_order_iceberg` from frontend/test/vectors/ws-orders.json
        let new_order_iceberg = serde_json::to_value(&ClientMessage::NewOrder {
            req_id: 13,
            cl_ord_id: 13,
            instrument: 42,
            side: Side::Buy,
            qty: Lots(10),
            ord_type: OrderType::Limit,
            price: Ticks(3001),
            tif: Tif::Gtc,
            post_only: false,
            reduce_only: false,
            position_side: None,
            display_qty: Some(Lots(2)),
        })
        .unwrap();
        assert_eq!(
            new_order_iceberg,
            serde_json::json!({
                "type": "newOrder",
                "reqId": "13",
                "clOrdId": "13",
                "instrument": 42,
                "side": "buy",
                "qty": "10",
                "ordType": "limit",
                "price": "3001",
                "tif": "gtc",
                "displayQty": "2"
            })
        );

        // Golden vector: `open_order_iceberg` from frontend/test/vectors/ws-orders.json
        let open_order_msg: ServerMessage = serde_json::from_value(serde_json::json!({
            "type": "openOrder",
            "seq": "121",
            "t": "1806048000000000000",
            "orderId": "5001",
            "clOrdId": "12",
            "session": 2,
            "instrument": 42,
            "side": "buy",
            "displayQty": "2",
            "price": "3001",
            "leaves": "6",
            "cumQty": "4",
            "status": "partiallyFilled"
        }))
        .unwrap();
        let open_order = open_order_msg.as_open_order().unwrap().unwrap();
        assert_eq!(open_order.order_id, 5001);
        assert_eq!(open_order.cl_ord_id, 12);
        assert_eq!(open_order.display_qty, Some(Lots(2)));
        assert_eq!(open_order.leaves, Lots(6));
        assert_eq!(open_order.cum_qty, Lots(4));
        assert_eq!(open_order.status, OpenOrderStatus::PartiallyFilled);

        // `orderAccepted` with displayQty
        let accepted_msg: ServerMessage = serde_json::from_value(serde_json::json!({
            "type": "orderAccepted",
            "acctSeq": "7",
            "seq": "120",
            "index": 2,
            "t": "1806048000000000000",
            "session": 3,
            "replayed": false,
            "orderId": "5001",
            "clOrdId": "13",
            "instrument": 42,
            "side": "buy",
            "cumQty": "0",
            "cumCash": "0",
            "leaves": "10",
            "status": "new",
            "reqRef": "13",
            "reqSession": 3,
            "limit": "3001",
            "displayQty": "2"
        }))
        .unwrap();
        let accepted = accepted_msg.as_order_accepted().unwrap().unwrap();
        assert_eq!(accepted.order_id, 5001);
        assert_eq!(accepted.display_qty, Some(Lots(2)));

        // `accountSnapshot.open_orders()` decodes iceberg `displayQty`
        let snap_msg: ServerMessage = serde_json::from_value(serde_json::json!({
            "type": "accountSnapshot",
            "id": 4,
            "seq": "121",
            "t": "1806048000000000000",
            "orders": [
                {
                    "orderId": "5001",
                    "clOrdId": "13",
                    "session": 2,
                    "instrument": 42,
                    "side": "buy",
                    "displayQty": "2",
                    "price": "3001",
                    "leaves": "6",
                    "cumQty": "4",
                    "status": "partiallyFilled"
                }
            ]
        }))
        .unwrap();
        let snap = snap_msg.as_account_snapshot().unwrap().unwrap();
        let open_orders = snap.open_orders().unwrap();
        assert_eq!(open_orders.len(), 1);
        assert_eq!(open_orders[0].display_qty, Some(Lots(2)));

        // `bookSnapshot` and `bookDelta` with per-level `orders`
        let book_snap: ServerMessage = serde_json::from_value(serde_json::json!({
            "type": "bookSnapshot",
            "feedSeq": "1",
            "releaseT": "100",
            "instrument": 42,
            "instSeq": "5",
            "part": 0,
            "lastPart": true,
            "levels": [
                {
                    "side": "bid",
                    "price": "3001",
                    "qty": "5",
                    "orders": [
                        {"orderId": "5001", "qty": "2"},
                        {"orderId": "5002", "qty": "3"}
                    ]
                }
            ]
        }))
        .unwrap();
        let parsed_snap = book_snap.as_book_snapshot().unwrap().unwrap();
        assert_eq!(parsed_snap.instrument, 42);
        assert_eq!(parsed_snap.levels.len(), 1);
        assert_eq!(parsed_snap.levels[0].orders.as_ref().unwrap().len(), 2);
        assert_eq!(
            parsed_snap.levels[0].orders.as_ref().unwrap()[0].order_id,
            5001
        );
    }

    #[tokio::test]
    async fn ws_subscribe_with_options_wire_frames() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let _hello = ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
            ))
            .await
            .unwrap();

            let mut received = Vec::new();
            for _ in 0..3 {
                let Message::Text(txt) = ws.next().await.unwrap().unwrap() else {
                    panic!("expected text frame");
                };
                received.push(serde_json::from_str::<Value>(txt.as_str()).unwrap());
            }
            ws.close(None).await.ok();
            received
        });

        let mut client = WsClient::connect(&format!("ws://{addr}/ws"), "tok.test")
            .await
            .unwrap();
        client
            .subscribe_with_options(
                1,
                WsScope::Instruments,
                Some(vec![42]),
                SubscribeOptions {
                    greeks: false,
                    orders: true,
                },
            )
            .await
            .unwrap();
        client
            .subscribe_with_options(
                2,
                WsScope::All,
                None,
                SubscribeOptions {
                    greeks: true,
                    orders: true,
                },
            )
            .await
            .unwrap();
        client
            .subscribe_with_options(3, WsScope::All, None, SubscribeOptions::default())
            .await
            .unwrap();
        client.close().await.unwrap();

        let frames = server.await.unwrap();
        assert_eq!(
            frames[0],
            serde_json::json!({"type": "subscribe", "id": 1, "scope": "instruments", "instruments": [42], "orders": true})
        );
        assert_eq!(
            frames[1],
            serde_json::json!({"type": "subscribe", "id": 2, "scope": "all", "greeks": true, "orders": true})
        );
        assert_eq!(
            frames[2],
            serde_json::json!({"type": "subscribe", "id": 3, "scope": "all"})
        );
    }

    #[tokio::test]
    async fn ws_connect_times_out_against_silent_tcp_listener_and_closes_socket() {
        use tokio::io::AsyncReadExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // Drain HTTP Upgrade request and never send 101; expect client to close socket.
            let mut buf = [0u8; 4096];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        });

        let url = format!("ws://{addr}/ws");
        let timeout = Duration::from_millis(200);
        let start = Instant::now();
        let err = WsClient::connect_with_timeout(&url, "tok.test", timeout)
            .await
            .unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            matches!(
                err,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "ws-upgrade",
                } if t == timeout
            ),
            "expected ConnectTimeout(ws-upgrade), got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "expected connect timeout within 1s, took {elapsed:?}"
        );
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .expect("client must close socket on ws-upgrade timeout")
            .unwrap();
    }

    #[tokio::test]
    async fn ws_connect_times_out_when_server_sends_101_then_stays_silent_no_welcome() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            // Complete HTTP 101 Switching Protocols upgrade, read hello, then stay silent.
            let mut ws = accept_async(sock).await.unwrap();
            let hello = ws.next().await.unwrap().unwrap();
            assert!(matches!(hello, Message::Text(_)));
            // Wait for client to close the socket upon timeout.
            while let Some(Ok(_)) = ws.next().await {}
        });

        let url = format!("ws://{addr}/ws");
        let timeout = Duration::from_millis(200);
        let start = Instant::now();
        let err = WsClient::connect_with_timeout(&url, "tok.test", timeout)
            .await
            .unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            matches!(
                err,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "ws-welcome",
                } if t == timeout
            ),
            "expected ConnectTimeout(ws-welcome), got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "expected welcome timeout within 1s, took {elapsed:?}"
        );
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .expect("client must close socket on ws-welcome timeout")
            .unwrap();
    }

    #[tokio::test]
    async fn ws_connect_with_timeout_preserves_liveness_after_welcome() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;
        use tokio_tungstenite::accept_async;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold);

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let _ = ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                r#"{"type":"welcome","protocol":1,"feed":1,"heartbeatMs":50}"#.into(),
            ))
            .await
            .unwrap();
            server_hold.notified().await;
            drop(ws);
        });

        let url = format!("ws://{addr}/ws");
        let mut client =
            WsClient::connect_with_timeout(&url, "tok.test", Duration::from_millis(500))
                .await
                .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(150));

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
