// SPDX-License-Identifier: MIT

//! Async REST client for the Xynthex `/api/v1/*` and `/auth/config` endpoints.

use std::fmt;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::types::{
    CashQuanta, InstrumentKind, InstrumentStatus, Lots, OrderType, PutCall, Side, Ticks, Tif,
    TriggerOp, TriggerSource, str_num,
};

/// Public gateway discovery response from `GET /auth/config`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthConfig {
    /// REST API origin (empty when same-origin).
    #[serde(default)]
    pub api_origin: String,
    /// FIX 4.4 TLS `host:port` endpoint.
    #[serde(default)]
    pub fix_endpoint: String,
    /// Whether Google OIDC sign-in is enabled.
    #[serde(default)]
    pub google_enabled: bool,
    /// Whether 24-hour guest accounts are enabled.
    #[serde(default)]
    pub guest_enabled: bool,
    /// SBE Market Data TLS `host:port` endpoint.
    #[serde(default)]
    pub sbe_md_endpoint: String,
    /// SBE Order Entry TLS `host:port` endpoint.
    #[serde(default)]
    pub sbe_oe_endpoint: String,
}

/// Response from `GET /api/v1/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusAnswer {
    /// Current run identifier.
    #[serde(default)]
    pub run_id: String,
    /// Current exchange lifecycle phase.
    #[serde(default)]
    pub phase: String,
    /// Whether the current run is sealed.
    #[serde(default)]
    pub sealed: bool,
    /// Optional published pacing factor decimal string.
    #[serde(default)]
    pub k: Option<String>,
    /// Optional logical simulation time (ns string).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub t: Option<u64>,
    /// Optional run start logical time.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub start_t: Option<u64>,
    /// Optional run end logical time.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub end_t: Option<u64>,
    /// Optional start wall timestamp.
    #[serde(default)]
    pub start_wall: Option<String>,
    /// Optional end wall timestamp.
    #[serde(default)]
    pub end_wall: Option<String>,
    /// Optional previous run summary.
    #[serde(default)]
    pub previous: Option<Value>,
    /// Optional verification mismatch detail.
    #[serde(default)]
    pub verify_mismatch: Option<Value>,
    /// Optional unverifiable detail.
    #[serde(default)]
    pub verify_unverifiable: Option<Value>,
    /// Optional waiting-for label.
    #[serde(default)]
    pub waiting_for: Option<String>,
    /// Optional waiting-on detail.
    #[serde(default)]
    pub waiting_on: Option<Value>,
    /// Optional history writer status object.
    #[serde(default)]
    pub history: Option<Value>,
}

/// Response from `GET /api/v1/run`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunAnswer {
    /// Current run identifier.
    #[serde(default)]
    pub run_id: String,
    /// Current exchange lifecycle phase.
    #[serde(default)]
    pub phase: String,
    /// Whether the run is sealed.
    #[serde(default)]
    pub sealed: bool,
    /// Optional pacing factor decimal string.
    #[serde(default)]
    pub k: Option<String>,
    /// Optional logical time.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub t: Option<u64>,
    /// Optional start logical time.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub start_t: Option<u64>,
    /// Optional end logical time.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub end_t: Option<u64>,
    /// Optional start wall timestamp.
    #[serde(default)]
    pub start_wall: Option<String>,
    /// Optional end wall timestamp.
    #[serde(default)]
    pub end_wall: Option<String>,
    /// Optional previous run summary.
    #[serde(default)]
    pub previous: Option<Value>,
    /// Optional verification mismatch detail.
    #[serde(default)]
    pub verify_mismatch: Option<Value>,
    /// Optional unverifiable detail.
    #[serde(default)]
    pub verify_unverifiable: Option<Value>,
    /// Optional waiting-for label.
    #[serde(default)]
    pub waiting_for: Option<String>,
    /// Optional waiting-on detail.
    #[serde(default)]
    pub waiting_on: Option<Value>,
    /// Cash quantum exponent (`cashDecimals`, typically `6`).
    pub cash_decimals: u32,
    /// Base asset quantum decimal string (e.g. `"0.001"`).
    pub xyz_quantum: String,
    /// Optional economics metadata object.
    #[serde(default)]
    pub economics: Option<Value>,
    /// Wall-clock lag in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub lag_ns: u64,
    /// Count of late ticks.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub late_count: u64,
    /// Current feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Instrument definition returned by REST and WebSocket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentDefinition {
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
    /// Definition sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub def_seq: u64,
    /// Event timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub event_t: u64,
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Instrument symbol string.
    pub symbol: String,
    /// Product kind (`spot`, `future`, `perpetual`, `option`).
    pub kind: InstrumentKind,
    /// Underlying currency code.
    pub underlying: String,
    /// Quote currency code.
    pub quote: String,
    /// Settlement currency code.
    pub settlement: String,
    /// Contract size decimal string.
    pub contract_size: String,
    /// Tick size decimal string.
    pub tick: String,
    /// Lot size decimal string.
    pub lot: String,
    /// Minimum order quantity in lots.
    pub min_qty: Lots,
    /// Maximum order quantity in lots.
    pub max_qty: Lots,
    /// Fee schedule identifier.
    pub fee_schedule: u32,
    /// Expiry logical timestamp (`0` if undated).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub expiry: u64,
    /// Listing logical timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub listing_time: u64,
    /// Optional settlement window duration.
    #[serde(default)]
    pub settlement_window: Option<Value>,
    /// Option strike decimal string (`"0"` for non-options).
    pub strike: String,
    /// Option right (`none`, `call`, `put`).
    pub put_call: PutCall,
    /// Current instrument status.
    pub status: InstrumentStatus,
}

/// Response from `GET /api/v1/instruments`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentsAnswer {
    /// Current definition sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub def_seq: u64,
    /// Active (or all) instrument definitions.
    pub instruments: Vec<InstrumentDefinition>,
    /// Optional expired/past instruments summary.
    #[serde(default)]
    pub past: Option<Vec<Value>>,
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Response from `GET /api/v1/instruments/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentAnswer {
    /// Instrument definition.
    pub instrument: InstrumentDefinition,
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Response from `GET /api/v1/reference`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReferenceAnswer {
    /// Current reference snapshot (index, option forwards, fixings).
    pub reference: Value,
    /// Recorded settlement prices.
    #[serde(default)]
    pub settlements: Vec<Value>,
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Mark price entry returned by `GET /api/v1/marks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkEntry {
    /// Instrument identifier.
    pub instrument: u32,
    /// Instrument sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub inst_seq: u64,
    /// Optional event timestamp.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub event_t: Option<u64>,
    /// Exact decimal mark price string.
    pub value: String,
    /// Optional open interest in lots.
    #[serde(default)]
    pub open_interest: Option<Lots>,
    /// Optional instrument trading status.
    #[serde(default)]
    pub status: Option<InstrumentStatus>,
}

/// Response from `GET /api/v1/marks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarksAnswer {
    /// All instrument mark entries.
    pub marks: Vec<MarkEntry>,
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Response from `GET /api/v1/funding/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FundingAnswer {
    /// Instrument identifier.
    pub instrument: u32,
    /// Last settled funding rate record, if any.
    #[serde(default)]
    pub funding: Option<Value>,
    /// Current predicted funding rate record, if any.
    #[serde(default)]
    pub predicted: Option<Value>,
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Single L2 price level in a book snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BookLevel {
    /// Side (`buy` or `sell`).
    pub side: Side,
    /// Level price in ticks.
    pub price: Ticks,
    /// Aggregate quantity in lots.
    pub qty: Lots,
}

/// L2 order book snapshot returned by `GET /api/v1/book/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BookSnapshot {
    /// Instrument identifier.
    pub instrument: u32,
    /// Instrument sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub inst_seq: u64,
    /// Price levels (bids and asks).
    #[serde(default)]
    pub levels: Vec<BookLevel>,
}

/// Response from `GET /api/v1/book/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BookAnswer {
    /// L2 book snapshot.
    pub book: BookSnapshot,
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Single trade record returned by `GET /api/v1/trades/{id}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TradeRecord {
    /// Optional instrument sequence number.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub inst_seq: Option<u64>,
    /// Optional trade event timestamp.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub event_t: Option<u64>,
    /// Exchange trade identifier.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub trade_id: u64,
    /// Execution price in ticks.
    pub price: Ticks,
    /// Execution quantity in lots.
    pub qty: Lots,
    /// Aggressing taker side.
    pub taker_side: Side,
}

/// Response from `GET /api/v1/trades/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TradesAnswer {
    /// Instrument identifier.
    pub instrument: u32,
    /// Recent trades.
    pub trades: Vec<TradeRecord>,
    /// Feed sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub feed_seq: u64,
    /// Logical release timestamp.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub release_t: u64,
}

/// Query parameters for `GET /api/v1/candles/{key}` and `GET /api/v1/index`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CandleQuery {
    /// Timeframe string (e.g. `"1m"`, `"5m"`, `"1h"`).
    pub tf: Option<String>,
    /// Inclusive start timestamp (ns string or integer).
    pub from: Option<u64>,
    /// Exclusive end timestamp (ns string or integer).
    pub to: Option<u64>,
    /// Maximum number of bars to return.
    pub limit: Option<u32>,
    /// Optional history segment identifier.
    pub segment: Option<String>,
}

/// Response from `GET /api/v1/candles/{key}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandlesAnswer {
    /// Numeric instrument identifier (`None` for unlisted symbols or segment queries).
    #[serde(default)]
    pub instrument: Option<u32>,
    /// Optional instrument symbol.
    #[serde(default)]
    pub symbol: Option<String>,
    /// Timeframe label.
    pub tf: String,
    /// OHLCV bars.
    #[serde(default)]
    pub bars: Vec<Value>,
    /// Whether older bars exist before this window.
    #[serde(default)]
    pub older: bool,
    /// Last instrument sequence included.
    #[serde(
        default,
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub inst_seq: u64,
    /// Last trade identifier included.
    #[serde(
        default,
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub trade_id: u64,
    /// Timestamp since which totals are accumulated.
    #[serde(
        default,
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub since_t: u64,
    /// Total traded volume in lots.
    #[serde(default)]
    pub total_volume: Lots,
    /// Total price-times-quantity accumulator (`pq`).
    #[serde(default)]
    pub total_pq: Ticks,
    /// Optional view sequence number.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub view_seq: Option<u64>,
    /// Optional completeness flag.
    #[serde(default)]
    pub complete: Option<bool>,
    /// Optional dropped trades count.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub dropped: Option<u64>,
    /// Optional run identifier.
    #[serde(default)]
    pub run_id: Option<String>,
    /// Optional run start timestamp.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub run_start: Option<u64>,
    /// Recorded time gaps.
    #[serde(default)]
    pub gaps: Vec<Value>,
    /// Optional segment label.
    #[serde(default)]
    pub segment: Option<String>,
    /// Optional feed sequence number.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub feed_seq: Option<u64>,
    /// Optional release timestamp.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub release_t: Option<u64>,
}

/// Response from `GET /api/v1/index`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexAnswer {
    /// Timeframe label.
    pub tf: String,
    /// Underlying index OHLC bars.
    #[serde(default)]
    pub bars: Vec<Value>,
    /// Whether older bars exist before this window.
    #[serde(default)]
    pub older: bool,
    /// Recorded time gaps.
    #[serde(default)]
    pub gaps: Vec<Value>,
}

/// Response from `GET /api/v1/triggers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggersAnswer {
    /// Active or recent conditional triggers for the authenticated account.
    #[serde(default)]
    pub triggers: Vec<Value>,
}

/// Single equity curve sample returned by `GET /api/v1/equity`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EquityPoint {
    /// Logical timestamp in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub t: u64,
    /// Account equity in cash quanta.
    pub equity: CashQuanta,
}

/// Response from `GET /api/v1/equity`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EquityAnswer {
    /// Account equity history points.
    #[serde(default)]
    pub equity: Vec<Value>,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_false(v: &bool) -> bool {
    !*v
}

/// Open order status returned by `GET /api/v1/orders` and `OrderView`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OpenOrderStatus {
    /// Resting with zero fills (`"new"`).
    New,
    /// Partially filled and still resting (`"partiallyFilled"`).
    PartiallyFilled,
}

/// Resting open order entry returned by `GET /api/v1/orders` and `OrderView`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenOrder {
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
    /// Limit price in ticks.
    pub price: Ticks,
    /// Open remaining quantity in lots.
    pub leaves: Lots,
    /// Cumulative filled quantity in lots.
    pub cum_qty: Lots,
    /// Current open order status (`new` or `partiallyFilled`).
    pub status: OpenOrderStatus,
}

/// Response from `GET /api/v1/orders`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrdersAnswer {
    /// Account open orders across all sessions, sorted by order ID.
    #[serde(default)]
    pub orders: Vec<OpenOrder>,
}

/// Response from `GET /api/v1/orders/{orderId}` and `GET /api/v1/client-orders/{clOrdId}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderView {
    /// The order while open, or `None` once terminal.
    #[serde(default)]
    pub order: Option<OpenOrder>,
    /// Stored execution reports for the order, oldest first.
    #[serde(default)]
    pub reports: Vec<Value>,
}

/// Outcome of a REST order, trigger, or mass-cancel request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OrderOutcome {
    /// Accepted by the venue (`200 OK`).
    Accepted,
    /// Rejected by the edge (`400`) or venue (`422`).
    Rejected,
    /// Accepted for processing but no final report arrived before the wait deadline (`202 Accepted`).
    Pending,
}

/// Response from REST order and trigger mutation endpoints (`200` or `202`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderAnswer {
    /// Request outcome (`accepted`, `rejected`, or `pending`).
    pub outcome: OrderOutcome,
    /// Rejection reason string when `outcome == OrderOutcome::Rejected`.
    #[serde(default)]
    pub reason: Option<String>,
    /// Exchange order identifier once known.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub order_id: Option<u64>,
    /// Client order identifier.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub cl_ord_id: Option<u64>,
    /// Exchange trigger identifier for trigger requests.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub trigger_id: Option<u64>,
    /// Order status string after the input (`new`, `partiallyFilled`, `filled`, `cancelled`, `rejected`).
    #[serde(default)]
    pub status: Option<String>,
    /// Cumulative filled quantity in lots.
    #[serde(default)]
    pub cum_qty: Option<Lots>,
    /// Remaining open quantity in lots.
    #[serde(default)]
    pub leaves: Option<Lots>,
    /// Execution reports generated for this request, in order.
    #[serde(default)]
    pub reports: Vec<Value>,
}

/// Response from `DELETE /api/v1/orders` (`200` or `202`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MassCancelAnswer {
    /// Request outcome (`accepted`, `rejected`, or `pending`).
    pub outcome: OrderOutcome,
    /// Rejection reason string when `outcome == OrderOutcome::Rejected`.
    #[serde(default)]
    pub reason: Option<String>,
    /// Number of open orders cancelled when accepted.
    #[serde(default)]
    pub orders: Option<u32>,
    /// Number of conditional triggers cancelled when accepted.
    #[serde(default)]
    pub triggers_cancelled: Option<u32>,
    /// Reports generated for this mass cancel, in order.
    #[serde(default)]
    pub reports: Vec<Value>,
}

/// Request body for `POST /api/v1/orders`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewOrderBody {
    /// Unique client order ID (`>= 1`) within the REST session.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub cl_ord_id: u64,
    /// Numeric instrument ID.
    pub instrument: u32,
    /// Order side (`buy` or `sell`).
    pub side: Side,
    /// Order quantity in lots.
    pub qty: Lots,
    /// Order type (`limit` or `market`).
    pub ord_type: OrderType,
    /// Limit price in ticks (omit for market orders).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Ticks>,
    /// Time-in-force for limit orders (`gtc`, `ioc`, `fok`; omit for market orders).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tif: Option<Tif>,
    /// Post-only constraint (omitted when false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub post_only: bool,
    /// Reduce-only constraint (omitted when false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub reduce_only: bool,
}

/// Request body for `PUT /api/v1/orders/{orderId}` and `PUT /api/v1/client-orders/{clOrdId}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplaceBody {
    /// New limit price in ticks.
    pub price: Ticks,
    /// New order quantity in lots.
    pub qty: Lots,
}

/// Request body for `POST /api/v1/triggers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaceTriggerBody {
    /// Unique client order ID (`>= 1`) for the trigger and its child order.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub cl_ord_id: u64,
    /// Numeric instrument ID.
    pub instrument: u32,
    /// Child order side (`buy` or `sell`).
    pub side: Side,
    /// Child order quantity in lots.
    pub qty: Lots,
    /// Price source watched (`last`, `mark`, or `index`).
    pub source: TriggerSource,
    /// Trigger comparison operator (`atOrAbove` or `atOrBelow`).
    pub op: TriggerOp,
    /// Trigger activation price in ticks.
    pub level: Ticks,
    /// Child order type (`limit` or `market`).
    pub ord_type: OrderType,
    /// Child limit price in ticks (omit for market child).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Ticks>,
    /// Child time-in-force (`gtc`, `ioc`, `fok`; omit for market child).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tif: Option<Tif>,
    /// Reduce-only constraint on the fired child order (omitted when false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub reduce_only: bool,
    /// Optional OCO group ID within the REST session.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "str_num::opt_u64_serde"
    )]
    pub oco: Option<u64>,
}

/// Response from `GET /api/v1/fills`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FillsAnswer {
    /// Account fills across all sessions, oldest first.
    #[serde(default)]
    pub fills: Vec<Value>,
    /// Last store position read (next page starts at `through + 1`).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub through: u64,
    /// Store's latest position.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub latest: u64,
    /// Oldest retained position when `from` requested an evicted sequence.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub oldest: Option<u64>,
}

/// Response from `GET /api/v1/session` and `DELETE /api/v1/session`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionAnswer {
    /// Active REST order-entry session ID, or `None` if no session is open.
    #[serde(default)]
    pub session: Option<u32>,
    /// Effective cancel-on-disconnect mode (`on`, `off`, `accountDefault`), if open.
    #[serde(default)]
    pub cod: Option<String>,
    /// Present on `DELETE /api/v1/session`: whether the session close was pushed.
    #[serde(default)]
    pub closed: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct ApiErrorBody {
    reason: String,
}

/// Async REST client for the Xynthex exchange (`/api/v1/*` and `/auth/config`).
#[derive(Clone)]
pub struct RestClient {
    base_url: String,
    http: reqwest::Client,
    has_token: bool,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient")
            .field("base_url", &self.base_url)
            .field("authenticated", &self.has_token)
            .finish()
    }
}

impl RestClient {
    /// Creates a new REST client for `base_url` (for example `"https://xynthex.quantstratum.com"`).
    ///
    /// Pass `Some(token)` to attach `Authorization: Bearer <token>` on every request.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `token` contains invalid HTTP header bytes,
    /// or [`Error::Http`] if the underlying `reqwest::Client` cannot be constructed.
    pub fn new(base_url: impl Into<String>, token: Option<&str>) -> Result<Self> {
        Self::with_timeout(base_url, token, Duration::from_secs(10))
    }

    /// Creates a new REST client with a custom request timeout.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `token` contains invalid header characters,
    /// or [`Error::Http`] if the HTTP client fails to initialize.
    pub fn with_timeout(
        base_url: impl Into<String>,
        token: Option<&str>,
        timeout: Duration,
    ) -> Result<Self> {
        let mut headers = HeaderMap::new();
        let has_token = if let Some(tok) = token {
            let value = HeaderValue::from_str(&format!("Bearer {tok}"))
                .map_err(|e| Error::InvalidConfig(format!("invalid bearer token header: {e}")))?;
            headers.insert(AUTHORIZATION, value);
            true
        } else {
            false
        };

        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(timeout)
            .build()?;

        let trimmed = base_url.into().trim_end_matches('/').to_owned();
        if trimmed.is_empty() {
            return Err(Error::InvalidConfig(
                "base_url must not be empty".to_owned(),
            ));
        }

        Ok(Self {
            base_url: trimmed,
            http,
            has_token,
        })
    }

    /// Fetches `GET /auth/config` (public gateway discovery endpoint).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn auth_config(&self) -> Result<AuthConfig> {
        self.get_json("/auth/config", &[]).await
    }

    /// Fetches `GET /api/v1/status` (public).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn status(&self) -> Result<StatusAnswer> {
        self.get_json("/api/v1/status", &[]).await
    }

    /// Fetches `GET /api/v1/openapi.json` (public).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn openapi(&self) -> Result<Value> {
        self.get_json("/api/v1/openapi.json", &[]).await
    }

    /// Fetches `GET /api/v1/run` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn run(&self) -> Result<RunAnswer> {
        self.get_json("/api/v1/run", &[]).await
    }

    /// Fetches `GET /api/v1/instruments` with optional `status` filter (`"active"` or `"all"`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn instruments(&self, status: Option<&str>) -> Result<InstrumentsAnswer> {
        let mut params = Vec::new();
        if let Some(s) = status {
            params.push(("status", s.to_owned()));
        }
        self.get_json("/api/v1/instruments", &params).await
    }

    /// Fetches `GET /api/v1/instruments/{id}` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn instrument(&self, id: u32) -> Result<InstrumentAnswer> {
        self.get_json(&format!("/api/v1/instruments/{id}"), &[])
            .await
    }

    /// Fetches `GET /api/v1/reference` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn reference(&self) -> Result<ReferenceAnswer> {
        self.get_json("/api/v1/reference", &[]).await
    }

    /// Fetches `GET /api/v1/marks` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn marks(&self) -> Result<MarksAnswer> {
        self.get_json("/api/v1/marks", &[]).await
    }

    /// Fetches `GET /api/v1/funding/{id}` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn funding(&self, id: u32) -> Result<FundingAnswer> {
        self.get_json(&format!("/api/v1/funding/{id}"), &[]).await
    }

    /// Fetches `GET /api/v1/book/{id}` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn book(&self, id: u32) -> Result<BookAnswer> {
        self.get_json(&format!("/api/v1/book/{id}"), &[]).await
    }

    /// Fetches `GET /api/v1/trades/{id}` with optional `limit` query parameter (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn trades(&self, id: u32, limit: Option<u32>) -> Result<TradesAnswer> {
        let mut params = Vec::new();
        if let Some(lim) = limit {
            params.push(("limit", lim.to_string()));
        }
        self.get_json(&format!("/api/v1/trades/{id}"), &params)
            .await
    }

    /// Fetches `GET /api/v1/candles/{key}` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn candles(&self, key: &str, query: &CandleQuery) -> Result<CandlesAnswer> {
        let params = build_candle_params(query);
        self.get_json(&format!("/api/v1/candles/{key}"), &params)
            .await
    }

    /// Fetches `GET /api/v1/index` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn index(&self, query: &CandleQuery) -> Result<IndexAnswer> {
        let params = build_candle_params(query);
        self.get_json("/api/v1/index", &params).await
    }

    /// Fetches `GET /api/v1/triggers` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn triggers(&self) -> Result<TriggersAnswer> {
        self.get_json("/api/v1/triggers", &[]).await
    }

    /// Fetches `GET /api/v1/equity` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn equity(&self) -> Result<EquityAnswer> {
        self.get_json("/api/v1/equity", &[]).await
    }

    /// Fetches `GET /api/v1/orders` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn orders(&self) -> Result<OrdersAnswer> {
        self.get_json("/api/v1/orders", &[]).await
    }

    /// Submits a new order via `POST /api/v1/orders` (authenticated, trade scope).
    ///
    /// Accepts HTTP `200` and `202` (`OrderOutcome::Pending`); HTTP `400` and `422`
    /// rejections surface their `reason` in [`Error::Api`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn place_order(&self, body: &NewOrderBody) -> Result<OrderAnswer> {
        self.post_json("/api/v1/orders", body).await
    }

    /// Cancels open orders (and optionally triggers) via `DELETE /api/v1/orders`
    /// (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn mass_cancel_orders(
        &self,
        instrument: Option<u32>,
        side: Option<Side>,
        triggers: Option<bool>,
    ) -> Result<MassCancelAnswer> {
        let mut params = Vec::new();
        if let Some(inst) = instrument {
            params.push(("instrument", inst.to_string()));
        }
        if let Some(s) = side {
            params.push(("side", s.as_str().to_owned()));
        }
        if let Some(trig) = triggers {
            params.push(("triggers", trig.to_string()));
        }
        self.delete_json("/api/v1/orders", &params).await
    }

    /// Fetches `GET /api/v1/orders/{orderId}` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn order_by_id(&self, order_id: u64) -> Result<OrderView> {
        self.get_json(&format!("/api/v1/orders/{order_id}"), &[])
            .await
    }

    /// Replaces a resting order via `PUT /api/v1/orders/{orderId}` (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn replace_order_by_id(
        &self,
        order_id: u64,
        body: &ReplaceBody,
    ) -> Result<OrderAnswer> {
        self.put_json(&format!("/api/v1/orders/{order_id}"), body)
            .await
    }

    /// Cancels an active order via `DELETE /api/v1/orders/{orderId}` (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn cancel_order_by_id(&self, order_id: u64) -> Result<OrderAnswer> {
        self.delete_json(&format!("/api/v1/orders/{order_id}"), &[])
            .await
    }

    /// Fetches `GET /api/v1/client-orders/{clOrdId}` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn order_by_client_id(&self, cl_ord_id: u64) -> Result<OrderView> {
        self.get_json(&format!("/api/v1/client-orders/{cl_ord_id}"), &[])
            .await
    }

    /// Replaces a resting order via `PUT /api/v1/client-orders/{clOrdId}`
    /// (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn replace_order_by_client_id(
        &self,
        cl_ord_id: u64,
        body: &ReplaceBody,
    ) -> Result<OrderAnswer> {
        self.put_json(&format!("/api/v1/client-orders/{cl_ord_id}"), body)
            .await
    }

    /// Cancels an active order via `DELETE /api/v1/client-orders/{clOrdId}`
    /// (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn cancel_order_by_client_id(&self, cl_ord_id: u64) -> Result<OrderAnswer> {
        self.delete_json(&format!("/api/v1/client-orders/{cl_ord_id}"), &[])
            .await
    }

    /// Places a conditional trigger via `POST /api/v1/triggers` (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn place_trigger(&self, body: &PlaceTriggerBody) -> Result<OrderAnswer> {
        self.post_json("/api/v1/triggers", body).await
    }

    /// Cancels an active conditional trigger via `DELETE /api/v1/triggers/{clOrdId}`
    /// (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn cancel_trigger(&self, cl_ord_id: u64) -> Result<OrderAnswer> {
        self.delete_json(&format!("/api/v1/triggers/{cl_ord_id}"), &[])
            .await
    }

    /// Fetches `GET /api/v1/fills` with optional `from` and `limit` query parameters
    /// (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn fills(&self, from: Option<u64>, limit: Option<u32>) -> Result<FillsAnswer> {
        let mut params = Vec::new();
        if let Some(f) = from {
            params.push(("from", f.to_string()));
        }
        if let Some(lim) = limit {
            params.push(("limit", lim.to_string()));
        }
        self.get_json("/api/v1/fills", &params).await
    }

    /// Fetches `GET /api/v1/session` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn session(&self) -> Result<SessionAnswer> {
        self.get_json("/api/v1/session", &[]).await
    }

    /// Closes the active REST order-entry session via `DELETE /api/v1/session`
    /// (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn close_session(&self) -> Result<SessionAnswer> {
        self.delete_json("/api/v1/session", &[]).await
    }

    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T> {
        let url = format!("{}{path}", self.base_url);
        let resp = self.http.get(url).query(query).send().await?;
        Self::parse_response(resp).await
    }

    async fn post_json<B: Serialize, T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let url = format!("{}{path}", self.base_url);
        let resp = self.http.post(url).json(body).send().await?;
        Self::parse_response(resp).await
    }

    async fn put_json<B: Serialize, T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let url = format!("{}{path}", self.base_url);
        let resp = self.http.put(url).json(body).send().await?;
        Self::parse_response(resp).await
    }

    async fn delete_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T> {
        let url = format!("{}{path}", self.base_url);
        let resp = self.http.delete(url).query(query).send().await?;
        Self::parse_response(resp).await
    }

    async fn parse_response<T: serde::de::DeserializeOwned>(resp: reqwest::Response) -> Result<T> {
        let status = resp.status();
        let body = resp.text().await?;
        if !status.is_success() {
            let reason = serde_json::from_str::<ApiErrorBody>(&body)
                .map(|e| e.reason)
                .unwrap_or(body);
            return Err(Error::Api {
                status: status.as_u16(),
                reason,
            });
        }
        let parsed = serde_json::from_str::<T>(&body)?;
        Ok(parsed)
    }
}

fn build_candle_params(query: &CandleQuery) -> Vec<(&'static str, String)> {
    let mut params = Vec::new();
    if let Some(tf) = &query.tf {
        params.push(("tf", tf.clone()));
    }
    if let Some(from) = query.from {
        params.push(("from", from.to_string()));
    }
    if let Some(to) = query.to {
        params.push(("to", to.to_string()));
    }
    if let Some(limit) = query.limit {
        params.push(("limit", limit.to_string()));
    }
    if let Some(segment) = &query.segment {
        params.push(("segment", segment.clone()));
    }
    params
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_mock_http(
        status_line: &'static str,
        body: &'static str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let resp = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(resp.as_bytes()).await.unwrap();
            let _ = socket.shutdown().await;
            req
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn rest_client_fetches_auth_config_over_loopback() {
        let body = r#"{"apiOrigin":"","fixEndpoint":"xynthex.quantstratum.com:9878","googleEnabled":true,"guestEnabled":true,"sbeMdEndpoint":"xynthex.quantstratum.com:9880","sbeOeEndpoint":"xynthex.quantstratum.com:9879"}"#;
        let (base, handle) = spawn_mock_http("200 OK", body).await;
        let client = RestClient::new(base, None).unwrap();
        let cfg = client.auth_config().await.unwrap();
        assert_eq!(cfg.fix_endpoint, "xynthex.quantstratum.com:9878");
        assert_eq!(cfg.sbe_oe_endpoint, "xynthex.quantstratum.com:9879");
        assert_eq!(cfg.sbe_md_endpoint, "xynthex.quantstratum.com:9880");
        assert!(cfg.google_enabled);
        let req = handle.await.unwrap();
        assert!(req.starts_with("GET /auth/config HTTP/1.1"));
    }

    #[tokio::test]
    async fn rest_client_sends_bearer_token_and_decodes_book_snapshot() {
        let body = r#"{"book":{"instrument":1,"instSeq":"42","levels":[{"side":"buy","price":"10000","qty":"15"}]},"feedSeq":"99","releaseT":"1000000"}"#;
        let (base, handle) = spawn_mock_http("200 OK", body).await;
        let client = RestClient::new(base, Some("tok123")).unwrap();
        let ans = client.book(1).await.unwrap();
        assert_eq!(ans.book.instrument, 1);
        assert_eq!(ans.book.inst_seq, 42);
        assert_eq!(ans.book.levels.len(), 1);
        assert_eq!(ans.book.levels[0].price, Ticks(10_000));
        assert_eq!(ans.book.levels[0].qty, Lots(15));
        assert_eq!(ans.feed_seq, 99);
        let req = handle.await.unwrap();
        assert!(
            req.contains("authorization: Bearer tok123")
                || req.contains("Authorization: Bearer tok123")
        );
    }

    #[tokio::test]
    async fn rest_client_maps_http_error_reason_json() {
        let body = r#"{"reason":"NotAuthorized"}"#;
        let (base, _handle) = spawn_mock_http("401 Unauthorized", body).await;
        let client = RestClient::new(base, None).unwrap();
        let err = client.run().await.unwrap_err();
        match err {
            Error::Api { status, reason } => {
                assert_eq!(status, 401);
                assert_eq!(reason, "NotAuthorized");
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
    }

    #[test]
    fn rest_types_decode_live_server_shapes() {
        let status_json = r#"{"runId":"r1","phase":"live","sealed":false,"history":{"dropped":"0","failed":null,"state":"ok","written":"10"}}"#;
        let status: StatusAnswer = serde_json::from_str(status_json).unwrap();
        assert_eq!(status.phase, "live");
        assert!(status.history.is_some());

        let marks_json = r#"{"marks":[{"instrument":0,"instSeq":"12","value":"1005.40","openInterest":null,"status":"Active"}],"feedSeq":"50","releaseT":"1000"}"#;
        let marks: MarksAnswer = serde_json::from_str(marks_json).unwrap();
        assert_eq!(marks.marks.len(), 1);
        assert_eq!(marks.marks[0].event_t, None);
        assert_eq!(marks.marks[0].status, Some(InstrumentStatus::Active));

        let trades_json = r#"{"instrument":0,"trades":[{"tradeId":"99","price":"100540","qty":"5","takerSide":"bid"}],"feedSeq":"50","releaseT":"1000"}"#;
        let trades: TradesAnswer = serde_json::from_str(trades_json).unwrap();
        assert_eq!(trades.trades.len(), 1);
        assert_eq!(trades.trades[0].taker_side, Side::Buy);
        assert_eq!(trades.trades[0].inst_seq, None);
        assert_eq!(trades.trades[0].event_t, None);

        let candles_json = r#"{"instrument":null,"symbol":"XYZ-USDC","tf":"1m","bars":[],"older":false,"instSeq":"0","tradeId":"0","sinceT":"0","totalVolume":"0","totalPq":"0","dropped":"3","gaps":[]}"#;
        let candles: CandlesAnswer = serde_json::from_str(candles_json).unwrap();
        assert_eq!(candles.instrument, None);
        assert_eq!(candles.dropped, Some(3));
    }

    #[tokio::test]
    async fn rest_order_entry_and_session_endpoints_round_trip() {
        // POST /api/v1/orders (200 OK) with postOnly + reduceOnly
        let place_resp = r#"{"outcome":"accepted","orderId":"501","clOrdId":"1001","status":"new","cumQty":"0","leaves":"10","reports":[{"type":"orderAccepted"}]}"#;
        let (base, handle) = spawn_mock_http("200 OK", place_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let ans = client
            .place_order(&NewOrderBody {
                cl_ord_id: 1001,
                instrument: 1,
                side: Side::Buy,
                qty: Lots(10),
                ord_type: OrderType::Limit,
                price: Some(Ticks(10_000)),
                tif: Some(Tif::Gtc),
                post_only: true,
                reduce_only: false,
            })
            .await
            .unwrap();
        assert_eq!(ans.outcome, OrderOutcome::Accepted);
        assert_eq!(ans.order_id, Some(501));
        assert_eq!(ans.cl_ord_id, Some(1001));
        assert_eq!(ans.leaves, Some(Lots(10)));
        let req = handle.await.unwrap();
        assert!(req.starts_with("POST /api/v1/orders HTTP/1.1"));
        assert!(req.contains("\"postOnly\":true"));
        assert!(!req.contains("reduceOnly"));

        // POST /api/v1/orders (202 Accepted -> pending)
        let pending_resp = r#"{"outcome":"pending","clOrdId":"1002","reports":[]}"#;
        let (base, _) = spawn_mock_http("202 Accepted", pending_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let ans = client
            .place_order(&NewOrderBody {
                cl_ord_id: 1002,
                instrument: 1,
                side: Side::Sell,
                qty: Lots(5),
                ord_type: OrderType::Market,
                price: None,
                tif: None,
                post_only: false,
                reduce_only: true,
            })
            .await
            .unwrap();
        assert_eq!(ans.outcome, OrderOutcome::Pending);

        // POST /api/v1/orders (422 Unprocessable Entity -> Error::Api with reason)
        let rej_resp =
            r#"{"outcome":"rejected","reason":"PostOnlyWouldCross","clOrdId":"1003","reports":[]}"#;
        let (base, _) = spawn_mock_http("422 Unprocessable Entity", rej_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client
            .place_order(&NewOrderBody {
                cl_ord_id: 1003,
                instrument: 1,
                side: Side::Buy,
                qty: Lots(5),
                ord_type: OrderType::Limit,
                price: Some(Ticks(99_999)),
                tif: Some(Tif::Gtc),
                post_only: true,
                reduce_only: false,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Api {
                status: 422,
                ref reason
            } if reason == "PostOnlyWouldCross"
        ));

        // GET /api/v1/orders
        let orders_resp = r#"{"orders":[{"orderId":"501","clOrdId":"1001","session":7,"instrument":1,"side":"buy","price":"10000","leaves":"10","cumQty":"0","status":"new"}]}"#;
        let (base, handle) = spawn_mock_http("200 OK", orders_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let orders = client.orders().await.unwrap();
        assert_eq!(orders.orders.len(), 1);
        assert_eq!(orders.orders[0].status, OpenOrderStatus::New);
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/orders HTTP/1.1")
        );

        // DELETE /api/v1/orders with query params
        let mc_resp = r#"{"outcome":"accepted","orders":3,"triggersCancelled":1,"reports":[]}"#;
        let (base, handle) = spawn_mock_http("200 OK", mc_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let mc = client
            .mass_cancel_orders(Some(1), Some(Side::Buy), Some(true))
            .await
            .unwrap();
        assert_eq!(mc.outcome, OrderOutcome::Accepted);
        assert_eq!(mc.orders, Some(3));
        assert_eq!(mc.triggers_cancelled, Some(1));
        let req = handle.await.unwrap();
        assert!(
            req.starts_with("DELETE /api/v1/orders?instrument=1&side=buy&triggers=true HTTP/1.1")
        );

        // GET / PUT / DELETE by orderId and clOrdId
        let view_resp = r#"{"order":null,"reports":[{"type":"orderDone"}]}"#;
        let (base, handle) = spawn_mock_http("200 OK", view_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let view = client.order_by_id(501).await.unwrap();
        assert!(view.order.is_none());
        assert_eq!(view.reports.len(), 1);
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/orders/501 HTTP/1.1")
        );

        let (base, handle) = spawn_mock_http("200 OK", place_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let _ = client
            .replace_order_by_id(
                501,
                &ReplaceBody {
                    price: Ticks(10_100),
                    qty: Lots(8),
                },
            )
            .await
            .unwrap();
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("PUT /api/v1/orders/501 HTTP/1.1")
        );

        let (base, handle) = spawn_mock_http("200 OK", place_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let _ = client.cancel_order_by_id(501).await.unwrap();
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("DELETE /api/v1/orders/501 HTTP/1.1")
        );

        let (base, handle) = spawn_mock_http("200 OK", view_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let _ = client.order_by_client_id(1001).await.unwrap();
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/client-orders/1001 HTTP/1.1")
        );

        let (base, handle) = spawn_mock_http("200 OK", place_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let _ = client
            .replace_order_by_client_id(
                1001,
                &ReplaceBody {
                    price: Ticks(10_200),
                    qty: Lots(6),
                },
            )
            .await
            .unwrap();
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("PUT /api/v1/client-orders/1001 HTTP/1.1")
        );

        let (base, handle) = spawn_mock_http("200 OK", place_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let _ = client.cancel_order_by_client_id(1001).await.unwrap();
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("DELETE /api/v1/client-orders/1001 HTTP/1.1")
        );

        // POST / DELETE triggers
        let trig_resp = r#"{"outcome":"accepted","triggerId":"77","clOrdId":"2001","reports":[]}"#;
        let (base, handle) = spawn_mock_http("200 OK", trig_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let trig = client
            .place_trigger(&PlaceTriggerBody {
                cl_ord_id: 2001,
                instrument: 1,
                side: Side::Sell,
                qty: Lots(5),
                source: TriggerSource::Mark,
                op: TriggerOp::AtOrBelow,
                level: Ticks(9_500),
                ord_type: OrderType::Market,
                price: None,
                tif: None,
                reduce_only: true,
                oco: Some(99),
            })
            .await
            .unwrap();
        assert_eq!(trig.trigger_id, Some(77));
        let req = handle.await.unwrap();
        assert!(req.starts_with("POST /api/v1/triggers HTTP/1.1"));
        assert!(req.contains("\"oco\":\"99\""));

        let (base, handle) = spawn_mock_http("200 OK", trig_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let _ = client.cancel_trigger(2001).await.unwrap();
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("DELETE /api/v1/triggers/2001 HTTP/1.1")
        );

        // GET /api/v1/fills
        let fills_resp = r#"{"fills":[{"tradeId":"1"}],"through":"10","latest":"12","oldest":"1"}"#;
        let (base, handle) = spawn_mock_http("200 OK", fills_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let fills = client.fills(Some(1), Some(50)).await.unwrap();
        assert_eq!(fills.through, 10);
        assert_eq!(fills.latest, 12);
        assert_eq!(fills.oldest, Some(1));
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/fills?from=1&limit=50 HTTP/1.1")
        );

        // GET / DELETE /api/v1/session
        let sess_resp = r#"{"session":7,"cod":"on"}"#;
        let (base, handle) = spawn_mock_http("200 OK", sess_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let sess = client.session().await.unwrap();
        assert_eq!(sess.session, Some(7));
        assert_eq!(sess.cod.as_deref(), Some("on"));
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/session HTTP/1.1")
        );

        let close_resp = r#"{"session":7,"cod":"on","closed":true}"#;
        let (base, handle) = spawn_mock_http("200 OK", close_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let closed = client.close_session().await.unwrap();
        assert_eq!(closed.closed, Some(true));
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("DELETE /api/v1/session HTTP/1.1")
        );
    }

    #[tokio::test]
    async fn rest_client_surfaces_403_missing_scope_and_429_rate_limited() {
        let (base, _) = spawn_mock_http("403 Forbidden", r#"{"reason":"MissingScope"}"#).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.orders().await.unwrap_err();
        assert!(matches!(
            err,
            Error::Api {
                status: 403,
                ref reason
            } if reason == "MissingScope"
        ));

        let (base, _) =
            spawn_mock_http("429 Too Many Requests", r#"{"reason":"RateLimited"}"#).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.orders().await.unwrap_err();
        assert!(matches!(
            err,
            Error::Api {
                status: 429,
                ref reason
            } if reason == "RateLimited"
        ));
    }
}
