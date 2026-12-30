// SPDX-License-Identifier: MIT

//! Async REST client for the Xynthex `/api/v1/*` and `/auth/config` endpoints.

use std::fmt;
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue, RETRY_AFTER};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::types::{
    CashQuanta, InstrumentKind, InstrumentStatus, Lots, OrderType, PositionMode, PositionSide,
    PutCall, Side, SignedLots, Ticks, Tif, TriggerOp, TriggerSource, str_num,
};

/// Public gateway discovery response from `GET /auth/config`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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

/// Arbitrage package counts for the current run returned by `GET /api/v1/status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ArbitragePackages {
    /// Packages started by the market's arbitrageurs since the run began.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub started: u64,
    /// Of those packages, how many had a fill on every leg.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub executed: u64,
}

/// Response from `GET /api/v1/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
    /// Optional arbitrageur package counts for this run (returned by Xynthex `1.2.80+`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arbitrage: Option<ArbitragePackages>,
    /// Optional history writer status object.
    #[serde(default)]
    pub history: Option<Value>,
}

/// Response from `GET /api/v1/run`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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

/// Run summary row returned by `GET /api/v1/runs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RunRow {
    /// Run identifier.
    pub run_id: String,
    /// Run lifecycle status (`"running"`, `"ended"`, or `"interrupted"`).
    pub status: String,
    /// Wall-clock start timestamp in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub start_wall: u64,
    /// Wall-clock end timestamp in nanoseconds (`None` while running).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub end_wall: Option<u64>,
    /// Logical simulation start timestamp in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub start_t: u64,
    /// Logical simulation end timestamp in nanoseconds (`None` while running).
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub end_t: Option<u64>,
}

/// Paginated response from `GET /api/v1/runs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RunsAnswer {
    /// Run summary rows, newest first.
    #[serde(default)]
    pub runs: Vec<RunRow>,
    /// Cursor (`before` query parameter) for the next older page, if any.
    #[serde(default, with = "str_num::opt_u64_serde")]
    pub next: Option<u64>,
}

/// Instrument definition returned by REST and WebSocket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
#[non_exhaustive]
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
    /// Run identifier that owns these definitions (returned by Xynthex `1.2.7+`).
    #[serde(default, rename = "runId", skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

/// Response from `GET /api/v1/instruments/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
#[non_exhaustive]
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

/// An option's Black-76 Greeks per unit of the underlying at its mark.
///
/// Returned on REST `GET /api/v1/marks?includeGreeks=true` and WebSocket `mark`
/// frames when subscribed with `greeks: true`. With no volatility that prices
/// the mark, the values are the intrinsic limit and `iv` is `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct MarkGreeks {
    /// Forward price used (`OptionForward` of the expiry at the mark) as an exact decimal string.
    pub forward: String,
    /// Implied volatility fraction (`0.8` is 80%); absent for the intrinsic limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iv: Option<String>,
    /// Delta (`dV/dF`) in units of the underlying.
    pub delta: String,
    /// Gamma (`d2V/dF2`) in units of the underlying per USDC of forward.
    pub gamma: String,
    /// Vega (`dV/dsigma`) in USDC per volatility point (`0.01`).
    pub vega: String,
    /// Theta in USDC per day (`1/365` year).
    pub theta: String,
}

/// Mark price entry returned by `GET /api/v1/marks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
    /// Optional Black-76 Greeks per unit of the underlying at this mark (options only, when `includeGreeks=true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub greeks: Option<MarkGreeks>,
}

/// Response from `GET /api/v1/marks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
#[non_exhaustive]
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

/// One resting order in a book price level's FIFO queue (first to trade first).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct LevelOrder {
    /// Exchange order identifier (matches the owner's execution reports).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub order_id: u64,
    /// Visible quantity in lots shown in the book.
    pub qty: Lots,
}

impl LevelOrder {
    /// Creates a new [`LevelOrder`].
    #[must_use]
    #[inline]
    pub const fn new(order_id: u64, qty: Lots) -> Self {
        Self { order_id, qty }
    }
}

/// Single L2/L3 price level in a book snapshot or delta.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct BookLevel {
    /// Side (`buy` or `sell`).
    pub side: Side,
    /// Level price in ticks.
    pub price: Ticks,
    /// Aggregate visible quantity in lots.
    pub qty: Lots,
    /// Resting orders at this price level, first to trade first.
    ///
    /// Present only when requested (`orders=true` on REST or `"orders": true` on WebSocket).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orders: Option<Vec<LevelOrder>>,
}

/// L2 order book snapshot returned by `GET /api/v1/book/{id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
#[non_exhaustive]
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
#[non_exhaustive]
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
#[non_exhaustive]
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
#[non_exhaustive]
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
#[non_exhaustive]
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
#[non_exhaustive]
pub struct TriggersAnswer {
    /// Active or recent conditional triggers for the authenticated account.
    #[serde(default)]
    pub triggers: Vec<Value>,
}

/// Single equity curve sample returned by `GET /api/v1/equity`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
#[non_exhaustive]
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
#[non_exhaustive]
pub enum OpenOrderStatus {
    /// Resting with zero fills (`"new"`).
    New,
    /// Partially filled and still resting (`"partiallyFilled"`).
    PartiallyFilled,
}

/// Resting open order entry returned by `GET /api/v1/orders` and `OrderView`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
    /// Optional position leg in hedge mode (`long` or `short`; omitted in one-way mode or spot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Optional visible display quantity in lots for an iceberg order (omitted for plain orders).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_qty: Option<Lots>,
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
#[non_exhaustive]
pub struct OrdersAnswer {
    /// Account open orders across all sessions, sorted by order ID.
    #[serde(default)]
    pub orders: Vec<OpenOrder>,
}

/// Response from `GET /api/v1/orders/{orderId}` and `GET /api/v1/client-orders/{clOrdId}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
#[non_exhaustive]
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
#[non_exhaustive]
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
    /// Optional position leg in hedge mode (`long` or `short`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Optional visible display quantity in lots for an iceberg order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_qty: Option<Lots>,
    /// Execution reports generated for this request, in order.
    #[serde(default)]
    pub reports: Vec<Value>,
}

/// Response from `DELETE /api/v1/orders` (`200` or `202`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
    /// Numeric instrument ID (optional when `symbol` is provided).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<u32>,
    /// Instrument symbol (for example `"XYZ-PERP"` or `"XYZ-USDC"`; optional when `instrument` is provided).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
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
    /// Optional position leg in hedge mode (`long` or `short`; omitted when `None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Optional visible display quantity in lots for an iceberg order (omitted when `None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_qty: Option<Lots>,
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
    /// Optional position leg in hedge mode (`long` or `short`; omitted when `None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
}

/// Response from `GET /api/v1/fills`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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
    /// Run identifier that owns the returned fills (returned by Xynthex `1.2.12+`).
    #[serde(default, rename = "runId", skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

/// Response from `GET /api/v1/session` and `DELETE /api/v1/session`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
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

/// Cumulative realised PnL, fees, and funding from closed positions in the current run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ClosedTotals {
    /// Cumulative realised PnL in cash quanta from closed positions.
    pub realised: CashQuanta,
    /// Cumulative fees in cash quanta from closed positions (negative for net rebates).
    pub fees: CashQuanta,
    /// Cumulative funding received in cash quanta from closed positions (negative when paid).
    pub funding: CashQuanta,
}

/// Account collateral and margin totals from `GET /api/v1/account`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CollateralTotals {
    /// Collateral view sequence number (advances with mark updates).
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub seq: u64,
    /// Logical timestamp of the collateral view in nanoseconds.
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
    /// Cumulative realised PnL, fees, and funding from closed positions in the current run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed: Option<ClosedTotals>,
}

/// Account liquidation status record returned by `GET /api/v1/account`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Liquidation {
    /// Liquidation state (`"started"` or `"ended"`).
    pub state: String,
    /// Liquidation outcome (`"none"`, `"recovered"`, `"open"`, `"uncovered"`,
    /// `"planUnavailable"`, `"closedCovered"`, or `"closedByAdl"`).
    pub outcome: String,
    /// Sequence number of the liquidation record.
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
}

/// Position settled at instrument expiry returned by `GET /api/v1/account`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SettledRow {
    /// Sequence number of the expiry settlement.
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
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Optional position leg settled in hedge mode (`long` or `short`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Signed position lots closed by expiry.
    pub lots: SignedLots,
    /// Settlement price as an exact decimal string.
    pub price: String,
    /// Cash flow in cash quanta (negative when paid).
    pub cash: CashQuanta,
    /// Instrument symbol when settled at a run change (`None` for normal expiry settlement).
    #[serde(
        default,
        rename = "atRunStart",
        skip_serializing_if = "Option::is_none"
    )]
    pub at_run_start: Option<String>,
}

/// Black-76 option Greeks as exact decimal strings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Greeks {
    /// Delta (`dV/dF`) in units of the underlying.
    pub delta: String,
    /// Gamma (`d2V/dF2`) in units of the underlying per USDC of forward.
    pub gamma: String,
    /// Vega (`dV/dsigma`) in USDC per volatility point (`0.01`).
    pub vega: String,
    /// Theta in USDC per day (`1/365` year).
    pub theta: String,
}

/// Option position Greeks returned when `includeGreeks=true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PositionGreeks {
    /// Forward price used to compute Greeks as an exact decimal string.
    pub forward: String,
    /// Implied volatility fraction (absent for intrinsic limit).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iv: Option<String>,
    /// Greeks per unit of the underlying.
    pub unit: Greeks,
    /// Greeks scaled to the open position size.
    pub position: Greeks,
}

/// Portfolio-level Greeks summed per underlying when `includeGreeks=true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct UnderlyingGreeks {
    /// Underlying currency code (for example `"XYZ"`).
    pub underlying: String,
    /// Summed delta across selected option and linear positions.
    pub delta: String,
    /// Summed gamma across selected option positions.
    pub gamma: String,
    /// Summed vega across selected option positions.
    pub vega: String,
    /// Summed theta across selected option positions.
    pub theta: String,
}

/// Open position view returned by `GET /api/v1/positions`, `GET /api/v1/positions/{positionId}`,
/// and WebSocket `collateral` / `accountSnapshot` frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PositionView {
    /// Opaque stable position identifier for the run.
    pub position_id: String,
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Optional position leg in hedge mode (`long` or `short`; omitted in one-way mode or spot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Signed open position quantity in lots.
    pub lots: SignedLots,
    /// Signed cash basis of the open position in cash quanta.
    pub basis: CashQuanta,
    /// Average entry price in USDC per unit of the underlying (exact decimal string).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_price: Option<String>,
    /// Last published mark price in USDC per unit of the underlying (exact decimal string).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark: Option<String>,
    /// Unrealised PnL at mark in cash quanta.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upnl: Option<CashQuanta>,
    /// Cumulative realised PnL in cash quanta.
    pub realised: CashQuanta,
    /// Cumulative fees in cash quanta (negative for net rebates).
    pub fees: CashQuanta,
    /// Cumulative funding received in cash quanta (negative when paid).
    pub funding: CashQuanta,
    /// Initial margin requirement in cash quanta (REST M2 rows only; omitted on WS rows).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub im: Option<CashQuanta>,
    /// Maintenance margin requirement in cash quanta (REST M2 rows only; omitted on WS rows).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mm: Option<CashQuanta>,
    /// Option position Greeks (present on REST when `includeGreeks=true`, and on
    /// WebSocket `collateral` / `accountSnapshot` frames when subscribed with `greeks: true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub greeks: Option<PositionGreeks>,
}

/// Previous run realised PnL, fees, and funding totals returned by `GET /api/v1/account`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct AccountPreviousRun {
    /// Identifier of the previous run.
    pub run_id: String,
    /// Cumulative realised PnL in cash quanta from the previous run.
    pub realised: CashQuanta,
    /// Cumulative fees in cash quanta from the previous run (negative for net rebates).
    pub fees: CashQuanta,
    /// Cumulative funding received in cash quanta from the previous run (negative when paid).
    pub funding: CashQuanta,
}

/// Request and response body for `GET /api/v1/account/position-mode` and
/// `PUT /api/v1/account/position-mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PositionModeBody {
    /// Account position mode (`oneWay` or `hedge`).
    pub mode: PositionMode,
}

/// Response from `GET /api/v1/account`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct AccountAnswer {
    /// Account record sequence number.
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
    /// Account position mode (`oneWay` or `hedge`), when returned by the server.
    #[serde(
        default,
        rename = "positionMode",
        skip_serializing_if = "Option::is_none"
    )]
    pub position_mode: Option<PositionMode>,
    /// Number of open positions at `seq` (encoded as a JSON integer).
    pub position_count: u64,
    /// Last released collateral view totals (`None` before the first view).
    #[serde(default)]
    pub collateral: Option<CollateralTotals>,
    /// Last liquidation status record (`None` when no liquidation occurred).
    #[serde(default)]
    pub liquidation: Option<Liquidation>,
    /// Expiry settlement records, oldest first.
    #[serde(default)]
    pub settled: Vec<SettledRow>,
    /// Previous run accounting totals (`None` when unavailable).
    #[serde(
        default,
        rename = "previousRun",
        skip_serializing_if = "Option::is_none"
    )]
    pub previous_run: Option<AccountPreviousRun>,
}

/// Query parameters for `GET /api/v1/positions`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PositionsQuery {
    /// Optional numeric instrument ID filter.
    pub instrument: Option<u32>,
    /// Optional underlying currency code filter (for example `"XYZ"`).
    pub underlying: Option<String>,
    /// Optional instrument kind filter (`"spot"`, `"future"`, `"perpetual"`, `"option"`).
    pub kind: Option<String>,
    /// Repeatable `positionId` query parameter filter.
    pub position_ids: Vec<String>,
    /// Optional comma-separated list of position IDs (`ids`).
    pub ids: Option<String>,
    /// Optional page size limit (`1..=1000`).
    pub limit: Option<u32>,
    /// Optional opaque pagination cursor from a previous `PositionsAnswer::next`.
    pub cursor: Option<String>,
    /// Whether to include Black-76 option Greeks and portfolio underlying totals (`includeGreeks`).
    pub include_greeks: Option<bool>,
}

/// Response from `GET /api/v1/positions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PositionsAnswer {
    /// Collateral view sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub seq: u64,
    /// Logical timestamp of the collateral view in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub t: u64,
    /// Page of open positions in instrument order.
    #[serde(default)]
    pub positions: Vec<PositionView>,
    /// Opaque pagination cursor for the next page (`None` on the last page).
    #[serde(default)]
    pub next: Option<String>,
    /// Requested position IDs with no open position (when filtering by `positionId` or `ids`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<String>,
    /// Portfolio Greeks summed per underlying (present when `includeGreeks=true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub greeks: Option<Vec<UnderlyingGreeks>>,
}

/// Response from `GET /api/v1/positions/{positionId}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PositionAnswer {
    /// Collateral view sequence number.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub seq: u64,
    /// Logical timestamp of the collateral view in nanoseconds.
    #[serde(
        serialize_with = "str_num::serialize_u64",
        deserialize_with = "str_num::deserialize_u64"
    )]
    pub t: u64,
    /// Requested open position.
    pub position: PositionView,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiErrorReport {
    #[serde(default)]
    sub_code: Option<u16>,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiErrorBody {
    reason: String,
    #[serde(default)]
    param: Option<String>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default)]
    reports: Vec<ApiErrorReport>,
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

    /// Fetches `GET /api/v1/runs` with optional `before` cursor and `limit` (`1..=100`)
    /// query parameters (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn runs(&self, before: Option<u64>, limit: Option<u32>) -> Result<RunsAnswer> {
        let mut params = Vec::new();
        if let Some(cursor) = before {
            params.push(("before", cursor.to_string()));
        }
        if let Some(lim) = limit {
            params.push(("limit", lim.to_string()));
        }
        self.get_json("/api/v1/runs", &params).await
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
    /// Does not request option Greeks; use [`Self::marks_with_greeks`] to pass
    /// `includeGreeks=true`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn marks(&self) -> Result<MarksAnswer> {
        self.marks_with_greeks(false).await
    }

    /// Fetches `GET /api/v1/marks` with optional `includeGreeks=true` (authenticated).
    ///
    /// When `include_greeks` is `true`, sends `?includeGreeks=true` so each option
    /// row carries [`MarkEntry::greeks`] (and non-options leave it `None`). When
    /// `false`, omits the query parameter for backward compatibility with pre-1.2.80
    /// servers.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn marks_with_greeks(&self, include_greeks: bool) -> Result<MarksAnswer> {
        let mut params = Vec::new();
        if include_greeks {
            params.push(("includeGreeks", "true".to_owned()));
        }
        self.get_json("/api/v1/marks", &params).await
    }

    /// Fetches `GET /api/v1/funding/{id}` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn funding(&self, id: u32) -> Result<FundingAnswer> {
        self.get_json(&format!("/api/v1/funding/{id}"), &[]).await
    }

    /// Fetches `GET /api/v1/book/{id}` (authenticated) without per-level order queues.
    ///
    /// Use [`Self::book_with_orders`] to pass `orders=true` and receive each level's
    /// FIFO order queue.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn book(&self, id: u32) -> Result<BookAnswer> {
        self.book_with_orders(id, false).await
    }

    /// Fetches `GET /api/v1/book/{id}` with optional `orders=true` (authenticated).
    ///
    /// When `orders` is `true`, passes `?orders=true` so each [`BookLevel`] carries
    /// its [`BookLevel::orders`] queue in FIFO priority order. When `false`, omits
    /// the query parameter for backward compatibility with pre-1.2.83 servers.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn book_with_orders(&self, id: u32, orders: bool) -> Result<BookAnswer> {
        let mut params = Vec::new();
        if orders {
            params.push(("orders", "true".to_owned()));
        }
        self.get_json(&format!("/api/v1/book/{id}"), &params).await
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

    /// Fetches `GET /api/v1/account` (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn account(&self) -> Result<AccountAnswer> {
        self.get_json("/api/v1/account", &[]).await
    }

    /// Fetches the account's position mode via `GET /api/v1/account/position-mode`
    /// (authenticated, trade scope).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn position_mode(&self) -> Result<PositionModeBody> {
        self.get_json("/api/v1/account/position-mode", &[]).await
    }

    /// Sets the account's position mode via `PUT /api/v1/account/position-mode`
    /// (authenticated, trade scope).
    ///
    /// Mode changes succeed only when the account holds no open derivative position,
    /// no live derivative order, and no open derivative trigger. Otherwise the server
    /// returns `409 Conflict` (`OpenPosition`, `LiveOrder`, or `OpenTrigger`), which
    /// can be parsed via [`crate::types::PositionModeRejectReason::from_api_error`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`] (including `409` conflict reasons),
    /// or [`Error::Json`].
    pub async fn set_position_mode(&self, mode: PositionMode) -> Result<PositionModeBody> {
        self.put_json("/api/v1/account/position-mode", &PositionModeBody { mode })
            .await
    }

    /// Fetches `GET /api/v1/positions` with optional filters and pagination (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn positions(&self, query: &PositionsQuery) -> Result<PositionsAnswer> {
        let params = build_positions_params(query);
        self.get_json("/api/v1/positions", &params).await
    }

    /// Fetches `GET /api/v1/positions/{positionId}` with optional `includeGreeks`
    /// query parameter (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`] (for example `404 UnknownPosition`),
    /// or [`Error::Json`].
    pub async fn position(
        &self,
        position_id: &str,
        include_greeks: Option<bool>,
    ) -> Result<PositionAnswer> {
        let mut params = Vec::new();
        if let Some(greeks) = include_greeks {
            params.push(("includeGreeks", greeks.to_string()));
        }
        self.get_json(&format!("/api/v1/positions/{position_id}"), &params)
            .await
    }

    /// Fetches `GET /api/v1/fills` with optional `from`, `limit`, `adl`, and `run_id`
    /// query parameters (authenticated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`] (for example `404 UnknownRun`), or [`Error::Json`].
    pub async fn fills(
        &self,
        from: Option<u64>,
        limit: Option<u32>,
        adl: Option<bool>,
        run_id: Option<&str>,
    ) -> Result<FillsAnswer> {
        let mut params = Vec::new();
        if let Some(f) = from {
            params.push(("from", f.to_string()));
        }
        if let Some(lim) = limit {
            params.push(("limit", lim.to_string()));
        }
        if let Some(include_adl) = adl {
            params.push(("adl", include_adl.to_string()));
        }
        if let Some(rid) = run_id {
            params.push(("runId", rid.to_owned()));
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
        let retry_after = if status == StatusCode::TOO_MANY_REQUESTS {
            resp.headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
                        trimmed.parse::<u64>().ok()
                    } else {
                        None
                    }
                })
        } else {
            None
        };
        let body = resp.text().await?;
        if !status.is_success() {
            let (reason, text, sub_code) = match serde_json::from_str::<ApiErrorBody>(&body) {
                Ok(e) => {
                    let reason = match (e.param, e.detail) {
                        (Some(p), Some(d)) => format!("{} (param: {p}, detail: {d})", e.reason),
                        (Some(p), None) => format!("{} (param: {p})", e.reason),
                        (None, Some(d)) => format!("{} (detail: {d})", e.reason),
                        (None, None) => e.reason,
                    };
                    let (text, sub_code) = match e.reports.into_iter().next() {
                        Some(report) => (report.text.filter(|t| !t.is_empty()), report.sub_code),
                        None => (None, None),
                    };
                    (reason, text, sub_code)
                }
                Err(_) => (body, None, None),
            };
            return Err(Error::Api {
                status: status.as_u16(),
                reason,
                text,
                sub_code,
                retry_after,
            });
        }
        let parsed = serde_json::from_str::<T>(&body)?;
        Ok(parsed)
    }
}

fn build_positions_params(query: &PositionsQuery) -> Vec<(&'static str, String)> {
    let mut params = Vec::new();
    if let Some(inst) = query.instrument {
        params.push(("instrument", inst.to_string()));
    }
    if let Some(underlying) = &query.underlying {
        params.push(("underlying", underlying.clone()));
    }
    if let Some(kind) = &query.kind {
        params.push(("kind", kind.clone()));
    }
    for pid in &query.position_ids {
        params.push(("positionId", pid.clone()));
    }
    if let Some(ids) = &query.ids {
        params.push(("ids", ids.clone()));
    }
    if let Some(limit) = query.limit {
        params.push(("limit", limit.to_string()));
    }
    if let Some(cursor) = &query.cursor {
        params.push(("cursor", cursor.clone()));
    }
    if let Some(include_greeks) = query.include_greeks {
        params.push(("includeGreeks", include_greeks.to_string()));
    }
    params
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

    async fn spawn_mock_http_with_headers(
        status_line: &'static str,
        extra_headers: &'static str,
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
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(resp.as_bytes()).await.unwrap();
            let _ = socket.shutdown().await;
            req
        });
        (format!("http://{addr}"), handle)
    }

    async fn spawn_mock_http(
        status_line: &'static str,
        body: &'static str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        spawn_mock_http_with_headers(status_line, "", body).await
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
        match &err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(*status, 401);
                assert_eq!(reason, "NotAuthorized");
                assert!(text.is_none());
                assert!(sub_code.is_none());
                assert!(retry_after.is_none());
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
        assert_eq!(err.to_string(), "api error (status 401): NotAuthorized");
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
                instrument: Some(1),
                symbol: None,
                side: Side::Buy,
                qty: Lots(10),
                ord_type: OrderType::Limit,
                price: Some(Ticks(10_000)),
                tif: Some(Tif::Gtc),
                post_only: true,
                reduce_only: false,
                position_side: None,
                display_qty: None,
            })
            .await
            .unwrap();
        assert_eq!(ans.outcome, OrderOutcome::Accepted);
        assert_eq!(ans.order_id, Some(501));
        assert_eq!(ans.cl_ord_id, Some(1001));
        assert_eq!(ans.leaves, Some(Lots(10)));
        let req = handle.await.unwrap();
        assert!(req.starts_with("POST /api/v1/orders HTTP/1.1"));
        assert!(req.contains("\"instrument\":1"));
        assert!(!req.contains("\"symbol\""));
        assert!(req.contains("\"postOnly\":true"));
        assert!(!req.contains("reduceOnly"));
        assert!(!req.contains("displayQty"));

        // POST /api/v1/orders (202 Accepted -> pending)
        let pending_resp = r#"{"outcome":"pending","clOrdId":"1002","reports":[]}"#;
        let (base, _) = spawn_mock_http("202 Accepted", pending_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let ans = client
            .place_order(&NewOrderBody {
                cl_ord_id: 1002,
                instrument: Some(1),
                symbol: None,
                side: Side::Sell,
                qty: Lots(5),
                ord_type: OrderType::Market,
                price: None,
                tif: None,
                post_only: false,
                reduce_only: true,
                position_side: None,
                display_qty: None,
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
                instrument: Some(1),
                symbol: None,
                side: Side::Buy,
                qty: Lots(5),
                ord_type: OrderType::Limit,
                price: Some(Ticks(99_999)),
                tif: Some(Tif::Gtc),
                post_only: true,
                reduce_only: false,
                position_side: None,
                display_qty: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Api {
                status: 422,
                ref reason,
                text: None,
                sub_code: None,
                retry_after: None,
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
                position_side: None,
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
        let fills = client.fills(Some(1), Some(50), None, None).await.unwrap();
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
                ref reason,
                ..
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
                ref reason,
                ..
            } if reason == "RateLimited"
        ));
    }

    #[tokio::test]
    async fn rest_v1_2_1_account_positions_fills_adl_and_error_body() {
        // GET /api/v1/account
        let account_resp = r#"{
            "seq": "120",
            "t": "9000000",
            "positionCount": 2,
            "collateral": {
                "seq": "125",
                "t": "9001000",
                "cash": "500000000",
                "xyz": "10000",
                "equity": "512000000",
                "collateral": "510000000",
                "im": "40000000",
                "mm": "20000000"
            },
            "liquidation": {
                "state": "ended",
                "outcome": "recovered",
                "seq": "110",
                "t": "8500000"
            },
            "settled": [
                {
                    "seq": "100",
                    "t": "8000000",
                    "instrument": 9,
                    "lots": "-5",
                    "price": "1050.25",
                    "cash": "-2500000"
                }
            ]
        }"#;
        let (base, handle) = spawn_mock_http("200 OK", account_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let acct = client.account().await.unwrap();
        assert_eq!(acct.seq, 120);
        assert_eq!(acct.t, 9_000_000);
        assert_eq!(acct.position_count, 2);
        let coll = acct.collateral.expect("collateral present");
        assert_eq!(coll.seq, 125);
        assert_eq!(coll.cash, CashQuanta(500_000_000));
        assert_eq!(coll.xyz, 10_000);
        assert_eq!(coll.im, CashQuanta(40_000_000));
        assert_eq!(coll.mm, CashQuanta(20_000_000));
        let liq = acct.liquidation.expect("liquidation present");
        assert_eq!(liq.state, "ended");
        assert_eq!(liq.outcome, "recovered");
        assert_eq!(acct.settled.len(), 1);
        assert_eq!(acct.settled[0].lots, SignedLots(-5));
        assert_eq!(acct.settled[0].price, "1050.25");
        assert_eq!(acct.settled[0].cash, CashQuanta(-2_500_000));
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/account HTTP/1.1")
        );

        // GET /api/v1/positions with all query parameters
        let positions_resp = r#"{
            "seq": "125",
            "t": "9001000",
            "positions": [
                {
                    "positionId": "7",
                    "instrument": 7,
                    "lots": "10",
                    "basis": "15000000",
                    "entryPrice": "15.000000000000",
                    "mark": "16.50",
                    "upnl": "1500000",
                    "realised": "0",
                    "fees": "15000",
                    "funding": "0",
                    "im": "0",
                    "mm": "0",
                    "greeks": {
                        "forward": "1000.0",
                        "iv": "0.65",
                        "unit": {
                            "delta": "0.52",
                            "gamma": "0.002",
                            "vega": "1.10",
                            "theta": "-0.45"
                        },
                        "position": {
                            "delta": "5.20",
                            "gamma": "0.02",
                            "vega": "11.0",
                            "theta": "-4.5"
                        }
                    }
                }
            ],
            "next": "cursor-abc",
            "missing": ["999"],
            "greeks": [
                {
                    "underlying": "XYZ",
                    "delta": "5.20",
                    "gamma": "0.02",
                    "vega": "11.0",
                    "theta": "-4.5"
                }
            ]
        }"#;
        let (base, handle) = spawn_mock_http("200 OK", positions_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let query = PositionsQuery {
            instrument: Some(7),
            underlying: Some("XYZ".to_owned()),
            kind: Some("option".to_owned()),
            position_ids: vec!["7".to_owned(), "8".to_owned()],
            ids: Some("999".to_owned()),
            limit: Some(50),
            cursor: Some("cur0".to_owned()),
            include_greeks: Some(true),
        };
        let pos_ans = client.positions(&query).await.unwrap();
        assert_eq!(pos_ans.seq, 125);
        assert_eq!(pos_ans.positions.len(), 1);
        assert_eq!(pos_ans.positions[0].position_id, "7");
        assert_eq!(pos_ans.positions[0].lots, SignedLots(10));
        assert_eq!(
            pos_ans.positions[0].greeks.as_ref().unwrap().iv.as_deref(),
            Some("0.65")
        );
        assert_eq!(pos_ans.next.as_deref(), Some("cursor-abc"));
        assert_eq!(pos_ans.missing, vec!["999".to_owned()]);
        assert_eq!(pos_ans.greeks.as_ref().unwrap().len(), 1);
        assert_eq!(pos_ans.greeks.as_ref().unwrap()[0].underlying, "XYZ");
        let req = handle.await.unwrap();
        assert!(req.starts_with(
            "GET /api/v1/positions?instrument=7&underlying=XYZ&kind=option&positionId=7&positionId=8&ids=999&limit=50&cursor=cur0&includeGreeks=true HTTP/1.1"
        ));

        // GET /api/v1/positions/{positionId}?includeGreeks=true
        let position_resp = r#"{
            "seq": "125",
            "t": "9001000",
            "position": {
                "positionId": "7",
                "instrument": 7,
                "lots": "10",
                "basis": "15000000",
                "realised": "0",
                "fees": "15000",
                "funding": "0"
            }
        }"#;
        let (base, handle) = spawn_mock_http("200 OK", position_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let single = client.position("7", Some(true)).await.unwrap();
        assert_eq!(single.seq, 125);
        assert_eq!(single.position.position_id, "7");
        assert!(single.position.greeks.is_none());
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/positions/7?includeGreeks=true HTTP/1.1")
        );

        // GET /api/v1/positions/{positionId} -> 404 UnknownPosition
        let (base, _) = spawn_mock_http("404 Not Found", r#"{"reason":"UnknownPosition"}"#).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.position("999999", None).await.unwrap_err();
        assert!(matches!(
            err,
            Error::Api {
                status: 404,
                ref reason,
                ..
            } if reason == "UnknownPosition"
        ));

        // GET /api/v1/fills?adl=true
        let fills_resp = r#"{"fills":[],"through":"10","latest":"10"}"#;
        let (base, handle) = spawn_mock_http("200 OK", fills_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let _ = client
            .fills(None, Some(25), Some(true), None)
            .await
            .unwrap();
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/fills?limit=25&adl=true HTTP/1.1")
        );

        // ErrorBody with param and detail
        let err_body = r#"{"reason":"Unsupported","param":"limit","detail":"1 to 1000"}"#;
        let (base, _) = spawn_mock_http("400 Bad Request", err_body).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client
            .positions(&PositionsQuery {
                limit: Some(5000),
                ..PositionsQuery::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Api {
                status: 400,
                ref reason,
                ..
            } if reason == "Unsupported (param: limit, detail: 1 to 1000)"
        ));
    }

    #[tokio::test]
    async fn rest_v1_2_12_runs_symbol_orders_fills_run_id_and_account_previous_run() {
        // GET /api/v1/runs with before and limit query parameters
        let runs_resp = r#"{
            "runs": [
                {
                    "runId": "run-2026-04-02",
                    "status": "running",
                    "startWall": "1775100000000000000",
                    "endWall": null,
                    "startT": "0",
                    "endT": null
                },
                {
                    "runId": "run-2026-04-01",
                    "status": "ended",
                    "startWall": "1775000000000000000",
                    "endWall": "1775086400000000000",
                    "startT": "0",
                    "endT": "86400000000000"
                }
            ],
            "next": "1775000000000000000"
        }"#;
        let (base, handle) = spawn_mock_http("200 OK", runs_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let runs = client
            .runs(Some(1_775_200_000_000_000_000), Some(20))
            .await
            .unwrap();
        assert_eq!(runs.runs.len(), 2);
        assert_eq!(runs.runs[0].run_id, "run-2026-04-02");
        assert_eq!(runs.runs[0].status, "running");
        assert_eq!(runs.runs[0].start_wall, 1_775_100_000_000_000_000);
        assert_eq!(runs.runs[0].end_wall, None);
        assert_eq!(runs.runs[0].start_t, 0);
        assert_eq!(runs.runs[0].end_t, None);
        assert_eq!(runs.runs[1].run_id, "run-2026-04-01");
        assert_eq!(runs.runs[1].status, "ended");
        assert_eq!(runs.runs[1].end_wall, Some(1_775_086_400_000_000_000));
        assert_eq!(runs.runs[1].end_t, Some(86_400_000_000_000));
        assert_eq!(runs.next, Some(1_775_000_000_000_000_000));
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/runs?before=1775200000000000000&limit=20 HTTP/1.1")
        );

        // POST /api/v1/orders by symbol (instrument omitted)
        let place_resp = r#"{"outcome":"accepted","orderId":"601","clOrdId":"3001","status":"new","cumQty":"0","leaves":"4","reports":[]}"#;
        let (base, handle) = spawn_mock_http("200 OK", place_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let ans = client
            .place_order(&NewOrderBody {
                cl_ord_id: 3001,
                instrument: None,
                symbol: Some("XYZ-PERP".to_owned()),
                side: Side::Buy,
                qty: Lots(4),
                ord_type: OrderType::Limit,
                price: Some(Ticks(10_500)),
                tif: Some(Tif::Gtc),
                post_only: false,
                reduce_only: false,
                position_side: None,
                display_qty: None,
            })
            .await
            .unwrap();
        assert_eq!(ans.outcome, OrderOutcome::Accepted);
        assert_eq!(ans.order_id, Some(601));
        let req = handle.await.unwrap();
        assert!(req.starts_with("POST /api/v1/orders HTTP/1.1"));
        assert!(req.contains("\"symbol\":\"XYZ-PERP\""));
        assert!(!req.contains("\"instrument\""));

        // GET /api/v1/instruments with runId
        let inst_resp = r#"{"defSeq":"5","instruments":[],"feedSeq":"10","releaseT":"1000","runId":"run-2026-04-02"}"#;
        let (base, _) = spawn_mock_http("200 OK", inst_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let inst = client.instruments(Some("active")).await.unwrap();
        assert_eq!(inst.run_id.as_deref(), Some("run-2026-04-02"));

        // GET /api/v1/fills?runId=run-2026-04-01
        let fills_resp =
            r#"{"fills":[{"tradeId":"9"}],"through":"9","latest":"9","runId":"run-2026-04-01"}"#;
        let (base, handle) = spawn_mock_http("200 OK", fills_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let fills = client
            .fills(Some(1), Some(25), Some(false), Some("run-2026-04-01"))
            .await
            .unwrap();
        assert_eq!(fills.run_id.as_deref(), Some("run-2026-04-01"));
        assert!(handle.await.unwrap().starts_with(
            "GET /api/v1/fills?from=1&limit=25&adl=false&runId=run-2026-04-01 HTTP/1.1"
        ));

        // GET /api/v1/fills?runId=missing -> 404 UnknownRun
        let (base, _) = spawn_mock_http("404 Not Found", r#"{"reason":"UnknownRun"}"#).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client
            .fills(None, None, None, Some("missing"))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Api {
                status: 404,
                ref reason,
                ..
            } if reason == "UnknownRun"
        ));

        // GET /api/v1/account with previousRun and settled[].atRunStart
        let account_resp = r#"{
            "seq": "130",
            "t": "9500000",
            "positionCount": 0,
            "settled": [
                {
                    "seq": "129",
                    "t": "9400000",
                    "instrument": 2,
                    "lots": "10",
                    "price": "1002.50",
                    "cash": "250000",
                    "atRunStart": "XYZ-PERP"
                }
            ],
            "previousRun": {
                "runId": "run-2026-04-01",
                "realised": "1500000",
                "fees": "-12000",
                "funding": "45000"
            }
        }"#;
        let (base, _) = spawn_mock_http("200 OK", account_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let acct = client.account().await.unwrap();
        assert_eq!(acct.settled.len(), 1);
        assert_eq!(acct.settled[0].at_run_start.as_deref(), Some("XYZ-PERP"));
        let prev = acct.previous_run.expect("previousRun present");
        assert_eq!(prev.run_id, "run-2026-04-01");
        assert_eq!(prev.realised, CashQuanta(1_500_000));
        assert_eq!(prev.fees, CashQuanta(-12_000));
        assert_eq!(prev.funding, CashQuanta(45_000));
    }

    #[test]
    fn account_answer_collateral_closed_totals_present_and_absent() {
        let with_closed = r#"{
            "seq": "140",
            "t": "9600000",
            "positionCount": 1,
            "collateral": {
                "seq": "140",
                "t": "9600000",
                "cash": "100000000",
                "xyz": "0",
                "equity": "100500000",
                "collateral": "100500000",
                "im": "5000000",
                "mm": "2500000",
                "closed": {
                    "realised": "2500000",
                    "fees": "-15000",
                    "funding": "30000"
                }
            }
        }"#;
        let acct: AccountAnswer = serde_json::from_str(with_closed).unwrap();
        let coll = acct.collateral.expect("collateral present");
        let closed = coll.closed.expect("closed totals present");
        assert_eq!(
            closed,
            ClosedTotals {
                realised: CashQuanta(2_500_000),
                fees: CashQuanta(-15_000),
                funding: CashQuanta(30_000),
            }
        );

        let without_closed = r#"{
            "seq": "141",
            "t": "9700000",
            "positionCount": 0,
            "collateral": {
                "seq": "141",
                "t": "9700000",
                "cash": "100000000",
                "xyz": "0",
                "equity": "100000000",
                "collateral": "100000000",
                "im": "0",
                "mm": "0"
            }
        }"#;
        let acct: AccountAnswer = serde_json::from_str(without_closed).unwrap();
        let coll = acct.collateral.expect("collateral present");
        assert_eq!(coll.closed, None);
    }

    #[tokio::test]
    async fn rest_client_surfaces_book_refused_report_text_and_sub_code() {
        let sample_order = NewOrderBody {
            cl_ord_id: 4001,
            instrument: Some(1),
            symbol: None,
            side: Side::Buy,
            qty: Lots(10),
            ord_type: OrderType::Limit,
            price: Some(Ticks(10_000)),
            tif: Some(Tif::Ioc),
            post_only: false,
            reduce_only: false,
            position_side: None,
            display_qty: None,
        };

        // 422 with BookRefused, reports[0].text = "InsufficientLiquidity", subCode = 13
        let body_liq = r#"{"outcome":"rejected","reason":"BookRefused","reports":[{"type":"orderRejected","reason":"BookRefused","subCode":13,"text":"InsufficientLiquidity"}]}"#;
        let (base, _) = spawn_mock_http("422 Unprocessable Entity", body_liq).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.place_order(&sample_order).await.unwrap_err();
        match &err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(*status, 422);
                assert_eq!(reason, "BookRefused");
                assert_eq!(text.as_deref(), Some("InsufficientLiquidity"));
                assert_eq!(*sub_code, Some(13));
                assert_eq!(*retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
        assert!(err.to_string().contains("InsufficientLiquidity"));
        assert_eq!(
            err.to_string(),
            "api error (status 422): BookRefused (InsufficientLiquidity)"
        );

        // 422 with BookRefused, reports[0].text = "SelfTradePrevention", subCode = 14
        let body_stp = r#"{"outcome":"rejected","reason":"BookRefused","reports":[{"type":"orderRejected","reason":"BookRefused","subCode":14,"text":"SelfTradePrevention"}]}"#;
        let (base, _) = spawn_mock_http("422 Unprocessable Entity", body_stp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.place_order(&sample_order).await.unwrap_err();
        match &err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(*status, 422);
                assert_eq!(reason, "BookRefused");
                assert_eq!(text.as_deref(), Some("SelfTradePrevention"));
                assert_eq!(*sub_code, Some(14));
                assert_eq!(*retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
        assert!(err.to_string().contains("SelfTradePrevention"));
        assert_eq!(
            err.to_string(),
            "api error (status 422): BookRefused (SelfTradePrevention)"
        );

        // Error body without reports
        let body_no_reports = r#"{"reason":"InvalidOrder"}"#;
        let (base, _) = spawn_mock_http("400 Bad Request", body_no_reports).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.place_order(&sample_order).await.unwrap_err();
        match &err {
            Error::Api {
                status,
                reason,
                text,
                sub_code,
                retry_after,
            } => {
                assert_eq!(*status, 400);
                assert_eq!(reason, "InvalidOrder");
                assert!(text.is_none());
                assert!(sub_code.is_none());
                assert!(retry_after.is_none());
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
        assert_eq!(err.to_string(), "api error (status 400): InvalidOrder");
    }

    #[tokio::test]
    async fn rest_hedge_mode_position_mode_get_put_and_409_reasons() {
        use crate::types::PositionModeRejectReason;

        // GET /api/v1/account/position-mode
        let (base, handle) = spawn_mock_http("200 OK", r#"{"mode":"oneWay"}"#).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let mode = client.position_mode().await.unwrap();
        assert_eq!(
            mode,
            PositionModeBody {
                mode: PositionMode::OneWay
            }
        );
        assert!(
            handle
                .await
                .unwrap()
                .starts_with("GET /api/v1/account/position-mode HTTP/1.1")
        );

        // PUT /api/v1/account/position-mode
        let (base, handle) = spawn_mock_http("200 OK", r#"{"mode":"hedge"}"#).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let updated = client.set_position_mode(PositionMode::Hedge).await.unwrap();
        assert_eq!(
            updated,
            PositionModeBody {
                mode: PositionMode::Hedge
            }
        );
        let req = handle.await.unwrap();
        assert!(req.starts_with("PUT /api/v1/account/position-mode HTTP/1.1"));
        assert!(req.contains(r#""mode":"hedge""#));

        // 409 Conflict reasons: OpenPosition, LiveOrder, OpenTrigger
        for (reason_str, expected) in [
            ("OpenPosition", PositionModeRejectReason::OpenPosition),
            ("LiveOrder", PositionModeRejectReason::LiveOrder),
            ("OpenTrigger", PositionModeRejectReason::OpenTrigger),
        ] {
            let body: &'static str = match reason_str {
                "OpenPosition" => r#"{"reason":"OpenPosition"}"#,
                "LiveOrder" => r#"{"reason":"LiveOrder"}"#,
                _ => r#"{"reason":"OpenTrigger"}"#,
            };
            let (base, _) = spawn_mock_http("409 Conflict", body).await;
            let client = RestClient::new(base, Some("tok")).unwrap();
            let err = client
                .set_position_mode(PositionMode::OneWay)
                .await
                .unwrap_err();
            assert_eq!(
                PositionModeRejectReason::from_api_error(&err),
                Some(expected)
            );
        }

        // Hedge-mode NewOrderBody serializes positionSide; one-way omits it.
        let hedge_order = NewOrderBody {
            cl_ord_id: 5001,
            instrument: Some(1),
            symbol: None,
            side: Side::Sell,
            qty: Lots(2),
            ord_type: OrderType::Market,
            price: None,
            tif: None,
            post_only: false,
            reduce_only: false,
            position_side: Some(PositionSide::Short),
            display_qty: None,
        };
        let hedge_json = serde_json::to_string(&hedge_order).unwrap();
        assert!(hedge_json.contains(r#""positionSide":"short""#));

        let one_way_order = NewOrderBody {
            position_side: None,
            ..hedge_order
        };
        assert!(
            !serde_json::to_string(&one_way_order)
                .unwrap()
                .contains("positionSide")
        );

        // AccountAnswer + PositionView + OpenOrder + SettledRow hedge fields
        let account_json = r#"{
            "seq": "200",
            "t": "1000",
            "positionMode": "hedge",
            "positionCount": 2,
            "settled": [
                {"seq":"199","t":"999","instrument":2,"positionSide":"long","lots":"3","price":"100.0","cash":"500"}
            ]
        }"#;
        let acct: AccountAnswer = serde_json::from_str(account_json).unwrap();
        assert_eq!(acct.position_mode, Some(PositionMode::Hedge));
        assert_eq!(acct.settled[0].position_side, Some(PositionSide::Long));

        let pos_json = r#"{"positionId":"1:short","instrument":1,"positionSide":"short","lots":"-3","basis":"-300","realised":"0","fees":"0","funding":"0"}"#;
        let pos: PositionView = serde_json::from_str(pos_json).unwrap();
        assert_eq!(pos.position_id, "1:short");
        assert_eq!(pos.position_side, Some(PositionSide::Short));
    }

    #[tokio::test]
    async fn rest_marks_with_greeks_and_status_arbitrage() {
        let status_body = r#"{
            "runId": "run-1280",
            "phase": "live",
            "sealed": false,
            "k": "1",
            "t": "1806048000000000000",
            "arbitrage": {
                "started": "42",
                "executed": "39"
            }
        }"#;
        let marks_body = r#"{
            "marks": [
                {
                    "instrument": 1,
                    "instSeq": "10",
                    "value": "100.00",
                    "openInterest": "50",
                    "status": "Active"
                },
                {
                    "instrument": 42,
                    "instSeq": "11",
                    "value": "15.96",
                    "openInterest": "7",
                    "status": "Active",
                    "greeks": {
                        "forward": "100",
                        "iv": "0.80000000001",
                        "delta": "0.579259709439",
                        "gamma": "0.009776067349",
                        "vega": "0.195521346988",
                        "theta": "-0.085707987721"
                    }
                },
                {
                    "instrument": 43,
                    "instSeq": "12",
                    "value": "0",
                    "openInterest": "7",
                    "status": "Active",
                    "greeks": {
                        "forward": "100",
                        "delta": "0",
                        "gamma": "0",
                        "vega": "0",
                        "theta": "0"
                    }
                }
            ],
            "feedSeq": "99",
            "releaseT": "10000"
        }"#;

        let (base, handle) = spawn_mock_http("200 OK", status_body).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let status = client.status().await.unwrap();
        let req0 = handle.await.unwrap();
        assert!(req0.starts_with("GET /api/v1/status HTTP/1.1"));
        assert_eq!(status.run_id, "run-1280");
        assert_eq!(
            status.arbitrage,
            Some(ArbitragePackages {
                started: 42,
                executed: 39,
            })
        );

        let (base, handle) = spawn_mock_http("200 OK", marks_body).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let marks_default = client.marks().await.unwrap();
        let req1 = handle.await.unwrap();
        assert!(req1.starts_with("GET /api/v1/marks HTTP/1.1"));
        assert_eq!(marks_default.marks.len(), 3);
        assert!(marks_default.marks[0].greeks.is_none());

        let (base, handle) = spawn_mock_http("200 OK", marks_body).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let marks_false = client.marks_with_greeks(false).await.unwrap();
        let req2 = handle.await.unwrap();
        assert!(req2.starts_with("GET /api/v1/marks HTTP/1.1"));
        assert_eq!(marks_false.marks.len(), 3);

        let (base, handle) = spawn_mock_http("200 OK", marks_body).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let marks_true = client.marks_with_greeks(true).await.unwrap();
        let req3 = handle.await.unwrap();
        assert!(req3.starts_with("GET /api/v1/marks?includeGreeks=true HTTP/1.1"));
        assert_eq!(marks_true.marks.len(), 3);
        assert!(marks_true.marks[0].greeks.is_none());
        let g42 = marks_true.marks[1].greeks.as_ref().unwrap();
        assert_eq!(g42.forward, "100");
        assert_eq!(g42.iv.as_deref(), Some("0.80000000001"));
        assert_eq!(g42.delta, "0.579259709439");
        assert_eq!(g42.gamma, "0.009776067349");
        assert_eq!(g42.vega, "0.195521346988");
        assert_eq!(g42.theta, "-0.085707987721");

        let g43 = marks_true.marks[2].greeks.as_ref().unwrap();
        assert_eq!(g43.forward, "100");
        assert_eq!(g43.iv, None);
        assert_eq!(g43.delta, "0");
        assert_eq!(g43.gamma, "0");
        assert_eq!(g43.vega, "0");
        assert_eq!(g43.theta, "0");

        // Pre-1.2.80 status without `arbitrage` still decodes cleanly.
        let legacy_status: StatusAnswer =
            serde_json::from_str(r#"{"runId":"r0","phase":"live","sealed":false}"#).unwrap();
        assert_eq!(legacy_status.arbitrage, None);
    }

    #[tokio::test]
    async fn rest_iceberg_display_qty_and_book_with_orders() {
        // POST /api/v1/orders with displayQty
        let place_resp = r#"{"outcome":"accepted","orderId":"5001","clOrdId":"13","status":"new","cumQty":"0","leaves":"10","displayQty":"2","reports":[{"type":"orderAccepted","orderId":"5001","displayQty":"2"}]}"#;
        let (base, handle) = spawn_mock_http("200 OK", place_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let ans = client
            .place_order(&NewOrderBody {
                cl_ord_id: 13,
                instrument: Some(42),
                symbol: None,
                side: Side::Buy,
                qty: Lots(10),
                ord_type: OrderType::Limit,
                price: Some(Ticks(3001)),
                tif: Some(Tif::Gtc),
                post_only: false,
                reduce_only: false,
                position_side: None,
                display_qty: Some(Lots(2)),
            })
            .await
            .unwrap();
        assert_eq!(ans.outcome, OrderOutcome::Accepted);
        assert_eq!(ans.display_qty, Some(Lots(2)));
        let req = handle.await.unwrap();
        assert!(req.contains(r#""displayQty":"2""#));

        // GET /api/v1/orders decodes optional displayQty on OpenOrder
        let orders_resp = r#"{"orders":[{"orderId":"5001","clOrdId":"13","session":2,"instrument":42,"side":"buy","displayQty":"2","price":"3001","leaves":"6","cumQty":"4","status":"partiallyFilled"},{"orderId":"5002","clOrdId":"14","session":2,"instrument":42,"side":"sell","price":"3005","leaves":"5","cumQty":"0","status":"new"}]}"#;
        let (base, _) = spawn_mock_http("200 OK", orders_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let open = client.orders().await.unwrap();
        assert_eq!(open.orders.len(), 2);
        assert_eq!(open.orders[0].display_qty, Some(Lots(2)));
        assert_eq!(open.orders[1].display_qty, None);

        // GET /api/v1/book/{id}?orders=true vs default GET /api/v1/book/{id}
        let book_resp = r#"{"book":{"instrument":42,"instSeq":"7","levels":[{"side":"bid","price":"3001","qty":"5","orders":[{"orderId":"5001","qty":"2"},{"orderId":"5003","qty":"3"}]}]},"feedSeq":"10","releaseT":"1000"}"#;
        let (base, handle) = spawn_mock_http("200 OK", book_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let book_l3 = client.book_with_orders(42, true).await.unwrap();
        let req_l3 = handle.await.unwrap();
        assert!(req_l3.starts_with("GET /api/v1/book/42?orders=true HTTP/1.1"));
        assert_eq!(book_l3.book.levels.len(), 1);
        assert_eq!(
            book_l3.book.levels[0].orders.as_deref(),
            Some(
                [
                    LevelOrder::new(5001, Lots(2)),
                    LevelOrder::new(5003, Lots(3)),
                ]
                .as_slice()
            )
        );

        let book_l2_resp = r#"{"book":{"instrument":42,"instSeq":"7","levels":[{"side":"bid","price":"3001","qty":"5"}]},"feedSeq":"10","releaseT":"1000"}"#;
        let (base, handle) = spawn_mock_http("200 OK", book_l2_resp).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let book_l2 = client.book(42).await.unwrap();
        let req_l2 = handle.await.unwrap();
        assert!(req_l2.starts_with("GET /api/v1/book/42 HTTP/1.1"));
        assert_eq!(book_l2.book.levels[0].orders, None);
    }

    #[tokio::test]
    async fn rest_429_preserves_retry_after_on_read_and_order_routes() {
        let rate_limited_body = r#"{"reason":"RateLimited"}"#;
        let sample_order = NewOrderBody {
            cl_ord_id: 9001,
            instrument: Some(1),
            symbol: None,
            side: Side::Buy,
            qty: Lots(5),
            ord_type: OrderType::Limit,
            price: Some(Ticks(10_000)),
            tif: Some(Tif::Gtc),
            post_only: false,
            reduce_only: false,
            position_side: None,
            display_qty: None,
        };

        // 1. 429 with Retry-After: 7 on a read request (GET /api/v1/run)
        let (base, handle) = spawn_mock_http_with_headers(
            "429 Too Many Requests",
            "Retry-After: 7\r\n",
            rate_limited_body,
        )
        .await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.run().await.unwrap_err();
        let req = handle.await.unwrap();
        assert!(req.starts_with("GET /api/v1/run HTTP/1.1"));
        match err {
            Error::Api {
                status,
                reason,
                retry_after,
                ..
            } => {
                assert_eq!(status, 429);
                assert_eq!(reason, "RateLimited");
                assert_eq!(retry_after, Some(7));
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }

        // 2. 429 with Retry-After: 7 on an order write request (POST /api/v1/orders)
        let (base, handle) = spawn_mock_http_with_headers(
            "429 Too Many Requests",
            "Retry-After: 7\r\n",
            rate_limited_body,
        )
        .await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.place_order(&sample_order).await.unwrap_err();
        let req = handle.await.unwrap();
        assert!(req.starts_with("POST /api/v1/orders HTTP/1.1"));
        match err {
            Error::Api {
                status,
                reason,
                retry_after,
                ..
            } => {
                assert_eq!(status, 429);
                assert_eq!(reason, "RateLimited");
                assert_eq!(retry_after, Some(7));
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }

        // 3. 429 without Retry-After header -> retry_after: None
        let (base, _) = spawn_mock_http("429 Too Many Requests", rate_limited_body).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.run().await.unwrap_err();
        match err {
            Error::Api {
                status,
                reason,
                retry_after,
                ..
            } => {
                assert_eq!(status, 429);
                assert_eq!(reason, "RateLimited");
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }

        // 4. 429 with non-integer Retry-After (HTTP-date, float, negative, non-numeric, plus sign)
        for bad_header in [
            "Retry-After: Wed, 21 Oct 2015 07:28:00 GMT\r\n",
            "Retry-After: 1.5\r\n",
            "Retry-After: -3\r\n",
            "Retry-After: abc\r\n",
            "Retry-After: +7\r\n",
        ] {
            let (base, _) = spawn_mock_http_with_headers(
                "429 Too Many Requests",
                bad_header,
                rate_limited_body,
            )
            .await;
            let client = RestClient::new(base, Some("tok")).unwrap();
            let err = client.run().await.unwrap_err();
            match err {
                Error::Api {
                    status,
                    retry_after,
                    ..
                } => {
                    assert_eq!(status, 429);
                    assert_eq!(retry_after, None, "header {bad_header:?} should yield None");
                }
                other => panic!("expected Error::Api, got {other:?}"),
            }
        }

        // 5. Non-429 error status (503 with Retry-After: 7, and 400) -> retry_after: None
        let (base, _) = spawn_mock_http_with_headers(
            "503 Service Unavailable",
            "Retry-After: 7\r\n",
            r#"{"reason":"IngressFull:hub"}"#,
        )
        .await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.run().await.unwrap_err();
        match err {
            Error::Api {
                status,
                reason,
                retry_after,
                ..
            } => {
                assert_eq!(status, 503);
                assert_eq!(reason, "IngressFull:hub");
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }

        let (base, _) = spawn_mock_http("400 Bad Request", r#"{"reason":"InvalidOrder"}"#).await;
        let client = RestClient::new(base, Some("tok")).unwrap();
        let err = client.place_order(&sample_order).await.unwrap_err();
        match err {
            Error::Api {
                status,
                reason,
                retry_after,
                ..
            } => {
                assert_eq!(status, 400);
                assert_eq!(reason, "InvalidOrder");
                assert_eq!(retry_after, None);
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
    }
}
