// SPDX-License-Identifier: MIT

//! Composite trading actions and deterministic order/trigger planners shared across
//! REST ([`RestClient`]) and WebSocket ([`WsClient`]).
//!
//! This module implements the Phase 2 (`v0.8.0`) composite trading flows matching
//! the Xynthex web application:
//!
//! 1. Pure, exact-integer planners: [`plan_close_position`], [`plan_close_all`],
//!    and [`build_tp_sl_tickets`].
//! 2. Six composite actions over both REST ([`RestTrading`] and convenience methods
//!    on [`RestClient`]) and WebSocket ([`WsTrading`] via [`WsClient::trading`]):
//!    - `close_position`
//!    - `close_all_positions`
//!    - `cancel_all_orders`
//!    - `place_tp_sl`
//!    - `replace_triggers`
//!    - `place_triggers_again`
//!
//! # Venue Rules and Caveats
//!
//! - **Trigger cancellation session rule**: A conditional trigger can only be
//!   cancelled from the same session that placed it (the REST session if placed
//!   via REST, or the WebSocket session that placed it).
//! - **OCO group semantics**: The `oco` field is a shared group identifier across
//!   linked trigger legs (`0` if none). For 2-leg TP/SL pairs, this module uses
//!   the first leg's `clOrdId` as the shared `oco` group ID on both legs.
//!   Manually cancelling one leg of an OCO pair does not cancel the other leg;
//!   only a firing leg causes the venue to cancel the rest of the OCO group.
//! - **Opt-in trigger re-placement**: `place_triggers_again` is strictly opt-in
//!   and must only be invoked on explicit user action; it never runs automatically.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::timeout;

use crate::error::{Error, Result};
use crate::rest::{
    InstrumentDefinition, NewOrderBody, OpenOrder, OrderOutcome, PlaceTriggerBody, PositionView,
    PositionsQuery, RestClient,
};
use crate::types::{
    InstrumentKind, Lots, OrderLookupBy, OrderType, PositionSide, Side, SignedLots, Ticks, Tif,
    TriggerOp, TriggerSource,
};
use crate::ws::{NewOrderRequest, PlaceTriggerParams, ServerMessage, WsClient};

/// Default timeout when awaiting a correlated WebSocket response frame.
pub const DEFAULT_WS_ACTION_TIMEOUT: Duration = Duration::from_secs(10);

/// Default total wait budget when retrying transient `503 IngressFull` REST reads.
pub const DEFAULT_READ_RETRY_MAX_WAIT: Duration = Duration::from_secs(5);

/// Default initial backoff delay before the first retry of a `503 IngressFull` REST read.
pub const DEFAULT_READ_RETRY_INITIAL_DELAY: Duration = Duration::from_millis(200);

/// Default maximum backoff delay between retries of a `503 IngressFull` REST read.
pub const DEFAULT_READ_RETRY_MAX_DELAY: Duration = Duration::from_secs(1);

/// Retry policy for transient `503 IngressFull` responses on read calls inside [`RestTrading`].
///
/// The venue returns `503 IngressFull:hub` until an account's first view is ready
/// (about one second for a new account and about three seconds after a run change).
/// Only read endpoints (`positions`, `instruments`, `orders`, `session`) are retried;
/// order, cancel, and trigger writes are never retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadRetryConfig {
    /// Maximum total wall-clock time to spend retrying before returning the last `503` error.
    pub max_wait: Duration,
    /// Initial backoff delay before the first retry.
    pub initial_delay: Duration,
    /// Maximum backoff delay between consecutive retries.
    pub max_delay: Duration,
}

impl Default for ReadRetryConfig {
    #[inline]
    fn default() -> Self {
        Self {
            max_wait: DEFAULT_READ_RETRY_MAX_WAIT,
            initial_delay: DEFAULT_READ_RETRY_INITIAL_DELAY,
            max_delay: DEFAULT_READ_RETRY_MAX_DELAY,
        }
    }
}

fn is_retryable_ingress_full(err: &Error) -> bool {
    matches!(
        err,
        Error::Api {
            status: 503,
            reason,
            ..
        } if reason.starts_with("IngressFull")
    )
}

/// Detail message returned when a position exceeds `max_qty` and `split_oversize` is `false`.
pub const OVERSIZE_SKIP_DETAIL: &str =
    "position exceeds max order size; close from ticket or enable split_oversize";

/// Error string recorded when a `place_triggers_again` group does not contain 1 or 2 triggers.
pub const INVALID_GROUP_SIZE_ERROR: &str = "not a single trigger or a pair";

static AUTO_CL_ORD_ID: AtomicU64 = AtomicU64::new(1);

fn next_auto_cl_ord_id() -> u64 {
    let id = AUTO_CL_ORD_ID.fetch_add(1, Ordering::Relaxed);
    if id == 0 { 1 } else { id }
}

/// Minimal position fields required to plan a market close order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PositionInput {
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Signed open position quantity in lots (`> 0` long, `< 0` short, `0` flat).
    pub lots: SignedLots,
    /// Optional hedge-mode position leg (`long` or `short`; `None` in one-way mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
}

impl From<&PositionView> for PositionInput {
    #[inline]
    fn from(value: &PositionView) -> Self {
        Self {
            instrument: value.instrument,
            lots: value.lots,
            position_side: value.position_side,
        }
    }
}

/// Minimal instrument metadata required to plan close orders.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentLimits {
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Instrument symbol string.
    pub symbol: String,
    /// Product kind (`spot`, `future`, `perpetual`, `option`).
    pub kind: InstrumentKind,
    /// Minimum order quantity in lots.
    pub min_qty: Lots,
    /// Maximum order quantity in lots (`Lots(0)` means unbounded).
    pub max_qty: Lots,
}

impl From<&InstrumentDefinition> for InstrumentLimits {
    #[inline]
    fn from(value: &InstrumentDefinition) -> Self {
        Self {
            instrument: value.instrument,
            symbol: value.symbol.clone(),
            kind: value.kind,
            min_qty: value.min_qty,
            max_qty: value.max_qty,
        }
    }
}

/// Minimal open order reference required by [`WsTrading::cancel_all_orders`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenOrderRef {
    /// Exchange order identifier.
    pub order_id: u64,
    /// Owner session identifier (`0` for venue liquidation orders).
    pub session: u32,
    /// Numeric instrument identifier.
    pub instrument: u32,
}

impl From<&OpenOrder> for OpenOrderRef {
    #[inline]
    fn from(value: &OpenOrder) -> Self {
        Self {
            order_id: value.order_id,
            session: value.session,
            instrument: value.instrument,
        }
    }
}

/// Reason a position was skipped during close planning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum CloseSkipReason {
    /// Position is already flat (`lots == 0`).
    FlatPosition,
    /// Instrument definition was not found.
    UnknownInstrument,
    /// Spot balances are not derivative positions and are excluded from close-position flows.
    SpotInstrument,
    /// Position size exceeds instrument `max_qty` and `split_oversize` was `false`.
    ExceedsMaxQty,
}

/// Details of a position skipped by close planning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkippedPosition {
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Optional hedge-mode position leg (`long` or `short`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    /// Instrument symbol, if known.
    pub symbol: Option<String>,
    /// Signed position lots that were skipped.
    pub lots: SignedLots,
    /// Structured skip reason.
    pub reason: CloseSkipReason,
    /// Human-readable explanation.
    pub detail: String,
}

/// Planned reduce-only market order ticket to close all or part of a position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloseOrderTicket {
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Closing order side (`Sell` for longs, `Buy` for shorts).
    pub side: Side,
    /// Order quantity in lots.
    pub qty: Lots,
    /// Always `true` for close tickets.
    pub reduce_only: bool,
    /// Optional hedge-mode position leg (`long` or `short`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
}

/// Outcome of planning a single position close via [`plan_close_position`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ClosePositionPlan {
    /// One or more reduce-only market order tickets to submit.
    Orders(Vec<CloseOrderTicket>),
    /// Position was skipped for the recorded reason.
    Skipped(SkippedPosition),
}

/// Combined outcome of planning closes across multiple positions via [`plan_close_all`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloseAllPlan {
    /// Ordered list of reduce-only market close tickets to submit.
    pub tickets: Vec<CloseOrderTicket>,
    /// Positions skipped with their structured reasons.
    pub skipped: Vec<SkippedPosition>,
}

/// Input parameters for [`build_tp_sl_tickets`], [`RestTrading::place_tp_sl`],
/// and [`WsTrading::place_tp_sl`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TpSlRequest {
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Current signed position in lots (must be non-zero).
    pub position_lots: SignedLots,
    /// Optional take-profit trigger activation level in ticks (must be `> 0` if set).
    pub tp_level: Option<Ticks>,
    /// Optional stop-loss trigger activation level in ticks (must be `> 0` if set).
    pub sl_level: Option<Ticks>,
    /// Price source watched by the trigger (`Mark`, `Last`, or `Index`).
    pub source: TriggerSource,
    /// Optional quantity in lots to protect (defaults to `|position_lots|`; must be in `1..=|position_lots|`).
    pub qty: Option<Lots>,
    /// Optional instrument maximum order quantity for validation (`None` or `Lots(0)` skips check).
    pub max_qty: Option<Lots>,
    /// Optional hedge-mode position leg (`long` or `short`; `None` in one-way mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
}

/// Protocol-agnostic conditional trigger specification.
///
/// For market child triggers, `ord_type` is [`OrderType::Market`], `price` is `None`,
/// and `tif` is `None`. REST omits `price` and `tif` on the wire; WebSocket encodes
/// `price: "0"` and `tif: ""`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerTicket {
    /// Numeric instrument identifier.
    pub instrument: u32,
    /// Order side when fired.
    pub side: Side,
    /// Order quantity in lots.
    pub qty: Lots,
    /// Price source watched (`Last`, `Mark`, `Index`).
    pub source: TriggerSource,
    /// Trigger comparison operator (`AtOrAbove`, `AtOrBelow`).
    pub op: TriggerOp,
    /// Trigger activation level in ticks.
    pub level: Ticks,
    /// Child order type (`Market` or `Limit`).
    pub ord_type: OrderType,
    /// Child limit price in ticks (`None` for market child triggers).
    pub price: Option<Ticks>,
    /// Child time-in-force (`None` for market child triggers).
    pub tif: Option<Tif>,
    /// Reduce-only constraint flag.
    pub reduce_only: bool,
    /// Optional hedge-mode position leg (`long` or `short`; `None` in one-way mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
}

/// Options for [`RestClient::close_position`] and [`RestClient::close_all_positions`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct CloseOptions {
    /// Whether to split positions larger than `max_qty` into multiple market orders.
    /// Defaults to `false` (oversized positions are skipped with [`CloseSkipReason::ExceedsMaxQty`]).
    pub split_oversize: bool,
    /// Optional starting `clOrdId` (`>= 1`). When `None`, allocates from a process-wide
    /// monotonic counter.
    pub start_cl_ord_id: Option<u64>,
    /// Optional hedge-mode position leg filter for [`RestClient::close_position`].
    pub position_side: Option<PositionSide>,
}

/// A close order that was accepted (or marked pending on REST `202`) by the venue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedCloseOrder {
    /// Planned close ticket that was submitted.
    pub ticket: CloseOrderTicket,
    /// Client order ID allocated for this close order.
    pub cl_ord_id: u64,
    /// Exchange order ID if returned synchronously.
    pub order_id: Option<u64>,
    /// Whether the REST gateway returned `202 Pending` instead of a synchronous final report.
    pub pending: bool,
}

/// Failure to submit a planned close order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloseOrderFailure {
    /// Planned close ticket that failed.
    pub ticket: CloseOrderTicket,
    /// Client order ID allocated for the failed attempt.
    pub cl_ord_id: u64,
    /// Venue rejection reason or transport error message.
    pub reason: String,
}

/// Result of closing a single position via `close_position`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClosePositionResult {
    /// Accepted (or pending) close orders submitted for this position.
    pub sent: Vec<SubmittedCloseOrder>,
    /// Present if the position was skipped instead of submitting orders.
    pub skipped: Option<SkippedPosition>,
    /// Per-order rejections or transport failures.
    pub failures: Vec<CloseOrderFailure>,
}

/// Result of closing all matching positions via `close_all_positions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloseAllResult {
    /// Accepted (or pending) close orders submitted across all positions.
    pub sent: Vec<SubmittedCloseOrder>,
    /// Positions skipped by close planning, with structured reasons.
    pub skipped: Vec<SkippedPosition>,
    /// Per-order rejections or transport failures.
    pub failures: Vec<CloseOrderFailure>,
}

/// Single cancellation failure recorded by [`CancelAllResult`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelFailure {
    /// Exchange order ID that failed to cancel (`0` for a mass-cancel failure).
    pub order_id: u64,
    /// Error or venue rejection reason.
    pub reason: String,
}

/// Result of cancelling all open orders across own and other sessions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelAllResult {
    /// Number of open orders cancelled by the own-session mass cancel.
    pub mass_cancelled_count: u32,
    /// Number of conditional triggers cancelled by the own-session mass cancel.
    pub mass_cancelled_triggers: u32,
    /// Order IDs belonging to the current session targeted by mass cancel.
    pub own_session_orders: Vec<u64>,
    /// Order IDs belonging to other sessions that were individually cancelled.
    pub individual_cancelled: Vec<u64>,
    /// Per-order or mass-cancel failures (never silently swallowed).
    pub failures: Vec<CancelFailure>,
}

/// A trigger leg accepted by the venue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlacedTrigger {
    /// Trigger specification that was placed.
    pub ticket: TriggerTicket,
    /// Client order ID assigned to this trigger.
    pub cl_ord_id: u64,
    /// Exchange trigger ID if returned synchronously.
    pub trigger_id: Option<u64>,
    /// Shared OCO group identifier (`0` for a lone trigger).
    pub oco: u64,
}

/// Details of a trigger leg refused by the venue or failed in transit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RejectedTriggerLeg {
    /// Zero-based leg index (`0` for first leg, `1` for second leg).
    pub leg_index: usize,
    /// Client order ID assigned to the rejected leg.
    pub cl_ord_id: u64,
    /// Trigger specification that was refused.
    pub ticket: TriggerTicket,
    /// Venue rejection reason or transport error message.
    pub reason: String,
}

/// Failure encountered while cancelling a trigger during rollback or replacement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerCancelFailure {
    /// Client order ID of the trigger that failed to cancel.
    pub cl_ord_id: u64,
    /// Venue rejection reason or transport error message.
    pub reason: String,
}

/// Result of placing 1 or 2 TP/SL triggers via `place_tp_sl`.
///
/// For a 2-leg OCO pair (`oco_group != 0`), if leg 2 is rejected after leg 1 was
/// accepted, leg 1 is automatically cancelled and recorded in `rolled_back`.
///
/// Note: A trigger can only be cancelled from the session that placed it.
/// Manually cancelling one leg of an OCO pair does not cancel the other leg;
/// only a firing leg causes the venue to cancel the rest of the OCO group.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TpSlResult {
    /// Shared OCO group identifier (`0` for a single-leg trigger; equals leg 1 `cl_ord_id` for a 2-leg OCO pair).
    pub oco_group: u64,
    /// Triggers currently resting on the venue (empty if placement failed and rolled back cleanly).
    pub placed: Vec<PlacedTrigger>,
    /// Client order IDs that were accepted and then automatically cancelled due to sibling leg rejection.
    pub rolled_back: Vec<u64>,
    /// Details of the rejected leg, if placement did not succeed completely.
    pub rejected_leg: Option<RejectedTriggerLeg>,
    /// Any errors encountered while rolling back an accepted sibling leg.
    pub rollback_errors: Vec<TriggerCancelFailure>,
}

/// Result of replacing existing triggers via `replace_triggers`.
///
/// New reduce-only triggers are placed first. Old triggers are cancelled only if
/// every new trigger is accepted. If any new trigger is rejected, any accepted new
/// sibling leg is rolled back and all old triggers are preserved (`old_kept == true`).
///
/// Note: Old triggers can only be cancelled from the session that placed them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplaceTriggersResult {
    /// Shared OCO group identifier for the new triggers (`0` for a single new trigger).
    pub oco_group: u64,
    /// Newly placed triggers resting on the venue.
    pub placed_new: Vec<PlacedTrigger>,
    /// Old trigger `clOrdId`s that were cancelled after all new triggers were accepted.
    pub cancelled_old: Vec<u64>,
    /// `true` if old triggers were intentionally preserved because new trigger placement failed.
    pub old_kept: bool,
    /// Rejection reason if placing the new trigger(s) failed.
    pub rejected_reason: Option<String>,
    /// New trigger `clOrdId`s rolled back because a sibling new leg was rejected.
    pub rolled_back_new: Vec<u64>,
    /// Errors encountered while rolling back a new sibling leg.
    pub rollback_errors: Vec<TriggerCancelFailure>,
    /// Errors encountered while cancelling old triggers after new triggers succeeded.
    pub cancel_old_errors: Vec<TriggerCancelFailure>,
}

/// Outcome of re-placing one trigger group (1 lone trigger or 2-leg OCO pair)
/// via `place_triggers_again`.
///
/// `place_triggers_again` is strictly opt-in and must only be invoked on explicit
/// user action; it never runs automatically.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaceAgainGroupResult {
    /// Zero-based index of the group in the input slice.
    pub group_index: usize,
    /// Shared OCO group identifier (`0` for a 1-leg group or failed validation).
    pub oco_group: u64,
    /// Triggers placed and resting on the venue for this group.
    pub placed: Vec<PlacedTrigger>,
    /// Newly allocated `clOrdId`s rolled back after sibling rejection.
    pub rolled_back: Vec<u64>,
    /// Failure reason if this group was rejected or invalid.
    pub error: Option<String>,
    /// Errors encountered while rolling back an accepted sibling leg.
    pub rollback_errors: Vec<TriggerCancelFailure>,
}

/// Plans reduce-only market order(s) to close a single derivative position.
///
/// Rules:
/// - `lots == 0`: skipped with [`CloseSkipReason::FlatPosition`].
/// - `instrument_meta` is `None`: skipped with [`CloseSkipReason::UnknownInstrument`].
/// - `instrument_meta.kind == InstrumentKind::Spot`: skipped with [`CloseSkipReason::SpotInstrument`].
/// - `size < min_qty`: allowed (venue admits dust close at market).
/// - `max_qty > 0 && size > max_qty`:
///   - if `!split_oversize`: skipped with [`CloseSkipReason::ExceedsMaxQty`].
///   - if `split_oversize`: split into `floor(size / max_qty)` orders of `max_qty`
///     plus a final remainder order if `size % max_qty > 0`.
#[must_use]
pub fn plan_close_position(
    position: &PositionInput,
    instrument_meta: Option<&InstrumentLimits>,
    split_oversize: bool,
) -> ClosePositionPlan {
    let raw_lots = position.lots.as_i64();
    if raw_lots == 0 {
        return ClosePositionPlan::Skipped(SkippedPosition {
            instrument: position.instrument,
            position_side: position.position_side,
            symbol: instrument_meta.map(|m| m.symbol.clone()),
            lots: position.lots,
            reason: CloseSkipReason::FlatPosition,
            detail: "position is flat".to_owned(),
        });
    }

    let Some(meta) = instrument_meta else {
        return ClosePositionPlan::Skipped(SkippedPosition {
            instrument: position.instrument,
            position_side: position.position_side,
            symbol: None,
            lots: position.lots,
            reason: CloseSkipReason::UnknownInstrument,
            detail: "instrument definition not found".to_owned(),
        });
    };

    if meta.kind == InstrumentKind::Spot {
        return ClosePositionPlan::Skipped(SkippedPosition {
            instrument: position.instrument,
            position_side: position.position_side,
            symbol: Some(meta.symbol.clone()),
            lots: position.lots,
            reason: CloseSkipReason::SpotInstrument,
            detail: "spot instruments are excluded from close-position actions".to_owned(),
        });
    }

    let side = if raw_lots > 0 { Side::Sell } else { Side::Buy };
    let size = raw_lots.unsigned_abs();
    let max_qty = meta.max_qty.as_u64();

    if max_qty > 0 && size > max_qty {
        if !split_oversize {
            return ClosePositionPlan::Skipped(SkippedPosition {
                instrument: position.instrument,
                position_side: position.position_side,
                symbol: Some(meta.symbol.clone()),
                lots: position.lots,
                reason: CloseSkipReason::ExceedsMaxQty,
                detail: OVERSIZE_SKIP_DETAIL.to_owned(),
            });
        }
        let mut tickets = Vec::new();
        let mut remaining = size;
        while remaining > 0 {
            let chunk = remaining.min(max_qty);
            tickets.push(CloseOrderTicket {
                instrument: position.instrument,
                side,
                qty: Lots(chunk),
                reduce_only: true,
                position_side: position.position_side,
            });
            remaining = remaining.saturating_sub(chunk);
        }
        return ClosePositionPlan::Orders(tickets);
    }

    ClosePositionPlan::Orders(vec![CloseOrderTicket {
        instrument: position.instrument,
        side,
        qty: Lots(size),
        reduce_only: true,
        position_side: position.position_side,
    }])
}

/// Plans reduce-only market close orders across a slice of positions.
///
/// Applies `instrument_filter` (when `Some`) and delegates each matching position
/// to [`plan_close_position`].
#[must_use]
pub fn plan_close_all(
    positions: &[PositionInput],
    instruments: &[InstrumentLimits],
    instrument_filter: Option<u32>,
    split_oversize: bool,
) -> CloseAllPlan {
    let meta_map: HashMap<u32, &InstrumentLimits> =
        instruments.iter().map(|i| (i.instrument, i)).collect();

    let mut plan = CloseAllPlan::default();
    for pos in positions {
        if let Some(filter) = instrument_filter
            && pos.instrument != filter
        {
            continue;
        }
        let meta = meta_map.get(&pos.instrument).copied();
        match plan_close_position(pos, meta, split_oversize) {
            ClosePositionPlan::Orders(mut orders) => plan.tickets.append(&mut orders),
            ClosePositionPlan::Skipped(skip) => plan.skipped.push(skip),
        }
    }
    plan
}

fn plan_close_position_leg(
    positions: &[PositionInput],
    meta: Option<&InstrumentLimits>,
    instrument: u32,
    position_side: Option<PositionSide>,
    split_oversize: bool,
) -> Result<ClosePositionPlan> {
    let matching: Vec<&PositionInput> = positions
        .iter()
        .filter(|p| {
            p.instrument == instrument
                && (position_side.is_none() || p.position_side == position_side)
        })
        .collect();

    let open_matching: Vec<&PositionInput> = matching
        .iter()
        .copied()
        .filter(|p| p.lots.as_i64() != 0)
        .collect();

    if position_side.is_none() && open_matching.len() > 1 {
        let label = match meta {
            Some(m) if !m.symbol.is_empty() => format!("{} ({instrument})", m.symbol),
            _ => instrument.to_string(),
        };
        return Err(Error::InvalidConfig(format!(
            "multiple hedge legs open for instrument {label}; specify position_side"
        )));
    }

    if let Some(&only_open) = open_matching.first() {
        return Ok(plan_close_position(only_open, meta, split_oversize));
    }

    let flat = matching.first().copied().copied().unwrap_or(PositionInput {
        instrument,
        lots: SignedLots(0),
        position_side,
    });
    Ok(plan_close_position(&flat, meta, split_oversize))
}

/// Builds 1 or 2 reduce-only market child [`TriggerTicket`]s for a TP/SL request.
///
/// Ordering: TP ticket first (if `tp_level` is `Some`), followed by SL ticket (if
/// `sl_level` is `Some`).
///
/// Side and operator mapping:
/// - Long (`position_lots > 0`): `side = Sell`, TP `AtOrAbove`, SL `AtOrBelow`.
/// - Short (`position_lots < 0`): `side = Buy`, TP `AtOrBelow`, SL `AtOrAbove`.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `position_lots == 0`, neither `tp_level`
/// nor `sl_level` is provided, a provided level is `0`, `qty` is `0` or exceeds
/// `|position_lots|`, or `qty` exceeds `max_qty`.
pub fn build_tp_sl_tickets(req: &TpSlRequest) -> Result<Vec<TriggerTicket>> {
    let raw_lots = req.position_lots.as_i64();
    if raw_lots == 0 {
        return Err(Error::InvalidConfig(
            "no position to protect: position_lots is zero".to_owned(),
        ));
    }
    if req.tp_level.is_none() && req.sl_level.is_none() {
        return Err(Error::InvalidConfig(
            "at least one of tp_level or sl_level must be provided".to_owned(),
        ));
    }
    if let Some(tp) = req.tp_level
        && tp.as_u128() == 0
    {
        return Err(Error::InvalidConfig(
            "tp_level must be greater than zero".to_owned(),
        ));
    }
    if let Some(sl) = req.sl_level
        && sl.as_u128() == 0
    {
        return Err(Error::InvalidConfig(
            "sl_level must be greater than zero".to_owned(),
        ));
    }

    let abs_lots = raw_lots.unsigned_abs();
    let qty = req.qty.map_or(abs_lots, Lots::as_u64);
    if qty == 0 || qty > abs_lots {
        return Err(Error::InvalidConfig(format!(
            "invalid trigger qty {qty}: must be between 1 and {abs_lots}"
        )));
    }
    if let Some(max_q) = req.max_qty
        && max_q.as_u64() > 0
        && qty > max_q.as_u64()
    {
        return Err(Error::InvalidConfig(format!(
            "trigger qty {qty} exceeds max_qty {}",
            max_q.as_u64()
        )));
    }

    let is_long = raw_lots > 0;
    let side = if is_long { Side::Sell } else { Side::Buy };
    let tp_op = if is_long {
        TriggerOp::AtOrAbove
    } else {
        TriggerOp::AtOrBelow
    };
    let sl_op = if is_long {
        TriggerOp::AtOrBelow
    } else {
        TriggerOp::AtOrAbove
    };

    let mut tickets = Vec::with_capacity(2);
    if let Some(level) = req.tp_level {
        tickets.push(TriggerTicket {
            instrument: req.instrument,
            side,
            qty: Lots(qty),
            source: req.source,
            op: tp_op,
            level,
            ord_type: OrderType::Market,
            price: None,
            tif: None,
            reduce_only: true,
            position_side: req.position_side,
        });
    }
    if let Some(level) = req.sl_level {
        tickets.push(TriggerTicket {
            instrument: req.instrument,
            side,
            qty: Lots(qty),
            source: req.source,
            op: sl_op,
            level,
            ord_type: OrderType::Market,
            price: None,
            tif: None,
            reduce_only: true,
            position_side: req.position_side,
        });
    }
    Ok(tickets)
}

fn validate_replace_tickets(new_tickets: &[TriggerTicket]) -> Result<()> {
    if new_tickets.is_empty() || new_tickets.len() > 2 {
        return Err(Error::InvalidConfig(format!(
            "replace_triggers requires 1 or 2 new triggers, got {}",
            new_tickets.len()
        )));
    }
    if new_tickets.iter().any(|t| !t.reduce_only) {
        return Err(Error::InvalidConfig(
            "replace_triggers requires all new triggers to have reduce_only = true".to_owned(),
        ));
    }
    Ok(())
}

/// Stateful REST helper wrapping [`RestClient`] with a monotonic `clOrdId` counter
/// for deterministic composite trading actions.
#[derive(Debug)]
pub struct RestTrading<'a> {
    rest: &'a RestClient,
    next_cl_ord_id: u64,
    read_retry: ReadRetryConfig,
}

impl<'a> RestTrading<'a> {
    /// Creates a new REST composite trading helper starting at `start_cl_ord_id` (`>= 1`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `start_cl_ord_id == 0`.
    pub fn new(rest: &'a RestClient, start_cl_ord_id: u64) -> Result<Self> {
        if start_cl_ord_id == 0 {
            return Err(Error::InvalidConfig(
                "start_cl_ord_id must be >= 1".to_owned(),
            ));
        }
        Ok(Self {
            rest,
            next_cl_ord_id: start_cl_ord_id,
            read_retry: ReadRetryConfig::default(),
        })
    }

    /// Configures the retry policy applied to transient `503 IngressFull` responses on
    /// read calls (`positions`, `instruments`, `orders`, `session`).
    ///
    /// Order, cancel, and trigger writes are never retried regardless of this setting.
    #[must_use]
    pub const fn with_read_retry(mut self, config: ReadRetryConfig) -> Self {
        self.read_retry = config;
        self
    }

    /// Returns the configured [`ReadRetryConfig`].
    #[must_use]
    #[inline]
    pub const fn read_retry(&self) -> ReadRetryConfig {
        self.read_retry
    }

    async fn retry_read<T, F, Fut>(&self, mut op: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let cfg = self.read_retry;
        let start = tokio::time::Instant::now();
        let mut delay = cfg.initial_delay;
        loop {
            match op().await {
                Ok(val) => return Ok(val),
                Err(err) if is_retryable_ingress_full(&err) => {
                    if cfg.max_wait.is_zero() {
                        return Err(err);
                    }
                    let elapsed = start.elapsed();
                    let Some(remaining) = cfg.max_wait.checked_sub(elapsed) else {
                        return Err(err);
                    };
                    if remaining.is_zero() {
                        return Err(err);
                    }
                    let capped = if cfg.max_delay.is_zero() {
                        delay
                    } else {
                        delay.min(cfg.max_delay)
                    };
                    let sleep_for = capped.min(remaining);
                    if sleep_for.is_zero() {
                        tokio::task::yield_now().await;
                    } else {
                        tokio::time::sleep(sleep_for).await;
                    }
                    delay = delay.saturating_mul(2);
                    if !cfg.max_delay.is_zero() {
                        delay = delay.min(cfg.max_delay);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Returns the next `clOrdId` that will be allocated.
    #[must_use]
    #[inline]
    pub const fn next_cl_ord_id(&self) -> u64 {
        self.next_cl_ord_id
    }

    fn alloc_cl_ord_id(&mut self) -> Result<u64> {
        let current = self.next_cl_ord_id;
        self.next_cl_ord_id = current
            .checked_add(1)
            .ok_or(Error::Overflow("cl_ord_id counter overflow"))?;
        Ok(current)
    }

    /// Closes a single instrument's open position via reduce-only market order(s).
    ///
    /// Fetches current positions for `instrument` and active instrument metadata,
    /// plans via [`plan_close_position`], and submits `POST /api/v1/orders` with
    /// `ordType = "market"`, `price = None`, `tif = None`, and `reduceOnly = true`.
    ///
    /// In hedge mode, if both long and short legs are open for `instrument`, this
    /// method returns [`Error::InvalidConfig`] without sending any order. Use
    /// [`Self::close_position_leg`] to name the leg to close, or
    /// [`Self::close_all_positions`] to close both legs intentionally. When only
    /// one leg is open (or in one-way mode), that position is closed directly.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if multiple hedge legs are open for
    /// `instrument`, or [`Error::Http`], [`Error::Api`], [`Error::Json`], or
    /// [`Error::Overflow`] if fetching state or allocating IDs fails. Individual
    /// order rejections are recorded in [`ClosePositionResult::failures`].
    pub async fn close_position(
        &mut self,
        instrument: u32,
        split_oversize: bool,
    ) -> Result<ClosePositionResult> {
        self.close_position_leg(instrument, None, split_oversize)
            .await
    }

    /// Closes a specific `(instrument, position_side)` leg via reduce-only market order(s).
    ///
    /// When `position_side` is `Some(leg)`, matches only that hedge-mode leg.
    /// When `position_side` is `None`, closes the open position if only one leg is
    /// open (or in one-way mode); if both hedge legs are open for `instrument`,
    /// returns [`Error::InvalidConfig`] without sending any order. Use
    /// [`Self::close_all_positions`] to close both legs intentionally.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `position_side` is `None` and multiple
    /// hedge legs are open for `instrument`, or [`Error::Http`], [`Error::Api`],
    /// [`Error::Json`], or [`Error::Overflow`] if fetching state or allocating IDs
    /// fails. Individual order rejections are recorded in
    /// [`ClosePositionResult::failures`].
    pub async fn close_position_leg(
        &mut self,
        instrument: u32,
        position_side: Option<PositionSide>,
        split_oversize: bool,
    ) -> Result<ClosePositionResult> {
        let pos_query = PositionsQuery {
            instrument: Some(instrument),
            ..PositionsQuery::default()
        };
        let pos_ans = self.retry_read(|| self.rest.positions(&pos_query)).await?;
        let inst_ans = self
            .retry_read(|| self.rest.instruments(Some("active")))
            .await?;

        let positions: Vec<PositionInput> =
            pos_ans.positions.iter().map(PositionInput::from).collect();
        let meta = inst_ans
            .instruments
            .iter()
            .find(|i| i.instrument == instrument)
            .map(InstrumentLimits::from);

        match plan_close_position_leg(
            &positions,
            meta.as_ref(),
            instrument,
            position_side,
            split_oversize,
        )? {
            ClosePositionPlan::Skipped(skip) => Ok(ClosePositionResult {
                sent: Vec::new(),
                skipped: Some(skip),
                failures: Vec::new(),
            }),
            ClosePositionPlan::Orders(tickets) => {
                let (sent, failures) = self.submit_close_tickets(&tickets).await?;
                Ok(ClosePositionResult {
                    sent,
                    skipped: None,
                    failures,
                })
            }
        }
    }

    /// Closes all open derivative positions (optionally filtered by `instrument_filter`).
    ///
    /// Paginates `GET /api/v1/positions`, fetches active instruments, plans via
    /// [`plan_close_all`], and submits reduce-only market close orders (omitting
    /// `price` and `tif` per REST OpenAPI).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], [`Error::Json`], or [`Error::Overflow`]
    /// if fetching state or allocating IDs fails. Per-order rejections are recorded
    /// in [`CloseAllResult::failures`].
    pub async fn close_all_positions(
        &mut self,
        instrument_filter: Option<u32>,
        split_oversize: bool,
    ) -> Result<CloseAllResult> {
        let mut all_positions = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let pos_query = PositionsQuery {
                instrument: instrument_filter,
                cursor: cursor.clone(),
                ..PositionsQuery::default()
            };
            let ans = self.retry_read(|| self.rest.positions(&pos_query)).await?;
            all_positions.extend(ans.positions.iter().map(PositionInput::from));
            if ans.next.is_none() {
                break;
            }
            cursor = ans.next;
        }

        let inst_ans = self
            .retry_read(|| self.rest.instruments(Some("active")))
            .await?;
        let limits: Vec<InstrumentLimits> = inst_ans
            .instruments
            .iter()
            .map(InstrumentLimits::from)
            .collect();

        let plan = plan_close_all(&all_positions, &limits, instrument_filter, split_oversize);
        let (sent, failures) = self.submit_close_tickets(&plan.tickets).await?;
        Ok(CloseAllResult {
            sent,
            skipped: plan.skipped,
            failures,
        })
    }

    async fn submit_close_tickets(
        &mut self,
        tickets: &[CloseOrderTicket],
    ) -> Result<(Vec<SubmittedCloseOrder>, Vec<CloseOrderFailure>)> {
        let mut sent = Vec::with_capacity(tickets.len());
        let mut failures = Vec::new();

        for ticket in tickets {
            let cl_ord_id = self.alloc_cl_ord_id()?;
            let body = NewOrderBody {
                cl_ord_id,
                instrument: Some(ticket.instrument),
                symbol: None,
                side: ticket.side,
                qty: ticket.qty,
                ord_type: OrderType::Market,
                price: None,
                tif: None,
                post_only: false,
                reduce_only: ticket.reduce_only,
                position_side: ticket.position_side,
                display_qty: None,
            };
            match self.rest.place_order(&body).await {
                Ok(ans) => {
                    if ans.outcome == OrderOutcome::Rejected {
                        failures.push(CloseOrderFailure {
                            ticket: *ticket,
                            cl_ord_id,
                            reason: ans.reason.unwrap_or_else(|| "rejected".to_owned()),
                        });
                    } else {
                        sent.push(SubmittedCloseOrder {
                            ticket: *ticket,
                            cl_ord_id,
                            order_id: ans.order_id,
                            pending: ans.outcome == OrderOutcome::Pending,
                        });
                    }
                }
                Err(e) => {
                    failures.push(CloseOrderFailure {
                        ticket: *ticket,
                        cl_ord_id,
                        reason: e.to_string(),
                    });
                }
            }
        }
        Ok((sent, failures))
    }

    /// Cancels all open account orders across both the current REST session and
    /// any other active sessions.
    ///
    /// Uses a single `DELETE /api/v1/orders` mass cancel for orders owned by the
    /// current REST session (and triggers when `triggers == true`), and cancels
    /// orders owned by other sessions one by one via `DELETE /api/v1/orders/{orderId}`.
    ///
    /// Note: Conditional triggers can only be cancelled from the session that placed them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`] if fetching open
    /// orders or session info fails. Individual cancellation errors are recorded in
    /// [`CancelAllResult::failures`].
    pub async fn cancel_all_orders(
        &self,
        instrument_filter: Option<u32>,
        triggers: bool,
    ) -> Result<CancelAllResult> {
        let orders_ans = self.retry_read(|| self.rest.orders()).await?;
        let session_ans = self.retry_read(|| self.rest.session()).await?;
        let my_session = session_ans.session;

        let mut own_session_orders = Vec::new();
        let mut other_session_orders = Vec::new();
        for order in &orders_ans.orders {
            if let Some(filter) = instrument_filter
                && order.instrument != filter
            {
                continue;
            }
            if my_session == Some(order.session) {
                own_session_orders.push(order.order_id);
            } else {
                other_session_orders.push(order.order_id);
            }
        }

        let mut result = CancelAllResult {
            own_session_orders: own_session_orders.clone(),
            ..CancelAllResult::default()
        };

        if !own_session_orders.is_empty() || triggers {
            let triggers_arg = if triggers { Some(true) } else { Some(false) };
            match self
                .rest
                .mass_cancel_orders(instrument_filter, None, triggers_arg)
                .await
            {
                Ok(ans) => {
                    if ans.outcome == OrderOutcome::Rejected {
                        result.failures.push(CancelFailure {
                            order_id: 0,
                            reason: ans
                                .reason
                                .unwrap_or_else(|| "mass cancel rejected".to_owned()),
                        });
                    } else {
                        result.mass_cancelled_count = ans.orders.unwrap_or(0);
                        result.mass_cancelled_triggers = ans.triggers_cancelled.unwrap_or(0);
                    }
                }
                Err(e) => {
                    result.failures.push(CancelFailure {
                        order_id: 0,
                        reason: e.to_string(),
                    });
                }
            }
        }

        for order_id in other_session_orders {
            match self.rest.cancel_order_by_id(order_id).await {
                Ok(ans) => {
                    if ans.outcome == OrderOutcome::Rejected {
                        result.failures.push(CancelFailure {
                            order_id,
                            reason: ans.reason.unwrap_or_else(|| "cancel rejected".to_owned()),
                        });
                    } else {
                        result.individual_cancelled.push(order_id);
                    }
                }
                Err(e) => {
                    result.failures.push(CancelFailure {
                        order_id,
                        reason: e.to_string(),
                    });
                }
            }
        }

        Ok(result)
    }

    /// Places a 1-leg (TP or SL) or 2-leg OCO (TP + SL) trigger group via REST.
    ///
    /// For 2-leg pairs, both legs share `oco = first_cl_ord_id`. If leg 1 is accepted
    /// and leg 2 is rejected, leg 1 is automatically cancelled via
    /// `DELETE /api/v1/triggers/{clOrdId}` and recorded in [`TpSlResult::rolled_back`].
    ///
    /// Note: Manually cancelling one leg of an OCO pair does not cancel the other leg.
    /// A trigger can only be cancelled from the session that placed it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if the request fails validation in
    /// [`build_tp_sl_tickets`], or [`Error::Overflow`] if the ID counter overflows.
    /// Venue rejections are returned in [`TpSlResult`].
    pub async fn place_tp_sl(&mut self, req: &TpSlRequest) -> Result<TpSlResult> {
        let tickets = build_tp_sl_tickets(req)?;
        self.place_trigger_group(&tickets).await
    }

    /// Replaces existing triggers by placing new reduce-only triggers first and
    /// cancelling `old_cl_ord_ids` only if every new trigger is accepted.
    ///
    /// If any new trigger is rejected, any accepted new sibling leg is rolled back
    /// and all old triggers are left untouched (`old_kept == true`).
    ///
    /// Note: Old triggers can only be cancelled from the session that placed them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `new_tickets` does not have 1 or 2
    /// triggers or if any ticket has `reduce_only == false`, or [`Error::Overflow`]
    /// if the ID counter overflows.
    pub async fn replace_triggers(
        &mut self,
        old_cl_ord_ids: &[u64],
        new_tickets: &[TriggerTicket],
    ) -> Result<ReplaceTriggersResult> {
        validate_replace_tickets(new_tickets)?;
        let placed = self.place_trigger_group(new_tickets).await?;

        if let Some(rej) = placed.rejected_leg {
            return Ok(ReplaceTriggersResult {
                oco_group: placed.oco_group,
                placed_new: placed.placed,
                cancelled_old: Vec::new(),
                old_kept: true,
                rejected_reason: Some(rej.reason),
                rolled_back_new: placed.rolled_back,
                rollback_errors: placed.rollback_errors,
                cancel_old_errors: Vec::new(),
            });
        }

        let mut cancelled_old = Vec::with_capacity(old_cl_ord_ids.len());
        let mut cancel_old_errors = Vec::new();
        for &old_id in old_cl_ord_ids {
            match self.rest.cancel_trigger(old_id).await {
                Ok(ans) => {
                    if ans.outcome == OrderOutcome::Rejected {
                        cancel_old_errors.push(TriggerCancelFailure {
                            cl_ord_id: old_id,
                            reason: ans.reason.unwrap_or_else(|| "cancel rejected".to_owned()),
                        });
                    } else {
                        cancelled_old.push(old_id);
                    }
                }
                Err(e) => {
                    cancel_old_errors.push(TriggerCancelFailure {
                        cl_ord_id: old_id,
                        reason: e.to_string(),
                    });
                }
            }
        }

        Ok(ReplaceTriggersResult {
            oco_group: placed.oco_group,
            placed_new: placed.placed,
            cancelled_old,
            old_kept: false,
            rejected_reason: None,
            rolled_back_new: Vec::new(),
            rollback_errors: Vec::new(),
            cancel_old_errors,
        })
    }

    /// Explicitly re-places one or more trigger groups (each a 1-leg lone trigger or
    /// 2-leg OCO pair) with freshly allocated `clOrdId`s.
    ///
    /// **Opt-in only**: This helper never runs automatically; call it only when the
    /// user explicitly chooses to re-place lost triggers.
    ///
    /// Groups whose length is not 1 or 2 record an error (`"not a single trigger or a pair"`)
    /// without aborting remaining groups.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`] if the `clOrdId` counter overflows. Per-group
    /// validation and venue rejections are reported in each [`PlaceAgainGroupResult`].
    pub async fn place_triggers_again(
        &mut self,
        groups: &[Vec<TriggerTicket>],
    ) -> Result<Vec<PlaceAgainGroupResult>> {
        let mut results = Vec::with_capacity(groups.len());
        for (idx, group) in groups.iter().enumerate() {
            if group.is_empty() || group.len() > 2 {
                results.push(PlaceAgainGroupResult {
                    group_index: idx,
                    oco_group: 0,
                    placed: Vec::new(),
                    rolled_back: Vec::new(),
                    error: Some(INVALID_GROUP_SIZE_ERROR.to_owned()),
                    rollback_errors: Vec::new(),
                });
                continue;
            }
            let outcome = self.place_trigger_group(group).await?;
            results.push(PlaceAgainGroupResult {
                group_index: idx,
                oco_group: outcome.oco_group,
                placed: outcome.placed,
                rolled_back: outcome.rolled_back,
                error: outcome.rejected_leg.map(|r| r.reason),
                rollback_errors: outcome.rollback_errors,
            });
        }
        Ok(results)
    }

    async fn place_trigger_group(&mut self, tickets: &[TriggerTicket]) -> Result<TpSlResult> {
        let Some(first) = tickets.first() else {
            return Err(Error::InvalidConfig(
                "trigger group must contain 1 or 2 triggers".to_owned(),
            ));
        };

        if tickets.len() == 1 {
            let cl_ord_id = self.alloc_cl_ord_id()?;
            return match self.submit_rest_trigger(*first, cl_ord_id, None).await {
                Ok(placed) => Ok(TpSlResult {
                    oco_group: 0,
                    placed: vec![placed],
                    ..TpSlResult::default()
                }),
                Err(reason) => Ok(TpSlResult {
                    oco_group: 0,
                    rejected_leg: Some(RejectedTriggerLeg {
                        leg_index: 0,
                        cl_ord_id,
                        ticket: *first,
                        reason,
                    }),
                    ..TpSlResult::default()
                }),
            };
        }

        let Some(second) = tickets.get(1) else {
            return Err(Error::InvalidConfig(
                "trigger group must contain 1 or 2 triggers".to_owned(),
            ));
        };

        let cl_ord_id_1 = self.alloc_cl_ord_id()?;
        let cl_ord_id_2 = self.alloc_cl_ord_id()?;
        let oco = cl_ord_id_1;

        let leg1 = match self
            .submit_rest_trigger(*first, cl_ord_id_1, Some(oco))
            .await
        {
            Ok(p) => p,
            Err(reason) => {
                return Ok(TpSlResult {
                    oco_group: oco,
                    rejected_leg: Some(RejectedTriggerLeg {
                        leg_index: 0,
                        cl_ord_id: cl_ord_id_1,
                        ticket: *first,
                        reason,
                    }),
                    ..TpSlResult::default()
                });
            }
        };

        match self
            .submit_rest_trigger(*second, cl_ord_id_2, Some(oco))
            .await
        {
            Ok(leg2) => Ok(TpSlResult {
                oco_group: oco,
                placed: vec![leg1, leg2],
                ..TpSlResult::default()
            }),
            Err(reason) => {
                // Automatic rollback: cancel leg 1 so no unprotected half-OCO remains.
                let mut placed = Vec::new();
                let mut rolled_back = Vec::new();
                let mut rollback_errors = Vec::new();
                match self.rest.cancel_trigger(cl_ord_id_1).await {
                    Ok(ans) => {
                        if ans.outcome == OrderOutcome::Rejected {
                            rollback_errors.push(TriggerCancelFailure {
                                cl_ord_id: cl_ord_id_1,
                                reason: ans
                                    .reason
                                    .unwrap_or_else(|| "rollback cancel rejected".to_owned()),
                            });
                            placed.push(leg1);
                        } else {
                            rolled_back.push(cl_ord_id_1);
                        }
                    }
                    Err(e) => {
                        rollback_errors.push(TriggerCancelFailure {
                            cl_ord_id: cl_ord_id_1,
                            reason: e.to_string(),
                        });
                        placed.push(leg1);
                    }
                }
                Ok(TpSlResult {
                    oco_group: oco,
                    placed,
                    rolled_back,
                    rejected_leg: Some(RejectedTriggerLeg {
                        leg_index: 1,
                        cl_ord_id: cl_ord_id_2,
                        ticket: *second,
                        reason,
                    }),
                    rollback_errors,
                })
            }
        }
    }

    async fn submit_rest_trigger(
        &self,
        ticket: TriggerTicket,
        cl_ord_id: u64,
        oco: Option<u64>,
    ) -> std::result::Result<PlacedTrigger, String> {
        let (price, tif) = if ticket.ord_type == OrderType::Market {
            (None, None)
        } else {
            (ticket.price, ticket.tif)
        };
        let body = PlaceTriggerBody {
            cl_ord_id,
            instrument: ticket.instrument,
            side: ticket.side,
            qty: ticket.qty,
            source: ticket.source,
            op: ticket.op,
            level: ticket.level,
            ord_type: ticket.ord_type,
            price,
            tif,
            reduce_only: ticket.reduce_only,
            oco,
            position_side: ticket.position_side,
        };
        match self.rest.place_trigger(&body).await {
            Ok(ans) => {
                if ans.outcome == OrderOutcome::Rejected {
                    Err(ans.reason.unwrap_or_else(|| "trigger rejected".to_owned()))
                } else {
                    Ok(PlacedTrigger {
                        ticket,
                        cl_ord_id,
                        trigger_id: ans.trigger_id,
                        oco: oco.unwrap_or(0),
                    })
                }
            }
            Err(e) => Err(e.to_string()),
        }
    }
}

impl RestClient {
    /// Creates a stateful [`RestTrading`] helper with an explicit starting `clOrdId`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `start_cl_ord_id == 0`.
    pub fn trading(&self, start_cl_ord_id: u64) -> Result<RestTrading<'_>> {
        RestTrading::new(self, start_cl_ord_id)
    }

    /// Convenience wrapper around [`RestTrading::close_position_leg`].
    ///
    /// When `opts.position_side` is `None` and both hedge legs are open for
    /// `instrument`, returns [`Error::InvalidConfig`] without sending any order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`], [`Error::Http`], [`Error::Api`], [`Error::Json`],
    /// or [`Error::Overflow`].
    pub async fn close_position(
        &self,
        instrument: u32,
        opts: &CloseOptions,
    ) -> Result<ClosePositionResult> {
        let start_id = opts.start_cl_ord_id.unwrap_or_else(next_auto_cl_ord_id);
        let mut trading = RestTrading::new(self, start_id)?;
        trading
            .close_position_leg(instrument, opts.position_side, opts.split_oversize)
            .await
    }

    /// Convenience wrapper around [`RestTrading::close_all_positions`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`], [`Error::Http`], [`Error::Api`], [`Error::Json`],
    /// or [`Error::Overflow`].
    pub async fn close_all_positions(
        &self,
        instrument_filter: Option<u32>,
        opts: &CloseOptions,
    ) -> Result<CloseAllResult> {
        let start_id = opts.start_cl_ord_id.unwrap_or_else(next_auto_cl_ord_id);
        let mut trading = RestTrading::new(self, start_id)?;
        trading
            .close_all_positions(instrument_filter, opts.split_oversize)
            .await
    }

    /// Convenience wrapper around [`RestTrading::cancel_all_orders`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`], [`Error::Api`], or [`Error::Json`].
    pub async fn cancel_all_orders(
        &self,
        instrument_filter: Option<u32>,
        triggers: bool,
    ) -> Result<CancelAllResult> {
        let trading = RestTrading::new(self, 1)?;
        trading.cancel_all_orders(instrument_filter, triggers).await
    }

    /// Convenience wrapper around [`RestTrading::place_tp_sl`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] or [`Error::Overflow`].
    pub async fn place_tp_sl(
        &self,
        req: &TpSlRequest,
        start_cl_ord_id: Option<u64>,
    ) -> Result<TpSlResult> {
        let start_id = start_cl_ord_id.unwrap_or_else(next_auto_cl_ord_id);
        let mut trading = RestTrading::new(self, start_id)?;
        trading.place_tp_sl(req).await
    }

    /// Convenience wrapper around [`RestTrading::replace_triggers`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] or [`Error::Overflow`].
    pub async fn replace_triggers(
        &self,
        old_cl_ord_ids: &[u64],
        new_tickets: &[TriggerTicket],
        start_cl_ord_id: Option<u64>,
    ) -> Result<ReplaceTriggersResult> {
        let start_id = start_cl_ord_id.unwrap_or_else(next_auto_cl_ord_id);
        let mut trading = RestTrading::new(self, start_id)?;
        trading.replace_triggers(old_cl_ord_ids, new_tickets).await
    }

    /// Convenience wrapper around [`RestTrading::place_triggers_again`].
    ///
    /// **Opt-in only**: never runs automatically.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] or [`Error::Overflow`].
    pub async fn place_triggers_again(
        &self,
        groups: &[Vec<TriggerTicket>],
        start_cl_ord_id: Option<u64>,
    ) -> Result<Vec<PlaceAgainGroupResult>> {
        let start_id = start_cl_ord_id.unwrap_or_else(next_auto_cl_ord_id);
        let mut trading = RestTrading::new(self, start_id)?;
        trading.place_triggers_again(groups).await
    }
}

/// Stateful WebSocket composite trading helper wrapping [`WsClient`] with
/// monotonic `reqId` and `clOrdId` counters.
///
/// While awaiting a correlated report for an order, cancel, or trigger request,
/// any unrelated server frames (such as `heartbeat`, `mark`, `bookDelta`, or
/// `fill`) are preserved in an internal buffer accessible via
/// [`Self::buffered_messages`] and [`Self::drain_buffered_messages`].
#[derive(Debug)]
pub struct WsTrading<'a> {
    ws: &'a mut WsClient,
    next_req_id: u64,
    next_cl_ord_id: u64,
    timeout: Duration,
    buffered: Vec<ServerMessage>,
}

impl<'a> WsTrading<'a> {
    /// Creates a new WebSocket composite trading helper with explicit starting
    /// `next_req_id` (`>= 1`) and `next_cl_ord_id` (`>= 1`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `next_req_id == 0` or `next_cl_ord_id == 0`.
    pub fn new(ws: &'a mut WsClient, next_req_id: u64, next_cl_ord_id: u64) -> Result<Self> {
        if next_req_id == 0 {
            return Err(Error::InvalidConfig("next_req_id must be >= 1".to_owned()));
        }
        if next_cl_ord_id == 0 {
            return Err(Error::InvalidConfig(
                "next_cl_ord_id must be >= 1".to_owned(),
            ));
        }
        Ok(Self {
            ws,
            next_req_id,
            next_cl_ord_id,
            timeout: DEFAULT_WS_ACTION_TIMEOUT,
            buffered: Vec::new(),
        })
    }

    /// Configures the per-request response wait timeout.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Returns the next `reqId` that will be allocated.
    #[must_use]
    #[inline]
    pub const fn next_req_id(&self) -> u64 {
        self.next_req_id
    }

    /// Returns the next `clOrdId` that will be allocated.
    #[must_use]
    #[inline]
    pub const fn next_cl_ord_id(&self) -> u64 {
        self.next_cl_ord_id
    }

    /// Returns unrelated server frames received while awaiting correlated reports.
    #[must_use]
    #[inline]
    pub fn buffered_messages(&self) -> &[ServerMessage] {
        &self.buffered
    }

    /// Drains and returns all buffered unrelated server frames.
    #[must_use]
    pub fn drain_buffered_messages(&mut self) -> Vec<ServerMessage> {
        std::mem::take(&mut self.buffered)
    }

    fn alloc_req_id(&mut self) -> Result<u64> {
        let current = self.next_req_id;
        self.next_req_id = current
            .checked_add(1)
            .ok_or(Error::Overflow("req_id counter overflow"))?;
        Ok(current)
    }

    fn alloc_cl_ord_id(&mut self) -> Result<u64> {
        let current = self.next_cl_ord_id;
        self.next_cl_ord_id = current
            .checked_add(1)
            .ok_or(Error::Overflow("cl_ord_id counter overflow"))?;
        Ok(current)
    }

    /// Closes a single position over WebSocket by sending reduce-only market
    /// `newOrder` frames (`price = 0`, `tif = "ioc"`, `reduceOnly = true`) and
    /// awaiting each `orderAccepted` / `orderRejected` / `edgeReject`.
    ///
    /// To select and close a position by instrument from an account position
    /// snapshot with hedge-mode ambiguity checking, use [`Self::close_position_leg`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`], [`Error::WebSocket`], [`Error::ConnectionClosed`],
    /// [`Error::Timeout`], or [`Error::Json`]. Venue rejections are recorded in
    /// [`ClosePositionResult::failures`].
    pub async fn close_position(
        &mut self,
        position: &PositionInput,
        instrument: Option<&InstrumentLimits>,
        split_oversize: bool,
    ) -> Result<ClosePositionResult> {
        match plan_close_position(position, instrument, split_oversize) {
            ClosePositionPlan::Skipped(skip) => Ok(ClosePositionResult {
                sent: Vec::new(),
                skipped: Some(skip),
                failures: Vec::new(),
            }),
            ClosePositionPlan::Orders(tickets) => {
                let (sent, failures) = self.submit_ws_close_tickets(&tickets).await?;
                Ok(ClosePositionResult {
                    sent,
                    skipped: None,
                    failures,
                })
            }
        }
    }

    /// Closes a specific `(instrument, position_side)` leg over WebSocket from the
    /// caller's current position snapshot.
    ///
    /// When `position_side` is `Some(leg)`, matches only that hedge-mode leg.
    /// When `position_side` is `None`, closes the open position if only one leg is
    /// open (or in one-way mode); if both hedge legs are open for `instrument`,
    /// returns [`Error::InvalidConfig`] without sending any WebSocket order frame.
    /// Use [`Self::close_all_positions`] to close both legs intentionally.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `position_side` is `None` and multiple
    /// hedge legs are open for `instrument`, or [`Error::Overflow`],
    /// [`Error::WebSocket`], [`Error::ConnectionClosed`], [`Error::Timeout`], or
    /// [`Error::Json`]. Venue rejections are recorded in
    /// [`ClosePositionResult::failures`].
    pub async fn close_position_leg(
        &mut self,
        positions: &[PositionInput],
        instruments: &[InstrumentLimits],
        instrument: u32,
        position_side: Option<PositionSide>,
        split_oversize: bool,
    ) -> Result<ClosePositionResult> {
        let meta = instruments.iter().find(|i| i.instrument == instrument);
        match plan_close_position_leg(positions, meta, instrument, position_side, split_oversize)? {
            ClosePositionPlan::Skipped(skip) => Ok(ClosePositionResult {
                sent: Vec::new(),
                skipped: Some(skip),
                failures: Vec::new(),
            }),
            ClosePositionPlan::Orders(tickets) => {
                let (sent, failures) = self.submit_ws_close_tickets(&tickets).await?;
                Ok(ClosePositionResult {
                    sent,
                    skipped: None,
                    failures,
                })
            }
        }
    }

    /// Closes all matching derivative positions over WebSocket.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`], [`Error::WebSocket`], [`Error::ConnectionClosed`],
    /// [`Error::Timeout`], or [`Error::Json`]. Venue rejections are recorded in
    /// [`CloseAllResult::failures`].
    pub async fn close_all_positions(
        &mut self,
        positions: &[PositionInput],
        instruments: &[InstrumentLimits],
        instrument_filter: Option<u32>,
        split_oversize: bool,
    ) -> Result<CloseAllResult> {
        let plan = plan_close_all(positions, instruments, instrument_filter, split_oversize);
        let (sent, failures) = self.submit_ws_close_tickets(&plan.tickets).await?;
        Ok(CloseAllResult {
            sent,
            skipped: plan.skipped,
            failures,
        })
    }

    async fn submit_ws_close_tickets(
        &mut self,
        tickets: &[CloseOrderTicket],
    ) -> Result<(Vec<SubmittedCloseOrder>, Vec<CloseOrderFailure>)> {
        let mut sent = Vec::with_capacity(tickets.len());
        let mut failures = Vec::new();

        for ticket in tickets {
            let req_id = self.alloc_req_id()?;
            let cl_ord_id = self.alloc_cl_ord_id()?;
            self.ws
                .new_order(NewOrderRequest {
                    req_id,
                    cl_ord_id,
                    instrument: ticket.instrument,
                    side: ticket.side,
                    qty: ticket.qty,
                    ord_type: OrderType::Market,
                    price: Ticks(0),
                    tif: Tif::Ioc,
                    post_only: false,
                    reduce_only: ticket.reduce_only,
                    position_side: ticket.position_side,
                    display_qty: None,
                })
                .await?;

            match self.await_order_outcome(req_id).await? {
                Ok(order_id) => sent.push(SubmittedCloseOrder {
                    ticket: *ticket,
                    cl_ord_id,
                    order_id,
                    pending: false,
                }),
                Err(reason) => failures.push(CloseOrderFailure {
                    ticket: *ticket,
                    cl_ord_id,
                    reason,
                }),
            }
        }
        Ok((sent, failures))
    }

    /// Cancels all open account orders over WebSocket across both the current
    /// session and any other active sessions.
    ///
    /// Sends one `massCancel` for orders belonging to `own_session_id` (and triggers
    /// when `triggers == true`), and sends individual `cancelOrder` by `orderId` for
    /// every order belonging to another session.
    ///
    /// Note: Conditional triggers can only be cancelled from the session that placed them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`], [`Error::WebSocket`], [`Error::ConnectionClosed`],
    /// [`Error::Timeout`], or [`Error::Json`]. Venue rejections are recorded in
    /// [`CancelAllResult::failures`].
    pub async fn cancel_all_orders(
        &mut self,
        open_orders: &[OpenOrderRef],
        own_session_id: u32,
        instrument_filter: Option<u32>,
        triggers: bool,
    ) -> Result<CancelAllResult> {
        let mut own_session_orders = Vec::new();
        let mut other_session_orders = Vec::new();
        for order in open_orders {
            if let Some(filter) = instrument_filter
                && order.instrument != filter
            {
                continue;
            }
            if order.session == own_session_id {
                own_session_orders.push(order.order_id);
            } else {
                other_session_orders.push(order.order_id);
            }
        }

        let mut result = CancelAllResult {
            own_session_orders: own_session_orders.clone(),
            ..CancelAllResult::default()
        };

        if !own_session_orders.is_empty() || triggers {
            let req_id = self.alloc_req_id()?;
            self.ws
                .mass_cancel(req_id, instrument_filter, None, triggers)
                .await?;
            match self.await_mass_cancel_outcome(req_id).await? {
                Ok((orders_cancelled, triggers_cancelled)) => {
                    result.mass_cancelled_count = orders_cancelled;
                    result.mass_cancelled_triggers = triggers_cancelled;
                }
                Err(reason) => {
                    result.failures.push(CancelFailure {
                        order_id: 0,
                        reason,
                    });
                }
            }
        }

        for order_id in other_session_orders {
            let req_id = self.alloc_req_id()?;
            self.ws
                .cancel_order(req_id, OrderLookupBy::OrderId, order_id, 0)
                .await?;
            match self.await_cancel_order_outcome(req_id, order_id).await? {
                Ok(()) => result.individual_cancelled.push(order_id),
                Err(reason) => result.failures.push(CancelFailure { order_id, reason }),
            }
        }

        Ok(result)
    }

    /// Places a 1-leg (TP or SL) or 2-leg OCO (TP + SL) trigger group over WebSocket.
    ///
    /// Market child triggers send `price = 0` and `tif = ""` (empty string) per the
    /// WebSocket wire contract. For 2-leg pairs, both legs share `oco = first_cl_ord_id`.
    /// If leg 1 is accepted and leg 2 is rejected, leg 1 is automatically cancelled.
    ///
    /// Note: Manually cancelling one leg of an OCO pair does not cancel the other leg.
    /// A trigger can only be cancelled from the session that placed it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`], [`Error::Overflow`], [`Error::WebSocket`],
    /// [`Error::ConnectionClosed`], [`Error::Timeout`], or [`Error::Json`].
    pub async fn place_tp_sl(&mut self, req: &TpSlRequest) -> Result<TpSlResult> {
        let tickets = build_tp_sl_tickets(req)?;
        self.place_ws_trigger_group(&tickets).await
    }

    /// Replaces existing triggers over WebSocket by placing new reduce-only triggers
    /// first and cancelling `old_cl_ord_ids` only if every new trigger is accepted.
    ///
    /// If any new trigger is rejected, any accepted new sibling leg is rolled back
    /// and all old triggers are preserved (`old_kept == true`).
    ///
    /// Note: Old triggers can only be cancelled from the session that placed them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`], [`Error::Overflow`], [`Error::WebSocket`],
    /// [`Error::ConnectionClosed`], [`Error::Timeout`], or [`Error::Json`].
    pub async fn replace_triggers(
        &mut self,
        old_cl_ord_ids: &[u64],
        new_tickets: &[TriggerTicket],
    ) -> Result<ReplaceTriggersResult> {
        validate_replace_tickets(new_tickets)?;
        let placed = self.place_ws_trigger_group(new_tickets).await?;

        if let Some(rej) = placed.rejected_leg {
            return Ok(ReplaceTriggersResult {
                oco_group: placed.oco_group,
                placed_new: placed.placed,
                cancelled_old: Vec::new(),
                old_kept: true,
                rejected_reason: Some(rej.reason),
                rolled_back_new: placed.rolled_back,
                rollback_errors: placed.rollback_errors,
                cancel_old_errors: Vec::new(),
            });
        }

        let mut cancelled_old = Vec::with_capacity(old_cl_ord_ids.len());
        let mut cancel_old_errors = Vec::new();
        for &old_id in old_cl_ord_ids {
            let req_id = self.alloc_req_id()?;
            self.ws.cancel_trigger(req_id, old_id).await?;
            match self.await_cancel_trigger_outcome(req_id).await? {
                Ok(()) => cancelled_old.push(old_id),
                Err(reason) => cancel_old_errors.push(TriggerCancelFailure {
                    cl_ord_id: old_id,
                    reason,
                }),
            }
        }

        Ok(ReplaceTriggersResult {
            oco_group: placed.oco_group,
            placed_new: placed.placed,
            cancelled_old,
            old_kept: false,
            rejected_reason: None,
            rolled_back_new: Vec::new(),
            rollback_errors: Vec::new(),
            cancel_old_errors,
        })
    }

    /// Explicitly re-places one or more trigger groups over WebSocket with fresh
    /// `clOrdId`s and OCO rollback on 2-leg groups.
    ///
    /// **Opt-in only**: never runs automatically; call only on explicit user action.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`], [`Error::WebSocket`], [`Error::ConnectionClosed`],
    /// [`Error::Timeout`], or [`Error::Json`]. Per-group validation and venue
    /// rejections are recorded in each [`PlaceAgainGroupResult`].
    pub async fn place_triggers_again(
        &mut self,
        groups: &[Vec<TriggerTicket>],
    ) -> Result<Vec<PlaceAgainGroupResult>> {
        let mut results = Vec::with_capacity(groups.len());
        for (idx, group) in groups.iter().enumerate() {
            if group.is_empty() || group.len() > 2 {
                results.push(PlaceAgainGroupResult {
                    group_index: idx,
                    oco_group: 0,
                    placed: Vec::new(),
                    rolled_back: Vec::new(),
                    error: Some(INVALID_GROUP_SIZE_ERROR.to_owned()),
                    rollback_errors: Vec::new(),
                });
                continue;
            }
            let outcome = self.place_ws_trigger_group(group).await?;
            results.push(PlaceAgainGroupResult {
                group_index: idx,
                oco_group: outcome.oco_group,
                placed: outcome.placed,
                rolled_back: outcome.rolled_back,
                error: outcome.rejected_leg.map(|r| r.reason),
                rollback_errors: outcome.rollback_errors,
            });
        }
        Ok(results)
    }

    async fn place_ws_trigger_group(&mut self, tickets: &[TriggerTicket]) -> Result<TpSlResult> {
        let Some(first) = tickets.first() else {
            return Err(Error::InvalidConfig(
                "trigger group must contain 1 or 2 triggers".to_owned(),
            ));
        };

        if tickets.len() == 1 {
            let cl_ord_id = self.alloc_cl_ord_id()?;
            return match self.submit_ws_trigger(*first, cl_ord_id, 0).await? {
                Ok(placed) => Ok(TpSlResult {
                    oco_group: 0,
                    placed: vec![placed],
                    ..TpSlResult::default()
                }),
                Err(reason) => Ok(TpSlResult {
                    oco_group: 0,
                    rejected_leg: Some(RejectedTriggerLeg {
                        leg_index: 0,
                        cl_ord_id,
                        ticket: *first,
                        reason,
                    }),
                    ..TpSlResult::default()
                }),
            };
        }

        let Some(second) = tickets.get(1) else {
            return Err(Error::InvalidConfig(
                "trigger group must contain 1 or 2 triggers".to_owned(),
            ));
        };

        let cl_ord_id_1 = self.alloc_cl_ord_id()?;
        let cl_ord_id_2 = self.alloc_cl_ord_id()?;
        let oco = cl_ord_id_1;

        let leg1 = match self.submit_ws_trigger(*first, cl_ord_id_1, oco).await? {
            Ok(p) => p,
            Err(reason) => {
                return Ok(TpSlResult {
                    oco_group: oco,
                    rejected_leg: Some(RejectedTriggerLeg {
                        leg_index: 0,
                        cl_ord_id: cl_ord_id_1,
                        ticket: *first,
                        reason,
                    }),
                    ..TpSlResult::default()
                });
            }
        };

        match self.submit_ws_trigger(*second, cl_ord_id_2, oco).await? {
            Ok(leg2) => Ok(TpSlResult {
                oco_group: oco,
                placed: vec![leg1, leg2],
                ..TpSlResult::default()
            }),
            Err(reason) => {
                let mut placed = Vec::new();
                let mut rolled_back = Vec::new();
                let mut rollback_errors = Vec::new();
                let cancel_req_id = self.alloc_req_id()?;
                self.ws.cancel_trigger(cancel_req_id, cl_ord_id_1).await?;
                match self.await_cancel_trigger_outcome(cancel_req_id).await? {
                    Ok(()) => rolled_back.push(cl_ord_id_1),
                    Err(cancel_err) => {
                        rollback_errors.push(TriggerCancelFailure {
                            cl_ord_id: cl_ord_id_1,
                            reason: cancel_err,
                        });
                        placed.push(leg1);
                    }
                }
                Ok(TpSlResult {
                    oco_group: oco,
                    placed,
                    rolled_back,
                    rejected_leg: Some(RejectedTriggerLeg {
                        leg_index: 1,
                        cl_ord_id: cl_ord_id_2,
                        ticket: *second,
                        reason,
                    }),
                    rollback_errors,
                })
            }
        }
    }

    async fn submit_ws_trigger(
        &mut self,
        ticket: TriggerTicket,
        cl_ord_id: u64,
        oco: u64,
    ) -> Result<std::result::Result<PlacedTrigger, String>> {
        let req_id = self.alloc_req_id()?;
        let (price, tif) = if ticket.ord_type == OrderType::Market {
            (Ticks(0), None)
        } else {
            (ticket.price.unwrap_or(Ticks(0)), ticket.tif)
        };
        self.ws
            .place_trigger(PlaceTriggerParams {
                req_id,
                cl_ord_id,
                instrument: ticket.instrument,
                side: ticket.side,
                qty: ticket.qty,
                source: ticket.source,
                op: ticket.op,
                level: ticket.level,
                ord_type: ticket.ord_type,
                price,
                tif,
                reduce_only: ticket.reduce_only,
                oco,
                position_side: ticket.position_side,
            })
            .await?;

        match self.await_place_trigger_outcome(req_id).await? {
            Ok(trigger_id) => Ok(Ok(PlacedTrigger {
                ticket,
                cl_ord_id,
                trigger_id,
                oco,
            })),
            Err(reason) => Ok(Err(reason)),
        }
    }

    async fn next_ws_message(&mut self) -> Result<ServerMessage> {
        timeout(self.timeout, self.ws.next_message())
            .await
            .map_err(|_| Error::Timeout)?
    }

    async fn await_order_outcome(
        &mut self,
        req_id: u64,
    ) -> Result<std::result::Result<Option<u64>, String>> {
        loop {
            let msg = self.next_ws_message().await?;
            match &msg {
                ServerMessage::OrderAccepted(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Ok(json_u64(v, "orderId")));
                }
                ServerMessage::OrderRejected(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "orderRejected")));
                }
                ServerMessage::EdgeReject(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "edgeReject")));
                }
                _ => self.buffered.push(msg),
            }
        }
    }

    async fn await_mass_cancel_outcome(
        &mut self,
        req_id: u64,
    ) -> Result<std::result::Result<(u32, u32), String>> {
        loop {
            let msg = self.next_ws_message().await?;
            match &msg {
                ServerMessage::MassCancelReport(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    let orders = json_u32(v, "orders").unwrap_or(0);
                    let triggers = json_u32(v, "triggersCancelled").unwrap_or(0);
                    return Ok(Ok((orders, triggers)));
                }
                ServerMessage::MassCancelRejected(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "massCancelRejected")));
                }
                ServerMessage::EdgeReject(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "edgeReject")));
                }
                _ => self.buffered.push(msg),
            }
        }
    }

    async fn await_cancel_order_outcome(
        &mut self,
        req_id: u64,
        order_id: u64,
    ) -> Result<std::result::Result<(), String>> {
        loop {
            let msg = self.next_ws_message().await?;
            match &msg {
                ServerMessage::OrderDone(v) if json_u64(v, "orderId") == Some(order_id) => {
                    return Ok(Ok(()));
                }
                ServerMessage::CancelRejected(v)
                    if json_u64(v, "reqRef") == Some(req_id)
                        || json_u64(v, "orderId") == Some(order_id) =>
                {
                    return Ok(Err(json_reason(v, "cancelRejected")));
                }
                ServerMessage::EdgeReject(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "edgeReject")));
                }
                _ => self.buffered.push(msg),
            }
        }
    }

    async fn await_place_trigger_outcome(
        &mut self,
        req_id: u64,
    ) -> Result<std::result::Result<Option<u64>, String>> {
        loop {
            let msg = self.next_ws_message().await?;
            match &msg {
                ServerMessage::TriggerAccepted(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Ok(json_u64(v, "triggerId")));
                }
                ServerMessage::TriggerRejected(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "triggerRejected")));
                }
                ServerMessage::EdgeReject(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "edgeReject")));
                }
                _ => self.buffered.push(msg),
            }
        }
    }

    async fn await_cancel_trigger_outcome(
        &mut self,
        req_id: u64,
    ) -> Result<std::result::Result<(), String>> {
        loop {
            let msg = self.next_ws_message().await?;
            match &msg {
                ServerMessage::TriggerCancelled(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Ok(()));
                }
                ServerMessage::TriggerRejected(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "triggerRejected")));
                }
                ServerMessage::EdgeReject(v) if json_u64(v, "reqRef") == Some(req_id) => {
                    return Ok(Err(json_reason(v, "edgeReject")));
                }
                _ => self.buffered.push(msg),
            }
        }
    }
}

impl WsClient {
    /// Creates a stateful [`WsTrading`] helper over this WebSocket connection with
    /// explicit starting `next_req_id` (`>= 1`) and `next_cl_ord_id` (`>= 1`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `next_req_id == 0` or `next_cl_ord_id == 0`.
    pub fn trading(&mut self, next_req_id: u64, next_cl_ord_id: u64) -> Result<WsTrading<'_>> {
        WsTrading::new(self, next_req_id, next_cl_ord_id)
    }
}

fn json_u64(value: &Value, key: &str) -> Option<u64> {
    let field = value.get(key)?;
    if let Some(s) = field.as_str() {
        s.parse::<u64>().ok()
    } else {
        field.as_u64()
    }
}

fn json_u32(value: &Value, key: &str) -> Option<u32> {
    let raw = json_u64(value, key)?;
    u32::try_from(raw).ok()
}

fn json_reason(value: &Value, fallback: &str) -> String {
    let reason = value
        .get("reason")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback);
    match value
        .get("text")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        Some(text) => format!("{reason}: {text}"),
        None => reason.to_owned(),
    }
}
