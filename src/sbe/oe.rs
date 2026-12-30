// SPDX-License-Identifier: MIT

//! SBE Order Entry templates (`schemaId = 22617`, `version = 6`, templates
//! `100..=130`) and async [`SbeOeClient`] over FIXP + SOFH + TLS
//! (`xynthex.quantstratum.com:9879`).

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::client::TlsStream;

use crate::error::{Error, Result};
use crate::sbe::codec::{
    SBE_HEADER_LEN, SCHEMA_ID_APP, SCHEMA_ID_FIXP, SCHEMA_VERSION_APP, SOFH_ENCODING_SBE_LE,
    SOFH_HEADER_LEN, SOFH_MAX_FRAME, SbeHeader, SbeReader, SbeWriter, encode_sofh,
};
use crate::sbe::fixp::{
    FixpMessage, FlowType, establishment_reject_code_name, negotiation_reject_code_name,
};
use crate::types::{
    CashQuanta, CodMode, DEFAULT_CONNECT_TIMEOUT, Dec128, ExecInst, Lots, MassCancelScope,
    MassCancelSide, OrderLookupBy, OrderType, PositionSide, Side, SignedLots, Ticks, Tif,
    TriggerOp, TriggerSource, connect_tls_with_deadline, read_frame_with_liveness,
};

/// Common 33-byte report header (`RPT_HDR`) present on account reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReportHeader {
    /// Per-account monotonic sequence number (`acctSeq@0`).
    pub acct_seq: u64,
    /// Core input sequence number (`seq@8`).
    pub seq: u64,
    /// Index within the core input's outputs (`index@16`).
    pub index: u32,
    /// Logical timestamp in nanoseconds (`t@20`).
    pub t: u64,
    /// Order session ID (`session@28`).
    pub session: u32,
    /// Whether this report was sent as part of a replay (`replayed@32`).
    pub replayed: bool,
}

/// Common 87-byte order report header (`ORD_HDR`) extending [`ReportHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct OrderReportHeader {
    /// Common 33-byte report header.
    pub rpt: ReportHeader,
    /// Exchange order ID (`orderId@33`).
    pub order_id: u64,
    /// Client order ID (`clOrdId@41`).
    pub cl_ord_id: u64,
    /// Numeric instrument ID (`instrument@49`).
    pub instrument: u32,
    /// Order side (`0` Buy, `1` Sell, `side@53`).
    pub side: u8,
    /// Cumulative filled quantity in lots (`cumQty@54`).
    pub cum_qty: Lots,
    /// Cumulative filled cash in quanta (`cumCash@62`).
    pub cum_cash: CashQuanta,
    /// Remaining open quantity in lots (`leaves@78`).
    pub leaves: Lots,
    /// Order status code (`0` New, `1` PartiallyFilled, `2` Filled, `3` Cancelled, `4` Rejected, `5` Replaced).
    pub status: u8,
}

/// Parameters for [`encode_place_trigger`] and [`SbeOeClient::place_trigger`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SbePlaceTrigger {
    /// Client order ID (`>= 1`).
    pub cl_ord_id: u64,
    /// Numeric instrument ID.
    pub instrument: u32,
    /// Side when triggered.
    pub side: Side,
    /// Quantity in lots.
    pub qty: Lots,
    /// Price source (`Last`, `Mark`, `Index`).
    pub source: TriggerSource,
    /// Comparison operator (`AtOrAbove`, `AtOrBelow`).
    pub op: TriggerOp,
    /// Trigger activation price in ticks.
    pub level: Ticks,
    /// Child order type (`Limit` or `Market`).
    pub ord_type: OrderType,
    /// Child limit price in ticks (`Ticks(0)` for market).
    pub price: Ticks,
    /// Child TIF (`Tif::Gtc` for market, ignored by server).
    pub tif: Tif,
    /// Reduce-only flag.
    pub reduce_only: bool,
    /// Shared OCO group identifier across linked trigger legs (`0` if none).
    /// Manually cancelling one leg does not cancel the other leg.
    pub oco: u64,
    /// Optional hedge-mode position leg (`0` none, `1` long, `2` short; v5 `@66`).
    pub position_side: Option<PositionSide>,
}

/// All SBE Order Entry templates (`100..=130`, Schema `22617`, Version `6`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SbeOeMessage {
    /// Template `100`: Client credentials payload carried in FIXP Negotiate & Establish.
    Credentials {
        /// Numeric account ID.
        account: u32,
        /// Cancel-on-disconnect mode (`0` default, `1` on, `2` off).
        cod: u8,
        /// Ed25519 token or SBE secret.
        secret: String,
    },
    /// Template `101`: New order request.
    NewOrder {
        /// Client order ID.
        cl_ord_id: u64,
        /// Instrument ID.
        instrument: u32,
        /// Side (`0` Buy, `1` Sell).
        side: u8,
        /// Quantity in lots.
        qty: Lots,
        /// Order type (`0` Limit, `1` Market).
        ord_type: u8,
        /// Limit price in ticks (`0` for market).
        price: Ticks,
        /// Time-in-force (`0` GTC, `1` IOC, `2` FOK).
        tif: u8,
        /// Execution instruction bitflags (`0x01` post-only, `0x02` reduce-only,
        /// `0x04` long leg, `0x08` short leg; v4/v5 `@39`).
        exec_inst: u8,
        /// Visible display quantity in lots for an iceberg order (`Lots(0)` for plain orders; v6 `@40`).
        display_qty: Lots,
    },
    /// Template `102`: Cancel order request.
    CancelOrder {
        /// Lookup mode (`0` orderId, `1` clOrdId).
        by: u8,
        /// Exchange order ID.
        order_id: u64,
        /// Client order ID.
        cl_ord_id: u64,
    },
    /// Template `103`: Replace order request.
    ReplaceOrder {
        /// Lookup mode (`0` orderId, `1` clOrdId).
        by: u8,
        /// Exchange order ID.
        order_id: u64,
        /// Client order ID.
        cl_ord_id: u64,
        /// New limit price in ticks.
        price: Ticks,
        /// New quantity in lots.
        qty: Lots,
    },
    /// Template `104`: Account report replay request.
    ReportReplayRequest {
        /// Starting `acctSeq`.
        from: u64,
    },
    /// Template `105`: Place conditional trigger request.
    PlaceTrigger {
        /// Client order ID.
        cl_ord_id: u64,
        /// Instrument ID.
        instrument: u32,
        /// Side (`0` Buy, `1` Sell).
        side: u8,
        /// Quantity in lots.
        qty: Lots,
        /// Source (`0` Last, `1` Mark, `2` Index).
        source: u8,
        /// Operator (`0` AtOrAbove, `1` AtOrBelow).
        op: u8,
        /// Trigger level in ticks.
        level: Ticks,
        /// Child order type (`0` Limit, `1` Market).
        ord_type: u8,
        /// Child limit price in ticks.
        price: Ticks,
        /// Child TIF (`0` GTC, `1` IOC, `2` FOK).
        tif: u8,
        /// Reduce-only flag.
        reduce_only: bool,
        /// Shared OCO group identifier across linked trigger legs (`0` if none).
        /// Manually cancelling one leg does not cancel the other leg.
        oco: u64,
        /// Optional hedge-mode position leg (v5 `@66`).
        position_side: Option<PositionSide>,
    },
    /// Template `106`: Cancel conditional trigger request.
    CancelTrigger {
        /// Client order ID of the trigger to cancel.
        cl_ord_id: u64,
    },
    /// Template `107`: Mass cancel request (v4).
    MassCancel {
        /// Mass cancel scope (`0` All, `1` Instrument).
        scope: u8,
        /// Instrument ID (`0` when `scope == 0`).
        instrument: u32,
        /// Side filter (`0` Buy, `1` Sell, `2` Both).
        side: u8,
        /// Whether to cancel matching conditional triggers as well.
        triggers: bool,
    },
    /// Template `110`: Session metadata pushed immediately after establishment.
    #[non_exhaustive]
    SessionInfo {
        /// Assigned session ID.
        session: u32,
        /// Authenticated account ID.
        account: u32,
        /// Effective cancel-on-disconnect flag.
        cod: u8,
        /// Cash decimals exponent.
        cash_decimals: u32,
        /// Base asset quantum (`Dec128`).
        xyz_quantum: Dec128,
    },
    /// Template `111`: Order accepted report.
    #[non_exhaustive]
    OrderAccepted {
        /// Common order report header.
        hdr: OrderReportHeader,
        /// Request reference (FIXP inbound sequence number).
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// Accepted limit price in ticks.
        limit: Ticks,
        /// Optional hedge-mode position leg (v5 `@115`).
        position_side: Option<PositionSide>,
        /// Visible display quantity in lots for an iceberg order (`Lots(0)` for plain orders; v6 `@116`).
        display_qty: Lots,
    },
    /// Template `112`: Order rejected report.
    #[non_exhaustive]
    OrderRejected {
        /// Common order report header.
        hdr: OrderReportHeader,
        /// Request reference.
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// Unified S1 reason code.
        reason: u16,
        /// Optional book sub-code.
        sub_code: u16,
        /// Optional hedge-mode position leg (v5 `@103`).
        position_side: Option<PositionSide>,
        /// Optional rejection detail text.
        text: String,
    },
    /// Template `113`: Execution fill report.
    #[non_exhaustive]
    Fill {
        /// Common order report header.
        hdr: OrderReportHeader,
        /// Exchange trade ID.
        trade_id: u64,
        /// Liquidity indicator (`0` Maker, `1` Taker).
        liquidity: u8,
        /// Fill price in ticks.
        price: Ticks,
        /// Fill quantity in lots.
        qty: Lots,
        /// Signed fee in cash quanta.
        fee: CashQuanta,
        /// Optional hedge-mode position leg (v5 `@136`).
        position_side: Option<PositionSide>,
    },
    /// Template `114`: Terminal order completion report.
    #[non_exhaustive]
    OrderDone {
        /// Common order report header.
        hdr: OrderReportHeader,
        /// Terminal state code.
        terminal: u8,
        /// Cancel reason code (`0..=12`).
        cancel_reason: u8,
        /// Request reference for the originating cancel request (`0` in v4; v5 `@89`).
        req_ref: u64,
        /// Originating session ID (`0` in v4; v5 `@97`).
        req_session: u32,
        /// Optional hedge-mode position leg (v5 `@101`).
        position_side: Option<PositionSide>,
    },
    /// Template `115`: Order replaced report.
    #[non_exhaustive]
    OrderReplaced {
        /// Common order report header.
        hdr: OrderReportHeader,
        /// Request reference.
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// New limit price in ticks.
        price: Ticks,
        /// New quantity in lots.
        qty: Lots,
        /// Optional hedge-mode position leg (v5 `@123`).
        position_side: Option<PositionSide>,
    },
    /// Template `116`: Replace rejected report.
    #[non_exhaustive]
    ReplaceRejected {
        /// Common order report header.
        hdr: OrderReportHeader,
        /// Request reference.
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// Unified S1 reason code.
        reason: u16,
        /// Optional book sub-code.
        sub_code: u16,
        /// Optional hedge-mode position leg (v5 `@103`).
        position_side: Option<PositionSide>,
    },
    /// Template `117`: Cancel rejected report.
    #[non_exhaustive]
    CancelRejected {
        /// Common order report header.
        hdr: OrderReportHeader,
        /// Request reference.
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// Unified S1 reason code.
        reason: u16,
        /// Optional hedge-mode position leg (v5 `@101`).
        position_side: Option<PositionSide>,
    },
    /// Template `118`: Edge-level pre-core rejection.
    #[non_exhaustive]
    EdgeReject {
        /// Rejected client template ID.
        ref_template: u16,
        /// Request reference.
        req_ref: u64,
        /// Client order ID (or `0`).
        cl_ord_id: u64,
        /// Exchange order ID (or `0`).
        order_id: u64,
        /// Unified S1 reason code.
        reason: u16,
        /// Rejection detail text.
        text: String,
    },
    /// Template `119`: Replay gap notice.
    #[non_exhaustive]
    ReplayGap {
        /// Oldest available `acctSeq`.
        oldest: u64,
    },
    /// Template `120`: Replay completion notice.
    #[non_exhaustive]
    ReplayComplete {
        /// Last `acctSeq` replayed.
        through: u64,
        /// Latest `acctSeq` on the account.
        latest: u64,
    },
    /// Template `121`: Session closed report.
    #[non_exhaustive]
    SessionClosed {
        /// Common report header.
        rpt: ReportHeader,
        /// Close reason code (`0..=4`).
        close_reason: u8,
        /// Number of orders cancelled on close.
        cancelled: u32,
    },
    /// Template `122`: Auto-deleveraging close report.
    #[non_exhaustive]
    AdlClose {
        /// Common report header.
        rpt: ReportHeader,
        /// Instrument ID.
        instrument: u32,
        /// Side (`0` Buy, `1` Sell).
        side: u8,
        /// Closed lots.
        lots: Lots,
        /// Resulting signed position in lots.
        position: SignedLots,
        /// Resulting cash delta in quanta.
        cash: CashQuanta,
        /// Whether closed at mark price.
        at_mark: bool,
        /// Optional hedge-mode position leg (v5 `@71`).
        position_side: Option<PositionSide>,
    },
    /// Template `123`: Liquidation status report.
    #[non_exhaustive]
    LiquidationStatus {
        /// Common report header.
        rpt: ReportHeader,
        /// Liquidation state code.
        state: u8,
        /// Liquidation outcome code (`0..=6`).
        outcome: u8,
    },
    /// Template `124`: Exchange run ended notice on order entry.
    #[non_exhaustive]
    OrderRunEnded {
        /// Final feed sequence number.
        feed_seq: u64,
    },
    /// Template `125`: Conditional trigger accepted.
    #[non_exhaustive]
    TriggerAccepted {
        /// Common report header.
        rpt: ReportHeader,
        /// Request reference.
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// Exchange trigger ID.
        trigger_id: u64,
        /// Client order ID.
        cl_ord_id: u64,
        /// Instrument ID.
        instrument: u32,
        /// Side.
        side: u8,
        /// Quantity in lots.
        qty: Lots,
        /// Price source.
        source: u8,
        /// Comparison operator.
        op: u8,
        /// Trigger activation level in ticks.
        level: Ticks,
        /// Child order type.
        ord_type: u8,
        /// Child limit price in ticks.
        price: Ticks,
        /// Child TIF.
        tif: u8,
        /// Reduce-only flag.
        reduce_only: bool,
        /// Shared OCO group identifier across linked trigger legs (`0` if none).
        oco: u64,
        /// Optional hedge-mode position leg (v5 `@119`).
        position_side: Option<PositionSide>,
    },
    /// Template `126`: Conditional trigger rejected.
    #[non_exhaustive]
    TriggerRejected {
        /// Common report header.
        rpt: ReportHeader,
        /// Request reference.
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// Client order ID.
        cl_ord_id: u64,
        /// Trigger reject reason code (`0..=8`; decode with [`crate::types::TriggerReject::from_sbe`]).
        reason: u8,
    },
    /// Template `127`: Conditional trigger fired.
    #[non_exhaustive]
    TriggerFired {
        /// Common report header.
        rpt: ReportHeader,
        /// Exchange trigger ID.
        trigger_id: u64,
        /// Client order ID.
        cl_ord_id: u64,
        /// Fired quantity in lots.
        qty: Lots,
    },
    /// Template `128`: Conditional trigger cancelled.
    #[non_exhaustive]
    TriggerCancelled {
        /// Common report header.
        rpt: ReportHeader,
        /// Request reference.
        req_ref: u64,
        /// Originating session ID.
        req_session: u32,
        /// Exchange trigger ID.
        trigger_id: u64,
        /// Trigger cancel reason code.
        reason: u8,
    },
    /// Template `129`: Conditional trigger deferred.
    #[non_exhaustive]
    TriggerDeferred {
        /// Common report header.
        rpt: ReportHeader,
        /// Exchange trigger ID.
        trigger_id: u64,
    },
    /// Template `130`: Mass cancel report (v4).
    #[non_exhaustive]
    MassCancelReport {
        /// Common report header (`@0..33`).
        rpt: ReportHeader,
        /// Request reference (`reqRef@33`).
        req_ref: u64,
        /// Originating session ID (`reqSession@41`).
        req_session: u32,
        /// Mass cancel scope (`0` All, `1` Instrument, `scope@45`).
        scope: u8,
        /// Instrument ID (`instrument@46`).
        instrument: u32,
        /// Side filter (`0` Buy, `1` Sell, `2` Both, `side@50`).
        side: u8,
        /// Whether triggers were included (`triggers@51`).
        triggers: bool,
        /// Outcome code (`0` Applied, `1` Rejected, `outcome@52`).
        outcome: u8,
        /// Number of open orders cancelled (`orders@53`).
        orders: u32,
        /// Number of conditional triggers cancelled (`triggersCancelled@57`).
        triggers_cancelled: u32,
        /// Unified S1 reason code on reject (`reason@61`).
        reason: u16,
    },
}

/// Inbound message received on an [`SbeOeClient`] connection (either FIXP session
/// control or SBE Order Entry application message).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SbeOeInbound {
    /// FIXP session message (`schemaId = 2748`).
    Fixp(FixpMessage),
    /// Xynthex SBE Order Entry message (`schemaId = 22617`).
    App(SbeOeMessage),
}

/// Encodes `Credentials (100)` (block 5 + varString `secret`).
///
/// # Errors
///
/// Returns [`Error::Overflow`] if `secret.len() > u16::MAX`.
pub fn encode_credentials(account: u32, cod: CodMode, secret: &str) -> Result<Vec<u8>> {
    let mut w = SbeWriter::with_header(app_header(5, 100));
    w.write_u32(account);
    w.write_u8(cod.to_sbe());
    w.write_var_bytes(secret.as_bytes())?;
    Ok(w.into_bytes())
}

/// Encodes `NewOrder (101)` (v6, block 48) with `displayQty = 0` (plain order).
///
/// Use [`encode_new_order_with_display_qty`] to submit an iceberg order.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn encode_new_order(
    cl_ord_id: u64,
    instrument: u32,
    side: Side,
    qty: Lots,
    ord_type: OrderType,
    price: Ticks,
    tif: Tif,
    exec_inst: ExecInst,
) -> Vec<u8> {
    encode_new_order_with_display_qty(
        cl_ord_id, instrument, side, qty, ord_type, price, tif, exec_inst, None,
    )
}

/// Encodes `NewOrder (101)` (v6, block 48) with an optional iceberg `display_qty`.
///
/// When `display_qty` is `None`, encodes `0` at offset 40 (plain order).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn encode_new_order_with_display_qty(
    cl_ord_id: u64,
    instrument: u32,
    side: Side,
    qty: Lots,
    ord_type: OrderType,
    price: Ticks,
    tif: Tif,
    exec_inst: ExecInst,
    display_qty: Option<Lots>,
) -> Vec<u8> {
    let mut w = SbeWriter::with_header(app_header(48, 101));
    w.write_u64(cl_ord_id);
    w.write_u32(instrument);
    w.write_u8(side.to_sbe());
    w.write_u64(qty.as_u64());
    w.write_u8(ord_type.to_sbe());
    w.write_ticks128(price);
    w.write_u8(tif.to_sbe());
    w.write_u8(exec_inst.to_sbe());
    w.write_u64(display_qty.map_or(0, Lots::as_u64));
    w.into_bytes()
}

/// Encodes `CancelOrder (102)` (block 17).
#[must_use]
pub fn encode_cancel_order(by: OrderLookupBy, order_id: u64, cl_ord_id: u64) -> Vec<u8> {
    let mut w = SbeWriter::with_header(app_header(17, 102));
    w.write_u8(by.to_sbe());
    w.write_u64(order_id);
    w.write_u64(cl_ord_id);
    w.into_bytes()
}

/// Encodes `ReplaceOrder (103)` (block 41).
#[must_use]
pub fn encode_replace_order(
    by: OrderLookupBy,
    order_id: u64,
    cl_ord_id: u64,
    price: Ticks,
    qty: Lots,
) -> Vec<u8> {
    let mut w = SbeWriter::with_header(app_header(41, 103));
    w.write_u8(by.to_sbe());
    w.write_u64(order_id);
    w.write_u64(cl_ord_id);
    w.write_ticks128(price);
    w.write_u64(qty.as_u64());
    w.into_bytes()
}

/// Encodes `ReportReplayRequest (104)` (block 8).
#[must_use]
pub fn encode_report_replay_request(from: u64) -> Vec<u8> {
    let mut w = SbeWriter::with_header(app_header(8, 104));
    w.write_u64(from);
    w.into_bytes()
}

/// Encodes `PlaceTrigger (105)` (v5, block 67).
#[must_use]
pub fn encode_place_trigger(params: SbePlaceTrigger) -> Vec<u8> {
    let mut w = SbeWriter::with_header(app_header(67, 105));
    w.write_u64(params.cl_ord_id);
    w.write_u32(params.instrument);
    w.write_u8(params.side.to_sbe());
    w.write_u64(params.qty.as_u64());
    w.write_u8(params.source.to_sbe());
    w.write_u8(params.op.to_sbe());
    w.write_ticks128(params.level);
    w.write_u8(params.ord_type.to_sbe());
    w.write_ticks128(params.price);
    w.write_u8(params.tif.to_sbe());
    w.write_u8(u8::from(params.reduce_only));
    w.write_u64(params.oco);
    w.write_u8(PositionSide::to_sbe_opt(params.position_side));
    w.into_bytes()
}

/// Encodes `CancelTrigger (106)` (block 8).
#[must_use]
pub fn encode_cancel_trigger(cl_ord_id: u64) -> Vec<u8> {
    let mut w = SbeWriter::with_header(app_header(8, 106));
    w.write_u64(cl_ord_id);
    w.into_bytes()
}

/// Encodes `MassCancel (107)` (v4, block 7).
#[must_use]
pub fn encode_mass_cancel(
    scope: MassCancelScope,
    instrument: u32,
    side: MassCancelSide,
    triggers: bool,
) -> Vec<u8> {
    let mut w = SbeWriter::with_header(app_header(7, 107));
    w.write_u8(scope.to_sbe());
    w.write_u32(instrument);
    w.write_u8(side.to_sbe());
    w.write_u8(u8::from(triggers));
    w.into_bytes()
}

/// Decodes any SBE Order Entry template (`100..=130`, Schema `22617`) from raw SBE bytes.
///
/// # Errors
///
/// Returns [`Error::SbeCodec`] if `schemaId != 22617`, the template ID is unknown,
/// or the payload is truncated.
#[allow(clippy::too_many_lines)]
pub fn decode_oe_message(payload: &[u8]) -> Result<SbeOeMessage> {
    let hdr = SbeHeader::read_from(payload)?;
    if hdr.schema_id != SCHEMA_ID_APP {
        return Err(Error::SbeCodec(format!(
            "invalid sbe-oe schema id: expected {SCHEMA_ID_APP}, got {}",
            hdr.schema_id
        )));
    }
    let block_end = SBE_HEADER_LEN
        .checked_add(usize::from(hdr.block_length))
        .ok_or(Error::Overflow("sbe-oe block end"))?;
    let mut r = SbeReader::new(payload);
    r.seek(SBE_HEADER_LEN)?;

    match hdr.template_id {
        100 => {
            let account = r.read_u32()?;
            let cod = r.read_u8()?;
            r.seek(block_end)?;
            let secret = r.read_var_string()?;
            Ok(SbeOeMessage::Credentials {
                account,
                cod,
                secret,
            })
        }
        101 => {
            let cl_ord_id = r.read_u64()?;
            let instrument = r.read_u32()?;
            let side = r.read_u8()?;
            let qty = Lots(r.read_u64()?);
            let ord_type = r.read_u8()?;
            let price = r.read_ticks128()?;
            let tif = r.read_u8()?;
            let exec_inst = if hdr.block_length >= 40 {
                r.read_u8()?
            } else {
                0
            };
            let display_qty = if hdr.version >= 6 && hdr.block_length >= 48 {
                Lots(r.read_u64()?)
            } else {
                Lots(0)
            };
            r.seek(block_end)?;
            Ok(SbeOeMessage::NewOrder {
                cl_ord_id,
                instrument,
                side,
                qty,
                ord_type,
                price,
                tif,
                exec_inst,
                display_qty,
            })
        }
        102 => {
            let by = r.read_u8()?;
            let order_id = r.read_u64()?;
            let cl_ord_id = r.read_u64()?;
            Ok(SbeOeMessage::CancelOrder {
                by,
                order_id,
                cl_ord_id,
            })
        }
        103 => {
            let by = r.read_u8()?;
            let order_id = r.read_u64()?;
            let cl_ord_id = r.read_u64()?;
            let price = r.read_ticks128()?;
            let qty = Lots(r.read_u64()?);
            Ok(SbeOeMessage::ReplaceOrder {
                by,
                order_id,
                cl_ord_id,
                price,
                qty,
            })
        }
        104 => {
            let from = r.read_u64()?;
            Ok(SbeOeMessage::ReportReplayRequest { from })
        }
        105 => {
            let cl_ord_id = r.read_u64()?;
            let instrument = r.read_u32()?;
            let side = r.read_u8()?;
            let qty = Lots(r.read_u64()?);
            let source = r.read_u8()?;
            let op = r.read_u8()?;
            let level = r.read_ticks128()?;
            let ord_type = r.read_u8()?;
            let price = r.read_ticks128()?;
            let tif = r.read_u8()?;
            let reduce_only = r.read_u8()? != 0;
            let oco = r.read_u64()?;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 67 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            Ok(SbeOeMessage::PlaceTrigger {
                cl_ord_id,
                instrument,
                side,
                qty,
                source,
                op,
                level,
                ord_type,
                price,
                tif,
                reduce_only,
                oco,
                position_side,
            })
        }
        106 => {
            let cl_ord_id = r.read_u64()?;
            Ok(SbeOeMessage::CancelTrigger { cl_ord_id })
        }
        107 => {
            let scope = r.read_u8()?;
            let instrument = r.read_u32()?;
            let side = r.read_u8()?;
            let triggers = r.read_u8()? != 0;
            Ok(SbeOeMessage::MassCancel {
                scope,
                instrument,
                side,
                triggers,
            })
        }
        110 => {
            let session = r.read_u32()?;
            let account = r.read_u32()?;
            let cod = r.read_u8()?;
            let cash_decimals = r.read_u32()?;
            let xyz_quantum = r.read_dec128()?;
            Ok(SbeOeMessage::SessionInfo {
                session,
                account,
                cod,
                cash_decimals,
                xyz_quantum,
            })
        }
        111 => {
            let ord_hdr = read_order_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let limit = r.read_ticks128()?;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 116 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            let display_qty = if hdr.version >= 6 && hdr.block_length >= 124 {
                Lots(r.read_u64()?)
            } else {
                Lots(0)
            };
            r.seek(block_end)?;
            Ok(SbeOeMessage::OrderAccepted {
                hdr: ord_hdr,
                req_ref,
                req_session,
                limit,
                position_side,
                display_qty,
            })
        }
        112 => {
            let ord_hdr = read_order_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let reason = r.read_u16()?;
            let sub_code = r.read_u16()?;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 104 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            r.seek(block_end)?;
            let text = r.read_var_string()?;
            Ok(SbeOeMessage::OrderRejected {
                hdr: ord_hdr,
                req_ref,
                req_session,
                reason,
                sub_code,
                position_side,
                text,
            })
        }
        113 => {
            let ord_hdr = read_order_header(&mut r)?;
            let trade_id = r.read_u64()?;
            let liquidity = r.read_u8()?;
            let price = r.read_ticks128()?;
            let qty = Lots(r.read_u64()?);
            let fee = r.read_quanta128()?;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 137 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            Ok(SbeOeMessage::Fill {
                hdr: ord_hdr,
                trade_id,
                liquidity,
                price,
                qty,
                fee,
                position_side,
            })
        }
        114 => {
            let ord_hdr = read_order_header(&mut r)?;
            let terminal = r.read_u8()?;
            let cancel_reason = r.read_u8()?;
            let (req_ref, req_session, position_side) =
                if hdr.version >= 5 && hdr.block_length >= 102 {
                    let rr = r.read_u64()?;
                    let rs = r.read_u32()?;
                    let ps = PositionSide::from_sbe(r.read_u8()?);
                    (rr, rs, ps)
                } else {
                    (0, 0, None)
                };
            Ok(SbeOeMessage::OrderDone {
                hdr: ord_hdr,
                terminal,
                cancel_reason,
                req_ref,
                req_session,
                position_side,
            })
        }
        115 => {
            let ord_hdr = read_order_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let price = r.read_ticks128()?;
            let qty = Lots(r.read_u64()?);
            let position_side = if hdr.version >= 5 && hdr.block_length >= 124 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            Ok(SbeOeMessage::OrderReplaced {
                hdr: ord_hdr,
                req_ref,
                req_session,
                price,
                qty,
                position_side,
            })
        }
        116 => {
            let ord_hdr = read_order_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let reason = r.read_u16()?;
            let sub_code = r.read_u16()?;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 104 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            Ok(SbeOeMessage::ReplaceRejected {
                hdr: ord_hdr,
                req_ref,
                req_session,
                reason,
                sub_code,
                position_side,
            })
        }
        117 => {
            let ord_hdr = read_order_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let reason = r.read_u16()?;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 102 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            Ok(SbeOeMessage::CancelRejected {
                hdr: ord_hdr,
                req_ref,
                req_session,
                reason,
                position_side,
            })
        }
        118 => {
            let ref_template = r.read_u16()?;
            let req_ref = r.read_u64()?;
            let cl_ord_id = r.read_u64()?;
            let order_id = r.read_u64()?;
            let reason = r.read_u16()?;
            r.seek(block_end)?;
            let text = r.read_var_string()?;
            Ok(SbeOeMessage::EdgeReject {
                ref_template,
                req_ref,
                cl_ord_id,
                order_id,
                reason,
                text,
            })
        }
        119 => {
            let oldest = r.read_u64()?;
            Ok(SbeOeMessage::ReplayGap { oldest })
        }
        120 => {
            let through = r.read_u64()?;
            let latest = r.read_u64()?;
            Ok(SbeOeMessage::ReplayComplete { through, latest })
        }
        121 => {
            let rpt = read_report_header(&mut r)?;
            let close_reason = r.read_u8()?;
            let cancelled = r.read_u32()?;
            Ok(SbeOeMessage::SessionClosed {
                rpt,
                close_reason,
                cancelled,
            })
        }
        122 => {
            let rpt = read_report_header(&mut r)?;
            let instrument = r.read_u32()?;
            let side = r.read_u8()?;
            let lots = Lots(r.read_u64()?);
            let position = SignedLots(r.read_i64()?);
            let cash = r.read_quanta128()?;
            let at_mark = r.read_u8()? != 0;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 72 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            Ok(SbeOeMessage::AdlClose {
                rpt,
                instrument,
                side,
                lots,
                position,
                cash,
                at_mark,
                position_side,
            })
        }
        123 => {
            let rpt = read_report_header(&mut r)?;
            let state = r.read_u8()?;
            let outcome = r.read_u8()?;
            Ok(SbeOeMessage::LiquidationStatus {
                rpt,
                state,
                outcome,
            })
        }
        124 => {
            let feed_seq = r.read_u64()?;
            Ok(SbeOeMessage::OrderRunEnded { feed_seq })
        }
        125 => {
            let rpt = read_report_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let trigger_id = r.read_u64()?;
            let cl_ord_id = r.read_u64()?;
            let instrument = r.read_u32()?;
            let side = r.read_u8()?;
            let qty = Lots(r.read_u64()?);
            let source = r.read_u8()?;
            let op = r.read_u8()?;
            let level = r.read_ticks128()?;
            let ord_type = r.read_u8()?;
            let price = r.read_ticks128()?;
            let tif = r.read_u8()?;
            let reduce_only = r.read_u8()? != 0;
            let oco = r.read_u64()?;
            let position_side = if hdr.version >= 5 && hdr.block_length >= 120 {
                PositionSide::from_sbe(r.read_u8()?)
            } else {
                None
            };
            Ok(SbeOeMessage::TriggerAccepted {
                rpt,
                req_ref,
                req_session,
                trigger_id,
                cl_ord_id,
                instrument,
                side,
                qty,
                source,
                op,
                level,
                ord_type,
                price,
                tif,
                reduce_only,
                oco,
                position_side,
            })
        }
        126 => {
            let rpt = read_report_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let cl_ord_id = r.read_u64()?;
            let reason = r.read_u8()?;
            Ok(SbeOeMessage::TriggerRejected {
                rpt,
                req_ref,
                req_session,
                cl_ord_id,
                reason,
            })
        }
        127 => {
            let rpt = read_report_header(&mut r)?;
            let trigger_id = r.read_u64()?;
            let cl_ord_id = r.read_u64()?;
            let qty = Lots(r.read_u64()?);
            Ok(SbeOeMessage::TriggerFired {
                rpt,
                trigger_id,
                cl_ord_id,
                qty,
            })
        }
        128 => {
            let rpt = read_report_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let trigger_id = r.read_u64()?;
            let reason = r.read_u8()?;
            Ok(SbeOeMessage::TriggerCancelled {
                rpt,
                req_ref,
                req_session,
                trigger_id,
                reason,
            })
        }
        129 => {
            let rpt = read_report_header(&mut r)?;
            let trigger_id = r.read_u64()?;
            Ok(SbeOeMessage::TriggerDeferred { rpt, trigger_id })
        }
        130 => {
            let rpt = read_report_header(&mut r)?;
            let req_ref = r.read_u64()?;
            let req_session = r.read_u32()?;
            let scope = r.read_u8()?;
            let instrument = r.read_u32()?;
            let side = r.read_u8()?;
            let triggers = r.read_u8()? != 0;
            let outcome = r.read_u8()?;
            let orders = r.read_u32()?;
            let triggers_cancelled = r.read_u32()?;
            let reason = r.read_u16()?;
            Ok(SbeOeMessage::MassCancelReport {
                rpt,
                req_ref,
                req_session,
                scope,
                instrument,
                side,
                triggers,
                outcome,
                orders,
                triggers_cancelled,
                reason,
            })
        }
        other => Err(Error::SbeCodec(format!(
            "unknown sbe-oe template id: {other}"
        ))),
    }
}

/// Decodes an inbound SOFH payload into either a FIXP session message (`schemaId = 2748`)
/// or an SBE Order Entry message (`schemaId = 22617`).
///
/// # Errors
///
/// Returns [`Error::SbeCodec`] if the header or payload is invalid.
pub fn decode_oe_inbound(payload: &[u8]) -> Result<SbeOeInbound> {
    let hdr = SbeHeader::read_from(payload)?;
    match hdr.schema_id {
        SCHEMA_ID_FIXP => Ok(SbeOeInbound::Fixp(FixpMessage::decode(payload)?)),
        SCHEMA_ID_APP => Ok(SbeOeInbound::App(decode_oe_message(payload)?)),
        other => Err(Error::SbeCodec(format!(
            "unexpected sbe-oe schema id: {other}"
        ))),
    }
}

fn read_report_header(r: &mut SbeReader<'_>) -> Result<ReportHeader> {
    let acct_seq = r.read_u64()?;
    let seq = r.read_u64()?;
    let index = r.read_u32()?;
    let t = r.read_u64()?;
    let session = r.read_u32()?;
    let replayed = r.read_u8()? != 0;
    Ok(ReportHeader {
        acct_seq,
        seq,
        index,
        t,
        session,
        replayed,
    })
}

fn read_order_header(r: &mut SbeReader<'_>) -> Result<OrderReportHeader> {
    let rpt = read_report_header(r)?;
    let order_id = r.read_u64()?;
    let cl_ord_id = r.read_u64()?;
    let instrument = r.read_u32()?;
    let side = r.read_u8()?;
    let cum_qty = Lots(r.read_u64()?);
    let cum_cash = r.read_quanta128()?;
    let leaves = Lots(r.read_u64()?);
    let status = r.read_u8()?;
    Ok(OrderReportHeader {
        rpt,
        order_id,
        cl_ord_id,
        instrument,
        side,
        cum_qty,
        cum_cash,
        leaves,
        status,
    })
}

#[inline]
const fn app_header(block_length: u16, template_id: u16) -> SbeHeader {
    SbeHeader {
        block_length,
        template_id,
        schema_id: SCHEMA_ID_APP,
        version: SCHEMA_VERSION_APP,
    }
}

/// Default SBE Order Entry keepalive interval in milliseconds used if `EstablishmentAck.keepalive_interval` is `0`.
pub const DEFAULT_SBE_OE_KEEPALIVE_MS: u64 = 5_000;

const SBE_OE_LIVENESS_MULTIPLIER: u64 = 3;

const fn oe_liveness_timeout(keepalive_ms: u32) -> Duration {
    let base = if keepalive_ms > 0 {
        keepalive_ms as u64
    } else {
        DEFAULT_SBE_OE_KEEPALIVE_MS
    };
    Duration::from_millis(base.saturating_mul(SBE_OE_LIVENESS_MULTIPLIER))
}

/// Async SBE Order Entry client over FIXP + SOFH + TLS (`xynthex.quantstratum.com:9879`).
pub struct SbeOeClient<S = TlsStream<TcpStream>> {
    stream: S,
    read_buf: BytesMut,
    session_id: [u8; 16],
    next_seq_no: u64,
    keepalive_ms: u32,
    liveness_timeout: Duration,
    last_rx: Instant,
    heartbeat_timeout_ms: Option<u64>,
    closed: bool,
}

impl<S> fmt::Debug for SbeOeClient<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SbeOeClient")
            .field("session_id", &self.session_id)
            .field("next_seq_no", &self.next_seq_no)
            .field("keepalive_ms", &self.keepalive_ms)
            .field("liveness_timeout", &self.liveness_timeout)
            .field("heartbeat_timeout_ms", &self.heartbeat_timeout_ms)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl SbeOeClient<TlsStream<TcpStream>> {
    /// Connects over TLS to `host:port`, executes the full FIXP `Negotiate -> Establish`
    /// handshake using embedded SBE `Credentials (100)`, and returns an established client.
    ///
    /// Enforces [`DEFAULT_CONNECT_TIMEOUT`] (10 seconds) across the entire TCP connect,
    /// TLS handshake, and FIXP `Negotiate -> Establish` sequence. Use
    /// [`Self::connect_with_timeout`] to configure a custom deadline.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectTimeout`] if the connection or handshake exceeds
    /// [`DEFAULT_CONNECT_TIMEOUT`], or [`Error::Io`], [`Error::Tls`], [`Error::SbeCodec`],
    /// [`Error::FixpReject`], or [`Error::ConnectionClosed`].
    pub async fn connect(
        host: &str,
        port: u16,
        account_id: u32,
        token: &str,
        cod: CodMode,
        keepalive_ms: u32,
    ) -> Result<Self> {
        Self::connect_with_timeout(
            host,
            port,
            account_id,
            token,
            cod,
            keepalive_ms,
            DEFAULT_CONNECT_TIMEOUT,
        )
        .await
    }

    /// Connects over TLS to `host:port`, executes the full FIXP `Negotiate -> Establish`
    /// handshake using embedded SBE `Credentials (100)`, and returns an established client,
    /// enforcing a single overall `timeout` across TCP connect, TLS handshake, and FIXP
    /// negotiation/establishment.
    ///
    /// On timeout, the underlying socket is dropped immediately and [`Error::ConnectTimeout`]
    /// is returned.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `timeout` is zero, [`Error::ConnectTimeout`] if
    /// the connection or handshake does not complete within `timeout`, or [`Error::Io`],
    /// [`Error::Tls`], [`Error::SbeCodec`], [`Error::FixpReject`], or
    /// [`Error::ConnectionClosed`].
    #[allow(clippy::too_many_arguments)]
    pub async fn connect_with_timeout(
        host: &str,
        port: u16,
        account_id: u32,
        token: &str,
        cod: CodMode,
        keepalive_ms: u32,
        timeout: Duration,
    ) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::InvalidConfig(
                "connect timeout must be greater than zero".to_owned(),
            ));
        }
        let deadline = Instant::now() + timeout;
        let stream = connect_tls_with_deadline(host, port, deadline, timeout).await?;
        Self::connect_stream_with_deadline(
            stream,
            account_id,
            token,
            cod,
            keepalive_ms,
            deadline,
            timeout,
        )
        .await
    }
}

impl<S> SbeOeClient<S> {
    /// Returns the 16-byte FIXP session UUID.
    #[must_use]
    pub const fn session_id(&self) -> [u8; 16] {
        self.session_id
    }

    /// Returns the negotiated server keepalive interval in milliseconds.
    #[must_use]
    pub const fn keepalive_ms(&self) -> u32 {
        self.keepalive_ms
    }

    /// Returns the silent-cut liveness limit (`3 * keepalive_ms`, defaulting to
    /// `15_000 ms` when `keepalive_ms` is `0`).
    #[must_use]
    #[inline]
    pub const fn liveness_timeout(&self) -> Duration {
        self.liveness_timeout
    }

    fn closed_error(&self) -> Option<Error> {
        if let Some(limit_ms) = self.heartbeat_timeout_ms {
            return Some(Error::HeartbeatTimeout { limit_ms });
        }
        if self.closed {
            return Some(Error::ConnectionClosed);
        }
        None
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> SbeOeClient<S> {
    #[cfg(test)]
    async fn connect_stream(
        stream: S,
        account_id: u32,
        token: &str,
        cod: CodMode,
        keepalive_ms: u32,
    ) -> Result<Self> {
        let timeout = DEFAULT_CONNECT_TIMEOUT;
        let deadline = Instant::now() + timeout;
        Self::connect_stream_with_deadline(
            stream,
            account_id,
            token,
            cod,
            keepalive_ms,
            deadline,
            timeout,
        )
        .await
    }

    async fn connect_stream_with_deadline(
        mut stream: S,
        account_id: u32,
        token: &str,
        cod: CodMode,
        keepalive_ms: u32,
        deadline: Instant,
        timeout: Duration,
    ) -> Result<Self> {
        let now_ns = unix_nanos_now();
        let session_id = derive_session_id(account_id, now_ns);
        let creds = encode_credentials(account_id, cod, token)?;
        let mut read_buf = BytesMut::with_capacity(SOFH_MAX_FRAME);

        // 1. FIXP Negotiate
        let negotiate = FixpMessage::Negotiate {
            session_id,
            timestamp: now_ns,
            client_flow: FlowType::Idempotent.to_wire(),
            credentials: creds.clone(),
        };
        let negotiate_bytes = negotiate.encode()?;
        let neg_reply = tokio::time::timeout_at(deadline, async {
            send_sofh(&mut stream, &negotiate_bytes).await?;
            read_sofh(&mut stream, &mut read_buf).await
        })
        .await
        .map_err(|_| Error::ConnectTimeout {
            timeout,
            stage: "fixp-negotiate",
        })??;

        match FixpMessage::decode(&neg_reply)? {
            FixpMessage::NegotiationResponse { .. } => {}
            FixpMessage::NegotiationReject { code, reason, .. } => {
                return Err(Error::FixpReject {
                    step: "Negotiate",
                    code,
                    code_name: negotiation_reject_code_name(code),
                    reason,
                });
            }
            other => {
                return Err(Error::SbeCodec(format!(
                    "expected NegotiationResponse, got {other:?}"
                )));
            }
        }

        // 2. FIXP Establish
        let establish = FixpMessage::Establish {
            session_id,
            timestamp: unix_nanos_now(),
            keepalive_interval: keepalive_ms,
            next_seq_no: 1,
            credentials: creds,
        };
        let establish_bytes = establish.encode()?;
        let est_reply = tokio::time::timeout_at(deadline, async {
            send_sofh(&mut stream, &establish_bytes).await?;
            read_sofh(&mut stream, &mut read_buf).await
        })
        .await
        .map_err(|_| Error::ConnectTimeout {
            timeout,
            stage: "fixp-establish",
        })??;

        match FixpMessage::decode(&est_reply)? {
            FixpMessage::EstablishmentAck {
                keepalive_interval, ..
            } => Ok(Self {
                stream,
                read_buf,
                session_id,
                next_seq_no: 1,
                keepalive_ms: keepalive_interval,
                liveness_timeout: oe_liveness_timeout(keepalive_interval),
                last_rx: Instant::now(),
                heartbeat_timeout_ms: None,
                closed: false,
            }),
            FixpMessage::EstablishmentReject { code, reason, .. } => Err(Error::FixpReject {
                step: "Establish",
                code,
                code_name: establishment_reject_code_name(code),
                reason,
            }),
            other => Err(Error::SbeCodec(format!(
                "expected EstablishmentAck, got {other:?}"
            ))),
        }
    }

    /// Sends a `NewOrder (101)` message wrapped in SOFH with `displayQty = 0`.
    ///
    /// Use [`Self::new_order_with_display_qty`] to submit an iceberg order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    #[allow(clippy::too_many_arguments)]
    pub async fn new_order(
        &mut self,
        cl_ord_id: u64,
        instrument: u32,
        side: Side,
        qty: Lots,
        ord_type: OrderType,
        price: Ticks,
        tif: Tif,
        exec_inst: ExecInst,
    ) -> Result<()> {
        self.new_order_with_display_qty(
            cl_ord_id, instrument, side, qty, ord_type, price, tif, exec_inst, None,
        )
        .await
    }

    /// Sends a `NewOrder (101)` message wrapped in SOFH with an optional iceberg `display_qty`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`], [`Error::Io`],
    /// [`Error::SbeCodec`], or [`Error::Overflow`].
    #[allow(clippy::too_many_arguments)]
    pub async fn new_order_with_display_qty(
        &mut self,
        cl_ord_id: u64,
        instrument: u32,
        side: Side,
        qty: Lots,
        ord_type: OrderType,
        price: Ticks,
        tif: Tif,
        exec_inst: ExecInst,
        display_qty: Option<Lots>,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = encode_new_order_with_display_qty(
            cl_ord_id,
            instrument,
            side,
            qty,
            ord_type,
            price,
            tif,
            exec_inst,
            display_qty,
        );
        self.send_app(&payload).await
    }

    /// Sends a `CancelOrder (102)` message wrapped in SOFH.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    pub async fn cancel_order(
        &mut self,
        by: OrderLookupBy,
        order_id: u64,
        cl_ord_id: u64,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = encode_cancel_order(by, order_id, cl_ord_id);
        self.send_app(&payload).await
    }

    /// Sends a `ReplaceOrder (103)` message wrapped in SOFH.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    pub async fn replace_order(
        &mut self,
        by: OrderLookupBy,
        order_id: u64,
        cl_ord_id: u64,
        price: Ticks,
        qty: Lots,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = encode_replace_order(by, order_id, cl_ord_id, price, qty);
        self.send_app(&payload).await
    }

    /// Sends a `ReportReplayRequest (104)` message wrapped in SOFH.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    pub async fn report_replay_request(&mut self, from: u64) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = encode_report_replay_request(from);
        self.send_app(&payload).await
    }

    /// Sends a `PlaceTrigger (105)` message wrapped in SOFH.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    pub async fn place_trigger(&mut self, params: SbePlaceTrigger) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = encode_place_trigger(params);
        self.send_app(&payload).await
    }

    /// Sends a `CancelTrigger (106)` message wrapped in SOFH.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    pub async fn cancel_trigger(&mut self, cl_ord_id: u64) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = encode_cancel_trigger(cl_ord_id);
        self.send_app(&payload).await
    }

    /// Sends a `MassCancel (107)` message wrapped in SOFH (schema v4).
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    pub async fn mass_cancel(
        &mut self,
        scope: MassCancelScope,
        instrument: u32,
        side: MassCancelSide,
        triggers: bool,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = encode_mass_cancel(scope, instrument, side, triggers);
        self.send_app(&payload).await
    }

    /// Sends a FIXP `Sequence (8)` keepalive with the current `next_seq_no`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], or [`Error::SbeCodec`].
    pub async fn send_sequence_heartbeat(&mut self) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let msg = FixpMessage::Sequence {
            next_seq_no: self.next_seq_no,
        };
        let encoded = msg.encode()?;
        self.send_frame(&encoded).await
    }

    /// Sends a FIXP `Terminate (14)` frame to close the session gracefully.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], or [`Error::SbeCodec`].
    pub async fn terminate(&mut self, reason: &str) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let msg = FixpMessage::Terminate {
            session_id: self.session_id,
            code: 0,
            reason: reason.to_owned(),
        };
        let encoded = msg.encode()?;
        self.send_frame(&encoded).await
    }

    /// Reads and decodes the next SOFH-framed FIXP or SBE-OE message.
    ///
    /// Partial header and payload bytes and the last receive timestamp are
    /// tracked internally across calls, so cancelling this future (for example
    /// via `tokio::select!` or `tokio::time::timeout`) neither loses bytes nor
    /// resets the liveness window.
    ///
    /// Enforces the negotiated liveness limit (`3 * keepalive_ms`). If nothing
    /// arrives within that window, marks the session closed and returns
    /// [`Error::HeartbeatTimeout`]; every subsequent read or send also returns
    /// [`Error::HeartbeatTimeout`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`], [`Error::Io`],
    /// or [`Error::SbeCodec`].
    pub async fn next_message(&mut self) -> Result<SbeOeInbound> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let payload = read_frame_with_liveness(
            &mut self.stream,
            &mut self.read_buf,
            &mut self.last_rx,
            self.liveness_timeout,
            &mut self.heartbeat_timeout_ms,
            &mut self.closed,
            try_extract_sofh_frame,
        )
        .await?;
        let msg = decode_oe_inbound(&payload)?;
        if matches!(msg, SbeOeInbound::Fixp(FixpMessage::Terminate { .. })) {
            self.closed = true;
        }
        Ok(msg)
    }

    async fn send_app(&mut self, payload: &[u8]) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let next = self
            .next_seq_no
            .checked_add(1)
            .ok_or(Error::Overflow("fixp next_seq_no"))?;
        self.send_frame(payload).await?;
        self.next_seq_no = next;
        Ok(())
    }

    async fn send_frame(&mut self, payload: &[u8]) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        match send_sofh(&mut self.stream, payload).await {
            Ok(()) => Ok(()),
            Err(Error::Io(err)) => {
                if err.kind() != std::io::ErrorKind::TimedOut {
                    self.closed = true;
                }
                Err(Error::Io(err))
            }
            Err(err) => Err(err),
        }
    }
}

async fn send_sofh<S: AsyncWrite + Unpin>(stream: &mut S, payload: &[u8]) -> Result<()> {
    let framed = encode_sofh(payload)?;
    stream.write_all(&framed).await?;
    stream.flush().await?;
    Ok(())
}

fn try_extract_sofh_frame(buf: &mut BytesMut) -> Result<Option<Vec<u8>>> {
    let Some(hdr) = buf.get(..SOFH_HEADER_LEN) else {
        return Ok(None);
    };
    let len_arr: [u8; 4] = hdr
        .get(0..4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::SbeCodec("invalid sofh length bytes".to_owned()))?;
    let enc_arr: [u8; 2] = hdr
        .get(4..6)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::SbeCodec("invalid sofh encoding bytes".to_owned()))?;

    let total = usize::try_from(u32::from_be_bytes(len_arr))
        .map_err(|_| Error::Overflow("sofh total len"))?;
    let encoding = u16::from_be_bytes(enc_arr);
    if encoding != SOFH_ENCODING_SBE_LE {
        return Err(Error::SbeCodec(format!(
            "unexpected sofh encoding 0x{encoding:04X}"
        )));
    }
    if !(SOFH_HEADER_LEN..=SOFH_MAX_FRAME).contains(&total) {
        return Err(Error::SbeCodec(format!("invalid sofh length {total}")));
    }
    if buf.len() < total {
        return Ok(None);
    }
    let payload_len = total
        .checked_sub(SOFH_HEADER_LEN)
        .ok_or(Error::Overflow("sofh payload len"))?;
    buf.advance(SOFH_HEADER_LEN);
    let payload = buf.split_to(payload_len);
    Ok(Some(payload.to_vec()))
}

async fn read_sofh<S: AsyncRead + Unpin>(
    stream: &mut S,
    read_buf: &mut BytesMut,
) -> Result<Vec<u8>> {
    loop {
        if let Some(payload) = try_extract_sofh_frame(read_buf)? {
            return Ok(payload);
        }
        let n = stream.read_buf(read_buf).await?;
        if n == 0 {
            return Err(Error::ConnectionClosed);
        }
    }
}

fn unix_nanos_now() -> u64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

fn derive_session_id(account_id: u32, now_ns: u64) -> [u8; 16] {
    let mut out = [0u8; 16];
    let acc = account_id.to_be_bytes();
    let ts = now_ns.to_be_bytes();
    let pid = std::process::id().to_be_bytes();
    out[0] = acc[0];
    out[1] = acc[1];
    out[2] = acc[2];
    out[3] = acc[3];
    out[4] = pid[0];
    out[5] = pid[1];
    out[6] = (pid[2] & 0x0F) | 0x40; // UUID v4 marker
    out[7] = pid[3];
    out[8] = (ts[0] & 0x3F) | 0x80; // RFC 4122 variant
    out[9] = ts[1];
    out[10] = ts[2];
    out[11] = ts[3];
    out[12] = ts[4];
    out[13] = ts[5];
    out[14] = ts[6];
    out[15] = ts[7];
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sbe_oe_client_requests_encode_exact_block_lengths_and_round_trip() {
        let creds = encode_credentials(42, CodMode::On, "tok.sig").unwrap();
        let ch = SbeHeader::read_from(&creds).unwrap();
        assert_eq!(ch.template_id, 100);
        assert_eq!(ch.block_length, 5);
        assert_eq!(
            decode_oe_message(&creds).unwrap(),
            SbeOeMessage::Credentials {
                account: 42,
                cod: 1,
                secret: "tok.sig".to_owned(),
            }
        );

        let no = encode_new_order(
            1001,
            7,
            Side::Buy,
            Lots(25),
            OrderType::Limit,
            Ticks(50_000),
            Tif::Gtc,
            ExecInst {
                post_only: true,
                reduce_only: true,
                position_side: Some(PositionSide::Long),
            },
        );
        assert_eq!(no.len(), 8 + 48);
        let no_hdr = SbeHeader::read_from(&no).unwrap();
        assert_eq!(no_hdr.version, 6);
        assert_eq!(no_hdr.block_length, 48);
        assert_eq!(
            decode_oe_message(&no).unwrap(),
            SbeOeMessage::NewOrder {
                cl_ord_id: 1001,
                instrument: 7,
                side: 0,
                qty: Lots(25),
                ord_type: 0,
                price: Ticks(50_000),
                tif: 0,
                exec_inst: 0x07,
                display_qty: Lots(0),
            }
        );

        let no_ice = encode_new_order_with_display_qty(
            1002,
            7,
            Side::Buy,
            Lots(100),
            OrderType::Limit,
            Ticks(50_000),
            Tif::Gtc,
            ExecInst::NONE,
            Some(Lots(10)),
        );
        assert_eq!(no_ice.len(), 8 + 48);
        assert_eq!(
            decode_oe_message(&no_ice).unwrap(),
            SbeOeMessage::NewOrder {
                cl_ord_id: 1002,
                instrument: 7,
                side: 0,
                qty: Lots(100),
                ord_type: 0,
                price: Ticks(50_000),
                tif: 0,
                exec_inst: 0,
                display_qty: Lots(10),
            }
        );

        let co = encode_cancel_order(OrderLookupBy::OrderId, 900, 0);
        assert_eq!(co.len(), 8 + 17);
        assert_eq!(
            decode_oe_message(&co).unwrap(),
            SbeOeMessage::CancelOrder {
                by: 0,
                order_id: 900,
                cl_ord_id: 0,
            }
        );

        let ro = encode_replace_order(OrderLookupBy::ClOrdId, 0, 1001, Ticks(50_100), Lots(30));
        assert_eq!(ro.len(), 8 + 41);
        assert_eq!(
            decode_oe_message(&ro).unwrap(),
            SbeOeMessage::ReplaceOrder {
                by: 1,
                order_id: 0,
                cl_ord_id: 1001,
                price: Ticks(50_100),
                qty: Lots(30),
            }
        );

        let rr = encode_report_replay_request(12);
        assert_eq!(rr.len(), 8 + 8);
        assert_eq!(
            decode_oe_message(&rr).unwrap(),
            SbeOeMessage::ReportReplayRequest { from: 12 }
        );

        let pt = encode_place_trigger(SbePlaceTrigger {
            cl_ord_id: 2001,
            instrument: 7,
            side: Side::Sell,
            qty: Lots(10),
            source: TriggerSource::Mark,
            op: TriggerOp::AtOrBelow,
            level: Ticks(45_000),
            ord_type: OrderType::Market,
            price: Ticks(0),
            tif: Tif::Gtc,
            reduce_only: true,
            oco: 2002,
            position_side: Some(PositionSide::Short),
        });
        assert_eq!(pt.len(), 8 + 67);
        assert_eq!(
            decode_oe_message(&pt).unwrap(),
            SbeOeMessage::PlaceTrigger {
                cl_ord_id: 2001,
                instrument: 7,
                side: 1,
                qty: Lots(10),
                source: 1,
                op: 1,
                level: Ticks(45_000),
                ord_type: 1,
                price: Ticks(0),
                tif: 0,
                reduce_only: true,
                oco: 2002,
                position_side: Some(PositionSide::Short),
            }
        );

        let ct = encode_cancel_trigger(2001);
        assert_eq!(ct.len(), 8 + 8);
        assert_eq!(
            decode_oe_message(&ct).unwrap(),
            SbeOeMessage::CancelTrigger { cl_ord_id: 2001 }
        );

        let mc = encode_mass_cancel(MassCancelScope::Instrument, 7, MassCancelSide::Buy, true);
        assert_eq!(mc.len(), 8 + 7);
        let mc_hdr = SbeHeader::read_from(&mc).unwrap();
        assert_eq!(mc_hdr.template_id, 107);
        assert_eq!(mc_hdr.block_length, 7);
        assert_eq!(mc_hdr.version, 6);
        assert_eq!(
            decode_oe_message(&mc).unwrap(),
            SbeOeMessage::MassCancel {
                scope: 1,
                instrument: 7,
                side: 0,
                triggers: true,
            }
        );
    }

    #[test]
    fn sbe_oe_decodes_v3_new_order_and_v4_mass_cancel_report_and_reduce_only_cancel() {
        // Legacy v3 NewOrder (blockLength == 39) decodes with exec_inst == 0.
        let mut v3 = SbeWriter::with_header(SbeHeader {
            block_length: 39,
            template_id: 101,
            schema_id: SCHEMA_ID_APP,
            version: 3,
        });
        v3.write_u64(55);
        v3.write_u32(2);
        v3.write_u8(1);
        v3.write_u64(4);
        v3.write_u8(0);
        v3.write_ticks128(Ticks(12_345));
        v3.write_u8(0);
        let v3_bytes = v3.into_bytes();
        assert_eq!(v3_bytes.len(), 8 + 39);
        assert_eq!(
            decode_oe_message(&v3_bytes).unwrap(),
            SbeOeMessage::NewOrder {
                cl_ord_id: 55,
                instrument: 2,
                side: 1,
                qty: Lots(4),
                ord_type: 0,
                price: Ticks(12_345),
                tif: 0,
                exec_inst: 0,
                display_qty: Lots(0),
            }
        );

        // Legacy v5 NewOrder (blockLength == 40) decodes with display_qty == Lots(0).
        let mut v5 = SbeWriter::with_header(SbeHeader {
            block_length: 40,
            template_id: 101,
            schema_id: SCHEMA_ID_APP,
            version: 5,
        });
        v5.write_u64(56);
        v5.write_u32(2);
        v5.write_u8(0);
        v5.write_u64(10);
        v5.write_u8(0);
        v5.write_ticks128(Ticks(12_345));
        v5.write_u8(0);
        v5.write_u8(0x01);
        let v5_bytes = v5.into_bytes();
        assert_eq!(v5_bytes.len(), 8 + 40);
        assert_eq!(
            decode_oe_message(&v5_bytes).unwrap(),
            SbeOeMessage::NewOrder {
                cl_ord_id: 56,
                instrument: 2,
                side: 0,
                qty: Lots(10),
                ord_type: 0,
                price: Ticks(12_345),
                tif: 0,
                exec_inst: 0x01,
                display_qty: Lots(0),
            }
        );

        // Template 130: MassCancelReport (blockLength = 63)
        let mut mcw = SbeWriter::with_header(app_header(63, 130));
        mcw.write_u64(15); // acctSeq@0
        mcw.write_u64(30); // seq@8
        mcw.write_u32(2); // index@16
        mcw.write_u64(12_345); // t@20
        mcw.write_u32(5); // session@28
        mcw.write_u8(0); // replayed@32
        mcw.write_u64(88); // reqRef@33
        mcw.write_u32(5); // reqSession@41
        mcw.write_u8(1); // scope@45 (Instrument)
        mcw.write_u32(7); // instrument@46
        mcw.write_u8(2); // side@50 (Both)
        mcw.write_u8(1); // triggers@51 (true)
        mcw.write_u8(0); // outcome@52 (Applied)
        mcw.write_u32(4); // orders@53
        mcw.write_u32(2); // triggersCancelled@57
        mcw.write_u16(0); // reason@61
        let mc_bytes = mcw.into_bytes();
        assert_eq!(mc_bytes.len(), 8 + 63);
        match decode_oe_message(&mc_bytes).unwrap() {
            SbeOeMessage::MassCancelReport {
                rpt,
                req_ref,
                req_session,
                scope,
                instrument,
                side,
                triggers,
                outcome,
                orders,
                triggers_cancelled,
                reason,
            } => {
                assert_eq!(rpt.acct_seq, 15);
                assert_eq!(req_ref, 88);
                assert_eq!(req_session, 5);
                assert_eq!(scope, 1);
                assert_eq!(instrument, 7);
                assert_eq!(side, 2);
                assert!(triggers);
                assert_eq!(outcome, 0);
                assert_eq!(orders, 4);
                assert_eq!(triggers_cancelled, 2);
                assert_eq!(reason, 0);
            }
            other => panic!("expected MassCancelReport, got {other:?}"),
        }

        // Template 114: v4 OrderDone with cancelReason == 10 (ReduceOnly)
        let mut odw = SbeWriter::with_header(SbeHeader {
            block_length: 89,
            template_id: 114,
            schema_id: SCHEMA_ID_APP,
            version: 4,
        });
        odw.write_u64(16);
        odw.write_u64(31);
        odw.write_u32(0);
        odw.write_u64(12_346);
        odw.write_u32(5);
        odw.write_u8(0);
        odw.write_u64(501);
        odw.write_u64(1001);
        odw.write_u32(7);
        odw.write_u8(1);
        odw.write_u64(0);
        odw.write_quanta128(CashQuanta(0));
        odw.write_u64(0);
        odw.write_u8(3); // Cancelled
        odw.write_u8(1); // terminal
        odw.write_u8(10); // cancelReason = ReduceOnly
        let od_bytes = odw.into_bytes();
        assert_eq!(od_bytes.len(), 8 + 89);
        match decode_oe_message(&od_bytes).unwrap() {
            SbeOeMessage::OrderDone { cancel_reason, .. } => {
                assert_eq!(cancel_reason, 10);
                assert_eq!(
                    crate::types::CancelReason::from_sbe(cancel_reason),
                    Some(crate::types::CancelReason::ReduceOnly)
                );
            }
            other => panic!("expected OrderDone, got {other:?}"),
        }
    }

    #[test]
    fn sbe_oe_fill_and_session_info_decode_exact_offsets() {
        // Template 110: SessionInfo (blockLength = 30)
        let mut sw = SbeWriter::with_header(app_header(30, 110));
        sw.write_u32(5);
        sw.write_u32(42);
        sw.write_u8(1);
        sw.write_u32(6);
        sw.write_dec128(Dec128::from_parts(1, 3));
        let si_bytes = sw.into_bytes();
        assert_eq!(si_bytes.len(), 8 + 30);
        assert_eq!(
            decode_oe_message(&si_bytes).unwrap(),
            SbeOeMessage::SessionInfo {
                session: 5,
                account: 42,
                cod: 1,
                cash_decimals: 6,
                xyz_quantum: Dec128::from_parts(1, 3),
            }
        );

        // Template 113: v4 Fill (blockLength = 136)
        let mut fw = SbeWriter::with_header(SbeHeader {
            block_length: 136,
            template_id: 113,
            schema_id: SCHEMA_ID_APP,
            version: 4,
        });
        // RPT_HDR (33B)
        fw.write_u64(10); // acctSeq@0
        fw.write_u64(20); // seq@8
        fw.write_u32(1); // index@16
        fw.write_u64(999); // t@20
        fw.write_u32(5); // session@28
        fw.write_u8(0); // replayed@32
        // ORD_HDR tail (54B)
        fw.write_u64(500); // orderId@33
        fw.write_u64(1001); // clOrdId@41
        fw.write_u32(7); // instrument@49
        fw.write_u8(0); // side@53
        fw.write_u64(10); // cumQty@54
        fw.write_quanta128(CashQuanta(1_000_000)); // cumCash@62
        fw.write_u64(0); // leaves@78
        fw.write_u8(2); // status@86 (Filled)
        // Fill fields (49B)
        fw.write_u64(777); // tradeId@87
        fw.write_u8(1); // liquidity@95 (Taker)
        fw.write_ticks128(Ticks(10_000)); // price@96
        fw.write_u64(10); // qty@112
        fw.write_quanta128(CashQuanta(-500)); // fee@120
        let fill_bytes = fw.into_bytes();
        assert_eq!(fill_bytes.len(), 8 + 136);
        match decode_oe_message(&fill_bytes).unwrap() {
            SbeOeMessage::Fill {
                hdr,
                trade_id,
                liquidity,
                price,
                qty,
                fee,
                position_side,
            } => {
                assert_eq!(hdr.rpt.acct_seq, 10);
                assert_eq!(hdr.order_id, 500);
                assert_eq!(hdr.cum_cash, CashQuanta(1_000_000));
                assert_eq!(trade_id, 777);
                assert_eq!(liquidity, 1);
                assert_eq!(price, Ticks(10_000));
                assert_eq!(qty, Lots(10));
                assert_eq!(fee, CashQuanta(-500));
                assert_eq!(position_side, None);
            }
            other => panic!("expected Fill, got {other:?}"),
        }
    }

    fn write_test_rpt_hdr(w: &mut SbeWriter) {
        w.write_u64(10); // acctSeq@0
        w.write_u64(20); // seq@8
        w.write_u32(1); // index@16
        w.write_u64(999); // t@20
        w.write_u32(5); // session@28
        w.write_u8(0); // replayed@32
    }

    fn write_test_ord_hdr(w: &mut SbeWriter) {
        write_test_rpt_hdr(w);
        w.write_u64(500); // orderId@33
        w.write_u64(1001); // clOrdId@41
        w.write_u32(7); // instrument@49
        w.write_u8(0); // side@53
        w.write_u64(10); // cumQty@54
        w.write_quanta128(CashQuanta(1_000_000)); // cumCash@62
        w.write_u64(0); // leaves@78
        w.write_u8(0); // status@86
    }

    #[test]
    fn sbe_oe_v5_all_hedge_templates_and_v4_backward_compat() {
        // 111 OrderAccepted (v5 block 116 -> display_qty = Lots(0))
        let mut w = SbeWriter::with_header(SbeHeader {
            block_length: 116,
            template_id: 111,
            schema_id: SCHEMA_ID_APP,
            version: 5,
        });
        write_test_ord_hdr(&mut w);
        w.write_u64(42);
        w.write_u32(5);
        w.write_ticks128(Ticks(10_000));
        w.write_u8(1); // Long
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 116);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::OrderAccepted {
                position_side: Some(PositionSide::Long),
                display_qty: Lots(0),
                ..
            }
        ));

        // 111 OrderAccepted (v6 block 124 -> display_qty = Lots(2))
        let mut w6 = SbeWriter::with_header(app_header(124, 111));
        write_test_ord_hdr(&mut w6);
        w6.write_u64(42);
        w6.write_u32(5);
        w6.write_ticks128(Ticks(10_000));
        w6.write_u8(1); // Long
        w6.write_u64(2); // displayQty@116
        let bytes6 = w6.into_bytes();
        assert_eq!(bytes6.len(), 8 + 124);
        assert!(matches!(
            decode_oe_message(&bytes6).unwrap(),
            SbeOeMessage::OrderAccepted {
                position_side: Some(PositionSide::Long),
                display_qty: Lots(2),
                ..
            }
        ));

        // 112 OrderRejected v4 (block 103) + text
        let mut w4 = SbeWriter::with_header(SbeHeader {
            block_length: 103,
            template_id: 112,
            schema_id: SCHEMA_ID_APP,
            version: 4,
        });
        write_test_ord_hdr(&mut w4);
        w4.write_u64(43);
        w4.write_u32(5);
        w4.write_u16(12);
        w4.write_u16(13);
        w4.write_var_bytes(b"v4-text").unwrap();
        assert!(matches!(
            decode_oe_message(&w4.into_bytes()).unwrap(),
            SbeOeMessage::OrderRejected {
                position_side: None,
                ref text,
                ..
            } if text == "v4-text"
        ));

        // 112 OrderRejected v5 (block 104) + positionSide + text
        let mut w5 = SbeWriter::with_header(app_header(104, 112));
        write_test_ord_hdr(&mut w5);
        w5.write_u64(44);
        w5.write_u32(5);
        w5.write_u16(35); // PositionSide
        w5.write_u16(0);
        w5.write_u8(2); // Short
        w5.write_var_bytes(b"v5-text").unwrap();
        assert!(matches!(
            decode_oe_message(&w5.into_bytes()).unwrap(),
            SbeOeMessage::OrderRejected {
                reason: 35,
                position_side: Some(PositionSide::Short),
                ref text,
                ..
            } if text == "v5-text"
        ));

        // 113 Fill (v5 block 137)
        let mut w = SbeWriter::with_header(app_header(137, 113));
        write_test_ord_hdr(&mut w);
        w.write_u64(777);
        w.write_u8(1);
        w.write_ticks128(Ticks(10_000));
        w.write_u64(5);
        w.write_quanta128(CashQuanta(-100));
        w.write_u8(1); // Long
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 137);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::Fill {
                position_side: Some(PositionSide::Long),
                ..
            }
        ));

        // 114 OrderDone (v5 block 102: reqRef@89, reqSession@97, positionSide@101)
        let mut w = SbeWriter::with_header(app_header(102, 114));
        write_test_ord_hdr(&mut w);
        w.write_u8(1); // terminal
        w.write_u8(0); // cancelReason
        w.write_u64(999); // reqRef@89
        w.write_u32(7); // reqSession@97
        w.write_u8(2); // Short@101
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 102);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::OrderDone {
                req_ref: 999,
                req_session: 7,
                position_side: Some(PositionSide::Short),
                ..
            }
        ));

        // 115 OrderReplaced (v5 block 124)
        let mut w = SbeWriter::with_header(app_header(124, 115));
        write_test_ord_hdr(&mut w);
        w.write_u64(50);
        w.write_u32(5);
        w.write_ticks128(Ticks(10_100));
        w.write_u64(8);
        w.write_u8(1);
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 124);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::OrderReplaced {
                position_side: Some(PositionSide::Long),
                ..
            }
        ));

        // 116 ReplaceRejected (v5 block 104)
        let mut w = SbeWriter::with_header(app_header(104, 116));
        write_test_ord_hdr(&mut w);
        w.write_u64(51);
        w.write_u32(5);
        w.write_u16(35);
        w.write_u16(0);
        w.write_u8(2);
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 104);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::ReplaceRejected {
                position_side: Some(PositionSide::Short),
                ..
            }
        ));

        // 117 CancelRejected (v5 block 102)
        let mut w = SbeWriter::with_header(app_header(102, 117));
        write_test_ord_hdr(&mut w);
        w.write_u64(52);
        w.write_u32(5);
        w.write_u16(15);
        w.write_u8(1);
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 102);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::CancelRejected {
                position_side: Some(PositionSide::Long),
                ..
            }
        ));

        // 122 AdlClose (v5 block 72)
        let mut w = SbeWriter::with_header(app_header(72, 122));
        write_test_rpt_hdr(&mut w);
        w.write_u32(7);
        w.write_u8(1);
        w.write_u64(3);
        w.write_i64(-2);
        w.write_quanta128(CashQuanta(10_000));
        w.write_u8(1);
        w.write_u8(2);
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 72);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::AdlClose {
                position_side: Some(PositionSide::Short),
                ..
            }
        ));

        // 125 TriggerAccepted (v5 block 120)
        let mut w = SbeWriter::with_header(app_header(120, 125));
        write_test_rpt_hdr(&mut w);
        w.write_u64(60);
        w.write_u32(5);
        w.write_u64(800);
        w.write_u64(2001);
        w.write_u32(7);
        w.write_u8(1);
        w.write_u64(5);
        w.write_u8(1);
        w.write_u8(1);
        w.write_ticks128(Ticks(9_000));
        w.write_u8(1);
        w.write_ticks128(Ticks(0));
        w.write_u8(0);
        w.write_u8(1);
        w.write_u64(0);
        w.write_u8(1);
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 120);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::TriggerAccepted {
                position_side: Some(PositionSide::Long),
                ..
            }
        ));

        // 126 TriggerRejected with reason = 8 (PositionSide)
        let mut w = SbeWriter::with_header(app_header(54, 126));
        write_test_rpt_hdr(&mut w);
        w.write_u64(61);
        w.write_u32(5);
        w.write_u64(2002);
        w.write_u8(8);
        let bytes = w.into_bytes();
        assert_eq!(bytes.len(), 8 + 54);
        assert!(matches!(
            decode_oe_message(&bytes).unwrap(),
            SbeOeMessage::TriggerRejected { reason: 8, .. }
        ));
        assert_eq!(
            crate::types::TriggerReject::from_sbe(8),
            Some(crate::types::TriggerReject::PositionSide)
        );
    }

    fn encode_test_session_info() -> Vec<u8> {
        let mut w = SbeWriter::with_header(app_header(30, 110));
        w.write_u32(5);
        w.write_u32(42);
        w.write_u8(1);
        w.write_u32(6);
        w.write_dec128(Dec128::from_parts(1, 3));
        w.into_bytes()
    }

    fn encode_test_replay_complete(through: u64, latest: u64) -> Vec<u8> {
        let mut w = SbeWriter::with_header(app_header(16, 120));
        w.write_u64(through);
        w.write_u64(latest);
        w.into_bytes()
    }

    #[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]
    async fn run_oe_split_timeout_scenario(split_at: usize) {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let frame1 = encode_sofh(&encode_test_session_info()).unwrap();
        let frame2 = encode_sofh(&encode_test_replay_complete(10, 12)).unwrap();
        let release_rest = Arc::new(Notify::new());
        let server_release = Arc::clone(&release_rest);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut srv_buf = BytesMut::with_capacity(512);

            let neg_raw = read_sofh(&mut sock, &mut srv_buf).await.unwrap();
            let (session_id, req_ts) = match FixpMessage::decode(&neg_raw).unwrap() {
                FixpMessage::Negotiate {
                    session_id,
                    timestamp,
                    ..
                } => (session_id, timestamp),
                other => panic!("expected Negotiate, got {other:?}"),
            };
            let neg_resp = FixpMessage::NegotiationResponse {
                session_id,
                request_timestamp: req_ts,
                server_flow: FlowType::Idempotent.to_wire(),
                credentials: Vec::new(),
            };
            send_sofh(&mut sock, &neg_resp.encode().unwrap())
                .await
                .unwrap();

            let est_raw = read_sofh(&mut sock, &mut srv_buf).await.unwrap();
            let (est_ts, keepalive) = match FixpMessage::decode(&est_raw).unwrap() {
                FixpMessage::Establish {
                    timestamp,
                    keepalive_interval,
                    ..
                } => (timestamp, keepalive_interval),
                other => panic!("expected Establish, got {other:?}"),
            };
            let est_ack = FixpMessage::EstablishmentAck {
                session_id,
                request_timestamp: est_ts,
                keepalive_interval: keepalive,
                next_seq_no: 1,
            };
            send_sofh(&mut sock, &est_ack.encode().unwrap())
                .await
                .unwrap();

            sock.write_all(&frame1[..split_at]).await.unwrap();
            sock.flush().await.unwrap();

            server_release.notified().await;

            sock.write_all(&frame1[split_at..]).await.unwrap();
            sock.write_all(&frame2).await.unwrap();
            sock.flush().await.unwrap();
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 5_000)
            .await
            .unwrap();
        assert_eq!(client.keepalive_ms(), 5_000);

        let timed_out =
            tokio::time::timeout(Duration::from_millis(40), client.next_message()).await;
        assert!(timed_out.is_err(), "expected read timeout on partial frame");

        release_rest.notify_one();

        let msg1 = tokio::time::timeout(Duration::from_secs(2), client.next_message())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            msg1,
            SbeOeInbound::App(SbeOeMessage::SessionInfo {
                session: 5,
                account: 42,
                cod: 1,
                cash_decimals: 6,
                xyz_quantum: Dec128::from_parts(1, 3),
            })
        );

        let msg2 = tokio::time::timeout(Duration::from_secs(2), client.next_message())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            msg2,
            SbeOeInbound::App(SbeOeMessage::ReplayComplete {
                through: 10,
                latest: 12,
            })
        );

        server.await.unwrap();
    }

    #[tokio::test]
    async fn oe_client_resumes_after_timeout_mid_header() {
        run_oe_split_timeout_scenario(3).await;
    }

    #[tokio::test]
    async fn oe_client_resumes_after_timeout_mid_payload() {
        run_oe_split_timeout_scenario(20).await;
    }

    #[tokio::test]
    async fn oe_negotiation_reject_names_step_code_and_unknown_numeric_code() {
        use tokio::net::TcpListener;

        for (code, reason, expected) in [
            (0u8, "", "fixp Negotiate rejected (Credentials, code 0)"),
            (
                1u8,
                "flow mismatch",
                "fixp Negotiate rejected (FlowTypeNotSupported, code 1): flow mismatch",
            ),
            (99u8, "", "fixp Negotiate rejected (code 99)"),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let reason_owned = reason.to_owned();

            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut srv_buf = BytesMut::with_capacity(512);
                let neg_raw = read_sofh(&mut sock, &mut srv_buf).await.unwrap();
                let (session_id, req_ts) = match FixpMessage::decode(&neg_raw).unwrap() {
                    FixpMessage::Negotiate {
                        session_id,
                        timestamp,
                        ..
                    } => (session_id, timestamp),
                    other => panic!("expected Negotiate, got {other:?}"),
                };
                let rej = FixpMessage::NegotiationReject {
                    session_id,
                    request_timestamp: req_ts,
                    code,
                    reason: reason_owned,
                };
                send_sofh(&mut sock, &rej.encode().unwrap()).await.unwrap();
            });

            let stream = TcpStream::connect(addr).await.unwrap();
            let err = SbeOeClient::connect_stream(stream, 42, "bad-key", CodMode::On, 5_000)
                .await
                .unwrap_err();
            assert_eq!(err.to_string(), expected);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn oe_establishment_reject_names_step_code_and_unknown_numeric_code() {
        use tokio::net::TcpListener;

        for (code, reason, expected) in [
            (0u8, "", "fixp Establish rejected (Unnegotiated, code 0)"),
            (
                4u8,
                "expired",
                "fixp Establish rejected (Credentials, code 4): expired",
            ),
            (42u8, "custom", "fixp Establish rejected (code 42): custom"),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let reason_owned = reason.to_owned();

            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut srv_buf = BytesMut::with_capacity(512);
                let neg_raw = read_sofh(&mut sock, &mut srv_buf).await.unwrap();
                let (session_id, req_ts) = match FixpMessage::decode(&neg_raw).unwrap() {
                    FixpMessage::Negotiate {
                        session_id,
                        timestamp,
                        ..
                    } => (session_id, timestamp),
                    other => panic!("expected Negotiate, got {other:?}"),
                };
                let neg_resp = FixpMessage::NegotiationResponse {
                    session_id,
                    request_timestamp: req_ts,
                    server_flow: FlowType::Idempotent.to_wire(),
                    credentials: Vec::new(),
                };
                send_sofh(&mut sock, &neg_resp.encode().unwrap())
                    .await
                    .unwrap();

                let est_raw = read_sofh(&mut sock, &mut srv_buf).await.unwrap();
                let est_ts = match FixpMessage::decode(&est_raw).unwrap() {
                    FixpMessage::Establish { timestamp, .. } => timestamp,
                    other => panic!("expected Establish, got {other:?}"),
                };
                let rej = FixpMessage::EstablishmentReject {
                    session_id,
                    request_timestamp: est_ts,
                    code,
                    reason: reason_owned,
                };
                send_sofh(&mut sock, &rej.encode().unwrap()).await.unwrap();
            });

            let stream = TcpStream::connect(addr).await.unwrap();
            let err = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 5_000)
                .await
                .unwrap_err();
            assert_eq!(err.to_string(), expected);
            server.await.unwrap();
        }
    }

    #[allow(clippy::unwrap_used, clippy::panic)]
    async fn complete_test_oe_handshake(sock: &mut TcpStream) -> [u8; 16] {
        let mut srv_buf = BytesMut::with_capacity(512);
        let neg_raw = read_sofh(sock, &mut srv_buf).await.unwrap();
        let (session_id, req_ts) = match FixpMessage::decode(&neg_raw).unwrap() {
            FixpMessage::Negotiate {
                session_id,
                timestamp,
                ..
            } => (session_id, timestamp),
            other => panic!("expected Negotiate, got {other:?}"),
        };
        let neg_resp = FixpMessage::NegotiationResponse {
            session_id,
            request_timestamp: req_ts,
            server_flow: FlowType::Idempotent.to_wire(),
            credentials: Vec::new(),
        };
        send_sofh(sock, &neg_resp.encode().unwrap()).await.unwrap();

        let est_raw = read_sofh(sock, &mut srv_buf).await.unwrap();
        let (est_ts, keepalive) = match FixpMessage::decode(&est_raw).unwrap() {
            FixpMessage::Establish {
                timestamp,
                keepalive_interval,
                ..
            } => (timestamp, keepalive_interval),
            other => panic!("expected Establish, got {other:?}"),
        };
        let est_ack = FixpMessage::EstablishmentAck {
            session_id,
            request_timestamp: est_ts,
            keepalive_interval: keepalive,
            next_seq_no: 1,
        };
        send_sofh(sock, &est_ack.encode().unwrap()).await.unwrap();
        session_id
    }

    #[tokio::test]
    async fn oe_first_send_after_peer_close_returns_connection_closed() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = complete_test_oe_handshake(&mut sock).await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 5_000)
            .await
            .unwrap();

        let read_err = client.next_message().await.unwrap_err();
        assert!(matches!(read_err, Error::ConnectionClosed));

        let send_err = client
            .new_order(
                1001,
                1,
                Side::Buy,
                Lots(1),
                OrderType::Limit,
                Ticks(100),
                Tif::Gtc,
                ExecInst::NONE,
            )
            .await
            .unwrap_err();
        assert!(matches!(send_err, Error::ConnectionClosed));

        let hb_err = client.send_sequence_heartbeat().await.unwrap_err();
        assert!(matches!(hb_err, Error::ConnectionClosed));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn oe_first_send_after_server_terminate_returns_connection_closed() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let done = Arc::new(Notify::new());
        let server_done = Arc::clone(&done);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let session_id = complete_test_oe_handshake(&mut sock).await;
            let term = FixpMessage::Terminate {
                session_id,
                code: 0,
                reason: "run ended".to_owned(),
            };
            send_sofh(&mut sock, &term.encode().unwrap()).await.unwrap();

            // Keep socket open while client verifies no bytes are written.
            server_done.notified().await;
            let mut trailing = [0u8; 64];
            let n = sock.read(&mut trailing).await.unwrap();
            assert_eq!(
                n, 0,
                "closed client must not write to socket after terminate"
            );
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 5_000)
            .await
            .unwrap();

        let inbound = client.next_message().await.unwrap();
        assert!(matches!(
            inbound,
            SbeOeInbound::Fixp(FixpMessage::Terminate { .. })
        ));

        let send_err = client
            .new_order(
                1001,
                1,
                Side::Buy,
                Lots(1),
                OrderType::Limit,
                Ticks(100),
                Tif::Gtc,
                ExecInst::NONE,
            )
            .await
            .unwrap_err();
        assert!(matches!(send_err, Error::ConnectionClosed));

        let term_err = client.terminate("bye").await.unwrap_err();
        assert!(matches!(term_err, Error::ConnectionClosed));

        drop(client);
        done.notify_one();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oe_silent_network_cut_returns_heartbeat_timeout_on_read_and_send() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold_open = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold_open);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = complete_test_oe_handshake(&mut sock).await;

            // Stay silent while keeping the TCP connection open.
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 50)
            .await
            .unwrap();
        assert_eq!(client.keepalive_ms(), 50);
        assert_eq!(client.liveness_timeout(), Duration::from_millis(150));

        let read_err = tokio::time::timeout(Duration::from_secs(1), client.next_message())
            .await
            .expect("pending SBE-OE read must return within liveness limit")
            .unwrap_err();
        assert!(
            matches!(read_err, Error::HeartbeatTimeout { limit_ms: 150 }),
            "expected HeartbeatTimeout(150), got {read_err:?}"
        );

        let send_err = client
            .new_order(
                1001,
                1,
                Side::Buy,
                Lots(1),
                OrderType::Limit,
                Ticks(100),
                Tif::Gtc,
                ExecInst::NONE,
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
    async fn oe_quiet_healthy_session_with_sequence_heartbeats_stays_alive() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = complete_test_oe_handshake(&mut sock).await;

            // Send 5 FIXP Sequence heartbeats every 50ms (~250ms > 4 intervals and > 150ms limit).
            for seq in 1u64..=5 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let hb = FixpMessage::Sequence { next_seq_no: seq };
                send_sofh(&mut sock, &hb.encode().unwrap()).await.unwrap();
            }

            // Confirm the client can still send NewOrder after >4 intervals.
            let mut srv_buf = BytesMut::with_capacity(512);
            let raw = read_sofh(&mut sock, &mut srv_buf).await.unwrap();
            assert!(matches!(
                decode_oe_inbound(&raw).unwrap(),
                SbeOeInbound::App(SbeOeMessage::NewOrder {
                    cl_ord_id: 2001,
                    ..
                })
            ));
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 50)
            .await
            .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(150));

        for seq in 1u64..=5 {
            let msg = client.next_message().await.unwrap();
            assert_eq!(
                msg,
                SbeOeInbound::Fixp(FixpMessage::Sequence { next_seq_no: seq })
            );
        }

        client
            .new_order(
                2001,
                1,
                Side::Buy,
                Lots(1),
                OrderType::Limit,
                Ticks(100),
                Tif::Gtc,
                ExecInst::NONE,
            )
            .await
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oe_select_heartbeat_loop_detects_silent_cut() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold_open = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold_open);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = complete_test_oe_handshake(&mut sock).await;

            // Stay silent while keeping the TCP connection open.
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 40)
            .await
            .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(120));

        let limit = Duration::from_millis(120);
        let hb_interval = Duration::from_millis(40);
        let start = Instant::now();
        let mut hb_timer = tokio::time::interval(hb_interval);
        hb_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        hb_timer.tick().await;

        let mut sent_hbs = 0u32;
        let read_err = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                tokio::select! {
                    _ = hb_timer.tick() => {
                        client.send_sequence_heartbeat().await.unwrap();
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

        let send_err = client.send_sequence_heartbeat().await.unwrap_err();
        assert!(
            matches!(send_err, Error::HeartbeatTimeout { limit_ms: 120 }),
            "expected HeartbeatTimeout(120) on subsequent send, got {send_err:?}"
        );

        hold_open.notify_one();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oe_application_pause_longer_than_limit_does_not_close_live_session() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = complete_test_oe_handshake(&mut sock).await;

            // Keep sending FIXP Sequence heartbeats while the client pauses for > limit.
            for seq in 1u64..=7 {
                tokio::time::sleep(Duration::from_millis(40)).await;
                let hb = FixpMessage::Sequence { next_seq_no: seq };
                send_sofh(&mut sock, &hb.encode().unwrap()).await.unwrap();
            }

            // Confirm the client can still submit a NewOrder after the pause.
            let mut srv_buf = BytesMut::with_capacity(512);
            let raw = read_sofh(&mut sock, &mut srv_buf).await.unwrap();
            assert!(matches!(
                decode_oe_inbound(&raw).unwrap(),
                SbeOeInbound::App(SbeOeMessage::NewOrder {
                    cl_ord_id: 4002,
                    ..
                })
            ));
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeOeClient::connect_stream(stream, 42, "tok.test", CodMode::On, 40)
            .await
            .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(120));

        // Pause reading longer than the 120ms liveness limit while server stays live.
        tokio::time::sleep(Duration::from_millis(220)).await;

        let msg = client.next_message().await.unwrap();
        assert!(matches!(
            msg,
            SbeOeInbound::Fixp(FixpMessage::Sequence { .. })
        ));

        client
            .new_order(
                4002,
                1,
                Side::Buy,
                Lots(1),
                OrderType::Limit,
                Ticks(100),
                Tif::Gtc,
                ExecInst::NONE,
            )
            .await
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oe_connect_times_out_against_silent_tls_listener_and_closes_socket() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // Drain TLS ClientHello without replying; client must time out and close socket.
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
        let err = SbeOeClient::connect_with_timeout(
            "127.0.0.1",
            addr.port(),
            42,
            "tok.test",
            CodMode::On,
            5_000,
            timeout,
        )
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
    async fn oe_handshake_times_out_when_server_silent_during_negotiate_and_establish() {
        use tokio::net::TcpListener;

        // 1. Silent during Negotiate
        let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr1 = listener1.local_addr().unwrap();
        let server1 = tokio::spawn(async move {
            let (mut sock, _) = listener1.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            let _ = read_sofh(&mut sock, &mut buf).await.unwrap();
            // Stay silent; expect client to close socket.
            let mut tail = [0u8; 64];
            let n = sock.read(&mut tail).await.unwrap();
            assert_eq!(n, 0, "expected client to close socket on negotiate timeout");
        });

        let timeout = Duration::from_millis(180);
        let stream1 = TcpStream::connect(addr1).await.unwrap();
        let start = Instant::now();
        let err1 = SbeOeClient::connect_stream_with_deadline(
            stream1,
            42,
            "tok.test",
            CodMode::On,
            5_000,
            Instant::now() + timeout,
            timeout,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err1,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "fixp-negotiate",
                } if t == timeout
            ),
            "expected ConnectTimeout(fixp-negotiate), got {err1:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        tokio::time::timeout(Duration::from_secs(1), server1)
            .await
            .unwrap()
            .unwrap();

        // 2. Replies to Negotiate, then silent during Establish
        let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let server2 = tokio::spawn(async move {
            let (mut sock, _) = listener2.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            let neg_raw = read_sofh(&mut sock, &mut buf).await.unwrap();
            let FixpMessage::Negotiate {
                session_id,
                timestamp,
                ..
            } = FixpMessage::decode(&neg_raw).unwrap()
            else {
                panic!("expected Negotiate");
            };
            let neg_resp = FixpMessage::NegotiationResponse {
                session_id,
                request_timestamp: timestamp,
                server_flow: FlowType::Idempotent.to_wire(),
                credentials: Vec::new(),
            };
            send_sofh(&mut sock, &neg_resp.encode().unwrap())
                .await
                .unwrap();
            let _ = read_sofh(&mut sock, &mut buf).await.unwrap();
            // Stay silent; expect client to close socket.
            let mut tail = [0u8; 64];
            let n = sock.read(&mut tail).await.unwrap();
            assert_eq!(n, 0, "expected client to close socket on establish timeout");
        });

        let stream2 = TcpStream::connect(addr2).await.unwrap();
        let start = Instant::now();
        let err2 = SbeOeClient::connect_stream_with_deadline(
            stream2,
            42,
            "tok.test",
            CodMode::On,
            5_000,
            Instant::now() + timeout,
            timeout,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err2,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "fixp-establish",
                } if t == timeout
            ),
            "expected ConnectTimeout(fixp-establish), got {err2:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        tokio::time::timeout(Duration::from_secs(1), server2)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn oe_connect_with_timeout_preserves_liveness_after_handshake() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _ = complete_test_oe_handshake(&mut sock).await;
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let connect_timeout = Duration::from_millis(500);
        let mut client = SbeOeClient::connect_stream_with_deadline(
            stream,
            42,
            "tok.test",
            CodMode::On,
            50,
            Instant::now() + connect_timeout,
            connect_timeout,
        )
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
