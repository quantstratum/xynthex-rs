// SPDX-License-Identifier: MIT

//! SBE Market Data templates (`schemaId = 22617`, `version = 6`, templates
//! `1..=25`) and async [`SbeMdClient`] over TLS (`xynthex.quantstratum.com:9880`).

use std::fmt;
use std::time::Duration;

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::client::TlsStream;

use crate::error::{Error, Result};
use crate::sbe::codec::{
    MD_MAX_FRAME, MD_PREFIX_LEN, SBE_HEADER_LEN, SCHEMA_ID_APP, SCHEMA_VERSION_APP, SbeHeader,
    SbeReader, SbeWriter, encode_md_frame,
};
use crate::types::{
    DEFAULT_CONNECT_TIMEOUT, Dec128, Lots, Ticks, connect_tls_with_deadline,
    read_frame_with_liveness,
};

/// SBE Market Data subscription scope (`Subscribe.scope` / `Unsubscribe.scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SbeScope {
    /// `0`: Listed instruments only.
    Instruments = 0,
    /// `1`: All instruments, including future listings.
    All = 1,
    /// `2`: Reference data (index, forwards, fixings, settlements).
    Reference = 2,
    /// `3`: Instrument definitions and status only.
    Definitions = 3,
}

impl SbeScope {
    /// Decodes an [`SbeScope`] from its wire `u8`.
    #[must_use]
    pub const fn from_wire(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Instruments),
            1 => Some(Self::All),
            2 => Some(Self::Reference),
            3 => Some(Self::Definitions),
            _ => None,
        }
    }

    /// Returns the wire `u8` value.
    #[must_use]
    #[inline]
    pub const fn to_wire(self) -> u8 {
        self as u8
    }
}

/// One L2 price level inside SBE `BookSnapshot (10)` or `BookDelta (11)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SbeBookLevel {
    /// `0` = Buy/Bid, `1` = Sell/Ask.
    pub side: u8,
    /// Price in integer ticks.
    pub price: Ticks,
    /// Quantity in integer lots (`0` removes the level in a delta).
    pub qty: Lots,
}

/// One resting order inside SBE `BookOrders (25)` (schema version 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SbeBookOrder {
    /// `0` = Buy/Bid, `1` = Sell/Ask.
    pub side: u8,
    /// Price in integer ticks.
    pub price: Ticks,
    /// Exchange order ID.
    pub order_id: u64,
    /// Visible quantity in integer lots.
    pub qty: Lots,
}

/// Option forward entry inside `RefSnapshot (19)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SbeRefForward {
    /// Expiry logical timestamp.
    pub expiry: u64,
    /// Event timestamp.
    pub event_t: u64,
    /// Forward price (`Dec128`).
    pub value: Dec128,
}

/// Settlement fixing entry inside `RefSnapshot (19)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SbeRefFixing {
    /// Expiry logical timestamp.
    pub expiry: u64,
    /// Sample index `k`.
    pub k: u64,
    /// Fixing value (`Dec128`).
    pub value: Dec128,
}

/// Decoded `MdLogonAck (2)` handshake payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct MdLogonAck {
    /// Feed identifier.
    pub feed: u32,
    /// Protocol version.
    pub protocol_version: u32,
    /// Server heartbeat interval in milliseconds.
    pub heartbeat_ms: u32,
    /// Maximum price levels per `BookSnapshot` part.
    pub snapshot_part_levels: u32,
    /// Cash quantum decimal exponent (`cashDecimals`).
    pub cash_decimals: u32,
    /// Base asset quantum (`xyzQuantum`).
    pub xyz_quantum: Dec128,
}

/// All SBE Market Data templates (`1..=25`, Schema `22617`, Version `6`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SbeMdMessage {
    /// Template `1`: Client logon with Ed25519 token.
    MdLogon {
        /// Ed25519 bearer token.
        token: String,
    },
    /// Template `2`: Server logon acknowledgement.
    MdLogonAck(MdLogonAck),
    /// Template `3`: Server logon rejection.
    #[non_exhaustive]
    MdLogonReject {
        /// Numeric S1 reject code.
        reason: u16,
    },
    /// Template `4`: Client subscribe request.
    Subscribe {
        /// Client request ID.
        request_id: u32,
        /// Scope code (`0..=3`).
        scope: u8,
        /// Whether to receive `BookOrders (25)` per-level order queues (v6 `@5`).
        orders: bool,
        /// Instrument IDs (for `scope == 0`).
        instruments: Vec<u32>,
    },
    /// Template `5`: Client unsubscribe request.
    Unsubscribe {
        /// Client request ID.
        request_id: u32,
        /// Scope code (`0..=3`).
        scope: u8,
        /// Instrument IDs (for `scope == 0`).
        instruments: Vec<u32>,
    },
    /// Template `6`: Server subscription acknowledgement.
    #[non_exhaustive]
    SubscribeAck {
        /// Echoed request ID.
        request_id: u32,
    },
    /// Template `7`: Server subscription rejection.
    #[non_exhaustive]
    SubscribeReject {
        /// Echoed request ID.
        request_id: u32,
        /// Numeric S1 reason code.
        reason: u16,
        /// Offending instrument ID (or `0`).
        instrument: u32,
    },
    /// Template `8`: Instrument definition.
    #[non_exhaustive]
    InstrumentDefinition {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Definition sequence number.
        def_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Symbol ASCII string (up to 32 bytes).
        symbol: String,
        /// Product kind (`0` Spot, `1` Future, `2` Perpetual, `3` Option).
        kind: u8,
        /// Underlying currency (up to 8 bytes).
        underlying: String,
        /// Quote currency (up to 8 bytes).
        quote: String,
        /// Settlement currency (up to 8 bytes).
        settlement: String,
        /// Contract size (`Dec128`).
        contract_size: Dec128,
        /// Tick size (`Dec128`).
        tick: Dec128,
        /// Lot size (`Dec128`).
        lot: Dec128,
        /// Minimum order quantity in lots.
        min_qty: Lots,
        /// Maximum order quantity in lots.
        max_qty: Lots,
        /// Fee schedule ID.
        fee_schedule: u32,
        /// Expiry timestamp (`0` if undated).
        expiry: u64,
        /// Listing timestamp.
        listing_time: u64,
        /// Option strike (`Dec128`).
        strike: Dec128,
        /// Option right (`0` None, `1` Call, `2` Put).
        put_call: u8,
        /// Instrument status (`0` Active, `1` Halted, `2` Settling, `3` Expired).
        status: u8,
    },
    /// Template `9`: Instrument status update.
    #[non_exhaustive]
    InstrumentStatus {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Definition sequence number.
        def_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// New status code.
        status: u8,
    },
    /// Template `10`: Chunked L2 order book snapshot.
    #[non_exhaustive]
    BookSnapshot {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Instrument sequence number.
        inst_seq: u64,
        /// Part index (`0`-based).
        part: u32,
        /// Non-zero on the final part of the snapshot.
        last_part: bool,
        /// L2 levels in this part.
        levels: Vec<SbeBookLevel>,
    },
    /// Template `11`: Incremental L2 order book delta.
    #[non_exhaustive]
    BookDelta {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Instrument sequence number.
        inst_seq: u64,
        /// Part index.
        part: u32,
        /// Non-zero on the final part.
        last_part: bool,
        /// L2 level deltas.
        levels: Vec<SbeBookLevel>,
    },
    /// Template `12`: Public trade print.
    #[non_exhaustive]
    Trade {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Instrument sequence number.
        inst_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Trade ID.
        trade_id: u64,
        /// Trade price in ticks.
        price: Ticks,
        /// Trade quantity in lots.
        qty: Lots,
        /// Taker side (`0` Buy, `1` Sell).
        taker_side: u8,
    },
    /// Template `13`: Mark price update.
    #[non_exhaustive]
    Mark {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Instrument sequence number.
        inst_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Mark price (`Dec128`).
        value: Dec128,
        /// Open interest in lots when `hasOpenInterest != 0`.
        open_interest: Option<Lots>,
    },
    /// Template `14`: Perpetual funding rate update.
    #[non_exhaustive]
    FundingRate {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Instrument sequence number.
        inst_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Funding rate (`Dec128`).
        rate: Dec128,
        /// Premium component (`Dec128`).
        premium: Dec128,
        /// Interest component (`Dec128`).
        interest: Dec128,
        /// Mark price used (`Dec128`).
        mark: Dec128,
    },
    /// Template `15`: Underlying index value.
    #[non_exhaustive]
    IndexValue {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Reference sequence number.
        ref_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Index value (`Dec128`).
        value: Dec128,
        /// Whether the index is stale.
        stale: bool,
    },
    /// Template `16`: Option forward price.
    #[non_exhaustive]
    OptionForward {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Reference sequence number.
        ref_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Expiry timestamp.
        expiry: u64,
        /// Forward price (`Dec128`).
        value: Dec128,
    },
    /// Template `17`: Settlement fixing sample.
    #[non_exhaustive]
    Fixing {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Reference sequence number.
        ref_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Expiry timestamp.
        expiry: u64,
        /// Sample index `k`.
        k: u64,
        /// Fixing value (`Dec128`).
        value: Dec128,
    },
    /// Template `18`: Final expiry settlement price.
    #[non_exhaustive]
    Settlement {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Reference sequence number.
        ref_seq: u64,
        /// Event timestamp.
        event_t: u64,
        /// Expiry timestamp.
        expiry: u64,
        /// Settlement price (`Dec128`).
        price: Dec128,
    },
    /// Template `19`: Reference data snapshot.
    #[non_exhaustive]
    RefSnapshot {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Reference sequence number.
        ref_seq: u64,
        /// Index event timestamp.
        index_event_t: u64,
        /// Index value (`Dec128`).
        index_value: Dec128,
        /// Whether index is stale.
        index_stale: bool,
        /// Whether an index value is present.
        has_index: bool,
        /// Option forward entries.
        forwards: Vec<SbeRefForward>,
        /// Settlement fixing entries.
        fixings: Vec<SbeRefFixing>,
    },
    /// Template `20`: Release batch boundary.
    #[non_exhaustive]
    ReleaseEnd {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
    },
    /// Template `21`: Market data heartbeat.
    #[non_exhaustive]
    Heartbeat {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
    },
    /// Template `22`: Exchange run status.
    #[non_exhaustive]
    RunStatus {
        /// Pacing factor `k` (`Dec128`).
        k: Dec128,
        /// Wall-clock lag in nanoseconds.
        lag_ns: u64,
        /// Late tick count.
        late_count: u64,
        /// Whether the run is sealed.
        sealed: bool,
    },
    /// Template `23`: Exchange run ended.
    #[non_exhaustive]
    RunEnded {
        /// Final feed sequence number.
        feed_seq: u64,
    },
    /// Template `24`: End of initial instrument definitions snapshot.
    #[non_exhaustive]
    DefinitionsEnd {
        /// Echoed request ID.
        request_id: u32,
        /// Definition sequence number.
        def_seq: u64,
    },
    /// Template `25`: Per-level order queue snapshot or update (v6).
    #[non_exhaustive]
    BookOrders {
        /// Feed sequence number.
        feed_seq: u64,
        /// Release timestamp.
        release_t: u64,
        /// Numeric instrument ID.
        instrument: u32,
        /// Instrument sequence number.
        inst_seq: u64,
        /// Part index (`0`-based).
        part: u32,
        /// Non-zero on the final part of the batch.
        last_part: bool,
        /// Resting orders in this part, in FIFO priority order per level.
        orders: Vec<SbeBookOrder>,
    },
}

/// Encodes `MdLogon (1)` into raw SBE bytes (without 4B LE length prefix).
///
/// # Errors
///
/// Returns [`Error::Overflow`] if `token.len() > u16::MAX`.
pub fn encode_md_logon(token: &str) -> Result<Vec<u8>> {
    let mut w = SbeWriter::with_header(app_header(0, 1));
    w.write_var_bytes(token.as_bytes())?;
    Ok(w.into_bytes())
}

/// Encodes `Subscribe (4)` (v6, block 6) with `orders = false` into raw SBE bytes
/// (without 4B LE length prefix).
///
/// Use [`encode_subscribe_with_orders`] to request per-level `BookOrders (25)` queues.
///
/// # Errors
///
/// Returns [`Error::Overflow`] if `instruments.len() > u16::MAX`.
pub fn encode_subscribe(request_id: u32, scope: SbeScope, instruments: &[u32]) -> Result<Vec<u8>> {
    encode_subscribe_with_orders(request_id, scope, instruments, false)
}

/// Encodes `Subscribe (4)` (v6, block 6) with an explicit `orders` flag into raw SBE bytes
/// (without 4B LE length prefix).
///
/// When `orders` is `true`, sets `Subscribe.orders = 1` at offset 5 so the server follows
/// each `BookSnapshot (10)` and `BookDelta (11)` with `BookOrders (25)`.
///
/// # Errors
///
/// Returns [`Error::Overflow`] if `instruments.len() > u16::MAX`.
pub fn encode_subscribe_with_orders(
    request_id: u32,
    scope: SbeScope,
    instruments: &[u32],
    orders: bool,
) -> Result<Vec<u8>> {
    let mut w = SbeWriter::with_header(app_header(6, 4));
    w.write_u32(request_id);
    w.write_u8(scope.to_wire());
    w.write_u8(u8::from(orders));
    w.write_group_header(4, instruments.len())?;
    for &inst in instruments {
        w.write_u32(inst);
    }
    Ok(w.into_bytes())
}

/// Encodes `Unsubscribe (5)` (block 5) into raw SBE bytes (without 4B LE length prefix).
///
/// # Errors
///
/// Returns [`Error::Overflow`] if `instruments.len() > u16::MAX`.
pub fn encode_unsubscribe(
    request_id: u32,
    scope: SbeScope,
    instruments: &[u32],
) -> Result<Vec<u8>> {
    let mut w = SbeWriter::with_header(app_header(5, 5));
    w.write_u32(request_id);
    w.write_u8(scope.to_wire());
    w.write_group_header(4, instruments.len())?;
    for &inst in instruments {
        w.write_u32(inst);
    }
    Ok(w.into_bytes())
}

/// Decodes any SBE Market Data template (`1..=25`, Schema `22617`) from raw SBE bytes.
///
/// # Errors
///
/// Returns [`Error::SbeCodec`] if `schemaId != 22617`, the template ID is unknown,
/// or the buffer is truncated.
#[allow(clippy::too_many_lines)]
pub fn decode_md_message(payload: &[u8]) -> Result<SbeMdMessage> {
    let hdr = SbeHeader::read_from(payload)?;
    if hdr.schema_id != SCHEMA_ID_APP {
        return Err(Error::SbeCodec(format!(
            "invalid sbe-md schema id: expected {SCHEMA_ID_APP}, got {}",
            hdr.schema_id
        )));
    }
    let block_end = SBE_HEADER_LEN
        .checked_add(usize::from(hdr.block_length))
        .ok_or(Error::Overflow("sbe-md block end"))?;
    let mut r = SbeReader::new(payload);
    r.seek(SBE_HEADER_LEN)?;

    match hdr.template_id {
        1 => {
            r.seek(block_end)?;
            let token = r.read_var_string()?;
            Ok(SbeMdMessage::MdLogon { token })
        }
        2 => {
            let feed = r.read_u32()?;
            let protocol_version = r.read_u32()?;
            let heartbeat_ms = r.read_u32()?;
            let snapshot_part_levels = r.read_u32()?;
            let cash_decimals = r.read_u32()?;
            let xyz_quantum = r.read_dec128()?;
            Ok(SbeMdMessage::MdLogonAck(MdLogonAck {
                feed,
                protocol_version,
                heartbeat_ms,
                snapshot_part_levels,
                cash_decimals,
                xyz_quantum,
            }))
        }
        3 => {
            let reason = r.read_u16()?;
            Ok(SbeMdMessage::MdLogonReject { reason })
        }
        4 | 5 => {
            let request_id = r.read_u32()?;
            let scope = r.read_u8()?;
            let orders = if hdr.template_id == 4 && hdr.version >= 6 && hdr.block_length >= 6 {
                r.read_u8()? != 0
            } else {
                false
            };
            r.seek(block_end)?;
            let (grp_block, count) = r.read_group_header()?;
            let mut instruments = Vec::with_capacity(usize::from(count));
            for _ in 0..count {
                let entry_start = r.position();
                let inst = r.read_u32()?;
                instruments.push(inst);
                let next = entry_start
                    .checked_add(usize::from(grp_block))
                    .ok_or(Error::Overflow("sub group offset"))?;
                r.seek(next)?;
            }
            if hdr.template_id == 4 {
                Ok(SbeMdMessage::Subscribe {
                    request_id,
                    scope,
                    orders,
                    instruments,
                })
            } else {
                Ok(SbeMdMessage::Unsubscribe {
                    request_id,
                    scope,
                    instruments,
                })
            }
        }
        6 => {
            let request_id = r.read_u32()?;
            Ok(SbeMdMessage::SubscribeAck { request_id })
        }
        7 => {
            let request_id = r.read_u32()?;
            let reason = r.read_u16()?;
            let instrument = r.read_u32()?;
            Ok(SbeMdMessage::SubscribeReject {
                request_id,
                reason,
                instrument,
            })
        }
        8 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let def_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let instrument = r.read_u32()?;
            let symbol = r.read_fixed_ascii(32)?;
            let kind = r.read_u8()?;
            let underlying = r.read_fixed_ascii(8)?;
            let quote = r.read_fixed_ascii(8)?;
            let settlement = r.read_fixed_ascii(8)?;
            let contract_size = r.read_dec128()?;
            let tick = r.read_dec128()?;
            let lot = r.read_dec128()?;
            let min_qty = Lots(r.read_u64()?);
            let max_qty = Lots(r.read_u64()?);
            let fee_schedule = r.read_u32()?;
            let expiry = r.read_u64()?;
            let listing_time = r.read_u64()?;
            let strike = r.read_dec128()?;
            let put_call = r.read_u8()?;
            let status = r.read_u8()?;
            Ok(SbeMdMessage::InstrumentDefinition {
                feed_seq,
                release_t,
                def_seq,
                event_t,
                instrument,
                symbol,
                kind,
                underlying,
                quote,
                settlement,
                contract_size,
                tick,
                lot,
                min_qty,
                max_qty,
                fee_schedule,
                expiry,
                listing_time,
                strike,
                put_call,
                status,
            })
        }
        9 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let def_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let instrument = r.read_u32()?;
            let status = r.read_u8()?;
            Ok(SbeMdMessage::InstrumentStatus {
                feed_seq,
                release_t,
                def_seq,
                event_t,
                instrument,
                status,
            })
        }
        10 | 11 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let instrument = r.read_u32()?;
            let inst_seq = r.read_u64()?;
            let part = r.read_u32()?;
            let last_part = r.read_u8()? != 0;
            r.seek(block_end)?;
            let (grp_block, count) = r.read_group_header()?;
            let mut levels = Vec::with_capacity(usize::from(count));
            for _ in 0..count {
                let entry_start = r.position();
                let side = r.read_u8()?;
                let price = r.read_ticks128()?;
                let qty = Lots(r.read_u64()?);
                levels.push(SbeBookLevel { side, price, qty });
                let next = entry_start
                    .checked_add(usize::from(grp_block))
                    .ok_or(Error::Overflow("book level offset"))?;
                r.seek(next)?;
            }
            if hdr.template_id == 10 {
                Ok(SbeMdMessage::BookSnapshot {
                    feed_seq,
                    release_t,
                    instrument,
                    inst_seq,
                    part,
                    last_part,
                    levels,
                })
            } else {
                Ok(SbeMdMessage::BookDelta {
                    feed_seq,
                    release_t,
                    instrument,
                    inst_seq,
                    part,
                    last_part,
                    levels,
                })
            }
        }
        12 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let instrument = r.read_u32()?;
            let inst_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let trade_id = r.read_u64()?;
            let price = r.read_ticks128()?;
            let qty = Lots(r.read_u64()?);
            let taker_side = r.read_u8()?;
            Ok(SbeMdMessage::Trade {
                feed_seq,
                release_t,
                instrument,
                inst_seq,
                event_t,
                trade_id,
                price,
                qty,
                taker_side,
            })
        }
        13 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let instrument = r.read_u32()?;
            let inst_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let value = r.read_dec128()?;
            let open_interest = if hdr.block_length >= 62 {
                let has_oi = r.read_u8()? != 0;
                let oi = r.read_u64()?;
                has_oi.then_some(Lots(oi))
            } else {
                None
            };
            Ok(SbeMdMessage::Mark {
                feed_seq,
                release_t,
                instrument,
                inst_seq,
                event_t,
                value,
                open_interest,
            })
        }
        14 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let instrument = r.read_u32()?;
            let inst_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let rate = r.read_dec128()?;
            let premium = r.read_dec128()?;
            let interest = r.read_dec128()?;
            let mark = r.read_dec128()?;
            Ok(SbeMdMessage::FundingRate {
                feed_seq,
                release_t,
                instrument,
                inst_seq,
                event_t,
                rate,
                premium,
                interest,
                mark,
            })
        }
        15 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let ref_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let value = r.read_dec128()?;
            let stale = r.read_u8()? != 0;
            Ok(SbeMdMessage::IndexValue {
                feed_seq,
                release_t,
                ref_seq,
                event_t,
                value,
                stale,
            })
        }
        16 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let ref_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let expiry = r.read_u64()?;
            let value = r.read_dec128()?;
            Ok(SbeMdMessage::OptionForward {
                feed_seq,
                release_t,
                ref_seq,
                event_t,
                expiry,
                value,
            })
        }
        17 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let ref_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let expiry = r.read_u64()?;
            let k = r.read_u64()?;
            let value = r.read_dec128()?;
            Ok(SbeMdMessage::Fixing {
                feed_seq,
                release_t,
                ref_seq,
                event_t,
                expiry,
                k,
                value,
            })
        }
        18 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let ref_seq = r.read_u64()?;
            let event_t = r.read_u64()?;
            let expiry = r.read_u64()?;
            let price = r.read_dec128()?;
            Ok(SbeMdMessage::Settlement {
                feed_seq,
                release_t,
                ref_seq,
                event_t,
                expiry,
                price,
            })
        }
        19 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let ref_seq = r.read_u64()?;
            let index_event_t = r.read_u64()?;
            let index_value = r.read_dec128()?;
            let index_stale = r.read_u8()? != 0;
            let has_index = r.read_u8()? != 0;
            r.seek(block_end)?;

            let (fwd_block, fwd_count) = r.read_group_header()?;
            let mut forwards = Vec::with_capacity(usize::from(fwd_count));
            for _ in 0..fwd_count {
                let start = r.position();
                let expiry = r.read_u64()?;
                let event_t = r.read_u64()?;
                let value = r.read_dec128()?;
                forwards.push(SbeRefForward {
                    expiry,
                    event_t,
                    value,
                });
                let next = start
                    .checked_add(usize::from(fwd_block))
                    .ok_or(Error::Overflow("ref forward offset"))?;
                r.seek(next)?;
            }

            let (fix_block, fix_count) = r.read_group_header()?;
            let mut fixings = Vec::with_capacity(usize::from(fix_count));
            for _ in 0..fix_count {
                let start = r.position();
                let expiry = r.read_u64()?;
                let k = r.read_u64()?;
                let value = r.read_dec128()?;
                fixings.push(SbeRefFixing { expiry, k, value });
                let next = start
                    .checked_add(usize::from(fix_block))
                    .ok_or(Error::Overflow("ref fixing offset"))?;
                r.seek(next)?;
            }

            Ok(SbeMdMessage::RefSnapshot {
                feed_seq,
                release_t,
                ref_seq,
                index_event_t,
                index_value,
                index_stale,
                has_index,
                forwards,
                fixings,
            })
        }
        20 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            Ok(SbeMdMessage::ReleaseEnd {
                feed_seq,
                release_t,
            })
        }
        21 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            Ok(SbeMdMessage::Heartbeat {
                feed_seq,
                release_t,
            })
        }
        22 => {
            let k = r.read_dec128()?;
            let lag_ns = r.read_u64()?;
            let late_count = r.read_u64()?;
            let sealed = r.read_u8()? != 0;
            Ok(SbeMdMessage::RunStatus {
                k,
                lag_ns,
                late_count,
                sealed,
            })
        }
        23 => {
            let feed_seq = r.read_u64()?;
            Ok(SbeMdMessage::RunEnded { feed_seq })
        }
        24 => {
            let request_id = r.read_u32()?;
            let def_seq = r.read_u64()?;
            Ok(SbeMdMessage::DefinitionsEnd {
                request_id,
                def_seq,
            })
        }
        25 => {
            let feed_seq = r.read_u64()?;
            let release_t = r.read_u64()?;
            let instrument = r.read_u32()?;
            let inst_seq = r.read_u64()?;
            let part = r.read_u32()?;
            let last_part = r.read_u8()? != 0;
            r.seek(block_end)?;
            let (grp_block, count) = r.read_group_header()?;
            let mut orders = Vec::with_capacity(usize::from(count));
            for _ in 0..count {
                let entry_start = r.position();
                let side = r.read_u8()?;
                let price = r.read_ticks128()?;
                let order_id = r.read_u64()?;
                let qty = Lots(r.read_u64()?);
                orders.push(SbeBookOrder {
                    side,
                    price,
                    order_id,
                    qty,
                });
                let next = entry_start
                    .checked_add(usize::from(grp_block))
                    .ok_or(Error::Overflow("book order offset"))?;
                r.seek(next)?;
            }
            Ok(SbeMdMessage::BookOrders {
                feed_seq,
                release_t,
                instrument,
                inst_seq,
                part,
                last_part,
                orders,
            })
        }
        other => Err(Error::SbeCodec(format!(
            "unknown sbe-md template id: {other}"
        ))),
    }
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

/// Default SBE Market Data heartbeat interval in milliseconds used if `MdLogonAck.heartbeat_ms` is `0`.
pub const DEFAULT_SBE_MD_HEARTBEAT_MS: u64 = 5_000;

const SBE_MD_LIVENESS_MULTIPLIER: u64 = 3;

const fn md_liveness_timeout(heartbeat_ms: u32) -> Duration {
    let base = if heartbeat_ms > 0 {
        heartbeat_ms as u64
    } else {
        DEFAULT_SBE_MD_HEARTBEAT_MS
    };
    Duration::from_millis(base.saturating_mul(SBE_MD_LIVENESS_MULTIPLIER))
}

/// Async SBE Market Data client over TLS (`xynthex.quantstratum.com:9880`).
pub struct SbeMdClient<S = TlsStream<TcpStream>> {
    stream: S,
    read_buf: BytesMut,
    logon_ack: MdLogonAck,
    liveness_timeout: Duration,
    last_rx: Instant,
    heartbeat_timeout_ms: Option<u64>,
    closed: bool,
}

impl<S> fmt::Debug for SbeMdClient<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SbeMdClient")
            .field("logon_ack", &self.logon_ack)
            .field("liveness_timeout", &self.liveness_timeout)
            .field("heartbeat_timeout_ms", &self.heartbeat_timeout_ms)
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl SbeMdClient<TlsStream<TcpStream>> {
    /// Connects over TLS to `host:port`, sends `MdLogon (1)` with `token`, and waits
    /// for `MdLogonAck (2)`.
    ///
    /// Enforces [`DEFAULT_CONNECT_TIMEOUT`] (10 seconds) across the entire TCP connect,
    /// TLS handshake, and `MdLogon -> MdLogonAck` exchange. Use
    /// [`Self::connect_with_timeout`] to configure a custom deadline.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectTimeout`] if the connection or logon exceeds
    /// [`DEFAULT_CONNECT_TIMEOUT`], or [`Error::Io`], [`Error::Tls`], [`Error::SbeCodec`],
    /// [`Error::SbeMdReject`], or [`Error::ConnectionClosed`].
    pub async fn connect(host: &str, port: u16, token: &str) -> Result<Self> {
        Self::connect_with_timeout(host, port, token, DEFAULT_CONNECT_TIMEOUT).await
    }

    /// Connects over TLS to `host:port`, sends `MdLogon (1)` with `token`, and waits
    /// for `MdLogonAck (2)`, enforcing a single overall `timeout` across TCP connect,
    /// TLS handshake, and market-data logon.
    ///
    /// On timeout, the underlying socket is dropped immediately and [`Error::ConnectTimeout`]
    /// is returned.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `timeout` is zero, [`Error::ConnectTimeout`] if
    /// the connection or logon does not complete within `timeout`, or [`Error::Io`],
    /// [`Error::Tls`], [`Error::SbeCodec`], [`Error::SbeMdReject`], or
    /// [`Error::ConnectionClosed`].
    pub async fn connect_with_timeout(
        host: &str,
        port: u16,
        token: &str,
        timeout: Duration,
    ) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::InvalidConfig(
                "connect timeout must be greater than zero".to_owned(),
            ));
        }
        let deadline = Instant::now() + timeout;
        let stream = connect_tls_with_deadline(host, port, deadline, timeout).await?;
        Self::connect_stream_with_deadline(stream, token, deadline, timeout).await
    }
}

impl<S> SbeMdClient<S> {
    /// Returns the [`MdLogonAck`] received during logon.
    #[must_use]
    pub const fn logon_ack(&self) -> MdLogonAck {
        self.logon_ack
    }

    /// Returns the silent-cut liveness limit (`3 * logon_ack.heartbeat_ms`, defaulting
    /// to `15_000 ms` when `heartbeat_ms` is `0`).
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

impl<S: AsyncRead + AsyncWrite + Unpin> SbeMdClient<S> {
    #[cfg(test)]
    async fn connect_stream(stream: S, token: &str) -> Result<Self> {
        let timeout = DEFAULT_CONNECT_TIMEOUT;
        let deadline = Instant::now() + timeout;
        Self::connect_stream_with_deadline(stream, token, deadline, timeout).await
    }

    async fn connect_stream_with_deadline(
        mut stream: S,
        token: &str,
        deadline: Instant,
        timeout: Duration,
    ) -> Result<Self> {
        let logon = encode_md_logon(token)?;
        let framed = encode_md_frame(&logon)?;
        let mut read_buf = BytesMut::with_capacity(8192);
        let reply = tokio::time::timeout_at(deadline, async {
            stream.write_all(&framed).await?;
            stream.flush().await?;
            read_md_frame(&mut stream, &mut read_buf).await
        })
        .await
        .map_err(|_| Error::ConnectTimeout {
            timeout,
            stage: "sbe-md-logon",
        })??;

        match decode_md_message(&reply)? {
            SbeMdMessage::MdLogonAck(ack) => Ok(Self {
                stream,
                read_buf,
                logon_ack: ack,
                liveness_timeout: md_liveness_timeout(ack.heartbeat_ms),
                last_rx: Instant::now(),
                heartbeat_timeout_ms: None,
                closed: false,
            }),
            SbeMdMessage::MdLogonReject { reason } => Err(Error::SbeMdReject { reason }),
            other => Err(Error::SbeCodec(format!(
                "expected MdLogonAck after MdLogon, got {other:?}"
            ))),
        }
    }

    /// Sends a `Subscribe (4)` frame with `orders = false`.
    ///
    /// Use [`Self::subscribe_with_orders`] to opt in to `BookOrders (25)` per-level order queues.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionClosed`], [`Error::Io`], [`Error::SbeCodec`],
    /// or [`Error::Overflow`].
    pub async fn subscribe(
        &mut self,
        request_id: u32,
        scope: SbeScope,
        instruments: &[u32],
    ) -> Result<()> {
        self.subscribe_with_orders(request_id, scope, instruments, false)
            .await
    }

    /// Sends a `Subscribe (4)` frame with an explicit `orders` flag.
    ///
    /// When `orders` is `true`, sets `Subscribe.orders = 1` (schema version 6) so the
    /// server publishes `BookOrders (25)` after each `BookSnapshot (10)` and `BookDelta (11)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`], [`Error::Io`],
    /// [`Error::SbeCodec`], or [`Error::Overflow`].
    pub async fn subscribe_with_orders(
        &mut self,
        request_id: u32,
        scope: SbeScope,
        instruments: &[u32],
        orders: bool,
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let raw = encode_subscribe_with_orders(request_id, scope, instruments, orders)?;
        self.send_framed(&raw).await
    }

    /// Sends an `Unsubscribe (5)` frame.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`], [`Error::Io`],
    /// [`Error::SbeCodec`], or [`Error::Overflow`].
    pub async fn unsubscribe(
        &mut self,
        request_id: u32,
        scope: SbeScope,
        instruments: &[u32],
    ) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let raw = encode_unsubscribe(request_id, scope, instruments)?;
        self.send_framed(&raw).await
    }

    /// Reads and decodes the next SBE Market Data message from the stream.
    ///
    /// Partial header and payload bytes and the last receive timestamp are
    /// tracked internally across calls, so cancelling this future (for example
    /// via `tokio::select!` or `tokio::time::timeout`) neither loses bytes nor
    /// resets the liveness window.
    ///
    /// Enforces the negotiated liveness limit (`3 * logon_ack.heartbeat_ms`). If
    /// nothing arrives within that window, marks the session closed and returns
    /// [`Error::HeartbeatTimeout`]; every subsequent read or send also returns
    /// [`Error::HeartbeatTimeout`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::HeartbeatTimeout`], [`Error::ConnectionClosed`], [`Error::Io`],
    /// or [`Error::SbeCodec`].
    pub async fn next_message(&mut self) -> Result<SbeMdMessage> {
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
            try_extract_md_frame,
        )
        .await?;
        decode_md_message(&payload)
    }

    async fn send_framed(&mut self, raw: &[u8]) -> Result<()> {
        if let Some(err) = self.closed_error() {
            return Err(err);
        }
        let framed = encode_md_frame(raw)?;
        if let Err(err) = self.stream.write_all(&framed).await {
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
        Ok(())
    }
}

fn try_extract_md_frame(buf: &mut BytesMut) -> Result<Option<Vec<u8>>> {
    let Some(prefix) = buf.get(..MD_PREFIX_LEN) else {
        return Ok(None);
    };
    let len_arr: [u8; 4] = prefix
        .try_into()
        .map_err(|_| Error::SbeCodec("invalid sbe-md prefix bytes".to_owned()))?;
    let len = usize::try_from(u32::from_le_bytes(len_arr))
        .map_err(|_| Error::Overflow("sbe-md frame len"))?;
    if len > MD_MAX_FRAME {
        return Err(Error::SbeCodec(format!(
            "sbe-md frame length {len} exceeds max {MD_MAX_FRAME}"
        )));
    }
    let total = MD_PREFIX_LEN
        .checked_add(len)
        .ok_or(Error::Overflow("sbe-md total frame len"))?;
    if buf.len() < total {
        return Ok(None);
    }
    buf.advance(MD_PREFIX_LEN);
    let payload = buf.split_to(len);
    Ok(Some(payload.to_vec()))
}

async fn read_md_frame<S: AsyncRead + Unpin>(
    stream: &mut S,
    read_buf: &mut BytesMut,
) -> Result<Vec<u8>> {
    loop {
        if let Some(payload) = try_extract_md_frame(read_buf)? {
            return Ok(payload);
        }
        let n = stream.read_buf(read_buf).await?;
        if n == 0 {
            return Err(Error::ConnectionClosed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md_logon_and_subscribe_encode_exact_headers_and_round_trip() {
        let logon = encode_md_logon("tok.123").unwrap();
        let hdr = SbeHeader::read_from(&logon).unwrap();
        assert_eq!(hdr.template_id, 1);
        assert_eq!(hdr.block_length, 0);
        assert_eq!(hdr.schema_id, SCHEMA_ID_APP);
        assert_eq!(hdr.version, SCHEMA_VERSION_APP);
        assert_eq!(
            decode_md_message(&logon).unwrap(),
            SbeMdMessage::MdLogon {
                token: "tok.123".to_owned()
            }
        );

        let sub = encode_subscribe(7, SbeScope::Instruments, &[1, 42]).unwrap();
        let shdr = SbeHeader::read_from(&sub).unwrap();
        assert_eq!(shdr.template_id, 4);
        assert_eq!(shdr.block_length, 6);
        assert_eq!(shdr.version, 6);
        assert_eq!(
            decode_md_message(&sub).unwrap(),
            SbeMdMessage::Subscribe {
                request_id: 7,
                scope: 0,
                orders: false,
                instruments: vec![1, 42]
            }
        );

        let sub_orders = encode_subscribe_with_orders(8, SbeScope::All, &[], true).unwrap();
        let shdr_orders = SbeHeader::read_from(&sub_orders).unwrap();
        assert_eq!(shdr_orders.template_id, 4);
        assert_eq!(shdr_orders.block_length, 6);
        assert_eq!(shdr_orders.version, 6);
        assert_eq!(sub_orders[8 + 5], 1);
        assert_eq!(
            decode_md_message(&sub_orders).unwrap(),
            SbeMdMessage::Subscribe {
                request_id: 8,
                scope: 1,
                orders: true,
                instruments: vec![]
            }
        );

        // Legacy v5 Subscribe (blockLength = 5) decodes cleanly with orders = false.
        let mut v5_sub = SbeWriter::with_header(SbeHeader {
            block_length: 5,
            template_id: 4,
            schema_id: SCHEMA_ID_APP,
            version: 5,
        });
        v5_sub.write_u32(9);
        v5_sub.write_u8(0);
        v5_sub.write_group_header(4, 1).unwrap();
        v5_sub.write_u32(99);
        assert_eq!(
            decode_md_message(&v5_sub.into_bytes()).unwrap(),
            SbeMdMessage::Subscribe {
                request_id: 9,
                scope: 0,
                orders: false,
                instruments: vec![99],
            }
        );

        // Template 25: BookOrders (v6, blockLength = 33, group blockLength = 33)
        let mut bo = SbeWriter::with_header(app_header(33, 25));
        bo.write_u64(500); // feedSeq@0
        bo.write_u64(600); // releaseT@8
        bo.write_u32(42); // instrument@16
        bo.write_u64(17); // instSeq@20
        bo.write_u32(0); // part@28
        bo.write_u8(1); // lastPart@32
        bo.write_group_header(33, 2).unwrap();
        bo.write_u8(0); // side@0 (bid)
        bo.write_ticks128(Ticks(3001)); // price@1
        bo.write_u64(5001); // orderId@17
        bo.write_u64(2); // qty@25
        bo.write_u8(1); // side@0 (ask)
        bo.write_ticks128(Ticks(3005)); // price@1
        bo.write_u64(5002); // orderId@17
        bo.write_u64(7); // qty@25
        let bo_bytes = bo.into_bytes();
        assert_eq!(bo_bytes.len(), 8 + 33 + 4 + 2 * 33);
        assert_eq!(
            decode_md_message(&bo_bytes).unwrap(),
            SbeMdMessage::BookOrders {
                feed_seq: 500,
                release_t: 600,
                instrument: 42,
                inst_seq: 17,
                part: 0,
                last_part: true,
                orders: vec![
                    SbeBookOrder {
                        side: 0,
                        price: Ticks(3001),
                        order_id: 5001,
                        qty: Lots(2),
                    },
                    SbeBookOrder {
                        side: 1,
                        price: Ticks(3005),
                        order_id: 5002,
                        qty: Lots(7),
                    },
                ],
            }
        );
    }

    #[test]
    fn md_book_snapshot_and_trade_and_ref_snapshot_decode_exact_offsets() {
        // Template 10: BookSnapshot (blockLength = 33) + 1 level (25B)
        let mut w = SbeWriter::with_header(app_header(33, 10));
        w.write_u64(100); // feedSeq@0
        w.write_u64(200); // releaseT@8
        w.write_u32(7); // instrument@16
        w.write_u64(55); // instSeq@20
        w.write_u32(0); // part@28
        w.write_u8(1); // lastPart@32
        w.write_group_header(25, 1).unwrap();
        w.write_u8(0); // side@0
        w.write_ticks128(Ticks(12_345)); // price@1
        w.write_u64(99); // qty@17
        let snap_bytes = w.into_bytes();
        assert_eq!(snap_bytes.len(), 8 + 33 + 4 + 25);
        let decoded = decode_md_message(&snap_bytes).unwrap();
        assert_eq!(
            decoded,
            SbeMdMessage::BookSnapshot {
                feed_seq: 100,
                release_t: 200,
                instrument: 7,
                inst_seq: 55,
                part: 0,
                last_part: true,
                levels: vec![SbeBookLevel {
                    side: 0,
                    price: Ticks(12_345),
                    qty: Lots(99),
                }],
            }
        );

        // Template 12: Trade (blockLength = 69)
        let mut tw = SbeWriter::with_header(app_header(69, 12));
        tw.write_u64(101);
        tw.write_u64(201);
        tw.write_u32(7);
        tw.write_u64(56);
        tw.write_u64(300);
        tw.write_u64(888);
        tw.write_ticks128(Ticks(12_350));
        tw.write_u64(5);
        tw.write_u8(1);
        let trade_bytes = tw.into_bytes();
        assert_eq!(trade_bytes.len(), 8 + 69);
        assert_eq!(
            decode_md_message(&trade_bytes).unwrap(),
            SbeMdMessage::Trade {
                feed_seq: 101,
                release_t: 201,
                instrument: 7,
                inst_seq: 56,
                event_t: 300,
                trade_id: 888,
                price: Ticks(12_350),
                qty: Lots(5),
                taker_side: 1,
            }
        );

        // Template 19: RefSnapshot (blockLength = 51) + 1 forward (33B) + 1 fixing (33B)
        let mut rw = SbeWriter::with_header(app_header(51, 19));
        rw.write_u64(1);
        rw.write_u64(2);
        rw.write_u64(3);
        rw.write_u64(4);
        rw.write_dec128(Dec128::from_parts(100_000, 2));
        rw.write_u8(0);
        rw.write_u8(1);
        rw.write_group_header(33, 1).unwrap();
        rw.write_u64(9_000);
        rw.write_u64(4);
        rw.write_dec128(Dec128::from_parts(101_000, 2));
        rw.write_group_header(33, 1).unwrap();
        rw.write_u64(9_000);
        rw.write_u64(1);
        rw.write_dec128(Dec128::from_parts(100_500, 2));
        let ref_bytes = rw.into_bytes();
        assert_eq!(ref_bytes.len(), 8 + 51 + 4 + 33 + 4 + 33);
        match decode_md_message(&ref_bytes).unwrap() {
            SbeMdMessage::RefSnapshot {
                has_index,
                forwards,
                fixings,
                ..
            } => {
                assert!(has_index);
                assert_eq!(forwards.len(), 1);
                assert_eq!(fixings.len(), 1);
            }
            other => panic!("expected RefSnapshot, got {other:?}"),
        }
    }

    #[allow(clippy::unwrap_used)]
    fn encode_test_logon_ack_with_hb(heartbeat_ms: u32) -> Vec<u8> {
        let mut w = SbeWriter::with_header(app_header(37, 2));
        w.write_u32(1);
        w.write_u32(4);
        w.write_u32(heartbeat_ms);
        w.write_u32(128);
        w.write_u32(6);
        w.write_dec128(Dec128::from_parts(1, 3));
        w.into_bytes()
    }

    #[allow(clippy::unwrap_used)]
    fn encode_test_logon_ack() -> Vec<u8> {
        encode_test_logon_ack_with_hb(5_000)
    }

    #[allow(clippy::unwrap_used)]
    fn encode_test_trade(feed_seq: u64, trade_id: u64) -> Vec<u8> {
        let mut w = SbeWriter::with_header(app_header(69, 12));
        w.write_u64(feed_seq);
        w.write_u64(201);
        w.write_u32(7);
        w.write_u64(56);
        w.write_u64(300);
        w.write_u64(trade_id);
        w.write_ticks128(Ticks(12_350));
        w.write_u64(5);
        w.write_u8(1);
        w.into_bytes()
    }

    #[allow(clippy::unwrap_used)]
    fn encode_test_heartbeat(feed_seq: u64, release_t: u64) -> Vec<u8> {
        let mut w = SbeWriter::with_header(app_header(16, 21));
        w.write_u64(feed_seq);
        w.write_u64(release_t);
        w.into_bytes()
    }

    #[allow(clippy::unwrap_used, clippy::indexing_slicing)]
    async fn run_md_split_timeout_scenario(split_at: usize) {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let frame1 = encode_md_frame(&encode_test_trade(101, 888)).unwrap();
        let frame2 = encode_md_frame(&encode_test_heartbeat(102, 202)).unwrap();
        let release_rest = Arc::new(Notify::new());
        let server_release = Arc::clone(&release_rest);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut srv_buf = BytesMut::with_capacity(256);
            let logon_raw = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();
            assert_eq!(
                decode_md_message(&logon_raw).unwrap(),
                SbeMdMessage::MdLogon {
                    token: "tok.test".to_owned(),
                }
            );

            let ack_frame = encode_md_frame(&encode_test_logon_ack()).unwrap();
            sock.write_all(&ack_frame).await.unwrap();
            sock.flush().await.unwrap();

            sock.write_all(&frame1[..split_at]).await.unwrap();
            sock.flush().await.unwrap();

            server_release.notified().await;

            sock.write_all(&frame1[split_at..]).await.unwrap();
            sock.write_all(&frame2).await.unwrap();
            sock.flush().await.unwrap();
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeMdClient::connect_stream(stream, "tok.test")
            .await
            .unwrap();
        assert_eq!(client.logon_ack().heartbeat_ms, 5_000);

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
            SbeMdMessage::Trade {
                feed_seq: 101,
                release_t: 201,
                instrument: 7,
                inst_seq: 56,
                event_t: 300,
                trade_id: 888,
                price: Ticks(12_350),
                qty: Lots(5),
                taker_side: 1,
            }
        );

        let msg2 = tokio::time::timeout(Duration::from_secs(2), client.next_message())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            msg2,
            SbeMdMessage::Heartbeat {
                feed_seq: 102,
                release_t: 202,
            }
        );

        server.await.unwrap();
    }

    #[tokio::test]
    async fn md_client_resumes_after_timeout_mid_header() {
        run_md_split_timeout_scenario(2).await;
    }

    #[tokio::test]
    async fn md_client_resumes_after_timeout_mid_payload() {
        run_md_split_timeout_scenario(20).await;
    }

    #[tokio::test]
    async fn md_first_send_after_peer_close_returns_connection_closed() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut srv_buf = BytesMut::with_capacity(256);
            let logon_raw = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();
            assert_eq!(
                decode_md_message(&logon_raw).unwrap(),
                SbeMdMessage::MdLogon {
                    token: "tok.test".to_owned(),
                }
            );
            let ack_frame = encode_md_frame(&encode_test_logon_ack()).unwrap();
            sock.write_all(&ack_frame).await.unwrap();
            sock.flush().await.unwrap();
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeMdClient::connect_stream(stream, "tok.test")
            .await
            .unwrap();

        let read_err = client.next_message().await.unwrap_err();
        assert!(matches!(read_err, Error::ConnectionClosed));

        let sub_err = client.subscribe(1, SbeScope::All, &[]).await.unwrap_err();
        assert!(matches!(sub_err, Error::ConnectionClosed));

        let unsub_err = client.unsubscribe(2, SbeScope::All, &[]).await.unwrap_err();
        assert!(matches!(unsub_err, Error::ConnectionClosed));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn md_silent_network_cut_returns_heartbeat_timeout_on_read_and_send() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold_open = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold_open);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut srv_buf = BytesMut::with_capacity(256);
            let _ = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();

            let ack_frame = encode_md_frame(&encode_test_logon_ack_with_hb(50)).unwrap();
            sock.write_all(&ack_frame).await.unwrap();
            sock.flush().await.unwrap();

            // Stay silent while keeping the TCP connection open.
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeMdClient::connect_stream(stream, "tok.test")
            .await
            .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(150));

        let read_err = tokio::time::timeout(Duration::from_secs(1), client.next_message())
            .await
            .expect("pending SBE-MD read must return within liveness limit")
            .unwrap_err();
        assert!(
            matches!(read_err, Error::HeartbeatTimeout { limit_ms: 150 }),
            "expected HeartbeatTimeout(150), got {read_err:?}"
        );

        let send_err = client.subscribe(1, SbeScope::All, &[]).await.unwrap_err();
        assert!(
            matches!(send_err, Error::HeartbeatTimeout { limit_ms: 150 }),
            "expected HeartbeatTimeout(150) on subscribe, got {send_err:?}"
        );

        hold_open.notify_one();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn md_quiet_healthy_session_with_heartbeats_stays_alive() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut srv_buf = BytesMut::with_capacity(256);
            let _ = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();

            let ack_frame = encode_md_frame(&encode_test_logon_ack_with_hb(50)).unwrap();
            sock.write_all(&ack_frame).await.unwrap();
            sock.flush().await.unwrap();

            // Send 5 heartbeats every 50ms (~250ms > 4 intervals and > 150ms limit).
            for seq in 1u64..=5 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let hb = encode_md_frame(&encode_test_heartbeat(seq, seq * 10)).unwrap();
                sock.write_all(&hb).await.unwrap();
                sock.flush().await.unwrap();
            }

            // Confirm the client can still send Subscribe after >4 intervals.
            let sub_raw = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();
            assert!(matches!(
                decode_md_message(&sub_raw).unwrap(),
                SbeMdMessage::Subscribe { request_id: 9, .. }
            ));
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeMdClient::connect_stream(stream, "tok.test")
            .await
            .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(150));

        for seq in 1u64..=5 {
            let msg = client.next_message().await.unwrap();
            assert_eq!(
                msg,
                SbeMdMessage::Heartbeat {
                    feed_seq: seq,
                    release_t: seq * 10,
                }
            );
        }

        client.subscribe(9, SbeScope::All, &[]).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn md_select_timer_loop_detects_silent_cut() {
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold_open = Arc::new(Notify::new());
        let server_hold = Arc::clone(&hold_open);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut srv_buf = BytesMut::with_capacity(256);
            let _ = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();

            let ack_frame = encode_md_frame(&encode_test_logon_ack_with_hb(40)).unwrap();
            sock.write_all(&ack_frame).await.unwrap();
            sock.flush().await.unwrap();

            // Stay silent while keeping the TCP connection open.
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeMdClient::connect_stream(stream, "tok.test")
            .await
            .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(120));

        let limit = Duration::from_millis(120);
        let tick_interval = Duration::from_millis(40);
        let start = Instant::now();
        let mut tick_timer = tokio::time::interval(tick_interval);
        tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick_timer.tick().await;

        let mut ticks = 0u32;
        let read_err = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                tokio::select! {
                    _ = tick_timer.tick() => {
                        ticks += 1;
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
            ticks >= 2,
            "expected at least 2 timer ticks cancelling next_message, got {ticks}"
        );
        assert!(
            elapsed <= limit + tick_interval + Duration::from_millis(80),
            "expected detection near limit ({limit:?} + {tick_interval:?}), took {elapsed:?}"
        );

        let send_err = client.subscribe(1, SbeScope::All, &[]).await.unwrap_err();
        assert!(
            matches!(send_err, Error::HeartbeatTimeout { limit_ms: 120 }),
            "expected HeartbeatTimeout(120) on subsequent subscribe, got {send_err:?}"
        );

        hold_open.notify_one();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn md_application_pause_longer_than_limit_does_not_close_live_session() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut srv_buf = BytesMut::with_capacity(256);
            let _ = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();

            let ack_frame = encode_md_frame(&encode_test_logon_ack_with_hb(40)).unwrap();
            sock.write_all(&ack_frame).await.unwrap();
            sock.flush().await.unwrap();

            // Keep sending heartbeats while the client pauses reading for > limit.
            for seq in 1u64..=7 {
                tokio::time::sleep(Duration::from_millis(40)).await;
                let hb = encode_md_frame(&encode_test_heartbeat(seq, seq * 10)).unwrap();
                sock.write_all(&hb).await.unwrap();
                sock.flush().await.unwrap();
            }

            // Confirm the client can still send Subscribe after the pause.
            let sub_raw = read_md_frame(&mut sock, &mut srv_buf).await.unwrap();
            assert!(matches!(
                decode_md_message(&sub_raw).unwrap(),
                SbeMdMessage::Subscribe {
                    request_id: 4003,
                    ..
                }
            ));
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut client = SbeMdClient::connect_stream(stream, "tok.test")
            .await
            .unwrap();
        assert_eq!(client.liveness_timeout(), Duration::from_millis(120));

        // Pause reading longer than the 120ms liveness limit while server stays live.
        tokio::time::sleep(Duration::from_millis(220)).await;

        let msg = client.next_message().await.unwrap();
        assert!(matches!(msg, SbeMdMessage::Heartbeat { .. }));

        client.subscribe(4003, SbeScope::All, &[]).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn md_connect_times_out_against_silent_tls_listener_and_closes_socket() {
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
        let err = SbeMdClient::connect_with_timeout("127.0.0.1", addr.port(), "tok.test", timeout)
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
    async fn md_logon_times_out_when_server_silent_and_closes_socket() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::with_capacity(512);
            let _ = read_md_frame(&mut sock, &mut buf).await.unwrap();
            // Stay silent; expect client to close socket.
            let mut tail = [0u8; 64];
            let n = sock.read(&mut tail).await.unwrap();
            assert_eq!(n, 0, "expected client to close socket on md-logon timeout");
        });

        let timeout = Duration::from_millis(180);
        let stream = TcpStream::connect(addr).await.unwrap();
        let start = Instant::now();
        let err = SbeMdClient::connect_stream_with_deadline(
            stream,
            "tok.test",
            Instant::now() + timeout,
            timeout,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                Error::ConnectTimeout {
                    timeout: t,
                    stage: "sbe-md-logon",
                } if t == timeout
            ),
            "expected ConnectTimeout(sbe-md-logon), got {err:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn md_connect_with_timeout_preserves_liveness_after_logon() {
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
            let _ = read_md_frame(&mut sock, &mut buf).await.unwrap();
            let ack = encode_md_frame(&encode_test_logon_ack_with_hb(50)).unwrap();
            sock.write_all(&ack).await.unwrap();
            sock.flush().await.unwrap();
            server_hold.notified().await;
            drop(sock);
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let connect_timeout = Duration::from_millis(500);
        let mut client = SbeMdClient::connect_stream_with_deadline(
            stream,
            "tok.test",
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
