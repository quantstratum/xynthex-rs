// SPDX-License-Identifier: MIT

//! Core fixed-point numeric units, unified S1 reason codes, protocol enums,
//! serde string-integer helpers, and client configuration.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::BytesMut;
use rustls::ClientConfig as RustlsClientConfig;
use rustls::RootCertStore;
use rustls::pki_types::ServerName;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::error::{Error, Result};

/// Default REST origin for the live Xynthex exchange.
pub const DEFAULT_REST_ORIGIN: &str = "https://xynthex.quantstratum.com";

/// Default WebSocket URL for the live Xynthex exchange.
pub const DEFAULT_WS_URL: &str = "wss://xynthex.quantstratum.com/ws";

/// Default hostname for TLS TCP gateways (FIX 4.4, SBE-OE, SBE-MD).
pub const DEFAULT_HOST: &str = "xynthex.quantstratum.com";

/// Default FIX 4.4 TLS port.
pub const DEFAULT_FIX_PORT: u16 = 9878;

/// Default SBE Order Entry (FIXP) TLS port.
pub const DEFAULT_SBE_OE_PORT: u16 = 9879;

/// Default SBE Market Data TLS port.
pub const DEFAULT_SBE_MD_PORT: u16 = 9880;

/// Default overall connect and handshake timeout (10 seconds) enforced by
/// [`crate::sbe::oe::SbeOeClient::connect`], [`crate::sbe::md::SbeMdClient::connect`],
/// [`crate::ws::WsClient::connect`], and [`crate::fix::FixClient::connect`] /
/// [`crate::fix::FixClient::logon`].
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Price in integer ticks (`price = ticks * tick`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Ticks(pub u128);

impl Ticks {
    /// Returns the raw integer tick count.
    #[must_use]
    #[inline]
    pub const fn as_u128(self) -> u128 {
        self.0
    }
}

impl fmt::Display for Ticks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for Ticks {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for Ticks {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        let v = s.parse::<u128>().map_err(serde::de::Error::custom)?;
        Ok(Self(v))
    }
}

/// Quantity in integer lots (`qty = lots * lot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Lots(pub u64);

impl Lots {
    /// Returns the raw integer lot count.
    #[must_use]
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Lots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for Lots {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for Lots {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        let v = s.parse::<u64>().map_err(serde::de::Error::custom)?;
        Ok(Self(v))
    }
}

/// Signed position quantity in integer lots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SignedLots(pub i64);

impl SignedLots {
    /// Returns the raw signed integer lot count.
    #[must_use]
    #[inline]
    pub const fn as_i64(self) -> i64 {
        self.0
    }
}

impl fmt::Display for SignedLots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for SignedLots {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for SignedLots {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        let v = s.parse::<i64>().map_err(serde::de::Error::custom)?;
        Ok(Self(v))
    }
}

/// Signed cash amount in integer cash quanta (`10^-cashDecimals` USDC).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct CashQuanta(pub i128);

impl CashQuanta {
    /// Returns the raw signed cash quanta integer.
    #[must_use]
    #[inline]
    pub const fn as_i128(self) -> i128 {
        self.0
    }
}

impl fmt::Display for CashQuanta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for CashQuanta {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for CashQuanta {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        let v = s.parse::<i128>().map_err(serde::de::Error::custom)?;
        Ok(Self(v))
    }
}

/// Exact 128-bit scaled decimal composite used by Xynthex SBE (`lo: u64`, `hi: i64`, `scale: u8`).
///
/// The exact value represented is `mantissa * 10^(-scale)` where
/// `mantissa = ((hi as i128) << 64) | (lo as u128 as i128)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Dec128 {
    /// Low 64 bits of the signed 128-bit mantissa.
    pub lo: u64,
    /// High 64 bits (signed) of the 128-bit mantissa.
    pub hi: i64,
    /// Number of base-10 fractional digits.
    pub scale: u8,
}

impl Dec128 {
    /// Constructs a [`Dec128`] from a signed 128-bit mantissa and base-10 scale.
    #[must_use]
    #[inline]
    pub const fn from_parts(mantissa: i128, scale: u8) -> Self {
        let bits = mantissa.to_le_bytes();
        let lo = u64::from_le_bytes([
            bits[0], bits[1], bits[2], bits[3], bits[4], bits[5], bits[6], bits[7],
        ]);
        let hi = i64::from_le_bytes([
            bits[8], bits[9], bits[10], bits[11], bits[12], bits[13], bits[14], bits[15],
        ]);
        Self { lo, hi, scale }
    }

    /// Returns the combined signed 128-bit mantissa.
    #[must_use]
    #[inline]
    pub const fn mantissa(self) -> i128 {
        let lo_bytes = self.lo.to_le_bytes();
        let hi_bytes = self.hi.to_le_bytes();
        i128::from_le_bytes([
            lo_bytes[0],
            lo_bytes[1],
            lo_bytes[2],
            lo_bytes[3],
            lo_bytes[4],
            lo_bytes[5],
            lo_bytes[6],
            lo_bytes[7],
            hi_bytes[0],
            hi_bytes[1],
            hi_bytes[2],
            hi_bytes[3],
            hi_bytes[4],
            hi_bytes[5],
            hi_bytes[6],
            hi_bytes[7],
        ])
    }
}

impl fmt::Display for Dec128 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mantissa = self.mantissa();
        let scale = usize::from(self.scale);
        if scale == 0 {
            return write!(f, "{mantissa}");
        }
        let negative = mantissa < 0;
        let abs = mantissa.unsigned_abs().to_string();
        if negative {
            f.write_str("-")?;
        }
        if abs.len() <= scale {
            f.write_str("0.")?;
            for _ in 0..(scale.saturating_sub(abs.len())) {
                f.write_str("0")?;
            }
            f.write_str(&abs)
        } else {
            let split = abs.len().saturating_sub(scale);
            let (int_part, frac_part) = abs.split_at(split);
            write!(f, "{int_part}.{frac_part}")
        }
    }
}

/// Unified Xynthex S1 reason codes (`0..=36`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[repr(u16)]
#[non_exhaustive]
pub enum ReasonCode {
    /// `0`: Unknown instrument identifier.
    UnknownInstrument = 0,
    /// `1`: Instrument is not active.
    NotActive = 1,
    /// `2`: Duplicate client order identifier.
    DuplicateClOrdId = 2,
    /// `3`: Quantity outside instrument min/max range.
    QuantityOutOfRange = 3,
    /// `4`: Zero price on a limit order.
    ZeroPrice = 4,
    /// `5`: Zero quantity.
    ZeroQuantity = 5,
    /// `6`: Account rate limit exceeded.
    RateLimited = 6,
    /// `7`: Insufficient collateral for margin requirement.
    InsufficientCollateral = 7,
    /// `8`: Other admission failure.
    AdmissionOther = 8,
    /// `9`: No opposite price available for market order.
    NoOppositePrice = 9,
    /// `10`: Price collar overflow.
    CollarOverflow = 10,
    /// `11`: Order identifier space exhausted.
    OrderIdExhausted = 11,
    /// `12`: Order book refused the operation.
    BookRefused = 12,
    /// `13`: Price outside allowed price band.
    PriceBand = 13,
    /// `14`: Leaf node refused the operation.
    LeafRefused = 14,
    /// `15`: Unknown order identifier.
    UnknownOrder = 15,
    /// `16`: Session or account does not own the order.
    NotOwner = 16,
    /// `17`: Order session is not open.
    SessionNotOpen = 17,
    /// `18`: Session does not belong to the account.
    SessionAccountMismatch = 18,
    /// `19`: Ingress queue is full.
    IngressFull = 19,
    /// `20`: Maximum concurrent sessions exceeded.
    SessionLimit = 20,
    /// `21`: Invalid client order identifier.
    InvalidClOrdId = 21,
    /// `22`: Invalid price.
    InvalidPrice = 22,
    /// `23`: Invalid quantity.
    InvalidQuantity = 23,
    /// `24`: Unknown order reference in session map.
    UnknownOrderRef = 24,
    /// `25`: Unsupported field value or template.
    Unsupported = 25,
    /// `26`: Exchange run has ended.
    RunEnded = 26,
    /// `27`: Client is not logged on.
    NotLoggedOn = 27,
    /// `28`: Client is not authorized.
    NotAuthorized = 28,
    /// `29`: Unknown account identifier.
    UnknownAccount = 29,
    /// `30`: Account is not an external account.
    NotExternal = 30,
    /// `31`: Reduce-only constraint violated.
    ReduceOnly = 31,
    /// `32`: Post-only limit order would cross the book immediately.
    PostOnlyWouldCross = 32,
    /// `33`: Reduce-only order would increase position size.
    ReduceOnlyWouldIncrease = 33,
    /// `34`: Unknown position identifier.
    UnknownPosition = 34,
    /// `35`: Missing or invalid `positionSide` for the account's position mode or instrument.
    PositionSide = 35,
    /// `36`: Invalid iceberg `displayQty` (zero, below `minQty`, above `qty`, below `qty/100`, or non-resting order).
    InvalidDisplayQty = 36,
}

impl ReasonCode {
    /// Converts a wire `u16` S1 code into a [`ReasonCode`].
    #[must_use]
    pub const fn from_code(code: u16) -> Option<Self> {
        match code {
            0 => Some(Self::UnknownInstrument),
            1 => Some(Self::NotActive),
            2 => Some(Self::DuplicateClOrdId),
            3 => Some(Self::QuantityOutOfRange),
            4 => Some(Self::ZeroPrice),
            5 => Some(Self::ZeroQuantity),
            6 => Some(Self::RateLimited),
            7 => Some(Self::InsufficientCollateral),
            8 => Some(Self::AdmissionOther),
            9 => Some(Self::NoOppositePrice),
            10 => Some(Self::CollarOverflow),
            11 => Some(Self::OrderIdExhausted),
            12 => Some(Self::BookRefused),
            13 => Some(Self::PriceBand),
            14 => Some(Self::LeafRefused),
            15 => Some(Self::UnknownOrder),
            16 => Some(Self::NotOwner),
            17 => Some(Self::SessionNotOpen),
            18 => Some(Self::SessionAccountMismatch),
            19 => Some(Self::IngressFull),
            20 => Some(Self::SessionLimit),
            21 => Some(Self::InvalidClOrdId),
            22 => Some(Self::InvalidPrice),
            23 => Some(Self::InvalidQuantity),
            24 => Some(Self::UnknownOrderRef),
            25 => Some(Self::Unsupported),
            26 => Some(Self::RunEnded),
            27 => Some(Self::NotLoggedOn),
            28 => Some(Self::NotAuthorized),
            29 => Some(Self::UnknownAccount),
            30 => Some(Self::NotExternal),
            31 => Some(Self::ReduceOnly),
            32 => Some(Self::PostOnlyWouldCross),
            33 => Some(Self::ReduceOnlyWouldIncrease),
            34 => Some(Self::UnknownPosition),
            35 => Some(Self::PositionSide),
            36 => Some(Self::InvalidDisplayQty),
            _ => None,
        }
    }

    /// Converts a wire `u16` S1 code into a [`ReasonCode`].
    #[must_use]
    #[inline]
    pub const fn from_u16(code: u16) -> Option<Self> {
        Self::from_code(code)
    }

    /// Returns the numeric wire value of this reason code.
    #[must_use]
    #[inline]
    pub const fn as_u16(self) -> u16 {
        self as u16
    }

    /// Returns the canonical PascalCase S1 name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnknownInstrument => "UnknownInstrument",
            Self::NotActive => "NotActive",
            Self::DuplicateClOrdId => "DuplicateClOrdId",
            Self::QuantityOutOfRange => "QuantityOutOfRange",
            Self::ZeroPrice => "ZeroPrice",
            Self::ZeroQuantity => "ZeroQuantity",
            Self::RateLimited => "RateLimited",
            Self::InsufficientCollateral => "InsufficientCollateral",
            Self::AdmissionOther => "AdmissionOther",
            Self::NoOppositePrice => "NoOppositePrice",
            Self::CollarOverflow => "CollarOverflow",
            Self::OrderIdExhausted => "OrderIdExhausted",
            Self::BookRefused => "BookRefused",
            Self::PriceBand => "PriceBand",
            Self::LeafRefused => "LeafRefused",
            Self::UnknownOrder => "UnknownOrder",
            Self::NotOwner => "NotOwner",
            Self::SessionNotOpen => "SessionNotOpen",
            Self::SessionAccountMismatch => "SessionAccountMismatch",
            Self::IngressFull => "IngressFull",
            Self::SessionLimit => "SessionLimit",
            Self::InvalidClOrdId => "InvalidClOrdId",
            Self::InvalidPrice => "InvalidPrice",
            Self::InvalidQuantity => "InvalidQuantity",
            Self::UnknownOrderRef => "UnknownOrderRef",
            Self::Unsupported => "Unsupported",
            Self::RunEnded => "RunEnded",
            Self::NotLoggedOn => "NotLoggedOn",
            Self::NotAuthorized => "NotAuthorized",
            Self::UnknownAccount => "UnknownAccount",
            Self::NotExternal => "NotExternal",
            Self::ReduceOnly => "ReduceOnly",
            Self::PostOnlyWouldCross => "PostOnlyWouldCross",
            Self::ReduceOnlyWouldIncrease => "ReduceOnlyWouldIncrease",
            Self::UnknownPosition => "UnknownPosition",
            Self::PositionSide => "PositionSide",
            Self::InvalidDisplayQty => "InvalidDisplayQty",
        }
    }
}

impl fmt::Display for ReasonCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Terminal order cancellation reason (`0..=12` in SBE `OrderDone (114)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
#[non_exhaustive]
pub enum CancelReason {
    /// `0`: Cancelled by owner request.
    Requested = 0,
    /// `1`: Unfilled remainder of an IOC or collared market order.
    IocRemainder = 1,
    /// `2`: Engine aborted the sweep after partial fills.
    EngineAbort = 2,
    /// `3`: Book refused residual quantity after partial fills.
    ResidualRefused = 3,
    /// `4`: Cancelled by self-trade prevention.
    SelfTradePrevention = 4,
    /// `5`: Cancelled by a mass cancel request or venue halt/expiry.
    MassCancel = 5,
    /// `6`: Cancelled during account liquidation.
    Liquidation = 6,
    /// `7`: Cancelled before an auto-deleveraging close.
    AutoDeleverage = 7,
    /// `8`: Cancelled when a replace could not re-add the order.
    ReplaceRejected = 8,
    /// `9`: Cancelled on session close (cancel-on-disconnect).
    SessionClose = 9,
    /// `10`: Resting reduce-only order no longer covered by the position.
    ReduceOnly = 10,
    /// `11`: Resting order cancelled when its instrument expired.
    Expired = 11,
    /// `12`: Order cancelled by a price-band protection sweep.
    PriceBand = 12,
}

impl CancelReason {
    /// Decodes a [`CancelReason`] from its SBE `OrderDone (114)` `u8` wire code.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Requested),
            1 => Some(Self::IocRemainder),
            2 => Some(Self::EngineAbort),
            3 => Some(Self::ResidualRefused),
            4 => Some(Self::SelfTradePrevention),
            5 => Some(Self::MassCancel),
            6 => Some(Self::Liquidation),
            7 => Some(Self::AutoDeleverage),
            8 => Some(Self::ReplaceRejected),
            9 => Some(Self::SessionClose),
            10 => Some(Self::ReduceOnly),
            11 => Some(Self::Expired),
            12 => Some(Self::PriceBand),
            _ => None,
        }
    }

    /// Encodes this [`CancelReason`] to its SBE `u8` wire code.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Returns the WebSocket camelCase wire string.
    #[must_use]
    pub const fn as_ws_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::IocRemainder => "iocRemainder",
            Self::EngineAbort => "engineAbort",
            Self::ResidualRefused => "residualRefused",
            Self::SelfTradePrevention => "selfTradePrevention",
            Self::MassCancel => "massCancel",
            Self::Liquidation => "liquidation",
            Self::AutoDeleverage => "autoDeleverage",
            Self::ReplaceRejected => "replaceRejected",
            Self::SessionClose => "sessionClose",
            Self::ReduceOnly => "reduceOnly",
            Self::Expired => "expired",
            Self::PriceBand => "priceBand",
        }
    }

    /// Returns the FIX 4.4 `Text (58)` PascalCase wire string.
    #[must_use]
    pub const fn as_fix_str(self) -> &'static str {
        match self {
            Self::Requested => "Requested",
            Self::IocRemainder => "IocRemainder",
            Self::EngineAbort => "EngineAbort",
            Self::ResidualRefused => "ResidualRefused",
            Self::SelfTradePrevention => "SelfTradePrevention",
            Self::MassCancel => "MassCancel",
            Self::Liquidation => "Liquidation",
            Self::AutoDeleverage => "AutoDeleverage",
            Self::ReplaceRejected => "ReplaceRejected",
            Self::SessionClose => "SessionClose",
            Self::ReduceOnly => "ReduceOnly",
            Self::Expired => "Expired",
            Self::PriceBand => "PriceBand",
        }
    }
}

impl fmt::Display for CancelReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_fix_str())
    }
}

/// Account position mode (`oneWay` or `hedge`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PositionMode {
    /// One net signed position per instrument (default).
    #[default]
    OneWay,
    /// Separate long and short legs per derivative instrument.
    Hedge,
}

impl PositionMode {
    /// Returns the REST and WebSocket camelCase wire string (`"oneWay"` or `"hedge"`).
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OneWay => "oneWay",
            Self::Hedge => "hedge",
        }
    }
}

impl fmt::Display for PositionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Position leg in hedge mode (`long` or `short`).
///
/// SBE wire encoding uses `0` for no leg (`None`), `1` for [`PositionSide::Long`],
/// and `2` for [`PositionSide::Short`].
/// FIX 4.4 encodes the leg via `PositionEffect (77)` combined with `Side (54)`:
/// `Buy + Long => 'O'`, `Buy + Short => 'C'`, `Sell + Long => 'C'`, `Sell + Short => 'O'`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum PositionSide {
    /// Long leg (`1` in SBE, `"long"` in JSON).
    Long = 1,
    /// Short leg (`2` in SBE, `"short"` in JSON).
    Short = 2,
}

impl PositionSide {
    /// Returns the REST and WebSocket camelCase wire string (`"long"` or `"short"`).
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Long => "long",
            Self::Short => "short",
        }
    }

    /// Decodes an optional [`PositionSide`] from its SBE `u8` wire code
    /// (`0 => None`, `1 => Some(Long)`, `2 => Some(Short)`).
    #[must_use]
    #[inline]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Long),
            2 => Some(Self::Short),
            _ => None,
        }
    }

    /// Encodes this [`PositionSide`] to its SBE `u8` wire code (`1` or `2`).
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Encodes an optional [`PositionSide`] to its SBE `u8` wire code
    /// (`None => 0`, `Some(Long) => 1`, `Some(Short) => 2`).
    #[must_use]
    #[inline]
    pub const fn to_sbe_opt(side: Option<Self>) -> u8 {
        match side {
            None => 0,
            Some(Self::Long) => 1,
            Some(Self::Short) => 2,
        }
    }

    /// Returns the FIX 4.4 `PositionEffect (77)` character (`'O'` or `'C'`)
    /// for an order with `side` targeting this leg.
    #[must_use]
    #[inline]
    pub const fn to_fix_position_effect(self, side: Side) -> char {
        match (side, self) {
            (Side::Buy, Self::Long) | (Side::Sell, Self::Short) => 'O',
            (Side::Buy, Self::Short) | (Side::Sell, Self::Long) => 'C',
        }
    }

    /// Returns the FIX 4.4 `PositionEffect (77)` string (`"O"` or `"C"`)
    /// for an order with `side` targeting this leg.
    #[must_use]
    #[inline]
    pub const fn to_fix_position_effect_str(self, side: Side) -> &'static str {
        match (side, self) {
            (Side::Buy, Self::Long) | (Side::Sell, Self::Short) => "O",
            (Side::Buy, Self::Short) | (Side::Sell, Self::Long) => "C",
        }
    }

    /// Derives the [`PositionSide`] from FIX 4.4 `Side (54)` and `PositionEffect (77)`.
    ///
    /// Returns `None` for any `position_effect` value other than `"O"` or `"C"`.
    #[must_use]
    #[inline]
    pub fn from_fix_side_and_effect(side: Side, position_effect: &str) -> Option<Self> {
        match (side, position_effect) {
            (Side::Buy, "O") | (Side::Sell, "C") => Some(Self::Long),
            (Side::Buy, "C") | (Side::Sell, "O") => Some(Self::Short),
            _ => None,
        }
    }
}

impl fmt::Display for PositionSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reason a position-mode change request was rejected by the venue.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PositionModeRejectReason {
    /// Account holds at least one open derivative position.
    OpenPosition,
    /// Account has at least one live order on a derivative.
    LiveOrder,
    /// Account has at least one open conditional trigger on a derivative.
    OpenTrigger,
    /// Account identifier is unknown to the current run.
    UnknownAccount,
    /// Forward-compatible fallback for any unrecognized rejection reason.
    Other(String),
}

impl PositionModeRejectReason {
    /// Parses a server rejection reason string into a [`PositionModeRejectReason`].
    #[must_use]
    pub fn parse(reason: &str) -> Self {
        let head = reason.split([':', ' ']).next().unwrap_or(reason);
        match head {
            "OpenPosition" => Self::OpenPosition,
            "LiveOrder" => Self::LiveOrder,
            "OpenTrigger" => Self::OpenTrigger,
            "UnknownAccount" => Self::UnknownAccount,
            _ => Self::Other(reason.to_owned()),
        }
    }

    /// Extracts a [`PositionModeRejectReason`] from a REST `409 Conflict` [`Error::Api`].
    ///
    /// Returns `None` if `err` is not a `409` API error with a recognized position-mode
    /// conflict reason (`OpenPosition`, `LiveOrder`, `OpenTrigger`, or `UnknownAccount`).
    #[must_use]
    pub fn from_api_error(err: &Error) -> Option<Self> {
        match err {
            Error::Api {
                status: 409,
                reason,
                ..
            } => match Self::parse(reason) {
                Self::Other(_) => None,
                known => Some(known),
            },
            _ => None,
        }
    }

    /// Returns the canonical wire string for this rejection reason.
    #[must_use]
    #[inline]
    pub fn as_str(&self) -> &str {
        match self {
            Self::OpenPosition => "OpenPosition",
            Self::LiveOrder => "LiveOrder",
            Self::OpenTrigger => "OpenTrigger",
            Self::UnknownAccount => "UnknownAccount",
            Self::Other(s) => s.as_str(),
        }
    }
}

impl fmt::Display for PositionModeRejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for PositionModeRejectReason {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for PositionModeRejectReason {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(Self::parse(&s))
    }
}

/// Conditional trigger rejection reason (`0..=8` in SBE `TriggerRejected (126)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
#[non_exhaustive]
pub enum TriggerReject {
    /// `0`: Account is not listed in the current run.
    #[serde(alias = "UnknownAccount")]
    UnknownAccount = 0,
    /// `1`: Instrument is not listed in the current run.
    #[serde(alias = "UnknownInstrument")]
    UnknownInstrument = 1,
    /// `2`: Invalid trigger parameters (zero qty/level/price or expired instrument).
    #[serde(alias = "Invalid")]
    Invalid = 2,
    /// `3`: Duplicate `clOrdId` within the owner session.
    #[serde(alias = "DuplicateClOrdId")]
    DuplicateClOrdId = 3,
    /// `4`: No open trigger matches `clOrdId`.
    #[serde(alias = "UnknownTrigger")]
    UnknownTrigger = 4,
    /// `5`: Requesting session does not own the trigger.
    #[serde(alias = "NotOwner")]
    NotOwner = 5,
    /// `6`: Session-level check refused the trigger request.
    #[serde(alias = "Session")]
    Session = 6,
    /// `7`: Trigger quantity is outside the instrument's `[min_qty, max_qty]` bounds.
    #[serde(alias = "QuantityOutOfRange")]
    QuantityOutOfRange = 7,
    /// `8`: Missing or invalid `positionSide` for the account's position mode or instrument.
    #[serde(alias = "PositionSide")]
    PositionSide = 8,
}

impl TriggerReject {
    /// Decodes a [`TriggerReject`] from its SBE `TriggerRejected (126)` `u8` wire code.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::UnknownAccount),
            1 => Some(Self::UnknownInstrument),
            2 => Some(Self::Invalid),
            3 => Some(Self::DuplicateClOrdId),
            4 => Some(Self::UnknownTrigger),
            5 => Some(Self::NotOwner),
            6 => Some(Self::Session),
            7 => Some(Self::QuantityOutOfRange),
            8 => Some(Self::PositionSide),
            _ => None,
        }
    }

    /// Encodes this [`TriggerReject`] to its SBE `u8` wire code.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Returns the WebSocket camelCase wire string.
    #[must_use]
    pub const fn as_ws_str(self) -> &'static str {
        match self {
            Self::UnknownAccount => "unknownAccount",
            Self::UnknownInstrument => "unknownInstrument",
            Self::Invalid => "invalid",
            Self::DuplicateClOrdId => "duplicateClOrdId",
            Self::UnknownTrigger => "unknownTrigger",
            Self::NotOwner => "notOwner",
            Self::Session => "session",
            Self::QuantityOutOfRange => "quantityOutOfRange",
            Self::PositionSide => "positionSide",
        }
    }

    /// Returns the REST and FIX 4.4 `Text (58)` PascalCase wire string.
    #[must_use]
    pub const fn as_fix_str(self) -> &'static str {
        match self {
            Self::UnknownAccount => "UnknownAccount",
            Self::UnknownInstrument => "UnknownInstrument",
            Self::Invalid => "Invalid",
            Self::DuplicateClOrdId => "DuplicateClOrdId",
            Self::UnknownTrigger => "UnknownTrigger",
            Self::NotOwner => "NotOwner",
            Self::Session => "Session",
            Self::QuantityOutOfRange => "QuantityOutOfRange",
            Self::PositionSide => "PositionSide",
        }
    }
}

impl fmt::Display for TriggerReject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_fix_str())
    }
}

/// Execution instruction flags for new orders (`postOnly`, `reduceOnly`, and
/// optional hedge-mode `position_side`).
///
/// Maps to SBE `NewOrder (101)` `execInst: u8` (`0x01` post-only, `0x02` reduce-only,
/// `0x04` long leg, `0x08` short leg; never both leg bits) and FIX 4.4 `ExecInst (18)`
/// (`"6"`, `"E"`, or `"6 E"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExecInst {
    /// Post-only constraint: reject with `PostOnlyWouldCross` if the order would trade immediately.
    pub post_only: bool,
    /// Reduce-only constraint: reject with `ReduceOnlyWouldIncrease` if the order would increase position.
    pub reduce_only: bool,
    /// Optional hedge-mode position leg (`0x04` long, `0x08` short in SBE `NewOrder.execInst`).
    pub position_side: Option<PositionSide>,
}

impl ExecInst {
    /// SBE bit flag for post-only (`0x01`).
    pub const BIT_POST_ONLY: u8 = 0x01;
    /// SBE bit flag for reduce-only (`0x02`).
    pub const BIT_REDUCE_ONLY: u8 = 0x02;
    /// SBE bit flag for hedge-mode long leg (`0x04`, `1 << 2`).
    pub const BIT_LONG_LEG: u8 = 0x04;
    /// SBE bit flag for hedge-mode short leg (`0x08`, `1 << 3`).
    pub const BIT_SHORT_LEG: u8 = 0x08;
    /// Empty execution instructions (no flags or leg set).
    pub const NONE: Self = Self {
        post_only: false,
        reduce_only: false,
        position_side: None,
    };
    /// Post-only execution instruction.
    pub const POST_ONLY: Self = Self {
        post_only: true,
        reduce_only: false,
        position_side: None,
    };
    /// Reduce-only execution instruction.
    pub const REDUCE_ONLY: Self = Self {
        post_only: false,
        reduce_only: true,
        position_side: None,
    };
    /// Hedge-mode long leg execution instruction (`BIT_LONG_LEG = 0x04`).
    pub const LONG_LEG: Self = Self {
        post_only: false,
        reduce_only: false,
        position_side: Some(PositionSide::Long),
    };
    /// Hedge-mode short leg execution instruction (`BIT_SHORT_LEG = 0x08`).
    pub const SHORT_LEG: Self = Self {
        post_only: false,
        reduce_only: false,
        position_side: Some(PositionSide::Short),
    };

    /// Returns a copy with `post_only` enabled.
    #[must_use]
    #[inline]
    pub const fn with_post_only(mut self) -> Self {
        self.post_only = true;
        self
    }

    /// Returns a copy with `reduce_only` enabled.
    #[must_use]
    #[inline]
    pub const fn with_reduce_only(mut self) -> Self {
        self.reduce_only = true;
        self
    }

    /// Returns a copy targeting the given hedge-mode `position_side`.
    #[must_use]
    #[inline]
    pub const fn with_position_side(mut self, side: PositionSide) -> Self {
        self.position_side = Some(side);
        self
    }

    /// Decodes [`ExecInst`] from the SBE `execInst` bitfield.
    ///
    /// If both `BIT_LONG_LEG` and `BIT_SHORT_LEG` are set, `position_side` is `None`.
    #[must_use]
    #[inline]
    pub const fn from_sbe(bits: u8) -> Self {
        let position_side = match (
            (bits & Self::BIT_LONG_LEG) != 0,
            (bits & Self::BIT_SHORT_LEG) != 0,
        ) {
            (true, false) => Some(PositionSide::Long),
            (false, true) => Some(PositionSide::Short),
            _ => None,
        };
        Self {
            post_only: (bits & Self::BIT_POST_ONLY) != 0,
            reduce_only: (bits & Self::BIT_REDUCE_ONLY) != 0,
            position_side,
        }
    }

    /// Encodes [`ExecInst`] to the SBE `execInst` bitfield (`0x01` | `0x02` | `0x04` | `0x08`).
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        let mut bits = 0u8;
        if self.post_only {
            bits |= Self::BIT_POST_ONLY;
        }
        if self.reduce_only {
            bits |= Self::BIT_REDUCE_ONLY;
        }
        match self.position_side {
            Some(PositionSide::Long) => bits |= Self::BIT_LONG_LEG,
            Some(PositionSide::Short) => bits |= Self::BIT_SHORT_LEG,
            None => {}
        }
        bits
    }

    /// Encodes [`ExecInst`] to its FIX 4.4 `ExecInst (18)` wire string, if any flag is set.
    #[must_use]
    #[inline]
    pub const fn to_fix(self) -> Option<&'static str> {
        match (self.post_only, self.reduce_only) {
            (false, false) => None,
            (true, false) => Some("6"),
            (false, true) => Some("E"),
            (true, true) => Some("6 E"),
        }
    }

    /// Returns `true` when no flag or position leg is set.
    #[must_use]
    #[inline]
    pub const fn is_empty(self) -> bool {
        !self.post_only && !self.reduce_only && self.position_side.is_none()
    }
}

/// Scope of a mass cancel request (`All` or single `Instrument`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum MassCancelScope {
    /// Cancel across all instruments (`0` in SBE, `"7"` in FIX `MassCancelRequestType (530)`).
    All = 0,
    /// Cancel on a single instrument (`1` in SBE, `"1"` in FIX `MassCancelRequestType (530)`).
    Instrument = 1,
}

impl MassCancelScope {
    /// Decodes a [`MassCancelScope`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::All),
            1 => Some(Self::Instrument),
            _ => None,
        }
    }

    /// Encodes this [`MassCancelScope`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Encodes this [`MassCancelScope`] to its FIX 4.4 `MassCancelRequestType (530)` string.
    #[must_use]
    #[inline]
    pub const fn to_fix(self) -> &'static str {
        match self {
            Self::All => "7",
            Self::Instrument => "1",
        }
    }
}

/// Side filter for SBE `MassCancel (107)` and `MassCancelReport (130)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MassCancelSide {
    /// Cancel buy orders only (`0`).
    Buy = 0,
    /// Cancel sell orders only (`1`).
    Sell = 1,
    /// Cancel both buy and sell orders (`2`).
    Both = 2,
}

impl MassCancelSide {
    /// Decodes a [`MassCancelSide`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Buy),
            1 => Some(Self::Sell),
            2 => Some(Self::Both),
            _ => None,
        }
    }

    /// Encodes this [`MassCancelSide`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Converts an optional [`Side`] filter into a [`MassCancelSide`].
    #[must_use]
    #[inline]
    pub const fn from_opt_side(side: Option<Side>) -> Self {
        match side {
            Some(Side::Buy) => Self::Buy,
            Some(Side::Sell) => Self::Sell,
            None => Self::Both,
        }
    }
}

/// Outcome code carried in SBE `MassCancelReport (130)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
#[non_exhaustive]
pub enum MassCancelOutcome {
    /// Mass cancel was applied (`0`).
    Applied = 0,
    /// Mass cancel was rejected (`1`).
    Rejected = 1,
}

impl MassCancelOutcome {
    /// Decodes a [`MassCancelOutcome`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Applied),
            1 => Some(Self::Rejected),
            _ => None,
        }
    }

    /// Encodes this [`MassCancelOutcome`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }
}

/// Order or book side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum Side {
    /// Buy / Bid (`0` in SBE, `"1"` in FIX, `"buy"` in order JSON, `"bid"` in book/trade JSON).
    #[serde(alias = "bid")]
    Buy = 0,
    /// Sell / Ask (`1` in SBE, `"2"` in FIX, `"sell"` in order JSON, `"ask"` in book/trade JSON).
    #[serde(alias = "ask")]
    Sell = 1,
}

impl Side {
    /// Decodes a [`Side`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Buy),
            1 => Some(Self::Sell),
            _ => None,
        }
    }

    /// Encodes this [`Side`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Encodes this [`Side`] to its FIX 4.4 tag 54 value (`"1"` or `"2"`).
    #[must_use]
    #[inline]
    pub const fn to_fix(self) -> &'static str {
        match self {
            Self::Buy => "1",
            Self::Sell => "2",
        }
    }

    /// Returns the REST and WebSocket camelCase wire string (`"buy"` or `"sell"`).
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

/// Order type for WebSocket and SBE order entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum OrderType {
    /// Limit order (`0` in SBE, `"limit"` in JSON).
    Limit = 0,
    /// Market order (`1` in SBE, `"market"` in JSON).
    Market = 1,
}

impl OrderType {
    /// Decodes an [`OrderType`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Limit),
            1 => Some(Self::Market),
            _ => None,
        }
    }

    /// Encodes this [`OrderType`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }
}

/// FIX 4.4 `OrdType (40)` values supported by Xynthex.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FixOrdType {
    /// `"1"`: Market.
    Market,
    /// `"2"`: Limit.
    Limit,
    /// `"3"`: Stop (market trigger).
    Stop,
    /// `"4"`: Stop Limit (limit trigger).
    StopLimit,
    /// `"J"`: Market If Touched (take-profit trigger).
    MarketIfTouched,
}

impl FixOrdType {
    /// Returns the FIX 4.4 tag 40 wire string.
    #[must_use]
    #[inline]
    pub const fn to_fix(self) -> &'static str {
        match self {
            Self::Market => "1",
            Self::Limit => "2",
            Self::Stop => "3",
            Self::StopLimit => "4",
            Self::MarketIfTouched => "J",
        }
    }
}

/// Time-in-force policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum Tif {
    /// Good-Til-Cancelled (`0` in SBE, `"1"` in FIX, `"gtc"` in JSON).
    Gtc = 0,
    /// Immediate-Or-Cancel (`1` in SBE, `"3"` in FIX, `"ioc"` in JSON).
    Ioc = 1,
    /// Fill-Or-Kill (`2` in SBE, `"4"` in FIX, `"fok"` in JSON).
    Fok = 2,
}

impl Tif {
    /// Decodes a [`Tif`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Gtc),
            1 => Some(Self::Ioc),
            2 => Some(Self::Fok),
            _ => None,
        }
    }

    /// Encodes this [`Tif`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Encodes this [`Tif`] to its FIX 4.4 tag 59 wire string.
    #[must_use]
    #[inline]
    pub const fn to_fix(self) -> &'static str {
        match self {
            Self::Gtc => "1",
            Self::Ioc => "3",
            Self::Fok => "4",
        }
    }
}

/// Cancel-on-disconnect session policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum CodMode {
    /// Use the account's default cancel-on-disconnect setting (`0` in SBE).
    #[default]
    AccountDefault = 0,
    /// Enable cancel-on-disconnect (`1` in SBE).
    On = 1,
    /// Disable cancel-on-disconnect (`2` in SBE).
    Off = 2,
}

impl CodMode {
    /// Decodes a [`CodMode`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::AccountDefault),
            1 => Some(Self::On),
            2 => Some(Self::Off),
            _ => None,
        }
    }

    /// Encodes this [`CodMode`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }
}

/// Identifier selector for cancel and replace requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum OrderLookupBy {
    /// Lookup by exchange `orderId` (`0` in SBE).
    OrderId = 0,
    /// Lookup by session `clOrdId` (`1` in SBE).
    ClOrdId = 1,
}

impl OrderLookupBy {
    /// Encodes this [`OrderLookupBy`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }
}

/// Price source evaluated by a conditional trigger order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum TriggerSource {
    /// Last traded price (`0` in SBE, `"1"` in FIX).
    Last = 0,
    /// Instrument mark price (`1` in SBE, `"2"` in FIX).
    Mark = 1,
    /// Underlying index price (`2` in SBE, `"3"` in FIX).
    Index = 2,
}

impl TriggerSource {
    /// Decodes a [`TriggerSource`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Last),
            1 => Some(Self::Mark),
            2 => Some(Self::Index),
            _ => None,
        }
    }

    /// Encodes this [`TriggerSource`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }

    /// Encodes this [`TriggerSource`] to its FIX 4.4 tag 20019 value.
    #[must_use]
    #[inline]
    pub const fn to_fix(self) -> &'static str {
        match self {
            Self::Last => "1",
            Self::Mark => "2",
            Self::Index => "3",
        }
    }
}

/// Comparison operator for conditional triggers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[repr(u8)]
pub enum TriggerOp {
    /// Trigger fires when source price is greater than or equal to `level` (`0` in SBE).
    AtOrAbove = 0,
    /// Trigger fires when source price is less than or equal to `level` (`1` in SBE).
    AtOrBelow = 1,
}

impl TriggerOp {
    /// Decodes a [`TriggerOp`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::AtOrAbove),
            1 => Some(Self::AtOrBelow),
            _ => None,
        }
    }

    /// Encodes this [`TriggerOp`] to its SBE `u8` wire value.
    #[must_use]
    #[inline]
    pub const fn to_sbe(self) -> u8 {
        self as u8
    }
}

/// Instrument product class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[repr(u8)]
#[non_exhaustive]
pub enum InstrumentKind {
    /// Spot market (`0`).
    #[serde(alias = "spot")]
    Spot = 0,
    /// Dated future (`1`).
    #[serde(alias = "future")]
    Future = 1,
    /// Perpetual swap (`2`).
    #[serde(alias = "perpetual")]
    Perpetual = 2,
    /// European option (`3`).
    #[serde(alias = "option")]
    Option = 3,
}

impl InstrumentKind {
    /// Decodes an [`InstrumentKind`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Spot),
            1 => Some(Self::Future),
            2 => Some(Self::Perpetual),
            3 => Some(Self::Option),
            _ => None,
        }
    }
}

/// Option right (`putCall`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[repr(u8)]
pub enum PutCall {
    /// Not an option (`0`).
    #[serde(alias = "none")]
    None = 0,
    /// Call option (`1`).
    #[serde(alias = "call")]
    Call = 1,
    /// Put option (`2`).
    #[serde(alias = "put")]
    Put = 2,
}

impl PutCall {
    /// Decodes a [`PutCall`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::None),
            1 => Some(Self::Call),
            2 => Some(Self::Put),
            _ => None,
        }
    }
}

/// Lifecycle status of an instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
#[repr(u8)]
#[non_exhaustive]
pub enum InstrumentStatus {
    /// Active for trading (`0`).
    #[serde(alias = "active")]
    Active = 0,
    /// Temporarily halted (`1`).
    #[serde(alias = "halted")]
    Halted = 1,
    /// Undergoing expiry settlement (`2`).
    #[serde(alias = "settling")]
    Settling = 2,
    /// Expired (`3`).
    #[serde(alias = "expired")]
    Expired = 3,
}

impl InstrumentStatus {
    /// Decodes an [`InstrumentStatus`] from its SBE `u8` wire value.
    #[must_use]
    pub const fn from_sbe(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Active),
            1 => Some(Self::Halted),
            2 => Some(Self::Settling),
            3 => Some(Self::Expired),
            _ => None,
        }
    }
}

/// Client connection configuration for all Xynthex gateways.
#[derive(Clone)]
pub struct ClientConfig {
    /// REST base origin (e.g. `"https://xynthex.quantstratum.com"`).
    pub rest_origin: String,
    /// WebSocket URL (e.g. `"wss://xynthex.quantstratum.com/ws"`).
    pub ws_url: String,
    /// Hostname for FIX 4.4, SBE-OE, and SBE-MD TLS gateways.
    pub host: String,
    /// FIX 4.4 TLS port (default `9878`).
    pub fix_port: u16,
    /// SBE Order Entry (FIXP) TLS port (default `9879`).
    pub sbe_oe_port: u16,
    /// SBE Market Data TLS port (default `9880`).
    pub sbe_md_port: u16,
    /// Optional numeric account identifier (required for FIX and SBE-OE).
    pub account_id: Option<u32>,
    /// Optional Ed25519 bearer / API token (redacted in `Debug` output).
    pub token: Option<String>,
    /// Request and handshake timeout.
    pub timeout: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            rest_origin: DEFAULT_REST_ORIGIN.to_owned(),
            ws_url: DEFAULT_WS_URL.to_owned(),
            host: DEFAULT_HOST.to_owned(),
            fix_port: DEFAULT_FIX_PORT,
            sbe_oe_port: DEFAULT_SBE_OE_PORT,
            sbe_md_port: DEFAULT_SBE_MD_PORT,
            account_id: None,
            token: None,
            timeout: DEFAULT_CONNECT_TIMEOUT,
        }
    }
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig")
            .field("rest_origin", &self.rest_origin)
            .field("ws_url", &self.ws_url)
            .field("host", &self.host)
            .field("fix_port", &self.fix_port)
            .field("sbe_oe_port", &self.sbe_oe_port)
            .field("sbe_md_port", &self.sbe_md_port)
            .field("account_id", &self.account_id)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// Opens a rustls TLS connection to `host:port` using Mozilla's `webpki-roots`,
/// bounded by `deadline`.
///
/// # Errors
///
/// Returns [`Error::ConnectTimeout`] if TCP connect or the TLS handshake does not
/// finish before `deadline`, [`Error::Io`] if TCP connection or TLS handshake fails,
/// or [`Error::Tls`] if `host` is not a valid DNS name or IP address.
pub(crate) async fn connect_tls_with_deadline(
    host: &str,
    port: u16,
    deadline: Instant,
    timeout: Duration,
) -> Result<TlsStream<TcpStream>> {
    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls_cfg = RustlsClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Tls(format!("invalid tls protocol versions: {e}")))?
        .with_root_certificates(root_store)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(tls_cfg));

    let server_name = ServerName::try_from(host.to_owned())
        .map_err(|e| Error::Tls(format!("invalid server name '{host}': {e}")))?;

    let tcp = tokio::time::timeout_at(deadline, TcpStream::connect((host, port)))
        .await
        .map_err(|_| Error::ConnectTimeout {
            timeout,
            stage: "tcp",
        })??;
    let _ = tcp.set_nodelay(true);
    let stream = tokio::time::timeout_at(deadline, connector.connect(server_name, tcp))
        .await
        .map_err(|_| Error::ConnectTimeout {
            timeout,
            stage: "tls",
        })??;
    Ok(stream)
}

/// Reads bytes into `read_buf` until `extract` yields a complete frame, enforcing
/// an absolute `deadline` for an initial connect/logon handshake.
///
/// Cancellation safe: `read_buf` is preserved across polls, and already-buffered
/// bytes are drained before declaring a timeout.
pub(crate) async fn read_frame_with_deadline<S, F>(
    stream: &mut S,
    read_buf: &mut BytesMut,
    deadline: Instant,
    timeout: Duration,
    stage: &'static str,
    closed: &mut bool,
    mut extract: F,
) -> Result<Vec<u8>>
where
    S: AsyncRead + Unpin,
    F: FnMut(&mut BytesMut) -> Result<Option<Vec<u8>>>,
{
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(frame) = extract(read_buf)? {
            return Ok(frame);
        }

        let immediate = std::future::poll_fn(|cx| {
            let mut rb = ReadBuf::new(&mut chunk);
            match Pin::new(&mut *stream).poll_read(cx, &mut rb) {
                Poll::Ready(Ok(())) => Poll::Ready(Some(Ok(rb.filled().len()))),
                Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
                Poll::Pending => Poll::Ready(None),
            }
        })
        .await;

        match immediate {
            Some(Ok(0)) => {
                *closed = true;
                return Err(Error::ConnectionClosed);
            }
            Some(Ok(n)) => {
                if let Some(slice) = chunk.get(..n) {
                    read_buf.extend_from_slice(slice);
                }
                continue;
            }
            Some(Err(err)) => {
                if err.kind() != std::io::ErrorKind::TimedOut {
                    *closed = true;
                }
                return Err(err.into());
            }
            None => {}
        }

        if Instant::now() >= deadline {
            *closed = true;
            return Err(Error::ConnectTimeout { timeout, stage });
        }

        match tokio::time::timeout_at(deadline, stream.read_buf(read_buf)).await {
            Ok(Ok(0)) => {
                *closed = true;
                return Err(Error::ConnectionClosed);
            }
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                if err.kind() != std::io::ErrorKind::TimedOut {
                    *closed = true;
                }
                return Err(err.into());
            }
            Err(_) => {
                *closed = true;
                return Err(Error::ConnectTimeout { timeout, stage });
            }
        }
    }
}

/// Reads bytes into `read_buf` until `extract` yields a complete frame, enforcing
/// a silent-cut liveness limit anchored at `last_rx` across cancelled calls.
///
/// Cancellation safe: `last_rx` and `read_buf` live on the client struct, so
/// cancelling the future in `tokio::select!` preserves both buffered bytes and
/// the elapsed liveness window. Before declaring a timeout, any bytes already
/// buffered in the OS socket or TLS record layer are drained via a non-blocking
/// immediate poll so an application pause longer than `liveness_timeout` does
/// not close a live session.
pub(crate) async fn read_frame_with_liveness<S, F>(
    stream: &mut S,
    read_buf: &mut BytesMut,
    last_rx: &mut Instant,
    liveness_timeout: Duration,
    heartbeat_timeout_ms: &mut Option<u64>,
    closed: &mut bool,
    mut extract: F,
) -> Result<Vec<u8>>
where
    S: AsyncRead + Unpin,
    F: FnMut(&mut BytesMut) -> Result<Option<Vec<u8>>>,
{
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(frame) = extract(read_buf)? {
            return Ok(frame);
        }

        let immediate = std::future::poll_fn(|cx| {
            let mut rb = ReadBuf::new(&mut chunk);
            match Pin::new(&mut *stream).poll_read(cx, &mut rb) {
                Poll::Ready(Ok(())) => Poll::Ready(Some(Ok(rb.filled().len()))),
                Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
                Poll::Pending => Poll::Ready(None),
            }
        })
        .await;

        match immediate {
            Some(Ok(0)) => {
                *closed = true;
                return Err(Error::ConnectionClosed);
            }
            Some(Ok(n)) => {
                *last_rx = Instant::now();
                if let Some(slice) = chunk.get(..n) {
                    read_buf.extend_from_slice(slice);
                }
                continue;
            }
            Some(Err(err)) => {
                if err.kind() != std::io::ErrorKind::TimedOut {
                    *closed = true;
                }
                return Err(err.into());
            }
            None => {}
        }

        let remaining = liveness_timeout.saturating_sub(last_rx.elapsed());
        if remaining.is_zero() {
            let limit_ms = u64::try_from(liveness_timeout.as_millis()).unwrap_or(u64::MAX);
            *closed = true;
            *heartbeat_timeout_ms = Some(limit_ms);
            return Err(Error::HeartbeatTimeout { limit_ms });
        }

        match tokio::time::timeout(remaining, stream.read_buf(read_buf)).await {
            Ok(Ok(0)) => {
                *closed = true;
                return Err(Error::ConnectionClosed);
            }
            Ok(Ok(_)) => {
                *last_rx = Instant::now();
            }
            Ok(Err(err)) => {
                if err.kind() != std::io::ErrorKind::TimedOut {
                    *closed = true;
                }
                return Err(err.into());
            }
            Err(_) => {
                let limit_ms = u64::try_from(liveness_timeout.as_millis()).unwrap_or(u64::MAX);
                *closed = true;
                *heartbeat_timeout_ms = Some(limit_ms);
                return Err(Error::HeartbeatTimeout { limit_ms });
            }
        }
    }
}

/// Serde helpers for decimal-string-encoded integers in REST and WebSocket JSON.
pub mod str_num {
    use serde::{Deserialize, Deserializer, Serializer};

    /// Serializes a `u64` as a base-10 string.
    ///
    /// # Errors
    ///
    /// Returns any serializer error.
    pub fn serialize_u64<S: Serializer>(v: &u64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.to_string())
    }

    /// Deserializes a `u64` from a base-10 string.
    ///
    /// # Errors
    ///
    /// Returns a deserialization error if the string is not a valid `u64`.
    pub fn deserialize_u64<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        let raw = String::deserialize(d)?;
        raw.parse::<u64>().map_err(serde::de::Error::custom)
    }

    /// Serializes an `Option<u64>` as an optional base-10 string.
    ///
    /// # Errors
    ///
    /// Returns any serializer error.
    pub fn serialize_opt_u64<S: Serializer>(v: &Option<u64>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(n) => s.serialize_some(&n.to_string()),
            None => s.serialize_none(),
        }
    }

    /// Deserializes an `Option<u64>` from an optional base-10 string.
    ///
    /// # Errors
    ///
    /// Returns a deserialization error if present and not a valid `u64`.
    pub fn deserialize_opt_u64<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
        let opt = Option::<String>::deserialize(d)?;
        match opt {
            Some(raw) => raw
                .parse::<u64>()
                .map(Some)
                .map_err(serde::de::Error::custom),
            None => Ok(None),
        }
    }

    /// Serializes a `u128` as a base-10 string.
    ///
    /// # Errors
    ///
    /// Returns any serializer error.
    pub fn serialize_u128<S: Serializer>(v: &u128, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.to_string())
    }

    /// Deserializes a `u128` from a base-10 string.
    ///
    /// # Errors
    ///
    /// Returns a deserialization error if the string is not a valid `u128`.
    pub fn deserialize_u128<'de, D: Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
        let raw = String::deserialize(d)?;
        raw.parse::<u128>().map_err(serde::de::Error::custom)
    }

    /// Serializes an `i128` as a signed base-10 string.
    ///
    /// # Errors
    ///
    /// Returns any serializer error.
    pub fn serialize_i128<S: Serializer>(v: &i128, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.to_string())
    }

    /// Deserializes an `i128` from a signed base-10 string.
    ///
    /// # Errors
    ///
    /// Returns a deserialization error if the string is not a valid `i128`.
    pub fn deserialize_i128<'de, D: Deserializer<'de>>(d: D) -> Result<i128, D::Error> {
        let raw = String::deserialize(d)?;
        raw.parse::<i128>().map_err(serde::de::Error::custom)
    }

    /// Serde `with` module for `Option<u64>` encoded as a decimal string.
    pub mod opt_u64_serde {
        use serde::{Deserializer, Serializer};

        /// Serializes an `Option<u64>` as an optional base-10 string.
        ///
        /// # Errors
        ///
        /// Returns any serializer error.
        pub fn serialize<S: Serializer>(v: &Option<u64>, s: S) -> Result<S::Ok, S::Error> {
            super::serialize_opt_u64(v, s)
        }

        /// Deserializes an `Option<u64>` from an optional base-10 string.
        ///
        /// # Errors
        ///
        /// Returns a deserialization error if present and not a valid `u64`.
        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
            super::deserialize_opt_u64(d)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reason_codes_cover_zero_through_thirty_six() {
        for code in 0..=36u16 {
            let reason = ReasonCode::from_code(code).expect("valid S1 code");
            assert_eq!(ReasonCode::from_u16(code), Some(reason));
            assert_eq!(reason.as_u16(), code);
            assert!(!reason.as_str().is_empty());
        }
        assert_eq!(
            ReasonCode::from_u16(32),
            Some(ReasonCode::PostOnlyWouldCross)
        );
        assert_eq!(
            ReasonCode::PostOnlyWouldCross.as_str(),
            "PostOnlyWouldCross"
        );
        assert_eq!(
            ReasonCode::from_u16(33),
            Some(ReasonCode::ReduceOnlyWouldIncrease)
        );
        assert_eq!(
            ReasonCode::ReduceOnlyWouldIncrease.as_str(),
            "ReduceOnlyWouldIncrease"
        );
        assert_eq!(ReasonCode::from_u16(34), Some(ReasonCode::UnknownPosition));
        assert_eq!(ReasonCode::UnknownPosition.as_str(), "UnknownPosition");
        assert_eq!(ReasonCode::from_u16(35), Some(ReasonCode::PositionSide));
        assert_eq!(ReasonCode::PositionSide.as_str(), "PositionSide");
        assert_eq!(
            serde_json::to_string(&ReasonCode::PositionSide).unwrap(),
            "\"PositionSide\""
        );
        assert_eq!(
            serde_json::from_str::<ReasonCode>("\"PositionSide\"").unwrap(),
            ReasonCode::PositionSide
        );
        assert_eq!(
            ReasonCode::from_u16(36),
            Some(ReasonCode::InvalidDisplayQty)
        );
        assert_eq!(ReasonCode::InvalidDisplayQty.as_str(), "InvalidDisplayQty");
        assert_eq!(
            serde_json::to_string(&ReasonCode::InvalidDisplayQty).unwrap(),
            "\"InvalidDisplayQty\""
        );
        assert_eq!(
            serde_json::from_str::<ReasonCode>("\"InvalidDisplayQty\"").unwrap(),
            ReasonCode::InvalidDisplayQty
        );
        assert_eq!(ReasonCode::from_code(37), None);
        assert_eq!(ReasonCode::from_code(u16::MAX), None);
    }

    #[test]
    fn cancel_reason_and_v1_1_4_flags_round_trip() {
        for code in 0..=12u8 {
            let reason = CancelReason::from_sbe(code).expect("valid cancel reason");
            assert_eq!(reason.to_sbe(), code);
            assert!(!reason.as_ws_str().is_empty());
            assert!(!reason.as_fix_str().is_empty());
        }
        assert_eq!(CancelReason::from_sbe(10), Some(CancelReason::ReduceOnly));
        assert_eq!(CancelReason::ReduceOnly.as_ws_str(), "reduceOnly");
        assert_eq!(CancelReason::ReduceOnly.as_fix_str(), "ReduceOnly");
        assert_eq!(
            serde_json::to_string(&CancelReason::ReduceOnly).unwrap(),
            "\"reduceOnly\""
        );
        assert_eq!(
            serde_json::from_str::<CancelReason>("\"reduceOnly\"").unwrap(),
            CancelReason::ReduceOnly
        );
        assert_eq!(CancelReason::from_sbe(11), Some(CancelReason::Expired));
        assert_eq!(CancelReason::Expired.as_ws_str(), "expired");
        assert_eq!(CancelReason::Expired.as_fix_str(), "Expired");
        assert_eq!(
            serde_json::to_string(&CancelReason::Expired).unwrap(),
            "\"expired\""
        );
        assert_eq!(
            serde_json::from_str::<CancelReason>("\"expired\"").unwrap(),
            CancelReason::Expired
        );
        assert_eq!(CancelReason::from_sbe(12), Some(CancelReason::PriceBand));
        assert_eq!(CancelReason::PriceBand.as_ws_str(), "priceBand");
        assert_eq!(CancelReason::PriceBand.as_fix_str(), "PriceBand");
        assert_eq!(
            serde_json::to_string(&CancelReason::PriceBand).unwrap(),
            "\"priceBand\""
        );
        assert_eq!(
            serde_json::from_str::<CancelReason>("\"priceBand\"").unwrap(),
            CancelReason::PriceBand
        );
        assert_eq!(CancelReason::from_sbe(13), None);

        assert_eq!(ExecInst::NONE.to_sbe(), 0x00);
        assert_eq!(ExecInst::NONE.to_fix(), None);
        assert!(ExecInst::NONE.is_empty());

        assert_eq!(ExecInst::POST_ONLY.to_sbe(), 0x01);
        assert_eq!(ExecInst::POST_ONLY.to_fix(), Some("6"));
        assert_eq!(ExecInst::from_sbe(0x01), ExecInst::POST_ONLY);

        assert_eq!(ExecInst::REDUCE_ONLY.to_sbe(), 0x02);
        assert_eq!(ExecInst::REDUCE_ONLY.to_fix(), Some("E"));
        assert_eq!(ExecInst::from_sbe(0x02), ExecInst::REDUCE_ONLY);

        let both = ExecInst {
            post_only: true,
            reduce_only: true,
            position_side: None,
        };
        assert_eq!(both.to_sbe(), 0x03);
        assert_eq!(both.to_fix(), Some("6 E"));
        assert_eq!(ExecInst::from_sbe(0x03), both);

        assert_eq!(ExecInst::LONG_LEG.to_sbe(), 0x04);
        assert_eq!(ExecInst::SHORT_LEG.to_sbe(), 0x08);
        assert_eq!(ExecInst::from_sbe(0x04), ExecInst::LONG_LEG);
        assert_eq!(ExecInst::from_sbe(0x08), ExecInst::SHORT_LEG);
        assert_eq!(
            ExecInst::POST_ONLY
                .with_position_side(PositionSide::Long)
                .to_sbe(),
            0x05
        );
        assert_eq!(
            ExecInst::REDUCE_ONLY
                .with_position_side(PositionSide::Short)
                .to_sbe(),
            0x0A
        );
        // Both leg bits set simultaneously are invalid and decode to no leg.
        assert_eq!(ExecInst::from_sbe(0x0C).position_side, None);
    }

    #[test]
    fn hedge_mode_types_round_trip_serde_sbe_and_fix() {
        // PositionMode
        assert_eq!(PositionMode::default(), PositionMode::OneWay);
        assert_eq!(
            serde_json::to_string(&PositionMode::OneWay).unwrap(),
            "\"oneWay\""
        );
        assert_eq!(
            serde_json::to_string(&PositionMode::Hedge).unwrap(),
            "\"hedge\""
        );
        assert_eq!(
            serde_json::from_str::<PositionMode>("\"hedge\"").unwrap(),
            PositionMode::Hedge
        );

        // PositionSide: JSON, SBE, and FIX 77
        assert_eq!(
            serde_json::to_string(&PositionSide::Long).unwrap(),
            "\"long\""
        );
        assert_eq!(
            serde_json::to_string(&PositionSide::Short).unwrap(),
            "\"short\""
        );
        assert_eq!(PositionSide::to_sbe_opt(None), 0);
        assert_eq!(PositionSide::to_sbe_opt(Some(PositionSide::Long)), 1);
        assert_eq!(PositionSide::to_sbe_opt(Some(PositionSide::Short)), 2);
        assert_eq!(PositionSide::from_sbe(0), None);
        assert_eq!(PositionSide::from_sbe(1), Some(PositionSide::Long));
        assert_eq!(PositionSide::from_sbe(2), Some(PositionSide::Short));
        assert_eq!(PositionSide::from_sbe(3), None);

        assert_eq!(PositionSide::Long.to_fix_position_effect(Side::Buy), 'O');
        assert_eq!(PositionSide::Short.to_fix_position_effect(Side::Buy), 'C');
        assert_eq!(PositionSide::Long.to_fix_position_effect(Side::Sell), 'C');
        assert_eq!(PositionSide::Short.to_fix_position_effect(Side::Sell), 'O');
        assert_eq!(
            PositionSide::from_fix_side_and_effect(Side::Buy, "O"),
            Some(PositionSide::Long)
        );
        assert_eq!(
            PositionSide::from_fix_side_and_effect(Side::Buy, "C"),
            Some(PositionSide::Short)
        );
        assert_eq!(
            PositionSide::from_fix_side_and_effect(Side::Sell, "C"),
            Some(PositionSide::Long)
        );
        assert_eq!(
            PositionSide::from_fix_side_and_effect(Side::Sell, "O"),
            Some(PositionSide::Short)
        );
        assert_eq!(PositionSide::from_fix_side_and_effect(Side::Buy, "R"), None);

        // PositionModeRejectReason
        assert_eq!(
            PositionModeRejectReason::parse("OpenPosition"),
            PositionModeRejectReason::OpenPosition
        );
        assert_eq!(
            PositionModeRejectReason::parse("LiveOrder"),
            PositionModeRejectReason::LiveOrder
        );
        assert_eq!(
            PositionModeRejectReason::parse("OpenTrigger"),
            PositionModeRejectReason::OpenTrigger
        );
        assert_eq!(
            PositionModeRejectReason::parse("UnknownAccount"),
            PositionModeRejectReason::UnknownAccount
        );
        assert_eq!(
            PositionModeRejectReason::parse("FutureReason"),
            PositionModeRejectReason::Other("FutureReason".to_owned())
        );

        // TriggerReject 0..=8
        for code in 0..=8u8 {
            let rej = TriggerReject::from_sbe(code).expect("valid TriggerReject code");
            assert_eq!(rej.to_sbe(), code);
            assert!(!rej.as_ws_str().is_empty());
            assert!(!rej.as_fix_str().is_empty());
        }
        assert_eq!(
            TriggerReject::from_sbe(8),
            Some(TriggerReject::PositionSide)
        );
        assert_eq!(TriggerReject::PositionSide.as_ws_str(), "positionSide");
        assert_eq!(TriggerReject::PositionSide.as_fix_str(), "PositionSide");
        assert_eq!(
            serde_json::from_str::<TriggerReject>("\"positionSide\"").unwrap(),
            TriggerReject::PositionSide
        );
        assert_eq!(
            serde_json::from_str::<TriggerReject>("\"PositionSide\"").unwrap(),
            TriggerReject::PositionSide
        );
        assert_eq!(TriggerReject::from_sbe(9), None);
    }

    #[test]
    fn mass_cancel_enums_round_trip() {
        assert_eq!(MassCancelScope::from_sbe(0), Some(MassCancelScope::All));
        assert_eq!(MassCancelScope::All.to_fix(), "7");
        assert_eq!(
            MassCancelScope::from_sbe(1),
            Some(MassCancelScope::Instrument)
        );
        assert_eq!(MassCancelScope::Instrument.to_fix(), "1");
        assert_eq!(MassCancelScope::from_sbe(2), None);

        assert_eq!(MassCancelSide::from_sbe(0), Some(MassCancelSide::Buy));
        assert_eq!(MassCancelSide::from_sbe(1), Some(MassCancelSide::Sell));
        assert_eq!(MassCancelSide::from_sbe(2), Some(MassCancelSide::Both));
        assert_eq!(MassCancelSide::from_opt_side(None), MassCancelSide::Both);
        assert_eq!(
            MassCancelSide::from_opt_side(Some(Side::Buy)),
            MassCancelSide::Buy
        );
        assert_eq!(MassCancelSide::from_sbe(3), None);

        assert_eq!(
            MassCancelOutcome::from_sbe(0),
            Some(MassCancelOutcome::Applied)
        );
        assert_eq!(
            MassCancelOutcome::from_sbe(1),
            Some(MassCancelOutcome::Rejected)
        );
        assert_eq!(MassCancelOutcome::from_sbe(2), None);
    }

    #[test]
    fn dec128_round_trips_positive_and_negative_mantissas() {
        let pos = Dec128::from_parts(123_456, 4);
        assert_eq!(pos.mantissa(), 123_456);
        assert_eq!(pos.to_string(), "12.3456");

        let neg = Dec128::from_parts(-5, 3);
        assert_eq!(neg.mantissa(), -5);
        assert_eq!(neg.to_string(), "-0.005");

        let int = Dec128::from_parts(42, 0);
        assert_eq!(int.to_string(), "42");
    }

    #[test]
    fn fixed_point_newtypes_serialize_as_exact_json_strings() {
        assert_eq!(serde_json::to_string(&Ticks(10_500)).unwrap(), "\"10500\"");
        assert_eq!(
            serde_json::from_str::<Ticks>("\"10500\"").unwrap(),
            Ticks(10_500)
        );
        assert_eq!(serde_json::to_string(&Lots(25)).unwrap(), "\"25\"");
        assert_eq!(serde_json::to_string(&SignedLots(-7)).unwrap(), "\"-7\"");
        assert_eq!(
            serde_json::to_string(&CashQuanta(-1_000_000)).unwrap(),
            "\"-1000000\""
        );
    }

    #[test]
    fn client_config_debug_redacts_token() {
        let cfg = ClientConfig {
            token: Some("super-secret-token".to_owned()),
            ..ClientConfig::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-token"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn wire_enums_accept_live_server_casing_and_aliases() {
        // Side: order JSON uses buy/sell, market-data book/trade JSON uses bid/ask.
        assert_eq!(serde_json::from_str::<Side>("\"buy\"").unwrap(), Side::Buy);
        assert_eq!(serde_json::from_str::<Side>("\"bid\"").unwrap(), Side::Buy);
        assert_eq!(
            serde_json::from_str::<Side>("\"sell\"").unwrap(),
            Side::Sell
        );
        assert_eq!(serde_json::from_str::<Side>("\"ask\"").unwrap(), Side::Sell);
        assert_eq!(serde_json::to_string(&Side::Buy).unwrap(), "\"buy\"");
        assert_eq!(serde_json::to_string(&Side::Sell).unwrap(), "\"sell\"");

        // InstrumentKind, PutCall, InstrumentStatus: live server sends PascalCase.
        assert_eq!(
            serde_json::from_str::<InstrumentKind>("\"Spot\"").unwrap(),
            InstrumentKind::Spot
        );
        assert_eq!(
            serde_json::from_str::<InstrumentKind>("\"Perpetual\"").unwrap(),
            InstrumentKind::Perpetual
        );
        assert_eq!(
            serde_json::from_str::<InstrumentKind>("\"spot\"").unwrap(),
            InstrumentKind::Spot
        );
        assert_eq!(
            serde_json::from_str::<PutCall>("\"None\"").unwrap(),
            PutCall::None
        );
        assert_eq!(
            serde_json::from_str::<PutCall>("\"Call\"").unwrap(),
            PutCall::Call
        );
        assert_eq!(
            serde_json::from_str::<PutCall>("\"put\"").unwrap(),
            PutCall::Put
        );
        assert_eq!(
            serde_json::from_str::<InstrumentStatus>("\"Active\"").unwrap(),
            InstrumentStatus::Active
        );
        assert_eq!(
            serde_json::from_str::<InstrumentStatus>("\"active\"").unwrap(),
            InstrumentStatus::Active
        );
    }
}
