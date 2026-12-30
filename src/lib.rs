// SPDX-License-Identifier: MIT

//! Official pure-Rust client library for the Xynthex multi-instrument exchange.
//!
//! `xynthex-rs` implements wire-accurate, exact-integer async clients and codecs
//! for the Xynthex account API and all five Xynthex TLS gateways:
//!
//! - [`auth::AuthClient`] and [`auth::bootstrap_guest`]: Account lifecycle, guest sessions,
//!   deposits, and scoped API keys (`/auth/*`).
//! - [`trading`]: Pure close/TP-SL planners and composite trading actions over REST and WebSocket.
//! - [`rest::RestClient`]: HTTPS REST API (`/api/v1/*` and `/auth/config`).
//! - [`ws::WsClient`]: WSS JSON WebSocket API (`/ws`).
//! - [`fix::FixClient`]: FIX 4.4 over TLS (`:9878`).
//! - [`sbe::oe::SbeOeClient`]: SBE 1.0 Order Entry over FIXP + SOFH + TLS (`:9879`).
//! - [`sbe::md::SbeMdClient`]: SBE 1.0 Market Data over 4-byte LE + TLS (`:9880`).

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod auth;
pub mod book;
pub mod error;
pub mod fix;
pub mod rest;
pub mod sbe;
pub mod trading;
pub mod types;
pub mod ws;

/// Target Xynthex server release that this client version is built and verified against.
pub const XYNTHEX_SERVER_VERSION: &str = "1.2.83";

pub use auth::{
    AccountRole, ApiKeyList, ApiKeyRecord, AuthClient, CreateApiKeyBody, CreatedApiKey,
    DepositAccepted, DepositBody, GatewayToken, GuestBootstrapOptions, GuestSession, Health,
    KeyScope, LoggedOut, MAX_DEPOSIT_QUANTA, PublicConfig, PublicEndpoints, Revoked,
    UpdateAccountBody, UserKind, UserView, bootstrap_guest,
};
pub use book::{LocalBook, LocalBookLevel, OrderQueuePosition};
pub use error::{Error, Result};
pub use rest::LevelOrder;
pub use trading::{
    CancelAllResult, CancelFailure, CloseAllPlan, CloseAllResult, CloseOptions, CloseOrderFailure,
    CloseOrderTicket, ClosePositionPlan, ClosePositionResult, CloseSkipReason, InstrumentLimits,
    OpenOrderRef, PlaceAgainGroupResult, PlacedTrigger, PositionInput, ReadRetryConfig,
    RejectedTriggerLeg, ReplaceTriggersResult, RestTrading, SkippedPosition, SubmittedCloseOrder,
    TpSlRequest, TpSlResult, TriggerCancelFailure, TriggerTicket, WsTrading, build_tp_sl_tickets,
    plan_close_all, plan_close_position,
};
pub use types::{
    CancelReason, CashQuanta, ClientConfig, DEFAULT_CONNECT_TIMEOUT, Dec128, ExecInst, Lots,
    MassCancelOutcome, MassCancelScope, MassCancelSide, PositionMode, PositionModeRejectReason,
    PositionSide, ReasonCode, SignedLots, Ticks, TriggerReject,
};
pub use ws::{DEFAULT_WS_MAX_QUEUE, SubscribeOptions, WS_MAX_MESSAGE_BYTES, WsCloseInfo};
