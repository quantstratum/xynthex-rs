<!-- SPDX-License-Identifier: MIT -->

[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![Crates.io](https://img.shields.io/crates/v/xynthex-rs)](https://crates.io/crates/xynthex-rs)
[![Release](https://img.shields.io/github/v/release/quantstratum/xynthex-rs)](https://github.com/quantstratum/xynthex-rs/releases)
[![Xynthex Server](https://img.shields.io/badge/xynthex%20server-v1.2.83-purple)](https://github.com/quantstratum/xynthex/releases/tag/v1.2.83)
[![Rust](https://img.shields.io/badge/rust-1.100.1%2B-orange.svg)](./rust-toolchain.toml)
[![Stars](https://img.shields.io/github/stars/quantstratum/xynthex-rs.svg)](https://github.com/quantstratum/xynthex-rs/stargazers)
[![Issues](https://img.shields.io/github/issues/quantstratum/xynthex-rs.svg)](https://github.com/quantstratum/xynthex-rs/issues)
[![PRs](https://img.shields.io/github/issues-pr/quantstratum/xynthex-rs.svg)](https://github.com/quantstratum/xynthex-rs/pulls)
[![Live Exchange](https://img.shields.io/badge/live-xynthex.quantstratum.com-brightgreen)](https://xynthex.quantstratum.com)
[![Documentation](https://img.shields.io/badge/docs-docs.rs%2Fxynthex--rs-blue)](https://docs.rs/xynthex-rs)

# xynthex-rs

Official pure-Rust client library (`#![forbid(unsafe_code)]`) for the [Xynthex](https://github.com/quantstratum/xynthex) deterministic multi-instrument exchange.

`xynthex-rs` provides strongly typed, exact-integer async clients and wire-accurate binary/text codecs for all five Xynthex TLS gateways: **REST**, **WebSocket**, **FIX 4.4**, **SBE Market Data**, and **SBE Order Entry (FIXP)**. Every price, quantity, position, and cash balance uses exact fixed-point integer representations (`Ticks`, `Lots`, `SignedLots`, `CashQuanta`, `Dec128`) with zero `f64` arithmetic across the entire crate.

## Server Compatibility

The target Xynthex server version is pinned in [`XYNTHEX_VERSION`](./XYNTHEX_VERSION) and exposed at compile time via `xynthex_rs::XYNTHEX_SERVER_VERSION`.

| `xynthex-rs` | Xynthex Server | OpenAPI | SBE Schema | FIX 4.4 |
|---|---|---|---|---|
| `0.12.x` | `1.2.83` | `1.2.83` (25 trading + 11 auth paths + iceberg `displayQty` + L3 book by orders) | `22617` v6 / FIXP `2748` v0 | `FIX.4.4` + `77`/`111`/`q`/`r`/`20021` |
| `0.11.x` | `1.2.80` | `1.2.80` (25 trading + 11 auth paths + option Greeks on WS & `/marks` + `status.arbitrage`) | `22617` v5 / FIXP `2748` v0 | `FIX.4.4` + `77`/`q`/`r`/`20021` |
| `0.10.x` | `1.2.76` | `1.2.76` (25 trading + 11 auth paths + hedge mode + composite trading) | `22617` v5 / FIXP `2748` v0 | `FIX.4.4` + `77`/`q`/`r`/`20021` |
| `0.9.x` | `1.2.62` | `1.2.62` (24 trading + 11 auth paths + composite trading) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.8.x` | `1.2.62` | `1.2.62` (24 trading + 11 auth paths + composite trading) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.7.x` | `1.2.61` | `1.2.61` (24 trading + 11 auth paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.6.x` | `1.2.37` | `1.2.37` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.5.x` | `1.2.20` | `1.2.20` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.4.x` | `1.2.12` | `1.2.12` (24 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.3.x` | `1.2.1` | `1.2.1` (23 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.2.x` | `1.1.4` | `1.1.4` (20 paths) | `22617` v4 / FIXP `2748` v0 | `FIX.4.4` + `q`/`r`/`20021` |
| `0.1.x` | `1.0.12` to `1.0.13` | `1.0.12` (14 paths) | `22617` v3 / FIXP `2748` v0 | `FIX.4.4` |

## Key Features

- **Complete Coverage of the Account API & All Five Xynthex TLS Gateways**:
  - **Account & API Keys (`AuthClient`, `bootstrap_guest`)**: Full programmatic coverage of `/auth/*` including temporary 24-hour guest sign-in (`POST /auth/guest`) with in-memory `xynthex_session` cookie management, account preferences (`PATCH /auth/account`), test-fund deposits (`POST /auth/deposit` with local `0..=10^15` quanta validation), scoped Ed25519 API key lifecycle (`GET`/`POST`/`DELETE /auth/api-keys` with `allow_self` protection and `capped` detection), short-lived web gateway tokens (`POST /auth/gateway-token`), and one-call `bootstrap_guest` setup.
  - **REST API (`RestClient`)**: Public discovery (`/auth/config`, `/api/v1/status` with `ArbitragePackages`, `/api/v1/openapi.json`), authenticated market data and account queries (current run `/api/v1/run`, paginated run history `/api/v1/runs` via `runs()`, instruments with `InstrumentsAnswer.run_id`, L2/L3 books with optional per-level FIFO queues via `book_with_orders(id, true)`, trades, candles, index history, marks with optional Black-76 option Greeks via `marks_with_greeks(true)`, funding, reference prices, account summary `/api/v1/account` with `ClosedTotals` (`collateral.closed`), `AccountAnswer.previous_run`, and `SettledRow.at_run_start`, paginated positions and Black-76 Greeks `/api/v1/positions` and `/api/v1/positions/{positionId}`, open triggers, fills with optional `adl` and `runId` filters via `fills(..., run_id)`, equity), and full REST order entry (by `instrument` ID or `NewOrderBody.symbol`, including iceberg `display_qty`), mass cancel, trigger management, and session lifecycle (`/api/v1/orders`, `/api/v1/client-orders/{clOrdId}`, `/api/v1/triggers`, `/api/v1/fills`, `/api/v1/session`).
  - **WebSocket (`WsClient`)**: Full-duplex JSON streaming (`/ws`) for real-time L2/L3 book snapshots and deltas (opt in to per-level FIFO queues via `subscribe_with_options(..., SubscribeOptions { orders: true, .. })` and decode with `as_book_snapshot()` / `as_book_delta()`), trades, marks (with optional Black-76 `MarkGreeks` via `subscribe_with_greeks(..., true)` and typed `ServerMessage::as_mark`), reference data, account snapshots and `collateral`/`accountSnapshot` frames (including `ClosedTotals` in `collateral.closed`, optional per-position `PositionGreeks` and portfolio `UnderlyingGreeks` via `subscribe_with_greeks(..., true)` and typed `ServerMessage::as_collateral` / `ServerMessage::as_account_snapshot`), order-entry sessions (including `openSession` `takeover` / `sessionClosed` `"takenOver"`), order lifecycle (including iceberg `display_qty`, `postOnly`, `reduceOnly`, and `massCancel`), conditional triggers, and `acctSeq` execution report replay.
  - **FIX 4.4 (`FixClient`)**: Pure-Rust SOH-delimited FIX 4.4 encoder/decoder and async TLS session client (`ACC<account_id>` to `XYNTHEX`) supporting `Logon` with `CancelOnDisconnect (20001)`, `SecurityListRequest`, `NewOrderSingle` (with `ExecInst (18)` post-only/reduce-only, `PositionEffect (77)`, `MaxFloor (111)` via `new_order_single_with_max_floor`, and `OcoGroup (20021)`), `OrderCancelReplaceRequest` (with optional `MaxFloor (111)` restatement via `replace_order_with_max_floor`), `OrderCancelRequest`, `OrderMassCancelRequest (q)` / `OrderMassCancelReport (r)`, `AccountReportRequest (U1)`, heartbeats, and `Logout`.
  - **SBE Market Data (`SbeMdClient`)**: Length-prefixed (`u32` LE) SBE 1.0 (`schemaId = 22617`, `version = 6`, templates `1..=25`) binary feed client over TLS for ultra-low-latency L2 books, per-level L3 `BookOrders (25)` queues (`subscribe_with_orders(..., true)`), trades, marks, funding, and reference snapshots, with v4/v5/v6 backward-compatible decoding.
  - **SBE Order Entry / FIXP (`SbeOeClient`)**: SOFH (`0xEB50`) + FIXP (`schemaId = 2748`, `version = 0`) + SBE 1.0 (`schemaId = 22617`, `version = 6`, templates `100..=130`) binary order-entry client with automated `Negotiate -> Establish` handshake, `NewOrder (101)` `execInst` flags and iceberg `displayQty` (`new_order_with_display_qty`), `OrderAccepted (111)` `displayQty`, `PlaceTrigger (105)` `positionSide`, `MassCancel (107)` / `MassCancelReport (130)`, backward-compatible v4/v5/v6 decoding, sequence heartbeats, and graceful `Terminate`.
  - **Local Book Queue Tracking (`LocalBook`)**: Deterministic L2/L3 order book maintainer applying REST `BookSnapshot`, WebSocket `bookSnapshot`/`bookDelta`, and SBE `BookSnapshot (10)`/`BookDelta (11)`/`BookOrders (25)` (including multi-part batches) with `LocalBook::find_order(order_id)` reporting side, price, queue index, visible qty, and lots ahead.
- **Memory-Safe & Pure Rust (`#![forbid(unsafe_code)]`)**:
  - Zero `unsafe` blocks anywhere in the crate; TLS is handled in pure Rust via `rustls` (`aws-lc-rs` + `webpki-roots`), `tokio-rustls`, `tokio-tungstenite`, and `reqwest`.
- **Zero `f64` Exact Fixed-Point Numeric Model**:
  - All monetary and book quantities are represented as exact integer types (`Ticks(u128)`, `Lots(u64)`, `SignedLots(i64)`, `CashQuanta(i128)`, and `Dec128 { lo, hi, scale }`) with lossless JSON string-integer serialization and exact little-endian SBE composites.
- **Unified S1 Reason Codes (`ReasonCode`, `0..=36`)**:
  - Shared `#[repr(u16)]` `ReasonCode` enum (including `PostOnlyWouldCross`, `ReduceOnlyWouldIncrease`, `UnknownPosition`, `PositionSide`, and `InvalidDisplayQty = 36`), `TriggerReject` (`0..=8`), and `CancelReason` (`0..=12`, including `ReduceOnly`, `Expired`, and `PriceBand`) with canonical string and numeric mappings consistent across REST, WebSocket, FIX 4.4, SBE-MD, and SBE-OE.
- **Strict No-Panic Library Discipline**:
  - Enforced via Cargo lints: `missing_docs = "deny"`, `unwrap_used = "deny"`, `expect_used = "deny"`, `indexing_slicing = "deny"`, `panic = "deny"`, `todo = "deny"`, `unimplemented = "deny"`, `dbg_macro = "deny"`, `print_stdout = "deny"`, and `print_stderr = "deny"`. All failures surface through the typed `#[non_exhaustive]` `Error` enum.

## Architecture

```mermaid
flowchart LR
    App["Your Rust Trading Bot / App"] --> AUTH["AuthClient\n(HTTPS /auth/*)"]
    App --> REST["RestClient\n(HTTPS /api/v1/* & /auth/config)"]
    App --> WS["WsClient\n(WSS /ws JSON)"]
    App --> FIX["FixClient\n(FIX 4.4 SOH over TLS)"]
    App --> SBEMD["SbeMdClient\n(4B LE SBE 1.0 over TLS)"]
    App --> SBEOE["SbeOeClient\n(SOFH + FIXP + SBE 1.0 over TLS)"]
    AUTH -->|":443 HTTPS"| Venue["xynthex.quantstratum.com"]
    REST -->|":443 HTTPS"| Venue
    WS -->|":443 WSS"| Venue
    FIX -->|":9878 TLS TCP"| Venue
    SBEOE -->|":9879 TLS TCP"| Venue
    SBEMD -->|":9880 TLS TCP"| Venue
```

## Modules

| Module | Role | Unsafe Policy |
|---|---|---|
| `xynthex_rs` (`src/lib.rs`) | Crate root, re-exports (`AuthClient`, `bootstrap_guest`, `Error`, `Result`, `Ticks`, `Lots`, `SignedLots`, `CashQuanta`, `Dec128`, `ReasonCode`, `CancelReason`, `ExecInst`, `MassCancelScope`, `MassCancelSide`, `MassCancelOutcome`, `ClientConfig`) | `#![forbid(unsafe_code)]` |
| `xynthex_rs::auth` (`src/auth.rs`) | Async `AuthClient`, `bootstrap_guest`, `GuestBootstrapOptions`, `GuestSession`, and typed `/auth/*` request/response models with secret redaction | `#![forbid(unsafe_code)]` |
| `xynthex_rs::book` (`src/book.rs`) | Local L2/L3 order book (`LocalBook`, `LocalBookLevel`, `OrderQueuePosition`) supporting REST, WebSocket, and multi-part SBE `BookOrders (25)` with `find_order` | `#![forbid(unsafe_code)]` |
| `xynthex_rs::trading` (`src/trading.rs`) | Pure close/TP-SL planners (`plan_close_position`, `plan_close_all`, `build_tp_sl_tickets`) and composite actions over REST (`RestTrading`, `RestClient`) and WebSocket (`WsTrading`) | `#![forbid(unsafe_code)]` |
| `xynthex_rs::types` (`src/types.rs`) | Exact fixed-point units, unified S1 `ReasonCode` (`0..=36`), `CancelReason`, `ExecInst`, mass-cancel enums, serde string-integer helpers, and TLS connector | `#![forbid(unsafe_code)]` |
| `xynthex_rs::error` (`src/error.rs`) | Typed `#[non_exhaustive]` `Error` enum (`thiserror`) and `Result<T>` alias | `#![forbid(unsafe_code)]` |
| `xynthex_rs::rest` (`src/rest.rs`) | Async `RestClient` and typed request/response models for `/auth/config` and `/api/v1/*` (market data, L3 books, account, positions, Greeks, iceberg orders, mass cancel, triggers, fills, session) | `#![forbid(unsafe_code)]` |
| `xynthex_rs::ws` (`src/ws.rs`) | Async `WsClient`, `WS_MAX_MESSAGE_BYTES`, `WsCloseInfo`, `WsScope`, `SubscribeOptions`, `NewOrderRequest`, `ClientMessage`, `ServerMessage`, and `PlaceTriggerParams` | `#![forbid(unsafe_code)]` |
| `xynthex_rs::fix` (`src/fix.rs`) | Async `FixClient`, `FixMessage`, `FixMsgType`, SOH framing, `BodyLength` and `CheckSum` validation, `MaxFloor (111)` | `#![forbid(unsafe_code)]` |
| `xynthex_rs::sbe::codec` (`src/sbe/codec.rs`) | 6-byte BE SOFH (`0xEB50`), 4-byte LE MD framing, 8-byte SBE header (`SCHEMA_VERSION_APP = 6`), and bounds-checked readers/writers | `#![forbid(unsafe_code)]` |
| `xynthex_rs::sbe::fixp` (`src/sbe/fixp.rs`) | All 17 FIXP session templates (`schemaId = 2748`, `version = 0`) and `FlowType` | `#![forbid(unsafe_code)]` |
| `xynthex_rs::sbe::md` (`src/sbe/md.rs`) | SBE Market Data templates (`1..=25`, `schemaId = 22617` v6, v4/v5-compatible decoding) and async `SbeMdClient` | `#![forbid(unsafe_code)]` |
| `xynthex_rs::sbe::oe` (`src/sbe/oe.rs`) | SBE Order Entry templates (`100..=130`, `schemaId = 22617` v6, v4/v5-compatible decoding), `SbePlaceTrigger`, and async `SbeOeClient` | `#![forbid(unsafe_code)]` |

## Live Public Instance & Endpoints

A public Xynthex venue is hosted at **[https://xynthex.quantstratum.com](https://xynthex.quantstratum.com)**. Sign in with Google OIDC or create a 24-hour guest account to mint a unified Ed25519 API key that authenticates across all five gateways:

| Protocol | Endpoint | Transport / Framing | Auth | Frame Limit |
|---|---|---|---|---|
| **Gateway Discovery** | `https://xynthex.quantstratum.com/auth/config` | HTTPS JSON | Public (no auth) | Standard HTTP |
| **REST API** | `https://xynthex.quantstratum.com/api/v1/*` | HTTPS (rustls), JSON | `Authorization: Bearer <token>` | Standard HTTP |
| **WebSocket** | `wss://xynthex.quantstratum.com/ws` | WSS (rustls), UTF-8 JSON | `token` in `hello` frame (within 5s) | `65,536` bytes (`WS_MAX_MESSAGE_BYTES`) |
| **FIX 4.4 Order Entry** | `xynthex.quantstratum.com:9878` | FIX 4.4 SOH over TLS | `SenderCompID=ACC<id>`, `Username(553)`, `Password(554)` | FIX frame |
| **SBE Order Entry (FIXP)** | `xynthex.quantstratum.com:9879` | 6B BE SOFH (`0xEB50`) + FIXP (`2748` v0) + SBE (`22617` v6) over TLS | Embedded `Credentials (100)` in `Negotiate` & `Establish` | `4,096` bytes (`SOFH_MAX_FRAME`) |
| **SBE Market Data** | `xynthex.quantstratum.com:9880` | 4B LE length prefix + SBE (`22617` v6) over TLS | `token` in `MdLogon (1)` | `65,536` bytes (`MD_MAX_FRAME`) |

## Exact Units & Wire Numeric Model

Xynthex never uses IEEE 754 floats for prices, sizes, or accounting. Every value is represented in exact integer or fixed-scale units:

| Concept | Rust Type | Wire Encoding | Exact Formula / Definition |
|---|---|---|---|
| **Price in Ticks** | `Ticks(u128)` | JSON decimal string; SBE `Ticks128` (`lo: u64`, `hi: u64`) | `price = ticks * tick` (instrument tick size in quote currency) |
| **Order Quantity** | `Lots(u64)` | JSON decimal string; SBE `u64` LE | `qty = lots * lot` (instrument lot size in base/contract units) |
| **Signed Position** | `SignedLots(i64)` | JSON decimal string; SBE `i64` LE | Positive for long positions, negative for short positions |
| **Contract Multiplier (`M`)** | `InstrumentDefinition.contract_size` | Exact decimal string / `Dec128` | Notional per lot: `M = lot * contract_size` |
| **Cash Quantum** | `CashQuanta(i128)` | JSON decimal string; SBE `Quanta128` (`lo: u64`, `hi: i64`) | `10^-cashDecimals` USDC (default `cashDecimals = 6`, i.e. `10^-6` USDC) |
| **Cash Scale Factor (`k_cash`)** | Derived per instrument | Integer `10^cashDecimals` | Cash flow in quanta = `round_exact(ticks * lots * tick * M * k_cash)` |
| **Scaled Decimal** | `Dec128 { lo: u64, hi: i64, scale: u8 }` | SBE 17-byte composite (`lo`, `hi`, `scale`) | Exact decimal `mantissa * 10^(-scale)` used for marks, index, funding, and forwards |

## Installation

Supported MSRV: Rust `1.100.1` (edition `2024`, pinned in [`rust-toolchain.toml`](./rust-toolchain.toml)).

```sh
cargo add xynthex-rs
```

Or add `xynthex-rs` directly to your `Cargo.toml`:

```toml
[dependencies]
xynthex-rs = "0.12"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

## Account Authentication & Web-to-Client Parity

### Google OIDC vs. Temporary Guest Accounts

- **Temporary Guest Accounts (fully automated)**: call `bootstrap_guest(DEFAULT_REST_ORIGIN, &opts)` or `AuthClient::create_guest()` to create a 24-hour guest account, configure its role and cancel-on-disconnect preference, deposit test funds, and mint an API key in one flow. Calling `auth.logout().await` on a guest session immediately deletes the guest account and revokes all of its API keys.
- **Persistent Google Accounts (browser sign-in + API key)**: Google OIDC (`/auth/google/login`) is browser-only. Sign in once at [https://xynthex.quantstratum.com](https://xynthex.quantstratum.com), open **API Keys**, and create a key with the `account` scope (plus `trade` if you also want to trade with it). Pass that key to `AuthClient::with_api_key(DEFAULT_REST_ORIGIN, token)` for headless account management, deposits, and key rotation.

### Web-to-Client Action Mapping

| Web App Action | Endpoint | `xynthex-rs` Function |
|---|---|---|
| Check auth service health | `GET /auth/health` | `AuthClient::health` |
| Discover endpoints & auth modes | `GET /auth/config` | `AuthClient::config` / `RestClient::auth_config` |
| Fetch account OpenAPI 3.1 schema | `GET /auth/openapi.json` | `AuthClient::openapi` |
| Sign in as temporary guest | `POST /auth/guest` | `AuthClient::create_guest` / `bootstrap_guest` |
| Sign out (deletes guest account) | `POST /auth/logout` | `AuthClient::logout` |
| View signed-in account profile | `GET /auth/me` | `AuthClient::me` |
| Change role or cancel-on-disconnect | `PATCH /auth/account` | `AuthClient::update_account` |
| Deposit test cash / XYZ funds | `POST /auth/deposit` | `AuthClient::deposit` |
| List personal API keys | `GET /auth/api-keys` | `AuthClient::list_api_keys` |
| Create scoped API key | `POST /auth/api-keys` | `AuthClient::create_api_key` |
| Revoke API key (`allow_self` guard) | `DELETE /auth/api-keys/{id}` | `AuthClient::revoke_api_key` |
| Mint 15-minute web gateway token | `POST /auth/gateway-token` | `AuthClient::gateway_token` |
| Place / replace / cancel orders | `POST`/`PUT`/`DELETE /api/v1/orders` | `RestClient` / `WsClient` / `FixClient` / `SbeOeClient` |
| Plan single/all position closes (pure) | Local planner | `plan_close_position` / `plan_close_all` |
| Plan TP/SL trigger tickets (pure) | Local planner | `build_tp_sl_tickets` |
| Close single derivative position | `POST /api/v1/orders` / WS `newOrder` | `RestClient::close_position` / `RestTrading::close_position` (`close_position_leg`) / `WsTrading::close_position` (`close_position_leg`) |
| Close all derivative positions | `POST /api/v1/orders` / WS `newOrder` | `RestClient::close_all_positions` / `RestTrading::close_all_positions` / `WsTrading::close_all_positions` |
| Cancel all orders across all sessions | `DELETE /api/v1/orders` + `/{orderId}` / WS `massCancel` + `cancelOrder` | `RestClient::cancel_all_orders` / `RestTrading::cancel_all_orders` / `WsTrading::cancel_all_orders` |
| Place TP/SL (1-leg or 2-leg OCO with rollback) | `POST /api/v1/triggers` / WS `placeTrigger` | `RestClient::place_tp_sl` / `RestTrading::place_tp_sl` / `WsTrading::place_tp_sl` |
| Replace TP/SL triggers safely (place new first) | `POST` + `DELETE /api/v1/triggers` / WS `placeTrigger` + `cancelTrigger` | `RestClient::replace_triggers` / `RestTrading::replace_triggers` / `WsTrading::replace_triggers` |
| Re-place lost trigger groups (opt-in only) | `POST /api/v1/triggers` / WS `placeTrigger` | `RestClient::place_triggers_again` / `RestTrading::place_triggers_again` / `WsTrading::place_triggers_again` |

### Trigger and OCO Caveats

- **Same-session trigger cancellation**: A conditional trigger can only be cancelled from the session that placed it (the REST session if placed via REST, or the WebSocket session that placed it).
- **OCO manual cancellation**: `oco` is a shared group identifier across linked trigger legs (`0` if none). Manually cancelling one leg of an OCO pair does not cancel the other leg; only a firing leg causes the venue to cancel the rest of the OCO group.
- **Opt-in trigger re-placement**: `place_triggers_again` is strictly opt-in and never runs automatically. Call it only on explicit user action.

## Quick Start

### 0. Guest Bootstrap & Account Management (`AuthClient` + `bootstrap_guest`)

```rust,no_run
use xynthex_rs::auth::{
    AccountRole, AuthClient, CreateApiKeyBody, DepositBody, GuestBootstrapOptions, KeyScope,
    bootstrap_guest,
};
use xynthex_rs::types::DEFAULT_REST_ORIGIN;

#[tokio::main]
async fn main() -> xynthex_rs::Result<()> {
    // One-call guest bootstrap against https://xynthex.quantstratum.com:
    // creates a guest account, sets role, deposits 10,000 USDC (10^10 quanta),
    // and mints a trade+account API key.
    let session = bootstrap_guest(
        DEFAULT_REST_ORIGIN,
        &GuestBootstrapOptions {
            role: Some(AccountRole::Retail),
            cancel_on_disconnect: Some(true),
            cash: Some(10_000_000_000),
            label: Some("quickstart-bot".to_owned()),
            ..GuestBootstrapOptions::default()
        },
    )
    .await?;

    // Run account and trading calls inside an async block so logout runs even on error.
    let outcome: xynthex_rs::Result<()> = async {
        // Trade immediately using the pre-configured RestClient or ClientConfig.
        // Note: `account.collateral` is `Option<CollateralTotals>` and may be `None`
        // until the exchange releases the first collateral view for a new account.
        let account = session.rest.account().await?;
        let _cash = account.collateral.map(|c| c.cash);

        // Manage the same account headlessly using the account-scoped API key
        let auth_by_key = AuthClient::with_api_key(DEFAULT_REST_ORIGIN, &session.api_key.token)?;
        let _me = auth_by_key.me().await?;
        let _dep = auth_by_key
            .deposit(&DepositBody { cash: Some(1_000_000_000), base: None })
            .await?;
        let extra = auth_by_key
            .create_api_key(&CreateApiKeyBody {
                label: "trade-only".to_owned(),
                role: None,
                ttl_days: Some(1),
                scopes: Some(vec![KeyScope::Trade]),
            })
            .await?;
        let _keys = auth_by_key.list_api_keys().await?;
        let _revoked = auth_by_key.revoke_api_key(&extra.key.id, false).await?;
        Ok(())
    }
    .await;

    // Clean up: deletes the temporary guest account and revokes all of its keys.
    let logout_result = session.auth.logout().await;
    outcome?;
    logout_result?;
    Ok(())
}
```

### 0b. Composite Trading Actions (`trading`)

For a newly created account (for about one second) or right after an exchange run change (for about three seconds), read endpoints such as `GET /api/v1/positions` may answer `503` with reason `IngressFull:hub` until the account's first view is ready. `RestTrading` automatically retries only its read calls (`positions`, `instruments`, `orders`, `session`) on `503 IngressFull*` with exponential backoff (`200 ms` initial delay, `1 s` max delay, `5 s` total wait by default; configurable via `RestTrading::with_read_retry(ReadRetryConfig { ... })`). Order, cancel, and trigger writes are never retried. When the retry budget is exhausted, the original `Error::Api { status: 503, reason, .. }` is returned.

```rust,no_run
use xynthex_rs::auth::{AccountRole, GuestBootstrapOptions, bootstrap_guest};
use xynthex_rs::trading::{TpSlRequest, build_tp_sl_tickets};
use xynthex_rs::types::{DEFAULT_REST_ORIGIN, SignedLots, Ticks, TriggerSource};

#[tokio::main]
async fn main() -> xynthex_rs::Result<()> {
    let session = bootstrap_guest(
        DEFAULT_REST_ORIGIN,
        &GuestBootstrapOptions {
            role: Some(AccountRole::Retail),
            cancel_on_disconnect: Some(true),
            cash: Some(10_000_000_000),
            label: Some("composite-trading".to_owned()),
            ..GuestBootstrapOptions::default()
        },
    )
    .await?;

    let outcome: xynthex_rs::Result<()> = async {
        // Stateful REST trading helper with monotonic clOrdId allocation (starting at 1000).
        let mut trading = session.rest.trading(1_000)?;

        // 1. Place a 2-leg TP/SL OCO pair (automatically rolls back leg 1 if leg 2 is rejected).
        let tp_sl = trading
            .place_tp_sl(&TpSlRequest {
                instrument: 1,
                position_lots: SignedLots(10),
                tp_level: Some(Ticks(11_000)),
                sl_level: Some(Ticks(9_000)),
                source: TriggerSource::Mark,
                qty: None,
                max_qty: None,
            })
            .await?;

        // 2. Replace triggers safely: places new reduce-only triggers first, and cancels old
        //    only if every new trigger is accepted.
        let new_tickets = build_tp_sl_tickets(&TpSlRequest {
            instrument: 1,
            position_lots: SignedLots(10),
            tp_level: Some(Ticks(11_500)),
            sl_level: Some(Ticks(9_200)),
            source: TriggerSource::Mark,
            qty: None,
            max_qty: None,
        })?;
        let old_ids: Vec<u64> = tp_sl.placed.iter().map(|p| p.cl_ord_id).collect();
        let _replaced = trading.replace_triggers(&old_ids, &new_tickets).await?;

        // 3. Opt-in explicit re-placement of trigger groups (never automatic).
        let _re_placed = trading.place_triggers_again(&[new_tickets]).await?;

        // 4. Cancel all open orders across own session (mass cancel) and other sessions (by orderId).
        let _cancelled = trading.cancel_all_orders(None, false).await?;

        // 5. Close a single position or all derivative positions (spot excluded; dust allowed).
        let _closed_one = trading.close_position(1, false).await?;
        let _closed_all = trading.close_all_positions(None, false).await?;
        Ok(())
    }
    .await;

    let logout_result = session.auth.logout().await;
    outcome?;
    logout_result?;
    Ok(())
}
```

### 1. REST API (`RestClient`)

When the REST gateway answers `429 Too Many Requests` with a whole-second `Retry-After` header (for example `Retry-After: 7`), `RestClient` exposes the parsed delay on `Error::Api { status: 429, retry_after: Some(7), .. }` across both read and order-entry routes; `retry_after` is `None` when the header is absent, non-integer, or the HTTP status is not `429`.

```rust,no_run
use xynthex_rs::rest::{CandleQuery, NewOrderBody, PositionsQuery, ReplaceBody, RestClient};
use xynthex_rs::types::{DEFAULT_REST_ORIGIN, Lots, OrderType, Side, Ticks, Tif};

#[tokio::main]
async fn main() -> xynthex_rs::Result<()> {
    let client = RestClient::new(DEFAULT_REST_ORIGIN, Some("your-api-token"))?;
    let auth_cfg = client.auth_config().await?;
    let status = client.status().await?;
    let runs = client.runs(None, Some(20)).await?;
    let instruments = client.instruments(Some("active")).await?;
    let book = client.book(1).await?;
    let candles = client
        .candles("XYZ-USDC", &CandleQuery { tf: Some("1m".to_owned()), limit: Some(100), ..CandleQuery::default() })
        .await?;

    // Account summary (with previous_run and settled[].at_run_start), positions with Greeks,
    // order entry (by instrument ID or symbol), mass cancel, fills (optional run_id), and session
    let _account = client.account().await?;
    let positions = client
        .positions(&PositionsQuery { include_greeks: Some(true), limit: Some(50), ..PositionsQuery::default() })
        .await?;
    if let Some(first) = positions.positions.first() {
        let _position = client.position(&first.position_id, Some(true)).await?;
    }
    let placed = client.place_order(&NewOrderBody {
        cl_ord_id: 1001, instrument: None, symbol: Some("XYZ-PERP".to_owned()),
        side: Side::Buy, qty: Lots(10), ord_type: OrderType::Limit,
        price: Some(Ticks(10_000)), tif: Some(Tif::Gtc),
        post_only: true, reduce_only: false,
    }).await?;
    let _replaced = client.replace_order_by_client_id(1001, &ReplaceBody { price: Ticks(10_050), qty: Lots(12) }).await?;
    let _open = client.orders().await?;
    let _mc = client.mass_cancel_orders(Some(1), Some(Side::Buy), Some(true)).await?;
    let _fills = client.fills(None, Some(50), Some(true), instruments.run_id.as_deref()).await?;
    let _session = client.session().await?;
    let _ = (auth_cfg, status, runs, instruments, book, candles, placed);
    Ok(())
}
```

### 2. WebSocket (`WsClient`)

The venue closes any WebSocket connection that does not answer server `Ping` frames with `Pong` within three heartbeat intervals (`HeartbeatTimeout`, where the interval is announced in `welcome.heartbeatMs`). `WsClient` spawns an internal background reader task on connect that continuously reads frames, automatically replies to every `Ping` with `Pong` even while the application is not calling `next_message()`, queues decoded `ServerMessage` frames for `next_message()`, and marks the session closed immediately if the peer closes the connection so subsequent sends return `Error::ConnectionClosed`.

In the opposite direction, if a silent network cut stops data from arriving from the server without closing the TCP socket, the background reader enforces a liveness limit of three heartbeat intervals as announced by the server (`3 * welcome.heartbeatMs`; about 3 seconds with the current venue, which announces `1000 ms`, with a `15_000 ms` fallback only if `heartbeatMs` is absent or zero). Any incoming frame (including `Ping` or data) resets the timer. If nothing arrives within that limit, `WsClient` closes the connection and returns `Error::HeartbeatTimeout { limit_ms, .. }` on the next `next_message()` call and on every subsequent send.

The queue of unread incoming messages is bounded to `DEFAULT_WS_MAX_QUEUE` (`4096`) messages by default, and can be configured with `WsClient::connect_with_max_queue(url, token, max_queue)` or `WsClient::connect_with_max_queue_and_timeout(url, token, max_queue, timeout)`. If the application reads more slowly than messages arrive and a new message arrives while the queue is full, `WsClient` clears the unread queue, closes the WebSocket connection, and returns `Error::SlowConsumer { limit, .. }` on the next `next_message()` call and on every subsequent send. An application that reads continuously with `next_message()` will never hit this limit.

Connecting enforces a single overall `DEFAULT_CONNECT_TIMEOUT` (`10 s`) deadline across TCP connect, TLS handshake, HTTP `101 Switching Protocols` upgrade, and waiting for the `welcome` frame. Use `WsClient::connect_with_timeout(url, token, timeout)` or `WsClient::connect_with_max_queue_and_timeout(url, token, max_queue, timeout)` to override the deadline. On timeout, the socket is closed immediately and `Error::ConnectTimeout { timeout, stage, .. }` is returned.

When `next_message()` or a send returns `Error::ConnectionClosed`, call `ws.close_reason()` to inspect the `Option<WsCloseInfo>` (`code` and `reason`) sent by the server in its WebSocket `Close` frame (or `None` if the peer closed without a code/reason or dropped TCP without sending a `Close` frame). Do not reconnect automatically after close code `4003` (for example `NotAuthorized:revoked` or `NotAuthorized:expired`): that code indicates the token or API key is no longer valid, so reconnecting with the same credentials will fail.

Outgoing WebSocket text frames are limited to `WS_MAX_MESSAGE_BYTES` (`65,536` bytes / 64 KiB) of serialized UTF-8 JSON. If a message exceeds this limit (for example a `subscribe` frame with a very large `instruments` list), `WsClient::send_message` returns `Error::InvalidConfig` locally before writing anything to the socket, leaving the connection open and usable for subsequent messages.

```rust,no_run
use xynthex_rs::types::{
    CodMode, DEFAULT_WS_URL, Lots, OrderLookupBy, OrderType, Side, Ticks, Tif, TriggerOp,
    TriggerSource,
};
use xynthex_rs::ws::{NewOrderRequest, PlaceTriggerParams, ServerMessage, WsClient, WsScope};

#[tokio::main]
async fn main() -> xynthex_rs::Result<()> {
    let mut ws = WsClient::connect(DEFAULT_WS_URL, "your-api-token").await?;
    ws.subscribe(1, WsScope::All, None).await?;
    ws.subscribe(2, WsScope::Account, None).await?;
    ws.open_session(3, CodMode::On).await?;
    ws.report_replay_request(10, 0).await?;

    ws.new_order(NewOrderRequest {
        req_id: 11, cl_ord_id: 1001, instrument: 1, side: Side::Buy, qty: Lots(10),
        ord_type: OrderType::Limit, price: Ticks(10_000), tif: Tif::Gtc,
        post_only: true, reduce_only: false,
    }).await?;
    ws.replace_order(12, OrderLookupBy::ClOrdId, 0, 1001, Ticks(10_050), Lots(15)).await?;
    ws.cancel_order(13, OrderLookupBy::ClOrdId, 0, 1001).await?;
    ws.mass_cancel(14, Some(1), None, true).await?;
    ws.place_trigger(PlaceTriggerParams {
        req_id: 15, cl_ord_id: 2001, instrument: 1, side: Side::Sell, qty: Lots(10),
        source: TriggerSource::Mark, op: TriggerOp::AtOrBelow, level: Ticks(9_500),
        ord_type: OrderType::Market, price: Ticks(0), tif: None, reduce_only: true, oco: 0,
    }).await?;
    ws.cancel_trigger(16, 2001).await?;

    if let ServerMessage::OrderAccepted(payload) = ws.next_message().await? {
        let _ = payload;
    }
    ws.close_session().await?;
    ws.close().await?;
    Ok(())
}
```

### 3. FIX 4.4 (`FixClient`)

Keeping a FIX 4.4 session alive is the application's responsibility. `FixClient` does not spawn a background heartbeat or reader task. After calling `fix.logon(heartbeat_secs, cod)`, send `fix.heartbeat(None).await?` at least once every `heartbeat_secs` seconds (for example, on a timer every `heartbeat_secs / 2` seconds) and reply to any server `FixMsgType::TestRequest` with `fix.heartbeat(msg.get(112)).await?`. If the connection stays silent past the negotiated `HeartBtInt` tolerance, the server closes the session.

To detect a silent network cut, `FixClient::next_message()` enforces a liveness limit of `3 * HeartBtInt` (taken from the `Logon` acknowledgement tag `108` or the requested `heartbeat_secs`, defaulting to `90 s`). If nothing arrives within that limit, `FixClient` marks the session closed and returns `Error::HeartbeatTimeout { limit_ms, .. }` on read and on every subsequent send. Because `FixClient` does not read in the background, the application must call `next_message()` to detect either a peer close or a silent cut; until it does, sends keep returning without an error.

`FixClient::connect` enforces `DEFAULT_CONNECT_TIMEOUT` (`10 s`) across TCP connect and TLS handshake, and uses the same deadline when waiting for the server's `Logon (35=A)` answer after `fix.logon(...)` (rather than waiting `3 * HeartBtInt`). Use `FixClient::connect_with_timeout(host, port, account_id, token, timeout)` to override this limit. If the connection or logon times out, the socket is closed and `Error::ConnectTimeout { timeout, stage, .. }` is returned; once `Logon (35=A)` succeeds, normal `3 * HeartBtInt` liveness detection applies.

```rust,no_run
use std::time::Duration;
use tokio::time::{Instant, MissedTickBehavior, interval};
use xynthex_rs::fix::{FixClient, FixMsgType};
use xynthex_rs::types::{
    DEFAULT_FIX_PORT, DEFAULT_HOST, ExecInst, FixOrdType, Lots, MassCancelScope, Side, Tif,
};

#[tokio::main]
async fn main() -> xynthex_rs::Result<()> {
    let heart_bt_int: u16 = 30;
    let mut fix = FixClient::connect(DEFAULT_HOST, DEFAULT_FIX_PORT, 42, "your-api-token").await?;
    fix.logon(heart_bt_int, Some(true)).await?; // HeartBtInt=30s, CancelOnDisconnect(20001)=Y
    let _logon_ack = fix.next_message().await?;

    // Send only Symbol (55) without a hardcoded SecurityID (48), or match both
    // from the SecurityList (35=y) reply so instrument IDs never conflict across runs.
    fix.security_list_request("sec-req-1", Some(1)).await?;
    fix.new_order_single(
        1001, Some("XYZ-USDC"), None, Side::Buy, Lots(10), FixOrdType::Limit,
        Some("100.00"), None, Some(Tif::Gtc), ExecInst::POST_ONLY, None, None,
    ).await?;

    // Wait for the ExecutionReport (35=8) confirming the order before continuing.
    loop {
        let msg = fix.next_message().await?;
        match msg.msg_type {
            FixMsgType::TestRequest => {
                fix.heartbeat(msg.get(112)).await?;
            }
            FixMsgType::ExecutionReport if msg.get(11) == Some("1001") => {
                let ord_status = msg.get(39).unwrap_or("?");
                if ord_status == "8" {
                    let text = msg.get(58).unwrap_or("rejected");
                    return Err(xynthex_rs::Error::FixProtocol(format!(
                        "order 1001 rejected: {text}"
                    )));
                }
                println!("order 1001 accepted, ordStatus={ord_status}");
                break;
            }
            _ => {}
        }
    }

    fix.replace_order(1002, 1001, None, Some("XYZ-USDC"), None, Side::Buy, Lots(12), "100.50").await?;
    fix.cancel_order(1003, 1002, None, Some("XYZ-USDC"), None, Side::Buy, Some(Lots(12))).await?;
    fix.mass_cancel_request(1004, MassCancelScope::Instrument, Some("XYZ-USDC"), None, None).await?;

    // Keep the session alive by sending Heartbeat (0) within HeartBtInt
    // and echoing TestReqID (112) on any server TestRequest (1).
    let mut hb = interval(Duration::from_secs((u64::from(heart_bt_int) / 2).max(1)));
    hb.set_missed_tick_behavior(MissedTickBehavior::Delay);
    hb.tick().await; // consume the immediate first tick
    let deadline = Instant::now() + Duration::from_secs(u64::from(heart_bt_int) * 2 + 5);

    while Instant::now() < deadline {
        tokio::select! {
            _ = hb.tick() => {
                fix.heartbeat(None).await?;
            }
            msg = fix.next_message() => {
                let msg = msg?;
                if msg.msg_type == FixMsgType::TestRequest {
                    fix.heartbeat(msg.get(112)).await?;
                }
            }
        }
    }

    fix.logout(Some("normal shutdown")).await?;
    Ok(())
}
```

### 4. SBE Market Data (`SbeMdClient`)

To detect a silent network cut, `SbeMdClient::next_message()` enforces a liveness limit of three heartbeat intervals as announced by the server (`3 * logon_ack.heartbeat_ms`; about 3 seconds with the current venue, which announces `1000 ms`, with a `15_000 ms` fallback only if `heartbeat_ms` is `0`). If nothing arrives within that limit, `SbeMdClient` marks the session closed and returns `Error::HeartbeatTimeout { limit_ms, .. }` on read and on every subsequent send. Because `SbeMdClient` does not read in the background, the application must call `next_message()` to detect either a peer close or a silent cut; until it does, sends keep returning without an error.

`SbeMdClient::connect` enforces a single overall `DEFAULT_CONNECT_TIMEOUT` (`10 s`) deadline across TCP connect, TLS handshake, and `MdLogon -> MdLogonAck`. Use `SbeMdClient::connect_with_timeout(host, port, token, timeout)` to override this limit; on timeout, the socket is dropped and `Error::ConnectTimeout { timeout, stage, .. }` is returned.

```rust,no_run
use xynthex_rs::sbe::md::{SbeMdClient, SbeMdMessage, SbeScope};
use xynthex_rs::types::{DEFAULT_HOST, DEFAULT_SBE_MD_PORT};

#[tokio::main]
async fn main() -> xynthex_rs::Result<()> {
    let mut md = SbeMdClient::connect(DEFAULT_HOST, DEFAULT_SBE_MD_PORT, "your-api-token").await?;
    let _ack = md.logon_ack();
    md.subscribe(1, SbeScope::All, &[]).await?;
    md.subscribe(2, SbeScope::Reference, &[]).await?;

    match md.next_message().await? {
        SbeMdMessage::BookSnapshot { instrument, levels, .. } => { let _ = (instrument, levels); }
        SbeMdMessage::Trade { instrument, price, qty, .. } => { let _ = (instrument, price, qty); }
        other => { let _ = other; }
    }
    md.unsubscribe(3, SbeScope::Reference, &[]).await?;
    Ok(())
}
```

### 5. SBE Order Entry / FIXP (`SbeOeClient`)

Keeping an SBE Order Entry (FIXP) session alive is the application's responsibility. `SbeOeClient` does not spawn a background keepalive or reader task. After `SbeOeClient::connect(...)` establishes the session, read the negotiated interval with `oe.keepalive_ms()` and call `oe.send_sequence_heartbeat().await?` before that interval elapses (for example, every `keepalive_ms / 2`). If no message or FIXP `Sequence (8)` heartbeat is sent within the keepalive window, the server terminates the session with `keepalive interval lapsed`.

To detect a silent network cut, `SbeOeClient::next_message()` enforces a liveness limit of three keepalive intervals as announced by the server (`3 * keepalive_ms` from `EstablishmentAck`; about 3 seconds with the current venue, which announces `1000 ms` even when the client requests `5000` or `30000`, with a `15_000 ms` fallback only if `keepalive_ms` is `0`). If nothing arrives within that limit, `SbeOeClient` marks the session closed and returns `Error::HeartbeatTimeout { limit_ms, .. }` on read and on every subsequent send. Because `SbeOeClient` does not read in the background, the application must call `next_message()` to detect either a peer close or a silent cut; until it does, sends keep returning without an error.

`SbeOeClient::connect` enforces a single overall `DEFAULT_CONNECT_TIMEOUT` (`10 s`) deadline across TCP connect, TLS handshake, and FIXP `Negotiate -> Establish`. Use `SbeOeClient::connect_with_timeout(host, port, account_id, token, cod, keepalive_ms, timeout)` to override this limit; on timeout, the socket is dropped and `Error::ConnectTimeout { timeout, stage, .. }` is returned.

```rust,no_run
use std::time::Duration;
use tokio::time::{Instant, MissedTickBehavior, interval};
use xynthex_rs::sbe::oe::{SbeOeClient, SbeOeInbound, SbePlaceTrigger};
use xynthex_rs::types::{
    CodMode, DEFAULT_HOST, DEFAULT_SBE_OE_PORT, ExecInst, Lots, MassCancelScope, MassCancelSide,
    OrderLookupBy, OrderType, Side, Ticks, Tif, TriggerOp, TriggerSource,
};

#[tokio::main]
async fn main() -> xynthex_rs::Result<()> {
    // TLS connect + FIXP Negotiate -> Establish with Credentials (100)
    let mut oe = SbeOeClient::connect(
        DEFAULT_HOST, DEFAULT_SBE_OE_PORT, 42, "your-api-token", CodMode::On, 5_000,
    ).await?;

    oe.new_order(
        1001, 1, Side::Buy, Lots(10), OrderType::Limit, Ticks(10_000), Tif::Gtc,
        ExecInst::POST_ONLY,
    ).await?;
    oe.replace_order(OrderLookupBy::ClOrdId, 0, 1001, Ticks(10_050), Lots(15)).await?;
    oe.cancel_order(OrderLookupBy::ClOrdId, 0, 1001).await?;
    oe.mass_cancel(MassCancelScope::Instrument, 1, MassCancelSide::Both, true).await?;
    oe.place_trigger(SbePlaceTrigger {
        cl_ord_id: 2001, instrument: 1, side: Side::Sell, qty: Lots(10),
        source: TriggerSource::Mark, op: TriggerOp::AtOrBelow, level: Ticks(9_500),
        ord_type: OrderType::Market, price: Ticks(0), tif: Tif::Gtc, reduce_only: true, oco: 0,
    }).await?;
    oe.cancel_trigger(2001).await?;

    // Keep the session alive by sending FIXP Sequence (8) heartbeats
    // faster than the negotiated keepalive interval.
    let keepalive_ms = u64::from(oe.keepalive_ms());
    let mut hb = interval(Duration::from_millis((keepalive_ms / 2).max(1)));
    hb.set_missed_tick_behavior(MissedTickBehavior::Delay);
    hb.tick().await; // consume the immediate first tick
    let deadline = Instant::now() + Duration::from_millis(keepalive_ms * 2 + 1_000);

    while Instant::now() < deadline {
        tokio::select! {
            _ = hb.tick() => {
                oe.send_sequence_heartbeat().await?;
            }
            inbound = oe.next_message() => {
                match inbound? {
                    SbeOeInbound::App(msg) => { let _ = msg; }
                    SbeOeInbound::Fixp(session_msg) => { let _ = session_msg; }
                }
            }
        }
    }

    oe.terminate("normal shutdown").await?;
    Ok(())
}
```

## Repository Layout

```text
xynthex-rs/
├── src/
│   ├── lib.rs            # Crate root (#![forbid(unsafe_code)], #![deny(missing_docs)])
│   ├── auth.rs           # Async AuthClient (/auth/*), bootstrap_guest, and account/API-key models
│   ├── book.rs           # Local L2/L3 order book (LocalBook) with FIFO queue tracking and find_order
│   ├── trading.rs        # Pure close/TP-SL planners and composite trading actions (REST + WS)
│   ├── types.rs          # Exact fixed-point units, ReasonCode (0..=36), shared enums & TLS config
│   ├── error.rs          # Typed #[non_exhaustive] Error enum (thiserror)
│   ├── rest.rs           # Async REST client (/api/v1/* and /auth/config)
│   ├── ws.rs             # Async WebSocket client and typed JSON frames
│   ├── fix.rs            # Async FIX 4.4 TLS client and SOH encoder/decoder
│   └── sbe/
│       ├── mod.rs        # SBE module root
│       ├── codec.rs      # SOFH (0xEB50), 4B LE framing, 8B SBE header (v6), composites
│       ├── fixp.rs       # FIXP session templates (schema 2748 v0)
│       ├── md.rs         # SBE Market Data templates (1..=25) and async SbeMdClient
│       └── oe.rs         # SBE Order Entry templates (100..=130) and async SbeOeClient
├── rules/
│   └── global_rules.md   # Engineering, safety, and exact-arithmetic rules
├── Cargo.toml
├── Makefile
├── clippy.toml
├── rust-toolchain.toml
└── LICENSE
```

## Iceberg Orders

Xynthex `1.2.83` adds iceberg (reserve) orders across all four order-entry protocols (ADR 0031). An iceberg order specifies a visible `displayQty` in lots (`0` / `None` for plain orders); when the visible tranche fills, the venue replenishes the same display quantity at the back of the price level's queue until the order is filled. Invalid values (zero, below `minQty`, above `qty`, below `qty / 100`, or on a non-resting market/IOC/FOK order) are rejected with `ReasonCode::InvalidDisplayQty` (`36`).

- **REST**: Set `NewOrderBody.display_qty = Some(Lots(n))` (omitted from JSON when `None`). `OpenOrder.display_qty` (on `GET /api/v1/orders`) and `OrderAnswer.display_qty` decode the visible display quantity.
- **WebSocket**: Set `NewOrderRequest.display_qty = Some(Lots(n))` (omitted when `None`). Decode `display_qty` from `orderAccepted` (`ServerMessage::as_order_accepted`), `openOrder` (`ServerMessage::as_open_order`), and `accountSnapshot` (`WsAccountSnapshot::open_orders`).
- **FIX 4.4**: Submit with `FixClient::new_order_single_with_max_floor(..., Some(Lots(n)))` (`MaxFloor (111)`), optionally restate on replace with `FixClient::replace_order_with_max_floor(..., Some(Lots(n)))`, and decode from `ExecutionReport (8)` with `msg.max_floor()`.
- **SBE Order Entry (`schemaId = 22617`, `version = 6`)**: Submit with `SbeOeClient::new_order_with_display_qty(..., Some(Lots(n)))` (`NewOrder (101)`, `blockLength = 48`, `displayQty` at offset `40`) and decode `display_qty` on `OrderAccepted (111)` (`blockLength = 124`, `displayQty` at offset `116`; v4/v5 frames decode cleanly with `Lots(0)`).

## Book by Orders & Local Book Queue Tracking

Xynthex `1.2.83` adds opt-in level-3 per-level FIFO order queues across REST, WebSocket, and SBE Market Data (ADR 0032):

- **REST**: Call `RestClient::book_with_orders(instrument_id, true)` (`GET /api/v1/book/{id}?orders=true`) to populate `BookLevel.orders: Option<Vec<LevelOrder>>`. `RestClient::book(id)` omits `?orders` for backward compatibility.
- **WebSocket**: Call `WsClient::subscribe_with_options(id, scope, instruments, SubscribeOptions { greeks: false, orders: true })` to serialize `"orders": true` on `subscribe` and receive `orders: Option<Vec<LevelOrder>>` on each level of `bookSnapshot` and `bookDelta` (decode with `msg.as_book_snapshot()` / `msg.as_book_delta()`). Default `WsClient::subscribe` omits `"orders"`.
- **SBE Market Data (`schemaId = 22617`, `version = 6`)**: Call `SbeMdClient::subscribe_with_orders(req_id, scope, instruments, true)` (`Subscribe (4)`, `blockLength = 6`, `orders = 1` at offset `5`) to receive `SbeMdMessage::BookOrders` (template `25`) after each `BookSnapshot (10)` and `BookDelta (11)`.
- **Local Book (`LocalBook`)**: Feed REST, WebSocket, or SBE book messages (including multi-part `BookOrders (25)`) into `LocalBook` and query queue priority with `LocalBook::find_order(order_id)`:

```rust,no_run
use xynthex_rs::{LocalBook, SubscribeOptions};
use xynthex_rs::ws::{WsClient, WsScope};

async fn track_queue(ws: &mut WsClient, instrument: u32, my_order_id: u64) -> xynthex_rs::Result<()> {
    ws.subscribe_with_options(
        1,
        WsScope::Instruments,
        Some(vec![instrument]),
        SubscribeOptions { greeks: false, orders: true },
    )
    .await?;

    let mut book = LocalBook::new(instrument);
    loop {
        let msg = ws.next_message().await?;
        if book.apply_ws_message(&msg)? {
            if let Some(pos) = book.find_order(my_order_id) {
                let _ = (pos.side, pos.price, pos.queue_index, pos.qty, pos.lots_ahead);
                break;
            }
        }
    }
    Ok(())
}
```

## Option Greeks (Black-76)

Xynthex `1.2.80` exposes undiscounted Black-76 option Greeks (exact decimal strings rounded half-to-even to 12 decimal places, with `iv: None` at the intrinsic limit) through three opt-in paths — all off by default for backward compatibility:

1. **REST positions (`GET /api/v1/positions?includeGreeks=true` and `GET /api/v1/positions/{positionId}?includeGreeks=true`)**:
   - Pass `include_greeks: Some(true)` in `PositionsQuery` (or `Some(true)` to `RestClient::position`) to receive `PositionView.greeks: Option<PositionGreeks>` (`forward`, optional `iv`, `unit`, and `position`) on each option row and portfolio totals `PositionsAnswer.greeks: Option<Vec<UnderlyingGreeks>>`.
2. **REST marks (`GET /api/v1/marks?includeGreeks=true`)**:
   - Call `RestClient::marks_with_greeks(true)` to pass `?includeGreeks=true` and decode `MarkEntry.greeks: Option<MarkGreeks>` (`forward`, optional `iv`, `delta`, `gamma`, `vega`, `theta`) on each option mark (`None` for non-options). `RestClient::marks()` omits the query parameter.
3. **WebSocket `subscribe` with `greeks: true` (`WsClient::subscribe_with_greeks`)**:
   - Market data (`WsScope::Instruments` or `WsScope::All`): call `ws.subscribe_with_greeks(id, WsScope::All, None, true)` so incoming `mark` frames carry `WsMark.greeks: Option<MarkGreeks>` (decode via `msg.as_mark()`).
   - Account (`WsScope::Account`): call `ws.subscribe_with_greeks(id, WsScope::Account, None, true)` so incoming `collateral` and `accountSnapshot` frames carry `PositionView.greeks: Option<PositionGreeks>` on each option position and `WsCollateral.greeks: Option<Vec<UnderlyingGreeks>>` portfolio totals (decode via `msg.as_collateral()` / `msg.as_account_snapshot()`).
   - Default `ws.subscribe(...)` (and `subscribe_with_greeks(..., false)`) omits `"greeks"` from the JSON frame completely.

```rust,no_run
use xynthex_rs::rest::{PositionsQuery, RestClient};
use xynthex_rs::ws::{ServerMessage, WsClient, WsScope};

async fn greeks_example(rest: &RestClient, ws: &mut WsClient) -> xynthex_rs::Result<()> {
    // 1. REST positions with per-position and portfolio Greeks
    let pos = rest
        .positions(&PositionsQuery {
            include_greeks: Some(true),
            ..PositionsQuery::default()
        })
        .await?;
    let _portfolio_greeks = &pos.greeks;

    // 2. REST marks with per-unit MarkGreeks on options
    let marks = rest.marks_with_greeks(true).await?;
    for entry in &marks.marks {
        if let Some(g) = &entry.greeks {
            let _ = (&g.forward, &g.iv, &g.delta, &g.gamma, &g.vega, &g.theta);
        }
    }

    // 3. WebSocket market-data & account subscriptions with greeks: true
    ws.subscribe_with_greeks(1, WsScope::All, None, true).await?;
    ws.subscribe_with_greeks(2, WsScope::Account, None, true).await?;
    match ws.next_message().await? {
        msg @ ServerMessage::Mark(_) => {
            if let Some(Ok(mark)) = msg.as_mark() {
                let _ = mark.greeks;
            }
        }
        msg @ ServerMessage::Collateral(_) => {
            if let Some(Ok(coll)) = msg.as_collateral() {
                let _ = (&coll.positions, &coll.greeks);
            }
        }
        _ => {}
    }
    Ok(())
}
```

## Hedge Mode

Xynthex `1.2.76` adds hedge mode across REST, WebSocket, FIX 4.4 (`PositionEffect (77)`), and SBE schema `22617` v5 (`ExecInst` bits `0x04`/`0x08` and `positionSide`). In hedge mode an account can hold separate long and short legs on the same derivative instrument; every derivative order and trigger names its leg via `PositionSide::Long` or `PositionSide::Short`.

When closing a single instrument in hedge mode via `RestTrading::close_position`, `RestTrading::close_position_leg(..., None, ...)`, `RestClient::close_position` (with `position_side: None`), or `WsTrading::close_position_leg(..., None, ...)`: if both legs are open, the call returns `Error::InvalidConfig` naming the instrument and asking for `position_side`, and sends no order. Pass `Some(PositionSide::Long)` or `Some(PositionSide::Short)` to close a specific leg, or use `close_all_positions` to close both legs intentionally. When only one leg is open (or in one-way mode), omitting `position_side` closes that leg directly.

```rust,no_run
use xynthex_rs::rest::{NewOrderBody, RestClient};
use xynthex_rs::types::{Lots, OrderType, PositionMode, PositionSide, Side};

async fn hedge_example(rest: &RestClient) -> xynthex_rs::Result<()> {
    // Switch the account into hedge mode (requires no open derivative positions, orders, or triggers).
    let mode = rest.set_position_mode(PositionMode::Hedge).await?;
    assert_eq!(mode.mode, PositionMode::Hedge);

    // Open a short leg on XYZ-PERP.
    let _ans = rest
        .place_order(&NewOrderBody {
            cl_ord_id: 501,
            instrument: None,
            symbol: Some("XYZ-PERP".to_owned()),
            side: Side::Sell,
            qty: Lots(1),
            ord_type: OrderType::Market,
            price: None,
            tif: None,
            post_only: false,
            reduce_only: false,
            position_side: Some(PositionSide::Short),
            display_qty: None,
        })
        .await?;
    Ok(())
}
```

## Building & Verification

```sh
make pre-push
```

`make pre-push` runs the full local verification pipeline:

1. `fmt-check`: `cargo fmt --all -- --check`
2. `lint`: `cargo clippy --all-targets --all-features -- -D warnings`
3. `doc`: `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features`
4. `test`: `cargo test --all-targets --all-features`
5. `build-release`: `RUSTFLAGS="-D warnings" cargo build --release --all-features`

## Documentation

- [API Documentation (docs.rs)](https://docs.rs/xynthex-rs)
- [Engineering & Safety Rules](./rules/global_rules.md)
- [Live Xynthex Exchange](https://xynthex.quantstratum.com)
- [Xynthex Exchange Repository](https://github.com/quantstratum/xynthex)

## License

MIT; see [LICENSE](./LICENSE).

## Contact Information

- **Author:** Joaquín Béjar García
- **Email:** joaquin.bejar@quantstratum.com
- **Telegram:** `@joaquin_bejar`
- **Repository:** https://github.com/quantstratum/xynthex-rs
- **Documentation:** https://docs.rs/xynthex-rs
- **Web:** https://quantstratum.com
