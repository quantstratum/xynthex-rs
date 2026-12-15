<!-- SPDX-License-Identifier: MIT -->

[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.100.1-orange.svg)](./rust-toolchain.toml)
[![Live Exchange](https://img.shields.io/badge/live-xynthex.quantstratum.com-brightgreen)](https://xynthex.quantstratum.com)
[![Documentation](https://img.shields.io/badge/docs-docs.rs%2Fxynthex--rs-blue)](https://docs.rs/xynthex-rs)

# xynthex-rs

Official pure-Rust client library (`#![forbid(unsafe_code)]`) for the [Xynthex](https://github.com/quantstratum/xynthex) multi-instrument exchange.

`xynthex-rs` provides strongly typed, exact-integer async clients and wire codecs for all five Xynthex TLS gateways: **REST**, **WebSocket**, **FIX 4.4**, **SBE Order Entry (FIXP)**, and **SBE Market Data**. Prices, quantities, positions, and cash quanta use exact fixed-point integer types (`Ticks`, `Lots`, `SignedLots`, `CashQuanta`, `Dec128`) with zero `f64` arithmetic.

## Architecture

```mermaid
flowchart LR
    App["Your Rust Trading Bot / App"] --> REST["RestClient\n(HTTPS /api/v1/*)"]
    App --> WS["WsClient\n(WSS /ws JSON)"]
    App --> FIX["FixClient\n(FIX 4.4 over TLS)"]
    App --> SBEOE["SbeOeClient\n(FIXP + SOFH SBE over TLS)"]
    App --> SBEMD["SbeMdClient\n(4B LE SBE over TLS)"]
    REST -->|":443 HTTPS"| Venue["xynthex.quantstratum.com"]
    WS -->|":443 WSS"| Venue
    FIX -->|":9878 TLS"| Venue
    SBEOE -->|":9879 TLS"| Venue
    SBEMD -->|":9880 TLS"| Venue
```

## Supported Protocols

| Protocol | Client Type | Default Endpoint | Transport | Auth |
|---|---|---|---|---|
| **REST API** | `RestClient` | `https://xynthex.quantstratum.com` | HTTPS (rustls) | `Authorization: Bearer <token>` |
| **WebSocket** | `WsClient` | `wss://xynthex.quantstratum.com/ws` | WSS (rustls), JSON | `token` in `hello` frame |
| **FIX 4.4** | `FixClient` | `xynthex.quantstratum.com:9878` | FIX 4.4 over TLS | `Username(553)` + `Password(554)` |
| **SBE Order Entry** | `SbeOeClient` | `xynthex.quantstratum.com:9879` | SOFH (`0xEB50`) + FIXP (`2748` v0) + SBE (`22617` v3) | `Credentials(100)` in Negotiate & Establish |
| **SBE Market Data** | `SbeMdClient` | `xynthex.quantstratum.com:9880` | 4B LE length prefix + SBE (`22617` v3) | `token` in `MdLogon(1)` |

## Installation

Add `xynthex-rs` to your `Cargo.toml` (MSRV: Rust `1.100.1`, edition `2024`):

```toml
[dependencies]
xynthex-rs = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quick Start

### 1. REST Client

```rust,no_run
use xynthex_rs::rest::RestClient;

#[tokio::main]
async fn main() -> Result<(), xynthex_rs::Error> {
    let client = RestClient::new("https://xynthex.quantstratum.com", Some("your-api-token"))?;
    let status = client.status().await?;
    let instruments = client.instruments(Some("active")).await?;
    let _ = (status, instruments);
    Ok(())
}
```

### 2. WebSocket Client

```rust,no_run
use xynthex_rs::types::{CodMode, Side, OrderType, Tif, Ticks, Lots};
use xynthex_rs::ws::{WsClient, WsScope};

#[tokio::main]
async fn main() -> Result<(), xynthex_rs::Error> {
    let mut ws = WsClient::connect("wss://xynthex.quantstratum.com/ws", "your-api-token").await?;
    ws.subscribe(1, WsScope::All, None).await?;
    ws.open_session(2, CodMode::AccountDefault).await?;
    ws.new_order(1, 1001, 1, Side::Buy, Lots(10), OrderType::Limit, Ticks(10_000), Tif::Gtc).await?;
    let _frame = ws.next_message().await?;
    Ok(())
}
```

### 3. FIX 4.4 Client

```rust,no_run
use xynthex_rs::fix::FixClient;
use xynthex_rs::types::{Side, FixOrdType, Tif, Lots};

#[tokio::main]
async fn main() -> Result<(), xynthex_rs::Error> {
    let mut fix = FixClient::connect("xynthex.quantstratum.com", 9878, 42, "your-api-token").await?;
    fix.logon(30, None).await?;
    fix.new_order_single(
        1001,
        Some("XYZ-USDC"),
        Some(1),
        Side::Buy,
        Lots(10),
        FixOrdType::Limit,
        Some("100.00"),
        None,
        Some(Tif::Gtc),
        false,
        None,
    ).await?;
    let _reply = fix.next_message().await?;
    Ok(())
}
```

### 4. SBE Order Entry (FIXP) Client

```rust,no_run
use xynthex_rs::sbe::oe::SbeOeClient;
use xynthex_rs::types::{CodMode, Side, OrderType, Tif, Ticks, Lots};

#[tokio::main]
async fn main() -> Result<(), xynthex_rs::Error> {
    let mut oe = SbeOeClient::connect(
        "xynthex.quantstratum.com",
        9879,
        42,
        "your-api-token",
        CodMode::AccountDefault,
        1_000,
    ).await?;
    oe.new_order(1001, 1, Side::Buy, Lots(10), OrderType::Limit, Ticks(10_000), Tif::Gtc).await?;
    let _msg = oe.next_message().await?;
    Ok(())
}
```

### 5. SBE Market Data Client

```rust,no_run
use xynthex_rs::sbe::md::{SbeMdClient, SbeScope};

#[tokio::main]
async fn main() -> Result<(), xynthex_rs::Error> {
    let mut md = SbeMdClient::connect("xynthex.quantstratum.com", 9880, "your-api-token").await?;
    md.subscribe(1, SbeScope::All, &[]).await?;
    let _event = md.next_message().await?;
    Ok(())
}
```

## Repository Layout

```text
xynthex-rs/
├── src/
│   ├── lib.rs            # Crate root (#![forbid(unsafe_code)], #![deny(missing_docs)])
│   ├── types.rs          # Exact fixed-point units, ReasonCode (0..31), shared enums & config
│   ├── error.rs          # Typed #[non_exhaustive] Error enum (thiserror)
│   ├── rest.rs           # Async REST client (/api/v1/* and /auth/config)
│   ├── ws.rs             # Async WebSocket client and typed frames
│   ├── fix.rs            # Async FIX 4.4 TLS client and SOH encoder/decoder
│   └── sbe/
│       ├── mod.rs        # SBE module root
│       ├── codec.rs      # SOFH (0xEB50), 4B LE framing, 8B SBE header, composites
│       ├── fixp.rs       # FIXP session templates (schema 2748 v0)
│       ├── md.rs         # SBE Market Data templates (1..24) and async SbeMdClient
│       └── oe.rs         # SBE Order Entry templates (100..129) and async SbeOeClient
├── rules/
│   └── global_rules.md   # Engineering and safety rules
├── .github/workflows/
│   └── ci.yml            # GitHub Actions CI
├── Cargo.toml
├── Makefile
├── clippy.toml
├── rust-toolchain.toml
└── LICENSE
```

## Building & Verification

```sh
make pre-push
```

`make pre-push` runs `fmt-check`, `lint` (`clippy --all-targets --all-features -- -D warnings`), `doc` (`RUSTDOCFLAGS="-D warnings"`), `test`, and `build-release` (`RUSTFLAGS="-D warnings"`).

## License

MIT; see [LICENSE](./LICENSE).

## Contact Information

- **Author:** Joaquín Béjar García
- **Email:** joaquin.bejar@quantstratum.com
- **Telegram:** `@joaquin_bejar`
- **Repository:** https://github.com/quantstratum/xynthex-rs
- **Exchange:** https://xynthex.quantstratum.com
- **Web:** https://quantstratum.com
