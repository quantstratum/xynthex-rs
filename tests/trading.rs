// SPDX-License-Identifier: MIT

//! Unit and loopback mock-server tests (HTTP + WebSocket) for Phase 2
//! composite trading actions (`xynthex_rs::trading`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

use xynthex_rs::Error;
use xynthex_rs::rest::RestClient;
use xynthex_rs::trading::{
    CloseOptions, ClosePositionPlan, CloseSkipReason, INVALID_GROUP_SIZE_ERROR, InstrumentLimits,
    OVERSIZE_SKIP_DETAIL, OpenOrderRef, PositionInput, ReadRetryConfig, TpSlRequest, TriggerTicket,
    build_tp_sl_tickets, plan_close_all, plan_close_position,
};
use xynthex_rs::types::{
    InstrumentKind, Lots, OrderType, Side, SignedLots, Ticks, TriggerOp, TriggerSource,
};
use xynthex_rs::ws::{ServerMessage, WsClient};

fn perp_limits(id: u32, symbol: &str, min_qty: u64, max_qty: u64) -> InstrumentLimits {
    InstrumentLimits {
        instrument: id,
        symbol: symbol.to_owned(),
        kind: InstrumentKind::Perpetual,
        min_qty: Lots(min_qty),
        max_qty: Lots(max_qty),
    }
}

fn spot_limits(id: u32, symbol: &str) -> InstrumentLimits {
    InstrumentLimits {
        instrument: id,
        symbol: symbol.to_owned(),
        kind: InstrumentKind::Spot,
        min_qty: Lots(1),
        max_qty: Lots(1000),
    }
}

// ---------------------------------------------------------------------------
// Pure Planner Tests
// ---------------------------------------------------------------------------

#[test]
fn plan_close_position_covers_long_short_flat_spot_dust_oversize_and_unknown() {
    let perp = perp_limits(1, "XYZ-PERP", 5, 100);
    let spot = spot_limits(2, "XYZ-USDC");

    // Long position -> sell reduce_only
    let long_plan = plan_close_position(
        &PositionInput {
            instrument: 1,
            lots: SignedLots(40),
            position_side: None,
        },
        Some(&perp),
        false,
    );
    match long_plan {
        ClosePositionPlan::Orders(orders) => {
            assert_eq!(orders.len(), 1);
            assert_eq!(orders[0].instrument, 1);
            assert_eq!(orders[0].side, Side::Sell);
            assert_eq!(orders[0].qty, Lots(40));
            assert!(orders[0].reduce_only);
        }
        ClosePositionPlan::Skipped(s) => panic!("expected orders, got skipped: {s:?}"),
    }

    // Short position -> buy reduce_only
    let short_plan = plan_close_position(
        &PositionInput {
            instrument: 1,
            lots: SignedLots(-25),
            position_side: None,
        },
        Some(&perp),
        false,
    );
    match short_plan {
        ClosePositionPlan::Orders(orders) => {
            assert_eq!(orders.len(), 1);
            assert_eq!(orders[0].side, Side::Buy);
            assert_eq!(orders[0].qty, Lots(25));
            assert!(orders[0].reduce_only);
        }
        ClosePositionPlan::Skipped(s) => panic!("expected orders, got skipped: {s:?}"),
    }

    // Dust position (< min_qty = 5) -> ALLOWED!
    let dust_plan = plan_close_position(
        &PositionInput {
            instrument: 1,
            lots: SignedLots(2),
            position_side: None,
        },
        Some(&perp),
        false,
    );
    match dust_plan {
        ClosePositionPlan::Orders(orders) => {
            assert_eq!(orders.len(), 1);
            assert_eq!(orders[0].side, Side::Sell);
            assert_eq!(orders[0].qty, Lots(2));
            assert!(orders[0].reduce_only);
        }
        ClosePositionPlan::Skipped(s) => panic!("dust close must be allowed, got: {s:?}"),
    }

    // Flat position -> skipped FlatPosition
    let flat_plan = plan_close_position(
        &PositionInput {
            instrument: 1,
            lots: SignedLots(0),
            position_side: None,
        },
        Some(&perp),
        false,
    );
    assert!(matches!(
        flat_plan,
        ClosePositionPlan::Skipped(ref s) if s.reason == CloseSkipReason::FlatPosition
    ));

    // Spot instrument -> skipped SpotInstrument
    let spot_plan = plan_close_position(
        &PositionInput {
            instrument: 2,
            lots: SignedLots(10),
            position_side: None,
        },
        Some(&spot),
        false,
    );
    assert!(matches!(
        spot_plan,
        ClosePositionPlan::Skipped(ref s) if s.reason == CloseSkipReason::SpotInstrument
    ));

    // Unknown instrument -> skipped UnknownInstrument
    let unknown_plan = plan_close_position(
        &PositionInput {
            instrument: 99,
            lots: SignedLots(10),
            position_side: None,
        },
        None,
        false,
    );
    assert!(matches!(
        unknown_plan,
        ClosePositionPlan::Skipped(ref s) if s.reason == CloseSkipReason::UnknownInstrument
    ));

    // Oversize with split_oversize = false -> skipped ExceedsMaxQty
    let oversize_skip = plan_close_position(
        &PositionInput {
            instrument: 1,
            lots: SignedLots(250),
            position_side: None,
        },
        Some(&perp),
        false,
    );
    match oversize_skip {
        ClosePositionPlan::Skipped(s) => {
            assert_eq!(s.reason, CloseSkipReason::ExceedsMaxQty);
            assert_eq!(s.detail, OVERSIZE_SKIP_DETAIL);
        }
        ClosePositionPlan::Orders(o) => panic!("expected skip, got orders: {o:?}"),
    }

    // Oversize with split_oversize = true -> 100 + 100 + 50
    let oversize_split = plan_close_position(
        &PositionInput {
            instrument: 1,
            lots: SignedLots(-250),
            position_side: None,
        },
        Some(&perp),
        true,
    );
    match oversize_split {
        ClosePositionPlan::Orders(orders) => {
            let qtys: Vec<u64> = orders.iter().map(|o| o.qty.as_u64()).collect();
            assert_eq!(qtys, vec![100, 100, 50]);
            assert!(orders.iter().all(|o| o.side == Side::Buy && o.reduce_only));
        }
        ClosePositionPlan::Skipped(s) => panic!("expected split orders, got skipped: {s:?}"),
    }
}

#[test]
fn plan_close_all_filters_and_aggregates_tickets_and_skips() {
    let instruments = vec![
        perp_limits(1, "XYZ-PERP", 5, 100),
        spot_limits(2, "XYZ-USDC"),
        perp_limits(3, "XYZ-FUT", 1, 50),
    ];
    let positions = vec![
        PositionInput {
            instrument: 1,
            lots: SignedLots(20),
            position_side: None,
        },
        PositionInput {
            instrument: 2,
            lots: SignedLots(10),
            position_side: None,
        },
        PositionInput {
            instrument: 3,
            lots: SignedLots(-120),
            position_side: None,
        },
        PositionInput {
            instrument: 99,
            lots: SignedLots(5),
            position_side: None,
        },
    ];

    let all_no_split = plan_close_all(&positions, &instruments, None, false);
    assert_eq!(all_no_split.tickets.len(), 1);
    assert_eq!(all_no_split.tickets[0].instrument, 1);
    assert_eq!(all_no_split.skipped.len(), 3);

    let all_split = plan_close_all(&positions, &instruments, None, true);
    assert_eq!(all_split.tickets.len(), 4); // 1 for inst 1, 3 (50+50+20) for inst 3
    assert_eq!(all_split.skipped.len(), 2); // spot + unknown

    let filtered = plan_close_all(&positions, &instruments, Some(3), true);
    assert_eq!(filtered.tickets.len(), 3);
    assert!(filtered.skipped.is_empty());
    assert!(filtered.tickets.iter().all(|t| t.instrument == 3));
}

#[test]
fn build_tp_sl_tickets_validates_and_maps_long_and_short_ops() {
    // Long: TP AtOrAbove Sell, SL AtOrBelow Sell
    let long_both = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(10),
        tp_level: Some(Ticks(11_000)),
        sl_level: Some(Ticks(9_000)),
        source: TriggerSource::Mark,
        qty: None,
        max_qty: Some(Lots(100)),
        position_side: None,
    })
    .unwrap();
    assert_eq!(long_both.len(), 2);
    assert_eq!(long_both[0].side, Side::Sell);
    assert_eq!(long_both[0].op, TriggerOp::AtOrAbove);
    assert_eq!(long_both[0].level, Ticks(11_000));
    assert_eq!(long_both[0].qty, Lots(10));
    assert_eq!(long_both[0].ord_type, OrderType::Market);
    assert_eq!(long_both[0].price, None);
    assert_eq!(long_both[0].tif, None);
    assert!(long_both[0].reduce_only);

    assert_eq!(long_both[1].side, Side::Sell);
    assert_eq!(long_both[1].op, TriggerOp::AtOrBelow);
    assert_eq!(long_both[1].level, Ticks(9_000));

    // Short: TP AtOrBelow Buy, SL AtOrAbove Buy, partial qty
    let short_both = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(-15),
        tp_level: Some(Ticks(9_000)),
        sl_level: Some(Ticks(11_000)),
        source: TriggerSource::Last,
        qty: Some(Lots(5)),
        max_qty: None,
        position_side: None,
    })
    .unwrap();
    assert_eq!(short_both.len(), 2);
    assert_eq!(short_both[0].side, Side::Buy);
    assert_eq!(short_both[0].op, TriggerOp::AtOrBelow);
    assert_eq!(short_both[0].qty, Lots(5));
    assert_eq!(short_both[1].side, Side::Buy);
    assert_eq!(short_both[1].op, TriggerOp::AtOrAbove);

    // Single leg TP only & SL only
    let tp_only = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(10),
        tp_level: Some(Ticks(11_000)),
        sl_level: None,
        source: TriggerSource::Mark,
        qty: None,
        max_qty: None,
        position_side: None,
    })
    .unwrap();
    assert_eq!(tp_only.len(), 1);
    assert_eq!(tp_only[0].op, TriggerOp::AtOrAbove);

    let sl_only = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(10),
        tp_level: None,
        sl_level: Some(Ticks(9_000)),
        source: TriggerSource::Mark,
        qty: None,
        max_qty: None,
        position_side: None,
    })
    .unwrap();
    assert_eq!(sl_only.len(), 1);
    assert_eq!(sl_only[0].op, TriggerOp::AtOrBelow);

    // Validation errors
    assert!(
        build_tp_sl_tickets(&TpSlRequest {
            instrument: 1,
            position_lots: SignedLots(0),
            tp_level: Some(Ticks(11_000)),
            sl_level: None,
            source: TriggerSource::Mark,
            qty: None,
            max_qty: None,
            position_side: None,
        })
        .is_err()
    );
    assert!(
        build_tp_sl_tickets(&TpSlRequest {
            instrument: 1,
            position_lots: SignedLots(10),
            tp_level: None,
            sl_level: None,
            source: TriggerSource::Mark,
            qty: None,
            max_qty: None,
            position_side: None,
        })
        .is_err()
    );
    assert!(
        build_tp_sl_tickets(&TpSlRequest {
            instrument: 1,
            position_lots: SignedLots(10),
            tp_level: Some(Ticks(0)),
            sl_level: None,
            source: TriggerSource::Mark,
            qty: None,
            max_qty: None,
            position_side: None,
        })
        .is_err()
    );
    assert!(
        build_tp_sl_tickets(&TpSlRequest {
            instrument: 1,
            position_lots: SignedLots(10),
            tp_level: Some(Ticks(11_000)),
            sl_level: None,
            source: TriggerSource::Mark,
            qty: Some(Lots(11)),
            max_qty: None,
            position_side: None,
        })
        .is_err()
    );
    assert!(
        build_tp_sl_tickets(&TpSlRequest {
            instrument: 1,
            position_lots: SignedLots(10),
            tp_level: Some(Ticks(11_000)),
            sl_level: None,
            source: TriggerSource::Mark,
            qty: Some(Lots(10)),
            max_qty: Some(Lots(5)),
            position_side: None,
        })
        .is_err()
    );
}

// ---------------------------------------------------------------------------
// Loopback HTTP Mock Server Helper
// ---------------------------------------------------------------------------

async fn spawn_http_router<F>(
    expected_requests: usize,
    handler: F,
) -> (
    String,
    Arc<Mutex<Vec<(String, String)>>>,
    tokio::task::JoinHandle<()>,
)
where
    F: Fn(&str, &str, &str) -> (&'static str, String) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let rec_clone = Arc::clone(&recorded);
    let handler = Arc::new(handler);

    let handle = tokio::spawn(async move {
        for _ in 0..expected_requests {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            let header_end = loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break None;
                }
                raw.extend_from_slice(&buf[..n]);
                if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break Some(pos + 4);
                }
            };
            let Some(header_end) = header_end else {
                continue;
            };
            let header_str = String::from_utf8_lossy(&raw[..header_end]).into_owned();
            let content_len = header_str
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    if k.eq_ignore_ascii_case("content-length") {
                        v.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            while raw.len() < header_end + content_len {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
            }
            let body =
                String::from_utf8_lossy(&raw[header_end..header_end + content_len]).into_owned();
            let first_line = header_str.lines().next().unwrap_or("");
            let mut parts = first_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_owned();
            let path = parts.next().unwrap_or("").to_owned();

            rec_clone
                .lock()
                .unwrap()
                .push((method.clone(), path.clone()));

            let (status, resp_body) = handler(&method, &path, &body);
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                resp_body.len()
            );
            socket.write_all(resp.as_bytes()).await.unwrap();
            let _ = socket.shutdown().await;
        }
    });

    (format!("http://{addr}"), recorded, handle)
}

fn sample_instruments_json() -> String {
    json!({
        "defSeq": "1",
        "feedSeq": "10",
        "releaseT": "1000",
        "instruments": [
            {
                "feedSeq": "1", "releaseT": "1", "defSeq": "1", "eventT": "1",
                "instrument": 1, "symbol": "XYZ-PERP", "kind": "perpetual",
                "underlying": "XYZ", "quote": "USDC", "settlement": "USDC",
                "contractSize": "1", "tick": "0.1", "lot": "1",
                "minQty": "5", "maxQty": "100", "feeSchedule": 1,
                "expiry": "0", "listingTime": "0", "strike": "0",
                "putCall": "none", "status": "Active"
            },
            {
                "feedSeq": "1", "releaseT": "1", "defSeq": "1", "eventT": "1",
                "instrument": 2, "symbol": "XYZ-USDC", "kind": "spot",
                "underlying": "XYZ", "quote": "USDC", "settlement": "USDC",
                "contractSize": "1", "tick": "0.1", "lot": "1",
                "minQty": "1", "maxQty": "1000", "feeSchedule": 1,
                "expiry": "0", "listingTime": "0", "strike": "0",
                "putCall": "none", "status": "Active"
            },
            {
                "feedSeq": "1", "releaseT": "1", "defSeq": "1", "eventT": "1",
                "instrument": 3, "symbol": "XYZ-FUT", "kind": "future",
                "underlying": "XYZ", "quote": "USDC", "settlement": "USDC",
                "contractSize": "1", "tick": "0.1", "lot": "1",
                "minQty": "1", "maxQty": "50", "feeSchedule": 1,
                "expiry": "0", "listingTime": "0", "strike": "0",
                "putCall": "none", "status": "Active"
            }
        ]
    })
    .to_string()
}

// ---------------------------------------------------------------------------
// REST Composite Action Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rest_close_position_and_close_all_omit_tif_and_handle_split_spot_dust() {
    // Expect: GET positions, GET instruments, POST order (inst 1 dust=2), POST order (inst 3 chunk 50), POST order (inst 3 chunk 30)
    let (base, recorded, handle) = spawn_http_router(5, |method, path, body| {
        if method == "GET" && path.starts_with("/api/v1/positions") {
            let ans = json!({
                "seq": "10", "t": "1000",
                "positions": [
                    {"positionId": "1", "instrument": 1, "lots": "2", "basis": "100", "realised": "0", "fees": "0", "funding": "0"},
                    {"positionId": "2", "instrument": 2, "lots": "10", "basis": "100", "realised": "0", "fees": "0", "funding": "0"},
                    {"positionId": "3", "instrument": 3, "lots": "-80", "basis": "-100", "realised": "0", "fees": "0", "funding": "0"}
                ],
                "next": null
            });
            ("200 OK", ans.to_string())
        } else if method == "GET" && path.starts_with("/api/v1/instruments") {
            ("200 OK", sample_instruments_json())
        } else if method == "POST" && path == "/api/v1/orders" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            // REST market orders MUST omit tif and price!
            assert_eq!(parsed["ordType"], "market");
            assert!(parsed.get("tif").is_none(), "REST market order must omit tif");
            assert!(parsed.get("price").is_none(), "REST market order must omit price");
            assert_eq!(parsed["reduceOnly"], true);
            let cl = parsed["clOrdId"].as_str().unwrap();
            (
                "200 OK",
                json!({"outcome": "accepted", "orderId": "900", "clOrdId": cl, "reports": []})
                    .to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let res = client
        .close_all_positions(
            None,
            &CloseOptions {
                split_oversize: true,
                start_cl_ord_id: Some(500),
                position_side: None,
            },
        )
        .await
        .unwrap();
    handle.await.unwrap();

    assert_eq!(res.sent.len(), 3);
    assert_eq!(res.sent[0].cl_ord_id, 500);
    assert_eq!(res.sent[0].ticket.qty, Lots(2)); // dust close allowed
    assert_eq!(res.sent[1].ticket.qty, Lots(50));
    assert_eq!(res.sent[2].ticket.qty, Lots(30));
    assert_eq!(res.skipped.len(), 1);
    assert_eq!(res.skipped[0].reason, CloseSkipReason::SpotInstrument);
    assert!(res.failures.is_empty());
    assert_eq!(recorded.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn rest_cancel_all_orders_splits_own_session_mass_cancel_and_other_session_individual() {
    // Expect: GET orders, GET session, DELETE /api/v1/orders?instrument=1&triggers=false,
    // DELETE /api/v1/orders/201, DELETE /api/v1/orders/202 (reject)
    let (base, recorded, handle) = spawn_http_router(5, |method, path, _body| {
        if method == "GET" && path == "/api/v1/orders" {
            let ans = json!({
                "orders": [
                    {"orderId": "101", "clOrdId": "1", "session": 7, "instrument": 1, "side": "buy", "price": "100", "leaves": "5", "cumQty": "0", "status": "new"},
                    {"orderId": "102", "clOrdId": "2", "session": 7, "instrument": 1, "side": "sell", "price": "110", "leaves": "5", "cumQty": "0", "status": "new"},
                    {"orderId": "201", "clOrdId": "3", "session": 9, "instrument": 1, "side": "buy", "price": "99", "leaves": "5", "cumQty": "0", "status": "new"},
                    {"orderId": "202", "clOrdId": "4", "session": 9, "instrument": 1, "side": "sell", "price": "111", "leaves": "5", "cumQty": "0", "status": "new"},
                    {"orderId": "301", "clOrdId": "5", "session": 9, "instrument": 3, "side": "buy", "price": "50", "leaves": "5", "cumQty": "0", "status": "new"}
                ]
            });
            ("200 OK", ans.to_string())
        } else if method == "GET" && path == "/api/v1/session" {
            ("200 OK", json!({"session": 7, "cod": "on"}).to_string())
        } else if method == "DELETE" && path == "/api/v1/orders?instrument=1&triggers=false" {
            (
                "200 OK",
                json!({"outcome": "accepted", "orders": 2, "triggersCancelled": 0, "reports": []})
                    .to_string(),
            )
        } else if method == "DELETE" && path == "/api/v1/orders/201" {
            (
                "200 OK",
                json!({"outcome": "accepted", "orderId": "201", "reports": []}).to_string(),
            )
        } else if method == "DELETE" && path == "/api/v1/orders/202" {
            ("422 Unprocessable Entity", json!({"reason": "UnknownOrder"}).to_string())
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let res = client.cancel_all_orders(Some(1), false).await.unwrap();
    handle.await.unwrap();

    assert_eq!(res.mass_cancelled_count, 2);
    assert_eq!(res.own_session_orders, vec![101, 102]);
    assert_eq!(res.individual_cancelled, vec![201]);
    assert_eq!(res.failures.len(), 1);
    assert_eq!(res.failures[0].order_id, 202);
    assert!(res.failures[0].reason.contains("UnknownOrder"));
    assert_eq!(recorded.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn rest_place_tp_sl_rolls_back_leg1_when_leg2_is_rejected() {
    // Expect: POST trigger leg1 (accepted), POST trigger leg2 (422 rejected), DELETE /api/v1/triggers/1000 (rollback)
    let (base, recorded, handle) = spawn_http_router(3, |method, path, body| {
        if method == "POST" && path == "/api/v1/triggers" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            // Market child triggers must omit price and tif
            assert!(parsed.get("price").is_none());
            assert!(parsed.get("tif").is_none());
            assert_eq!(parsed["oco"], "1000");
            if parsed["clOrdId"] == "1000" {
                (
                    "200 OK",
                    json!({"outcome": "accepted", "triggerId": "71", "clOrdId": "1000", "reports": []})
                        .to_string(),
                )
            } else {
                (
                    "422 Unprocessable Entity",
                    json!({"reason": "TriggerLimitReached"}).to_string(),
                )
            }
        } else if method == "DELETE" && path == "/api/v1/triggers/1000" {
            (
                "200 OK",
                json!({"outcome": "accepted", "triggerId": "71", "reports": []}).to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let res = client
        .place_tp_sl(
            &TpSlRequest {
                instrument: 1,
                position_lots: SignedLots(10),
                tp_level: Some(Ticks(12_000)),
                sl_level: Some(Ticks(9_000)),
                source: TriggerSource::Mark,
                qty: None,
                max_qty: None,
                position_side: None,
            },
            Some(1000),
        )
        .await
        .unwrap();
    handle.await.unwrap();

    assert_eq!(res.oco_group, 1000);
    assert!(res.placed.is_empty());
    assert_eq!(res.rolled_back, vec![1000]);
    assert!(res.rollback_errors.is_empty());
    let rej = res.rejected_leg.expect("leg 2 should be rejected");
    assert_eq!(rej.leg_index, 1);
    assert_eq!(rej.cl_ord_id, 1001);
    assert!(rej.reason.contains("TriggerLimitReached"));
    assert_eq!(recorded.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn rest_replace_triggers_happy_and_rejection_preserves_old_triggers() {
    let tickets = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(10),
        tp_level: Some(Ticks(12_500)),
        sl_level: Some(Ticks(9_200)),
        source: TriggerSource::Mark,
        qty: None,
        max_qty: None,
        position_side: None,
    })
    .unwrap();

    // Non-reduceOnly rejected before any HTTP call
    let mut non_ro = tickets.clone();
    non_ro[0].reduce_only = false;
    let dummy_client = RestClient::new("http://127.0.0.1:1", Some("tok")).unwrap();
    assert!(
        dummy_client
            .replace_triggers(&[500, 501], &non_ro, Some(2000))
            .await
            .is_err()
    );

    // Rejection path: new leg 1 accepted, new leg 2 rejected -> rollback new leg 1, old triggers NOT cancelled
    let (base, recorded, handle) = spawn_http_router(3, |method, path, body| {
        if method == "POST" && path == "/api/v1/triggers" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            if parsed["clOrdId"] == "2000" {
                (
                    "200 OK",
                    json!({"outcome": "accepted", "triggerId": "81", "clOrdId": "2000", "reports": []})
                        .to_string(),
                )
            } else {
                ("422 Unprocessable Entity", json!({"reason": "InsufficientCollateral"}).to_string())
            }
        } else if method == "DELETE" && path == "/api/v1/triggers/2000" {
            (
                "200 OK",
                json!({"outcome": "accepted", "triggerId": "81", "reports": []}).to_string(),
            )
        } else {
            panic!("unexpected request (old triggers must NOT be cancelled!): {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let res = client
        .replace_triggers(&[500, 501], &tickets, Some(2000))
        .await
        .unwrap();
    handle.await.unwrap();

    assert!(res.old_kept);
    assert!(res.cancelled_old.is_empty());
    assert!(res.placed_new.is_empty());
    assert_eq!(res.rolled_back_new, vec![2000]);
    assert!(res.rejected_reason.is_some());
    assert_eq!(recorded.lock().unwrap().len(), 3);

    // Happy path: both new legs accepted -> old triggers 500, 501 cancelled
    let (base, recorded, handle) = spawn_http_router(4, |method, path, body| {
        if method == "POST" && path == "/api/v1/triggers" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let cl = parsed["clOrdId"].as_str().unwrap();
            (
                "200 OK",
                json!({"outcome": "accepted", "triggerId": "90", "clOrdId": cl, "reports": []})
                    .to_string(),
            )
        } else if method == "DELETE"
            && (path == "/api/v1/triggers/500" || path == "/api/v1/triggers/501")
        {
            (
                "200 OK",
                json!({"outcome": "accepted", "reports": []}).to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let res = client
        .replace_triggers(&[500, 501], &tickets, Some(3000))
        .await
        .unwrap();
    handle.await.unwrap();

    assert!(!res.old_kept);
    assert_eq!(res.placed_new.len(), 2);
    assert_eq!(res.cancelled_old, vec![500, 501]);
    assert!(res.cancel_old_errors.is_empty());
    assert_eq!(recorded.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn rest_place_triggers_again_handles_mixed_groups_invalid_sizes_and_rollback() {
    let single = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(10),
        tp_level: Some(Ticks(12_000)),
        sl_level: None,
        source: TriggerSource::Mark,
        qty: None,
        max_qty: None,
        position_side: None,
    })
    .unwrap();
    let pair = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(10),
        tp_level: Some(Ticks(12_000)),
        sl_level: Some(Ticks(9_000)),
        source: TriggerSource::Mark,
        qty: None,
        max_qty: None,
        position_side: None,
    })
    .unwrap();
    let triple = vec![single[0], single[0], single[0]];

    // Groups: [single (4000), empty (invalid), pair (4001 ok, 4002 reject -> rollback 4001), triple (invalid)]
    let (base, recorded, handle) = spawn_http_router(4, |method, path, body| {
        if method == "POST" && path == "/api/v1/triggers" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let cl = parsed["clOrdId"].as_str().unwrap();
            if cl == "4000" {
                assert!(parsed.get("oco").is_none());
                (
                    "200 OK",
                    json!({"outcome": "accepted", "triggerId": "10", "clOrdId": "4000", "reports": []})
                        .to_string(),
                )
            } else if cl == "4001" {
                assert_eq!(parsed["oco"], "4001");
                (
                    "200 OK",
                    json!({"outcome": "accepted", "triggerId": "11", "clOrdId": "4001", "reports": []})
                        .to_string(),
                )
            } else if cl == "4002" {
                assert_eq!(parsed["oco"], "4001");
                ("422 Unprocessable Entity", json!({"reason": "BookRefused"}).to_string())
            } else {
                panic!("unexpected clOrdId: {cl}");
            }
        } else if method == "DELETE" && path == "/api/v1/triggers/4001" {
            ("200 OK", json!({"outcome": "accepted", "reports": []}).to_string())
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let results = client
        .place_triggers_again(&[single, Vec::new(), pair, triple], Some(4000))
        .await
        .unwrap();
    handle.await.unwrap();

    assert_eq!(results.len(), 4);
    assert_eq!(results[0].placed.len(), 1);
    assert_eq!(results[0].oco_group, 0);
    assert!(results[0].error.is_none());

    assert_eq!(results[1].error.as_deref(), Some(INVALID_GROUP_SIZE_ERROR));

    assert!(results[2].placed.is_empty());
    assert_eq!(results[2].oco_group, 4001);
    assert_eq!(results[2].rolled_back, vec![4001]);
    assert!(results[2].error.as_deref().unwrap().contains("BookRefused"));

    assert_eq!(results[3].error.as_deref(), Some(INVALID_GROUP_SIZE_ERROR));
    assert_eq!(recorded.lock().unwrap().len(), 4);
}

// ---------------------------------------------------------------------------
// Loopback WebSocket Mock Server Helper & Tests
// ---------------------------------------------------------------------------

async fn spawn_ws_server<F>(handler: F) -> (String, tokio::task::JoinHandle<Vec<Value>>)
where
    F: Fn(&Value) -> Vec<Value> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        let mut received = Vec::new();

        // First frame must be hello -> reply welcome
        if let Some(Ok(Message::Text(text))) = ws.next().await {
            let v: Value = serde_json::from_str(text.as_str()).unwrap();
            assert_eq!(v["type"], "hello");
            let welcome = json!({"type": "welcome", "protocol": 1, "account": 42});
            ws.send(Message::Text(welcome.to_string().into()))
                .await
                .unwrap();
        }

        while let Some(Ok(msg)) = ws.next().await {
            match msg {
                Message::Text(text) => {
                    let v: Value = serde_json::from_str(text.as_str()).unwrap();
                    received.push(v.clone());
                    for reply in handler(&v) {
                        ws.send(Message::Text(reply.to_string().into()))
                            .await
                            .unwrap();
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        received
    });
    (format!("ws://{addr}"), handle)
}

#[tokio::test]
async fn ws_close_all_sends_ioc_tif_buffers_heartbeats_and_records_rejects() {
    let (url, handle) = spawn_ws_server(|req| {
        assert_eq!(req["type"], "newOrder");
        assert_eq!(req["ordType"], "market");
        assert_eq!(req["price"], "0");
        assert_eq!(req["tif"], "ioc");
        assert_eq!(req["reduceOnly"], true);
        let req_id = req["reqId"].as_str().unwrap();
        let cl = req["clOrdId"].as_str().unwrap();
        if cl == "100" {
            vec![
                json!({"type": "heartbeat", "t": "12345"}),
                json!({"type": "orderAccepted", "reqRef": req_id, "orderId": "801", "clOrdId": cl}),
            ]
        } else {
            vec![json!({"type": "orderRejected", "reqRef": req_id, "clOrdId": cl, "reason": "NoOppositePrice"})]
        }
    })
    .await;

    let mut ws = WsClient::connect(&url, "tok").await.unwrap();
    let instruments = vec![
        perp_limits(1, "XYZ-PERP", 1, 50),
        spot_limits(2, "XYZ-USDC"),
    ];
    let positions = vec![
        PositionInput {
            instrument: 1,
            lots: SignedLots(80),
            position_side: None,
        },
        PositionInput {
            instrument: 2,
            lots: SignedLots(10),
            position_side: None,
        },
    ];

    let res = {
        let mut trading = ws.trading(1, 100).unwrap();
        let res = trading
            .close_all_positions(&positions, &instruments, None, true)
            .await
            .unwrap();
        assert_eq!(trading.buffered_messages().len(), 1);
        assert!(matches!(
            trading.drain_buffered_messages()[0],
            ServerMessage::Heartbeat(_)
        ));
        res
    };
    ws.close().await.unwrap();
    let sent_frames = handle.await.unwrap();

    assert_eq!(sent_frames.len(), 2);
    assert_eq!(res.sent.len(), 1);
    assert_eq!(res.sent[0].order_id, Some(801));
    assert_eq!(res.failures.len(), 1);
    assert_eq!(res.failures[0].reason, "NoOppositePrice");
    assert_eq!(res.skipped.len(), 1);
    assert_eq!(res.skipped[0].reason, CloseSkipReason::SpotInstrument);
}

#[tokio::test]
async fn ws_cancel_all_orders_mass_cancels_own_session_and_cancels_others_by_order_id() {
    let (url, handle) = spawn_ws_server(|req| {
        let req_id = req["reqId"].as_str().unwrap();
        match req["type"].as_str().unwrap() {
            "massCancel" => vec![json!({
                "type": "massCancelReport",
                "reqRef": req_id,
                "orders": 2,
                "triggersCancelled": 0
            })],
            "cancelOrder" => {
                assert_eq!(req["by"], "orderId");
                let oid = req["orderId"].as_str().unwrap();
                if oid == "201" {
                    vec![json!({
                        "type": "orderDone",
                        "orderId": "201",
                        "terminal": "cancelled"
                    })]
                } else {
                    vec![json!({
                        "type": "cancelRejected",
                        "reqRef": req_id,
                        "orderId": oid,
                        "reason": "UnknownOrder"
                    })]
                }
            }
            other => panic!("unexpected ws frame: {other}"),
        }
    })
    .await;

    let mut ws = WsClient::connect(&url, "tok").await.unwrap();
    let open = vec![
        OpenOrderRef {
            order_id: 101,
            session: 7,
            instrument: 1,
        },
        OpenOrderRef {
            order_id: 102,
            session: 7,
            instrument: 1,
        },
        OpenOrderRef {
            order_id: 201,
            session: 9,
            instrument: 1,
        },
        OpenOrderRef {
            order_id: 202,
            session: 9,
            instrument: 1,
        },
        OpenOrderRef {
            order_id: 301,
            session: 9,
            instrument: 2,
        },
    ];

    let res = ws
        .trading(1, 1)
        .unwrap()
        .cancel_all_orders(&open, 7, Some(1), false)
        .await
        .unwrap();
    ws.close().await.unwrap();
    let frames = handle.await.unwrap();

    assert_eq!(frames.len(), 3); // 1 massCancel + 2 cancelOrder
    assert_eq!(res.mass_cancelled_count, 2);
    assert_eq!(res.own_session_orders, vec![101, 102]);
    assert_eq!(res.individual_cancelled, vec![201]);
    assert_eq!(res.failures.len(), 1);
    assert_eq!(res.failures[0].order_id, 202);
}

#[tokio::test]
async fn ws_place_tp_sl_sends_empty_tif_and_rolls_back_leg1_on_leg2_reject() {
    let (url, handle) = spawn_ws_server(|req| {
        let req_id = req["reqId"].as_str().unwrap();
        match req["type"].as_str().unwrap() {
            "placeTrigger" => {
                assert_eq!(req["ordType"], "market");
                assert_eq!(req["price"], "0");
                assert_eq!(req["tif"], "");
                assert_eq!(req["oco"], "500");
                let cl = req["clOrdId"].as_str().unwrap();
                if cl == "500" {
                    vec![json!({
                        "type": "triggerAccepted",
                        "reqRef": req_id,
                        "triggerId": "901",
                        "clOrdId": "500"
                    })]
                } else {
                    vec![json!({
                        "type": "triggerRejected",
                        "reqRef": req_id,
                        "clOrdId": cl,
                        "reason": "TriggerLimitReached"
                    })]
                }
            }
            "cancelTrigger" => {
                assert_eq!(req["clOrdId"], "500");
                vec![json!({
                    "type": "triggerCancelled",
                    "reqRef": req_id,
                    "triggerId": "901",
                    "reason": "user"
                })]
            }
            other => panic!("unexpected ws frame: {other}"),
        }
    })
    .await;

    let mut ws = WsClient::connect(&url, "tok").await.unwrap();
    let res = ws
        .trading(1, 500)
        .unwrap()
        .place_tp_sl(&TpSlRequest {
            instrument: 1,
            position_lots: SignedLots(-10),
            tp_level: Some(Ticks(9_000)),
            sl_level: Some(Ticks(11_000)),
            source: TriggerSource::Mark,
            qty: None,
            max_qty: None,
            position_side: None,
        })
        .await
        .unwrap();
    ws.close().await.unwrap();
    let frames = handle.await.unwrap();

    assert_eq!(frames.len(), 3);
    assert_eq!(res.oco_group, 500);
    assert!(res.placed.is_empty());
    assert_eq!(res.rolled_back, vec![500]);
    assert_eq!(
        res.rejected_leg.as_ref().unwrap().reason,
        "TriggerLimitReached"
    );
}

#[tokio::test]
async fn ws_replace_triggers_and_place_triggers_again_end_to_end() {
    // 1) replace_triggers rejection preserves old triggers
    let (url, handle) = spawn_ws_server(|req| {
        let req_id = req["reqId"].as_str().unwrap();
        match req["type"].as_str().unwrap() {
            "placeTrigger" => {
                let cl = req["clOrdId"].as_str().unwrap();
                if cl == "700" {
                    vec![json!({"type": "triggerAccepted", "reqRef": req_id, "triggerId": "1", "clOrdId": "700"})]
                } else {
                    vec![json!({"type": "edgeReject", "reqRef": req_id, "reason": "RateLimited", "text": "slow down"})]
                }
            }
            "cancelTrigger" => {
                assert_eq!(req["clOrdId"], "700", "old triggers must not be cancelled");
                vec![json!({"type": "triggerCancelled", "reqRef": req_id, "triggerId": "1", "reason": "user"})]
            }
            other => panic!("unexpected ws frame: {other}"),
        }
    })
    .await;

    let tickets = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(5),
        tp_level: Some(Ticks(11_000)),
        sl_level: Some(Ticks(9_500)),
        source: TriggerSource::Mark,
        qty: None,
        max_qty: None,
        position_side: None,
    })
    .unwrap();

    let mut ws = WsClient::connect(&url, "tok").await.unwrap();
    let rep = ws
        .trading(1, 700)
        .unwrap()
        .replace_triggers(&[10, 11], &tickets)
        .await
        .unwrap();
    ws.close().await.unwrap();
    let frames = handle.await.unwrap();
    assert_eq!(frames.len(), 3);
    assert!(rep.old_kept);
    assert!(rep.cancelled_old.is_empty());
    assert_eq!(rep.rolled_back_new, vec![700]);
    assert_eq!(
        rep.rejected_reason.as_deref(),
        Some("RateLimited: slow down")
    );

    // 2) place_triggers_again with 1-leg, 2-leg, and invalid group
    let (url2, handle2) = spawn_ws_server(|req| {
        let req_id = req["reqId"].as_str().unwrap();
        let cl = req["clOrdId"].as_str().unwrap();
        vec![json!({"type": "triggerAccepted", "reqRef": req_id, "triggerId": "50", "clOrdId": cl})]
    })
    .await;

    let mut ws2 = WsClient::connect(&url2, "tok").await.unwrap();
    let groups: Vec<Vec<TriggerTicket>> = vec![vec![tickets[0]], tickets.clone(), Vec::new()];
    let again = ws2
        .trading(1, 800)
        .unwrap()
        .place_triggers_again(&groups)
        .await
        .unwrap();
    ws2.close().await.unwrap();
    let frames2 = handle2.await.unwrap();

    assert_eq!(frames2.len(), 3); // 1 + 2
    assert_eq!(again.len(), 3);
    assert_eq!(again[0].placed.len(), 1);
    assert_eq!(again[0].oco_group, 0);
    assert_eq!(again[1].placed.len(), 2);
    assert_eq!(again[1].oco_group, 801);
    assert_eq!(again[2].error.as_deref(), Some(INVALID_GROUP_SIZE_ERROR));
}

// ---------------------------------------------------------------------------
// REST Read Retry on 503 IngressFull:hub Tests (Issue #15)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rest_trading_retries_read_on_503_ingress_full_and_succeeds() {
    let pos_attempts = Arc::new(AtomicUsize::new(0));
    let pos_attempts_srv = Arc::clone(&pos_attempts);

    // Expect: 2x 503 GET positions + 1x 200 GET positions + 1x 200 GET instruments + 1x 200 POST order
    let (base, recorded, handle) = spawn_http_router(5, move |method, path, body| {
        if method == "GET" && path.starts_with("/api/v1/positions") {
            let n = pos_attempts_srv.fetch_add(1, Ordering::SeqCst);
            if n < 2 {
                (
                    "503 Service Unavailable",
                    json!({"reason": "IngressFull:hub"}).to_string(),
                )
            } else {
                let ans = json!({
                    "seq": "10", "t": "1000",
                    "positions": [
                        {"positionId": "1", "instrument": 1, "lots": "10", "basis": "100", "realised": "0", "fees": "0", "funding": "0"}
                    ],
                    "next": null
                });
                ("200 OK", ans.to_string())
            }
        } else if method == "GET" && path.starts_with("/api/v1/instruments") {
            ("200 OK", sample_instruments_json())
        } else if method == "POST" && path == "/api/v1/orders" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let cl = parsed["clOrdId"].as_str().unwrap();
            (
                "200 OK",
                json!({"outcome": "accepted", "orderId": "901", "clOrdId": cl, "reports": []})
                    .to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let mut trading = client
        .trading(100)
        .unwrap()
        .with_read_retry(ReadRetryConfig {
            max_wait: Duration::from_secs(2),
            initial_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(40),
        });

    let res = trading.close_position(1, false).await.unwrap();
    handle.await.unwrap();

    assert_eq!(pos_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(res.sent.len(), 1);
    assert!(res.failures.is_empty());
    assert_eq!(recorded.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn rest_trading_read_retry_exhausted_preserves_503_and_reason() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_srv = Arc::clone(&attempts);

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            attempts_srv.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let resp_body = json!({"reason": "IngressFull:hub"}).to_string();
            let resp = format!(
                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                resp_body.len()
            );
            let _ = socket.write_all(resp.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });

    let client = RestClient::new(format!("http://{addr}"), Some("tok")).unwrap();
    let mut trading = client
        .trading(200)
        .unwrap()
        .with_read_retry(ReadRetryConfig {
            max_wait: Duration::from_millis(80),
            initial_delay: Duration::from_millis(15),
            max_delay: Duration::from_millis(30),
        });

    let err = trading.close_position(1, false).await.unwrap_err();
    server.abort();

    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "expected at least 2 attempts before retry budget exhausted"
    );
    match err {
        Error::Api { status, reason, .. } => {
            assert_eq!(status, 503);
            assert_eq!(reason, "IngressFull:hub");
        }
        other => panic!("expected Error::Api(503, IngressFull:hub), got {other:?}"),
    }
}

#[tokio::test]
async fn rest_trading_never_retries_503_on_order_write() {
    // Expect exactly 3 requests: GET positions, GET instruments, and ONE POST /api/v1/orders (never retried!)
    let (base, recorded, handle) = spawn_http_router(3, |method, path, _body| {
        if method == "GET" && path.starts_with("/api/v1/positions") {
            let ans = json!({
                "seq": "10", "t": "1000",
                "positions": [
                    {"positionId": "1", "instrument": 1, "lots": "10", "basis": "100", "realised": "0", "fees": "0", "funding": "0"}
                ],
                "next": null
            });
            ("200 OK", ans.to_string())
        } else if method == "GET" && path.starts_with("/api/v1/instruments") {
            ("200 OK", sample_instruments_json())
        } else if method == "POST" && path == "/api/v1/orders" {
            (
                "503 Service Unavailable",
                json!({"reason": "IngressFull:hub"}).to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let mut trading = client
        .trading(300)
        .unwrap()
        .with_read_retry(ReadRetryConfig {
            max_wait: Duration::from_secs(2),
            initial_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(40),
        });

    let res = trading.close_position(1, false).await.unwrap();
    handle.await.unwrap();

    assert!(res.sent.is_empty());
    assert_eq!(res.failures.len(), 1);
    assert!(res.failures[0].reason.contains("503"));
    assert!(res.failures[0].reason.contains("IngressFull:hub"));

    let reqs = recorded.lock().unwrap();
    let post_count = reqs
        .iter()
        .filter(|(m, p)| m == "POST" && p == "/api/v1/orders")
        .count();
    assert_eq!(post_count, 1, "POST /api/v1/orders must never be retried");
}

#[test]
fn hedge_mode_planner_handles_both_legs_of_same_instrument_and_tp_sl_position_side() {
    use xynthex_rs::PositionSide;

    let instruments = vec![perp_limits(1, "XYZ-PERP", 1, 100)];
    let positions = vec![
        PositionInput {
            instrument: 1,
            lots: SignedLots(12),
            position_side: Some(PositionSide::Long),
        },
        PositionInput {
            instrument: 1,
            lots: SignedLots(-8),
            position_side: Some(PositionSide::Short),
        },
    ];

    let plan = plan_close_all(&positions, &instruments, Some(1), false);
    assert!(plan.skipped.is_empty());
    assert_eq!(plan.tickets.len(), 2);

    assert_eq!(plan.tickets[0].instrument, 1);
    assert_eq!(plan.tickets[0].side, Side::Sell);
    assert_eq!(plan.tickets[0].qty, Lots(12));
    assert_eq!(plan.tickets[0].position_side, Some(PositionSide::Long));

    assert_eq!(plan.tickets[1].instrument, 1);
    assert_eq!(plan.tickets[1].side, Side::Buy);
    assert_eq!(plan.tickets[1].qty, Lots(8));
    assert_eq!(plan.tickets[1].position_side, Some(PositionSide::Short));

    let tp_sl = build_tp_sl_tickets(&TpSlRequest {
        instrument: 1,
        position_lots: SignedLots(-8),
        tp_level: Some(Ticks(9_500)),
        sl_level: Some(Ticks(10_500)),
        source: TriggerSource::Mark,
        qty: None,
        max_qty: None,
        position_side: Some(PositionSide::Short),
    })
    .unwrap();
    assert_eq!(tp_sl.len(), 2);
    assert_eq!(tp_sl[0].position_side, Some(PositionSide::Short));
    assert_eq!(tp_sl[1].position_side, Some(PositionSide::Short));
}

#[tokio::test]
async fn rest_hedge_mode_close_position_rejects_ambiguous_legs_and_sends_no_order() {
    let posted_orders = Arc::new(AtomicUsize::new(0));
    let posted_srv = Arc::clone(&posted_orders);

    // Expect 2x (GET positions + GET instruments) for RestClient::close_position and RestTrading::close_position,
    // and ZERO POST /api/v1/orders requests.
    let (base, recorded, handle) = spawn_http_router(4, move |method, path, _body| {
        if method == "GET" && path.starts_with("/api/v1/positions") {
            let ans = json!({
                "seq": "20", "t": "2000",
                "positions": [
                    {"positionId": "1:long", "instrument": 1, "positionSide": "long", "lots": "3", "basis": "300", "realised": "0", "fees": "0", "funding": "0"},
                    {"positionId": "1:short", "instrument": 1, "positionSide": "short", "lots": "-2", "basis": "-200", "realised": "0", "fees": "0", "funding": "0"}
                ],
                "next": null
            });
            ("200 OK", ans.to_string())
        } else if method == "GET" && path.starts_with("/api/v1/instruments") {
            ("200 OK", sample_instruments_json())
        } else if method == "POST" && path == "/api/v1/orders" {
            posted_srv.fetch_add(1, Ordering::SeqCst);
            panic!("no order must be sent when both hedge legs are open and position_side is None");
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();

    // 1) RestClient::close_position with position_side: None
    let err = client
        .close_position(
            1,
            &CloseOptions {
                split_oversize: false,
                start_cl_ord_id: Some(700),
                position_side: None,
            },
        )
        .await
        .unwrap_err();
    match err {
        Error::InvalidConfig(msg) => {
            assert!(
                msg.contains("XYZ-PERP"),
                "error must name instrument: {msg}"
            );
            assert!(
                msg.contains("position_side"),
                "error must ask for position_side: {msg}"
            );
        }
        other => panic!("expected Error::InvalidConfig, got {other:?}"),
    }

    // 2) RestTrading::close_position (delegates to close_position_leg(..., None, ...))
    let mut trading = client.trading(710).unwrap();
    let err2 = trading.close_position(1, false).await.unwrap_err();
    match err2 {
        Error::InvalidConfig(msg) => {
            assert!(
                msg.contains("XYZ-PERP"),
                "error must name instrument: {msg}"
            );
            assert!(
                msg.contains("position_side"),
                "error must ask for position_side: {msg}"
            );
        }
        other => panic!("expected Error::InvalidConfig, got {other:?}"),
    }

    handle.await.unwrap();
    assert_eq!(posted_orders.load(Ordering::SeqCst), 0);
    assert_eq!(recorded.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn rest_hedge_mode_close_position_named_leg_closes_only_that_leg() {
    use xynthex_rs::PositionSide;

    let posted_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let posted_srv = Arc::clone(&posted_bodies);

    // 1x GET positions + 1x GET instruments + 1x POST order (long leg only; short stays at 2)
    let (base, _recorded, handle) = spawn_http_router(3, move |method, path, body| {
        if method == "GET" && path.starts_with("/api/v1/positions") {
            let ans = json!({
                "seq": "20", "t": "2000",
                "positions": [
                    {"positionId": "1:long", "instrument": 1, "positionSide": "long", "lots": "3", "basis": "300", "realised": "0", "fees": "0", "funding": "0"},
                    {"positionId": "1:short", "instrument": 1, "positionSide": "short", "lots": "-2", "basis": "-200", "realised": "0", "fees": "0", "funding": "0"}
                ],
                "next": null
            });
            ("200 OK", ans.to_string())
        } else if method == "GET" && path.starts_with("/api/v1/instruments") {
            ("200 OK", sample_instruments_json())
        } else if method == "POST" && path == "/api/v1/orders" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let cl = parsed["clOrdId"].as_str().unwrap().to_owned();
            posted_srv.lock().unwrap().push(parsed);
            (
                "200 OK",
                json!({"outcome": "accepted", "orderId": "900", "clOrdId": cl, "reports": []})
                    .to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let mut trading = client.trading(720).unwrap();
    let res = trading
        .close_position_leg(1, Some(PositionSide::Long), false)
        .await
        .unwrap();
    handle.await.unwrap();

    assert!(res.skipped.is_none());
    assert!(res.failures.is_empty());
    assert_eq!(res.sent.len(), 1);
    assert_eq!(res.sent[0].ticket.side, Side::Sell);
    assert_eq!(res.sent[0].ticket.qty, Lots(3));
    assert_eq!(res.sent[0].ticket.position_side, Some(PositionSide::Long));

    let bodies = posted_bodies.lock().unwrap();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["side"], "sell");
    assert_eq!(bodies[0]["qty"], "3");
    assert_eq!(bodies[0]["positionSide"], "long");
    assert_eq!(bodies[0]["reduceOnly"], true);
}

#[tokio::test]
async fn rest_hedge_mode_close_position_without_leg_closes_when_only_one_leg_open() {
    use xynthex_rs::PositionSide;

    let posted_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let posted_srv = Arc::clone(&posted_bodies);

    // 1x GET positions (only short -2 open; long is 0) + 1x GET instruments + 1x POST order
    let (base, _recorded, handle) = spawn_http_router(3, move |method, path, body| {
        if method == "GET" && path.starts_with("/api/v1/positions") {
            let ans = json!({
                "seq": "21", "t": "2100",
                "positions": [
                    {"positionId": "1:long", "instrument": 1, "positionSide": "long", "lots": "0", "basis": "0", "realised": "0", "fees": "0", "funding": "0"},
                    {"positionId": "1:short", "instrument": 1, "positionSide": "short", "lots": "-2", "basis": "-200", "realised": "0", "fees": "0", "funding": "0"}
                ],
                "next": null
            });
            ("200 OK", ans.to_string())
        } else if method == "GET" && path.starts_with("/api/v1/instruments") {
            ("200 OK", sample_instruments_json())
        } else if method == "POST" && path == "/api/v1/orders" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let cl = parsed["clOrdId"].as_str().unwrap().to_owned();
            posted_srv.lock().unwrap().push(parsed);
            (
                "200 OK",
                json!({"outcome": "accepted", "orderId": "901", "clOrdId": cl, "reports": []})
                    .to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let mut trading = client.trading(730).unwrap();
    let res = trading.close_position(1, false).await.unwrap();
    handle.await.unwrap();

    assert!(res.skipped.is_none());
    assert!(res.failures.is_empty());
    assert_eq!(res.sent.len(), 1);
    assert_eq!(res.sent[0].ticket.side, Side::Buy);
    assert_eq!(res.sent[0].ticket.qty, Lots(2));
    assert_eq!(res.sent[0].ticket.position_side, Some(PositionSide::Short));

    let bodies = posted_bodies.lock().unwrap();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["side"], "buy");
    assert_eq!(bodies[0]["qty"], "2");
    assert_eq!(bodies[0]["positionSide"], "short");
}

#[tokio::test]
async fn rest_hedge_mode_close_all_positions_closes_both_legs_on_purpose() {
    use xynthex_rs::PositionSide;

    let posted_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let posted_srv = Arc::clone(&posted_bodies);

    // 1x GET positions + 1x GET instruments + 2x POST orders (long leg + short leg)
    let (base, _recorded, handle) = spawn_http_router(4, move |method, path, body| {
        if method == "GET" && path.starts_with("/api/v1/positions") {
            let ans = json!({
                "seq": "20", "t": "2000",
                "positions": [
                    {"positionId": "1:long", "instrument": 1, "positionSide": "long", "lots": "3", "basis": "300", "realised": "0", "fees": "0", "funding": "0"},
                    {"positionId": "1:short", "instrument": 1, "positionSide": "short", "lots": "-2", "basis": "-200", "realised": "0", "fees": "0", "funding": "0"}
                ],
                "next": null
            });
            ("200 OK", ans.to_string())
        } else if method == "GET" && path.starts_with("/api/v1/instruments") {
            ("200 OK", sample_instruments_json())
        } else if method == "POST" && path == "/api/v1/orders" {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let cl = parsed["clOrdId"].as_str().unwrap().to_owned();
            posted_srv.lock().unwrap().push(parsed);
            (
                "200 OK",
                json!({"outcome": "accepted", "orderId": "900", "clOrdId": cl, "reports": []})
                    .to_string(),
            )
        } else {
            panic!("unexpected request: {method} {path}");
        }
    })
    .await;

    let client = RestClient::new(base, Some("tok")).unwrap();
    let res = client
        .close_all_positions(
            Some(1),
            &CloseOptions {
                split_oversize: false,
                start_cl_ord_id: Some(740),
                position_side: None,
            },
        )
        .await
        .unwrap();
    handle.await.unwrap();

    assert_eq!(res.sent.len(), 2);
    assert_eq!(res.sent[0].ticket.position_side, Some(PositionSide::Long));
    assert_eq!(res.sent[1].ticket.position_side, Some(PositionSide::Short));

    let bodies = posted_bodies.lock().unwrap();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["side"], "sell");
    assert_eq!(bodies[0]["qty"], "3");
    assert_eq!(bodies[0]["positionSide"], "long");
    assert_eq!(bodies[1]["side"], "buy");
    assert_eq!(bodies[1]["qty"], "2");
    assert_eq!(bodies[1]["positionSide"], "short");
}

#[tokio::test]
async fn ws_hedge_mode_close_position_leg_covers_ambiguous_named_and_single_leg() {
    use xynthex_rs::PositionSide;

    let (url, handle) = spawn_ws_server(|req| {
        assert_eq!(req["type"], "newOrder");
        assert_eq!(req["ordType"], "market");
        assert_eq!(req["reduceOnly"], true);
        let req_id = req["reqId"].as_str().unwrap();
        let cl = req["clOrdId"].as_str().unwrap();
        vec![json!({
            "type": "orderAccepted",
            "reqRef": req_id,
            "orderId": "850",
            "clOrdId": cl
        })]
    })
    .await;

    let instruments = vec![perp_limits(1, "XYZ-PERP", 1, 100)];
    let both_legs = vec![
        PositionInput {
            instrument: 1,
            lots: SignedLots(3),
            position_side: Some(PositionSide::Long),
        },
        PositionInput {
            instrument: 1,
            lots: SignedLots(-2),
            position_side: Some(PositionSide::Short),
        },
    ];
    let single_short = vec![PositionInput {
        instrument: 1,
        lots: SignedLots(-2),
        position_side: Some(PositionSide::Short),
    }];

    let mut ws = WsClient::connect(&url, "tok").await.unwrap();
    {
        let mut trading = ws.trading(1, 900).unwrap();

        // 1) Both legs open + no leg named -> error naming instrument & position_side, NO order sent
        let err = trading
            .close_position_leg(&both_legs, &instruments, 1, None, false)
            .await
            .unwrap_err();
        match err {
            Error::InvalidConfig(msg) => {
                assert!(
                    msg.contains("XYZ-PERP"),
                    "error must name instrument: {msg}"
                );
                assert!(
                    msg.contains("position_side"),
                    "error must ask for position_side: {msg}"
                );
            }
            other => panic!("expected Error::InvalidConfig, got {other:?}"),
        }

        // 2) Same positions with Long leg named -> closes Long only (short stays at 2)
        let res_long = trading
            .close_position_leg(&both_legs, &instruments, 1, Some(PositionSide::Long), false)
            .await
            .unwrap();
        assert!(res_long.skipped.is_none());
        assert!(res_long.failures.is_empty());
        assert_eq!(res_long.sent.len(), 1);
        assert_eq!(res_long.sent[0].ticket.side, Side::Sell);
        assert_eq!(res_long.sent[0].ticket.qty, Lots(3));
        assert_eq!(
            res_long.sent[0].ticket.position_side,
            Some(PositionSide::Long)
        );

        // 3) Only one leg open + no leg named -> closes that leg
        let res_single = trading
            .close_position_leg(&single_short, &instruments, 1, None, false)
            .await
            .unwrap();
        assert!(res_single.skipped.is_none());
        assert!(res_single.failures.is_empty());
        assert_eq!(res_single.sent.len(), 1);
        assert_eq!(res_single.sent[0].ticket.side, Side::Buy);
        assert_eq!(res_single.sent[0].ticket.qty, Lots(2));
        assert_eq!(
            res_single.sent[0].ticket.position_side,
            Some(PositionSide::Short)
        );
    }

    ws.close().await.unwrap();
    let frames = handle.await.unwrap();
    // Exactly 2 orders sent total (0 for ambiguous, 1 for named long, 1 for single short)
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0]["side"], "sell");
    assert_eq!(frames[0]["qty"], "3");
    assert_eq!(frames[0]["positionSide"], "long");
    assert_eq!(frames[1]["side"], "buy");
    assert_eq!(frames[1]["qty"], "2");
    assert_eq!(frames[1]["positionSide"], "short");
}
