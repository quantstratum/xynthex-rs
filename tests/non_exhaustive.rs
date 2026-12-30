// SPDX-License-Identifier: MIT

//! Integration tests (compiled as an external crate) verifying that
//! `#[non_exhaustive]` error variants and server-sent protocol types can be
//! matched forward-compatibly with `..` patterns.

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use xynthex_rs::auth::AuthClient;
use xynthex_rs::rest::RestClient;
use xynthex_rs::sbe::codec::{
    SCHEMA_ID_APP, SCHEMA_ID_FIXP, SCHEMA_VERSION_APP, SCHEMA_VERSION_FIXP, SbeHeader, SbeWriter,
};
use xynthex_rs::sbe::fixp::FixpMessage;
use xynthex_rs::sbe::md::{SbeMdMessage, decode_md_message};
use xynthex_rs::sbe::oe::{SbeOeMessage, decode_oe_message};
use xynthex_rs::{Error, WsCloseInfo};

async fn spawn_single_http_response(
    status_line: &'static str,
    extra_headers: &'static str,
    body: String,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = socket.read(&mut buf).await;
        let resp = format!(
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(resp.as_bytes()).await.unwrap();
        let _ = socket.shutdown().await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn error_api_matches_with_dot_dot_and_exposes_text_and_sub_code() {
    let body = json!({
        "reason": "BookRefused",
        "reports": [
            {
                "text": "post-only order would cross the book",
                "subCode": 32
            }
        ]
    })
    .to_string();

    let (base, handle) = spawn_single_http_response("422 Unprocessable Entity", "", body).await;
    let client = RestClient::new(base, Some("tok")).unwrap();
    let err = client.orders().await.unwrap_err();
    handle.await.unwrap();

    // Forward-compatible match ignoring future fields.
    let (got_status, got_reason) = match &err {
        Error::Api { status, reason, .. } => (*status, reason.as_str()),
        other => panic!("expected Error::Api, got {other:?}"),
    };
    assert_eq!(got_status, 422);
    assert_eq!(got_reason, "BookRefused");

    // Match accessing `text` and `sub_code` as well as `..`.
    match err {
        Error::Api {
            status,
            reason,
            text,
            sub_code,
            retry_after,
            ..
        } => {
            assert_eq!(status, 422);
            assert_eq!(reason, "BookRefused");
            assert_eq!(
                text.as_deref(),
                Some("post-only order would cross the book")
            );
            assert_eq!(sub_code, Some(32));
            assert_eq!(retry_after, None);
        }
        other => panic!("expected Error::Api, got {other:?}"),
    }
}

#[tokio::test]
async fn error_api_429_matches_with_dot_dot_and_exposes_retry_after() {
    let body = json!({ "reason": "RateLimited" }).to_string();
    let (base, handle) =
        spawn_single_http_response("429 Too Many Requests", "Retry-After: 7\r\n", body).await;
    let client = RestClient::new(base, Some("tok")).unwrap();
    let err = client.run().await.unwrap_err();
    handle.await.unwrap();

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
}

#[tokio::test]
async fn error_auth_matches_with_dot_dot_and_exposes_retry_after() {
    let body = json!({ "error": "rate limited" }).to_string();
    let (base, handle) =
        spawn_single_http_response("429 Too Many Requests", "Retry-After: 12\r\n", body).await;
    let client = AuthClient::new(base).unwrap();
    let err = client.health().await.unwrap_err();
    handle.await.unwrap();

    match err {
        Error::Auth {
            status,
            message,
            retry_after,
            ..
        } => {
            assert_eq!(status, 429);
            assert_eq!(message, "rate limited");
            assert_eq!(retry_after, Some(12));
        }
        other => panic!("expected Error::Auth, got {other:?}"),
    }
}

#[test]
fn non_exhaustive_sbe_and_fixp_variants_match_with_dot_dot() {
    // SBE-MD Heartbeat (template 21, block 16)
    let mut md_writer = SbeWriter::with_header(SbeHeader {
        block_length: 16,
        template_id: 21,
        schema_id: SCHEMA_ID_APP,
        version: SCHEMA_VERSION_APP,
    });
    md_writer.write_u64(42);
    md_writer.write_u64(1_000);
    let md_msg = decode_md_message(&md_writer.into_bytes()).unwrap();
    match md_msg {
        SbeMdMessage::Heartbeat { feed_seq, .. } => assert_eq!(feed_seq, 42),
        other => panic!("expected SbeMdMessage::Heartbeat, got {other:?}"),
    }

    // SBE-OE ReplayGap (template 119, block 8)
    let mut oe_writer = SbeWriter::with_header(SbeHeader {
        block_length: 8,
        template_id: 119,
        schema_id: SCHEMA_ID_APP,
        version: SCHEMA_VERSION_APP,
    });
    oe_writer.write_u64(99);
    let oe_msg = decode_oe_message(&oe_writer.into_bytes()).unwrap();
    match oe_msg {
        SbeOeMessage::ReplayGap { oldest, .. } => assert_eq!(oldest, 99),
        other => panic!("expected SbeOeMessage::ReplayGap, got {other:?}"),
    }

    // FIXP EstablishmentAck (template 6, block 36)
    let mut fixp_writer = SbeWriter::with_header(SbeHeader {
        block_length: 36,
        template_id: 6,
        schema_id: SCHEMA_ID_FIXP,
        version: SCHEMA_VERSION_FIXP,
    });
    fixp_writer.write_fixed_bytes(&[7u8; 16]);
    fixp_writer.write_u64(123);
    fixp_writer.write_u32(1_000);
    fixp_writer.write_u64(1);
    let fixp_msg = FixpMessage::decode(&fixp_writer.into_bytes()).unwrap();
    match fixp_msg {
        FixpMessage::EstablishmentAck {
            keepalive_interval, ..
        } => assert_eq!(keepalive_interval, 1_000),
        other => panic!("expected FixpMessage::EstablishmentAck, got {other:?}"),
    }
}

#[test]
fn client_sent_fixp_variants_can_be_built_encoded_and_matched_with_dot_dot() {
    let sid = [0x42u8; 16];
    let messages = [
        FixpMessage::Sequence { next_seq_no: 7 },
        FixpMessage::Terminate {
            session_id: sid,
            code: 0,
            reason: "done".to_owned(),
        },
        FixpMessage::FinishedSending {
            session_id: sid,
            last_seq_no: 12,
        },
        FixpMessage::FinishedReceiving { session_id: sid },
    ];

    for msg in messages {
        let encoded = msg.encode().unwrap();
        let decoded = FixpMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);

        match decoded {
            FixpMessage::Sequence { next_seq_no, .. } => assert_eq!(next_seq_no, 7),
            FixpMessage::Terminate { code, .. } => assert_eq!(code, 0),
            FixpMessage::FinishedSending { last_seq_no, .. } => assert_eq!(last_seq_no, 12),
            FixpMessage::FinishedReceiving { session_id, .. } => assert_eq!(session_id, sid),
            other => panic!("unexpected FIXP message: {other:?}"),
        }
    }
}

#[test]
fn client_sent_sbe_md_and_oe_variants_can_be_built_and_matched_with_dot_dot() {
    use xynthex_rs::types::{Lots, Ticks};

    let md_msgs = [
        SbeMdMessage::MdLogon {
            token: "tok".to_owned(),
        },
        SbeMdMessage::Subscribe {
            request_id: 1,
            scope: 0,
            orders: false,
            instruments: vec![1, 2],
        },
        SbeMdMessage::Unsubscribe {
            request_id: 2,
            scope: 1,
            instruments: vec![],
        },
    ];
    for msg in md_msgs {
        match msg {
            SbeMdMessage::MdLogon { token, .. } => assert_eq!(token, "tok"),
            SbeMdMessage::Subscribe { request_id, .. } => assert_eq!(request_id, 1),
            SbeMdMessage::Unsubscribe { request_id, .. } => assert_eq!(request_id, 2),
            other => panic!("unexpected SBE-MD message: {other:?}"),
        }
    }

    let oe_msgs = [
        SbeOeMessage::Credentials {
            account: 10,
            cod: 1,
            secret: "sec".to_owned(),
        },
        SbeOeMessage::NewOrder {
            cl_ord_id: 1,
            instrument: 2,
            side: 0,
            qty: Lots(5),
            ord_type: 0,
            price: Ticks(100),
            tif: 0,
            exec_inst: 0,
            display_qty: Lots(0),
        },
        SbeOeMessage::CancelOrder {
            by: 0,
            order_id: 9,
            cl_ord_id: 0,
        },
        SbeOeMessage::ReplaceOrder {
            by: 1,
            order_id: 0,
            cl_ord_id: 1,
            price: Ticks(105),
            qty: Lots(6),
        },
        SbeOeMessage::ReportReplayRequest { from: 42 },
        SbeOeMessage::PlaceTrigger {
            cl_ord_id: 2,
            instrument: 2,
            side: 1,
            qty: Lots(3),
            source: 0,
            op: 1,
            level: Ticks(95),
            ord_type: 1,
            price: Ticks(0),
            tif: 0,
            reduce_only: true,
            oco: 0,
            position_side: None,
        },
        SbeOeMessage::CancelTrigger { cl_ord_id: 2 },
        SbeOeMessage::MassCancel {
            scope: 0,
            instrument: 0,
            side: 2,
            triggers: true,
        },
    ];
    for msg in oe_msgs {
        match msg {
            SbeOeMessage::Credentials { account, .. } => assert_eq!(account, 10),
            SbeOeMessage::NewOrder { cl_ord_id, .. } => assert_eq!(cl_ord_id, 1),
            SbeOeMessage::CancelOrder { order_id, .. } => assert_eq!(order_id, 9),
            SbeOeMessage::ReplaceOrder { cl_ord_id, .. } => assert_eq!(cl_ord_id, 1),
            SbeOeMessage::ReportReplayRequest { from, .. } => assert_eq!(from, 42),
            SbeOeMessage::PlaceTrigger { cl_ord_id, .. } => assert_eq!(cl_ord_id, 2),
            SbeOeMessage::CancelTrigger { cl_ord_id, .. } => assert_eq!(cl_ord_id, 2),
            SbeOeMessage::MassCancel { triggers, .. } => assert!(triggers),
            other => panic!("unexpected SBE-OE message: {other:?}"),
        }
    }
}

#[tokio::test]
async fn ws_connection_closed_matches_without_fields_and_exposes_close_reason() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use xynthex_rs::ws::WsClient;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(sock).await.unwrap();
        let hello = ws.next().await.unwrap().unwrap();
        assert!(matches!(hello, Message::Text(_)));
        ws.send(Message::Text(
            r#"{"type":"welcome","protocol":1,"feed":1}"#.into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::from(4003),
            reason: "NotAuthorized:expired".into(),
        })))
        .await
        .unwrap();
    });

    let url = format!("ws://{addr}/ws");
    let mut ws = WsClient::connect(&url, "tok.test").await.unwrap();
    let err = ws.next_message().await.unwrap_err();
    server.await.unwrap();

    // Existing Error::ConnectionClosed match pattern with no fields must compile unchanged.
    match err {
        Error::ConnectionClosed => {}
        other => panic!("expected Error::ConnectionClosed, got {other:?}"),
    }

    let info: WsCloseInfo = ws.close_reason().expect("expected WsCloseInfo");
    let WsCloseInfo { code, reason, .. } = info;
    assert_eq!(code, 4003);
    assert_eq!(reason, "NotAuthorized:expired");
}

#[tokio::test]
async fn error_connect_timeout_matches_with_dot_dot_and_default_is_10s() {
    use std::time::Duration;
    use xynthex_rs::DEFAULT_CONNECT_TIMEOUT;
    use xynthex_rs::ws::WsClient;

    assert_eq!(DEFAULT_CONNECT_TIMEOUT, Duration::from_secs(10));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _server = tokio::spawn(async move {
        let (_sock, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    let url = format!("ws://{addr}/ws");
    let err = WsClient::connect_with_timeout(&url, "tok.test", Duration::from_millis(150))
        .await
        .unwrap_err();

    match err {
        Error::ConnectTimeout { timeout, stage, .. } => {
            assert_eq!(timeout, Duration::from_millis(150));
            assert_eq!(stage, "ws-upgrade");
        }
        other => panic!("expected Error::ConnectTimeout, got {other:?}"),
    }

    // Zero timeout is rejected immediately as InvalidConfig.
    let zero_err = WsClient::connect_with_timeout(&url, "tok.test", Duration::ZERO)
        .await
        .unwrap_err();
    assert!(matches!(zero_err, Error::InvalidConfig(_)));
}
