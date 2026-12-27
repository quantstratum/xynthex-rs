// SPDX-License-Identifier: MIT

//! Integration tests (compiled as an external crate) verifying that
//! `#[non_exhaustive]` error variants and server-sent protocol types can be
//! matched forward-compatibly with `..` patterns.

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use xynthex_rs::Error;
use xynthex_rs::auth::AuthClient;
use xynthex_rs::rest::RestClient;
use xynthex_rs::sbe::codec::{
    SCHEMA_ID_APP, SCHEMA_ID_FIXP, SCHEMA_VERSION_APP, SCHEMA_VERSION_FIXP, SbeHeader, SbeWriter,
};
use xynthex_rs::sbe::fixp::FixpMessage;
use xynthex_rs::sbe::md::{SbeMdMessage, decode_md_message};
use xynthex_rs::sbe::oe::{SbeOeMessage, decode_oe_message};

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
            ..
        } => {
            assert_eq!(status, 422);
            assert_eq!(reason, "BookRefused");
            assert_eq!(
                text.as_deref(),
                Some("post-only order would cross the book")
            );
            assert_eq!(sub_code, Some(32));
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
