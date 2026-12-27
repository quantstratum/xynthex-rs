// SPDX-License-Identifier: MIT

//! FIXP session-layer SBE templates (`schemaId = 2748`, `version = 0`).

use crate::error::{Error, Result};
use crate::sbe::codec::{
    SBE_HEADER_LEN, SCHEMA_ID_FIXP, SCHEMA_VERSION_FIXP, SbeHeader, SbeReader, SbeWriter,
};

/// FIXP flow type (`clientFlow` / `serverFlow`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FlowType {
    /// `1`: Idempotent sequenced flow.
    Idempotent = 1,
    /// `2`: Unsequenced flow.
    Unsequenced = 2,
}

impl FlowType {
    /// Decodes a [`FlowType`] from its wire `u8`.
    #[must_use]
    pub const fn from_wire(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Idempotent),
            2 => Some(Self::Unsequenced),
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

/// Returns the FIXP `NegotiationRejectCode` name for `code`, or `None` if unknown.
#[must_use]
#[inline]
pub const fn negotiation_reject_code_name(code: u8) -> Option<&'static str> {
    match code {
        0 => Some("Credentials"),
        1 => Some("FlowTypeNotSupported"),
        2 => Some("DuplicateId"),
        3 => Some("Unspecified"),
        _ => None,
    }
}

/// Returns the FIXP `EstablishmentRejectCode` name for `code`, or `None` if unknown.
#[must_use]
#[inline]
pub const fn establishment_reject_code_name(code: u8) -> Option<&'static str> {
    match code {
        0 => Some("Unnegotiated"),
        1 => Some("AlreadyEstablished"),
        2 => Some("SessionBlocked"),
        3 => Some("KeepaliveInterval"),
        4 => Some("Credentials"),
        5 => Some("Unspecified"),
        _ => None,
    }
}

/// All 17 FIXP session templates (Schema `2748`, Version `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FixpMessage {
    /// Template `1` (block 25): Client session negotiation request.
    Negotiate {
        /// 16-byte client session UUID.
        session_id: [u8; 16],
        /// Client UTC timestamp in nanoseconds.
        timestamp: u64,
        /// Requested client flow type (`1` Idempotent, `2` Unsequenced).
        client_flow: u8,
        /// Embedded SBE `Credentials (100)` message bytes (including 8B SBE header).
        credentials: Vec<u8>,
    },
    /// Template `2` (block 25): Server negotiation acceptance.
    #[non_exhaustive]
    NegotiationResponse {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Echoed request timestamp.
        request_timestamp: u64,
        /// Server flow type.
        server_flow: u8,
        /// Optional server credentials bytes.
        credentials: Vec<u8>,
    },
    /// Template `3` (block 25): Server negotiation rejection.
    #[non_exhaustive]
    NegotiationReject {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Echoed request timestamp.
        request_timestamp: u64,
        /// Reject code.
        code: u8,
        /// Human-readable rejection reason.
        reason: String,
    },
    /// Template `5` (block 36): Client session establishment request.
    Establish {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Client UTC timestamp in nanoseconds.
        timestamp: u64,
        /// Keepalive interval in milliseconds.
        keepalive_interval: u32,
        /// Next sequence number to be sent by client (typically `1`).
        next_seq_no: u64,
        /// Embedded SBE `Credentials (100)` message bytes (including 8B SBE header).
        credentials: Vec<u8>,
    },
    /// Template `6` (block 36): Server establishment acknowledgement.
    #[non_exhaustive]
    EstablishmentAck {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Echoed request timestamp.
        request_timestamp: u64,
        /// Server keepalive interval in milliseconds.
        keepalive_interval: u32,
        /// Next sequence number expected/sent.
        next_seq_no: u64,
    },
    /// Template `7` (block 25): Server establishment rejection.
    #[non_exhaustive]
    EstablishmentReject {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Echoed request timestamp.
        request_timestamp: u64,
        /// Reject code.
        code: u8,
        /// Human-readable rejection reason.
        reason: String,
    },
    /// Template `8` (block 8): Sequenced heartbeat / next sequence notice.
    #[non_exhaustive]
    Sequence {
        /// Next expected sequence number.
        next_seq_no: u64,
    },
    /// Template `9` (block 24): Session context notice.
    #[non_exhaustive]
    Context {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Next sequence number.
        next_seq_no: u64,
    },
    /// Template `10` (block 0): Unsequenced heartbeat.
    UnsequencedHeartbeat,
    /// Template `11` (block 36): Retransmission request.
    RetransmitRequest {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Request timestamp in nanoseconds.
        timestamp: u64,
        /// First sequence number requested.
        from_seq_no: u64,
        /// Number of messages requested.
        count: u32,
    },
    /// Template `12` (block 36): Retransmission response header.
    #[non_exhaustive]
    Retransmission {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Echoed request timestamp.
        request_timestamp: u64,
        /// First sequence number being retransmitted.
        next_seq_no: u64,
        /// Number of messages being retransmitted.
        count: u32,
    },
    /// Template `13` (block 25): Retransmission rejection.
    #[non_exhaustive]
    RetransmitReject {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Echoed request timestamp.
        request_timestamp: u64,
        /// Reject code.
        code: u8,
        /// Human-readable rejection reason.
        reason: String,
    },
    /// Template `14` (block 17): Graceful or error session termination.
    #[non_exhaustive]
    Terminate {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Termination code (`0` = Finished).
        code: u8,
        /// Human-readable reason.
        reason: String,
    },
    /// Template `15` (block 24): Sender finished sending messages.
    #[non_exhaustive]
    FinishedSending {
        /// 16-byte session UUID.
        session_id: [u8; 16],
        /// Last sequence number sent.
        last_seq_no: u64,
    },
    /// Template `16` (block 16): Receiver finished receiving messages.
    #[non_exhaustive]
    FinishedReceiving {
        /// 16-byte session UUID.
        session_id: [u8; 16],
    },
    /// Template `17` (block 12): Idempotent sequence range applied.
    #[non_exhaustive]
    Applied {
        /// Starting sequence number.
        from_seq_no: u64,
        /// Number of messages applied.
        count: u32,
    },
    /// Template `18` (block 12): Idempotent sequence range not applied.
    #[non_exhaustive]
    NotApplied {
        /// Starting sequence number.
        from_seq_no: u64,
        /// Number of messages not applied.
        count: u32,
    },
}

impl FixpMessage {
    /// Encodes this FIXP message into raw SBE bytes (8B header + body, without SOFH).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`] if a variable-length field exceeds `u16::MAX` bytes.
    pub fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Negotiate {
                session_id,
                timestamp,
                client_flow,
                credentials,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(25, 1));
                w.write_fixed_bytes(session_id);
                w.write_u64(*timestamp);
                w.write_u8(*client_flow);
                w.write_var_bytes(credentials)?;
                Ok(w.into_bytes())
            }
            Self::NegotiationResponse {
                session_id,
                request_timestamp,
                server_flow,
                credentials,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(25, 2));
                w.write_fixed_bytes(session_id);
                w.write_u64(*request_timestamp);
                w.write_u8(*server_flow);
                w.write_var_bytes(credentials)?;
                Ok(w.into_bytes())
            }
            Self::NegotiationReject {
                session_id,
                request_timestamp,
                code,
                reason,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(25, 3));
                w.write_fixed_bytes(session_id);
                w.write_u64(*request_timestamp);
                w.write_u8(*code);
                w.write_var_bytes(reason.as_bytes())?;
                Ok(w.into_bytes())
            }
            Self::Establish {
                session_id,
                timestamp,
                keepalive_interval,
                next_seq_no,
                credentials,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(36, 5));
                w.write_fixed_bytes(session_id);
                w.write_u64(*timestamp);
                w.write_u32(*keepalive_interval);
                w.write_u64(*next_seq_no);
                w.write_var_bytes(credentials)?;
                Ok(w.into_bytes())
            }
            Self::EstablishmentAck {
                session_id,
                request_timestamp,
                keepalive_interval,
                next_seq_no,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(36, 6));
                w.write_fixed_bytes(session_id);
                w.write_u64(*request_timestamp);
                w.write_u32(*keepalive_interval);
                w.write_u64(*next_seq_no);
                Ok(w.into_bytes())
            }
            Self::EstablishmentReject {
                session_id,
                request_timestamp,
                code,
                reason,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(25, 7));
                w.write_fixed_bytes(session_id);
                w.write_u64(*request_timestamp);
                w.write_u8(*code);
                w.write_var_bytes(reason.as_bytes())?;
                Ok(w.into_bytes())
            }
            Self::Sequence { next_seq_no } => {
                let mut w = SbeWriter::with_header(fixp_header(8, 8));
                w.write_u64(*next_seq_no);
                Ok(w.into_bytes())
            }
            Self::Context {
                session_id,
                next_seq_no,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(24, 9));
                w.write_fixed_bytes(session_id);
                w.write_u64(*next_seq_no);
                Ok(w.into_bytes())
            }
            Self::UnsequencedHeartbeat => {
                let w = SbeWriter::with_header(fixp_header(0, 10));
                Ok(w.into_bytes())
            }
            Self::RetransmitRequest {
                session_id,
                timestamp,
                from_seq_no,
                count,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(36, 11));
                w.write_fixed_bytes(session_id);
                w.write_u64(*timestamp);
                w.write_u64(*from_seq_no);
                w.write_u32(*count);
                Ok(w.into_bytes())
            }
            Self::Retransmission {
                session_id,
                request_timestamp,
                next_seq_no,
                count,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(36, 12));
                w.write_fixed_bytes(session_id);
                w.write_u64(*request_timestamp);
                w.write_u64(*next_seq_no);
                w.write_u32(*count);
                Ok(w.into_bytes())
            }
            Self::RetransmitReject {
                session_id,
                request_timestamp,
                code,
                reason,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(25, 13));
                w.write_fixed_bytes(session_id);
                w.write_u64(*request_timestamp);
                w.write_u8(*code);
                w.write_var_bytes(reason.as_bytes())?;
                Ok(w.into_bytes())
            }
            Self::Terminate {
                session_id,
                code,
                reason,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(17, 14));
                w.write_fixed_bytes(session_id);
                w.write_u8(*code);
                w.write_var_bytes(reason.as_bytes())?;
                Ok(w.into_bytes())
            }
            Self::FinishedSending {
                session_id,
                last_seq_no,
            } => {
                let mut w = SbeWriter::with_header(fixp_header(24, 15));
                w.write_fixed_bytes(session_id);
                w.write_u64(*last_seq_no);
                Ok(w.into_bytes())
            }
            Self::FinishedReceiving { session_id } => {
                let mut w = SbeWriter::with_header(fixp_header(16, 16));
                w.write_fixed_bytes(session_id);
                Ok(w.into_bytes())
            }
            Self::Applied { from_seq_no, count } => {
                let mut w = SbeWriter::with_header(fixp_header(12, 17));
                w.write_u64(*from_seq_no);
                w.write_u32(*count);
                Ok(w.into_bytes())
            }
            Self::NotApplied { from_seq_no, count } => {
                let mut w = SbeWriter::with_header(fixp_header(12, 18));
                w.write_u64(*from_seq_no);
                w.write_u32(*count);
                Ok(w.into_bytes())
            }
        }
    }

    /// Decodes a FIXP session message from raw SBE bytes (starting at the 8B SBE header).
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] if `schemaId != 2748`, the template ID is unknown,
    /// or the payload is truncated.
    pub fn decode(payload: &[u8]) -> Result<Self> {
        let hdr = SbeHeader::read_from(payload)?;
        if hdr.schema_id != SCHEMA_ID_FIXP {
            return Err(Error::SbeCodec(format!(
                "invalid fixp schema id: expected {SCHEMA_ID_FIXP}, got {}",
                hdr.schema_id
            )));
        }
        let block_end = SBE_HEADER_LEN
            .checked_add(usize::from(hdr.block_length))
            .ok_or(Error::Overflow("fixp block end"))?;
        let mut r = SbeReader::new(payload);
        r.seek(SBE_HEADER_LEN)?;

        match hdr.template_id {
            1 => {
                let session_id = r.read_bytes16()?;
                let timestamp = r.read_u64()?;
                let client_flow = r.read_u8()?;
                r.seek(block_end)?;
                let credentials = r.read_var_bytes()?;
                Ok(Self::Negotiate {
                    session_id,
                    timestamp,
                    client_flow,
                    credentials,
                })
            }
            2 => {
                let session_id = r.read_bytes16()?;
                let request_timestamp = r.read_u64()?;
                let server_flow = r.read_u8()?;
                r.seek(block_end)?;
                let credentials = r.read_var_bytes()?;
                Ok(Self::NegotiationResponse {
                    session_id,
                    request_timestamp,
                    server_flow,
                    credentials,
                })
            }
            3 => {
                let session_id = r.read_bytes16()?;
                let request_timestamp = r.read_u64()?;
                let code = r.read_u8()?;
                r.seek(block_end)?;
                let reason = r.read_var_string()?;
                Ok(Self::NegotiationReject {
                    session_id,
                    request_timestamp,
                    code,
                    reason,
                })
            }
            5 => {
                let session_id = r.read_bytes16()?;
                let timestamp = r.read_u64()?;
                let keepalive_interval = r.read_u32()?;
                let next_seq_no = r.read_u64()?;
                r.seek(block_end)?;
                let credentials = r.read_var_bytes()?;
                Ok(Self::Establish {
                    session_id,
                    timestamp,
                    keepalive_interval,
                    next_seq_no,
                    credentials,
                })
            }
            6 => {
                let session_id = r.read_bytes16()?;
                let request_timestamp = r.read_u64()?;
                let keepalive_interval = r.read_u32()?;
                let next_seq_no = r.read_u64()?;
                Ok(Self::EstablishmentAck {
                    session_id,
                    request_timestamp,
                    keepalive_interval,
                    next_seq_no,
                })
            }
            7 => {
                let session_id = r.read_bytes16()?;
                let request_timestamp = r.read_u64()?;
                let code = r.read_u8()?;
                r.seek(block_end)?;
                let reason = r.read_var_string()?;
                Ok(Self::EstablishmentReject {
                    session_id,
                    request_timestamp,
                    code,
                    reason,
                })
            }
            8 => {
                let next_seq_no = r.read_u64()?;
                Ok(Self::Sequence { next_seq_no })
            }
            9 => {
                let session_id = r.read_bytes16()?;
                let next_seq_no = r.read_u64()?;
                Ok(Self::Context {
                    session_id,
                    next_seq_no,
                })
            }
            10 => Ok(Self::UnsequencedHeartbeat),
            11 => {
                let session_id = r.read_bytes16()?;
                let timestamp = r.read_u64()?;
                let from_seq_no = r.read_u64()?;
                let count = r.read_u32()?;
                Ok(Self::RetransmitRequest {
                    session_id,
                    timestamp,
                    from_seq_no,
                    count,
                })
            }
            12 => {
                let session_id = r.read_bytes16()?;
                let request_timestamp = r.read_u64()?;
                let next_seq_no = r.read_u64()?;
                let count = r.read_u32()?;
                Ok(Self::Retransmission {
                    session_id,
                    request_timestamp,
                    next_seq_no,
                    count,
                })
            }
            13 => {
                let session_id = r.read_bytes16()?;
                let request_timestamp = r.read_u64()?;
                let code = r.read_u8()?;
                r.seek(block_end)?;
                let reason = r.read_var_string()?;
                Ok(Self::RetransmitReject {
                    session_id,
                    request_timestamp,
                    code,
                    reason,
                })
            }
            14 => {
                let session_id = r.read_bytes16()?;
                let code = r.read_u8()?;
                r.seek(block_end)?;
                let reason = r.read_var_string()?;
                Ok(Self::Terminate {
                    session_id,
                    code,
                    reason,
                })
            }
            15 => {
                let session_id = r.read_bytes16()?;
                let last_seq_no = r.read_u64()?;
                Ok(Self::FinishedSending {
                    session_id,
                    last_seq_no,
                })
            }
            16 => {
                let session_id = r.read_bytes16()?;
                Ok(Self::FinishedReceiving { session_id })
            }
            17 => {
                let from_seq_no = r.read_u64()?;
                let count = r.read_u32()?;
                Ok(Self::Applied { from_seq_no, count })
            }
            18 => {
                let from_seq_no = r.read_u64()?;
                let count = r.read_u32()?;
                Ok(Self::NotApplied { from_seq_no, count })
            }
            other => Err(Error::SbeCodec(format!(
                "unknown fixp template id: {other}"
            ))),
        }
    }
}

#[inline]
const fn fixp_header(block_length: u16, template_id: u16) -> SbeHeader {
    SbeHeader {
        block_length,
        template_id,
        schema_id: SCHEMA_ID_FIXP,
        version: SCHEMA_VERSION_FIXP,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_seventeen_fixp_templates_round_trip_with_exact_block_lengths() {
        let sid = [0x11u8; 16];
        let cases = vec![
            (
                25u16,
                1u16,
                FixpMessage::Negotiate {
                    session_id: sid,
                    timestamp: 1_000,
                    client_flow: FlowType::Idempotent.to_wire(),
                    credentials: vec![1, 2, 3],
                },
            ),
            (
                25,
                2,
                FixpMessage::NegotiationResponse {
                    session_id: sid,
                    request_timestamp: 1_000,
                    server_flow: FlowType::Idempotent.to_wire(),
                    credentials: vec![],
                },
            ),
            (
                25,
                3,
                FixpMessage::NegotiationReject {
                    session_id: sid,
                    request_timestamp: 1_000,
                    code: 1,
                    reason: "bad creds".to_owned(),
                },
            ),
            (
                36,
                5,
                FixpMessage::Establish {
                    session_id: sid,
                    timestamp: 2_000,
                    keepalive_interval: 1_000,
                    next_seq_no: 1,
                    credentials: vec![4, 5],
                },
            ),
            (
                36,
                6,
                FixpMessage::EstablishmentAck {
                    session_id: sid,
                    request_timestamp: 2_000,
                    keepalive_interval: 1_000,
                    next_seq_no: 1,
                },
            ),
            (
                25,
                7,
                FixpMessage::EstablishmentReject {
                    session_id: sid,
                    request_timestamp: 2_000,
                    code: 2,
                    reason: "SessionLimit".to_owned(),
                },
            ),
            (8, 8, FixpMessage::Sequence { next_seq_no: 42 }),
            (
                24,
                9,
                FixpMessage::Context {
                    session_id: sid,
                    next_seq_no: 42,
                },
            ),
            (0, 10, FixpMessage::UnsequencedHeartbeat),
            (
                36,
                11,
                FixpMessage::RetransmitRequest {
                    session_id: sid,
                    timestamp: 3_000,
                    from_seq_no: 10,
                    count: 5,
                },
            ),
            (
                36,
                12,
                FixpMessage::Retransmission {
                    session_id: sid,
                    request_timestamp: 3_000,
                    next_seq_no: 10,
                    count: 5,
                },
            ),
            (
                25,
                13,
                FixpMessage::RetransmitReject {
                    session_id: sid,
                    request_timestamp: 3_000,
                    code: 3,
                    reason: "out of range".to_owned(),
                },
            ),
            (
                17,
                14,
                FixpMessage::Terminate {
                    session_id: sid,
                    code: 0,
                    reason: "done".to_owned(),
                },
            ),
            (
                24,
                15,
                FixpMessage::FinishedSending {
                    session_id: sid,
                    last_seq_no: 99,
                },
            ),
            (16, 16, FixpMessage::FinishedReceiving { session_id: sid }),
            (
                12,
                17,
                FixpMessage::Applied {
                    from_seq_no: 1,
                    count: 10,
                },
            ),
            (
                12,
                18,
                FixpMessage::NotApplied {
                    from_seq_no: 11,
                    count: 2,
                },
            ),
        ];

        for (expected_block, expected_tpl, msg) in cases {
            let raw = msg.encode().unwrap();
            let hdr = SbeHeader::read_from(&raw).unwrap();
            assert_eq!(hdr.schema_id, SCHEMA_ID_FIXP);
            assert_eq!(hdr.version, SCHEMA_VERSION_FIXP);
            assert_eq!(hdr.block_length, expected_block);
            assert_eq!(hdr.template_id, expected_tpl);
            let decoded = FixpMessage::decode(&raw).unwrap();
            assert_eq!(decoded, msg);
        }
    }

    #[test]
    fn fixp_reject_code_names_cover_both_enumerations_and_unknown_codes() {
        assert_eq!(negotiation_reject_code_name(0), Some("Credentials"));
        assert_eq!(
            negotiation_reject_code_name(1),
            Some("FlowTypeNotSupported")
        );
        assert_eq!(negotiation_reject_code_name(2), Some("DuplicateId"));
        assert_eq!(negotiation_reject_code_name(3), Some("Unspecified"));
        assert_eq!(negotiation_reject_code_name(4), None);
        assert_eq!(negotiation_reject_code_name(99), None);

        assert_eq!(establishment_reject_code_name(0), Some("Unnegotiated"));
        assert_eq!(
            establishment_reject_code_name(1),
            Some("AlreadyEstablished")
        );
        assert_eq!(establishment_reject_code_name(2), Some("SessionBlocked"));
        assert_eq!(establishment_reject_code_name(3), Some("KeepaliveInterval"));
        assert_eq!(establishment_reject_code_name(4), Some("Credentials"));
        assert_eq!(establishment_reject_code_name(5), Some("Unspecified"));
        assert_eq!(establishment_reject_code_name(6), None);
        assert_eq!(establishment_reject_code_name(255), None);
    }
}
