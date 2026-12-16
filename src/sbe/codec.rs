// SPDX-License-Identifier: MIT

//! SBE 1.0 framing (SOFH 6-byte BE `0xEB50` and 4-byte LE MD prefix), 8-byte
//! little-endian message header, and bounds-checked primitive/composite readers
//! and writers.

use crate::error::{Error, Result};
use crate::types::{CashQuanta, Dec128, Ticks};

/// SOFH header length in bytes (`Message_Length: u32 BE` + `Encoding_Type: u16 BE`).
pub const SOFH_HEADER_LEN: usize = 6;

/// SOFH encoding type for SBE 1.0 little-endian (`0xEB50`).
pub const SOFH_ENCODING_SBE_LE: u16 = 0xEB50;

/// Maximum SBE Order Entry frame size including the 6-byte SOFH header.
pub const SOFH_MAX_FRAME: usize = 4_096;

/// SBE Market Data length prefix size in bytes (`u32 LE`, excluding prefix).
pub const MD_PREFIX_LEN: usize = 4;

/// Maximum SBE Market Data payload size in bytes.
pub const MD_MAX_FRAME: usize = 65_536;

/// Standard SBE 1.0 message header length in bytes.
pub const SBE_HEADER_LEN: usize = 8;

/// Xynthex application SBE schema ID (`22617`).
pub const SCHEMA_ID_APP: u16 = 22_617;

/// Xynthex application SBE schema version (`4`).
pub const SCHEMA_VERSION_APP: u16 = 4;

/// Alias for [`SCHEMA_VERSION_APP`] (`4`).
pub const SBE_SCHEMA_VERSION: u16 = SCHEMA_VERSION_APP;

/// FIXP session SBE schema ID (`2748`).
pub const SCHEMA_ID_FIXP: u16 = 2_748;

/// FIXP session SBE schema version (`0`).
pub const SCHEMA_VERSION_FIXP: u16 = 0;

/// 8-byte little-endian SBE 1.0 message header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SbeHeader {
    /// Fixed root block length in bytes.
    pub block_length: u16,
    /// Template identifier.
    pub template_id: u16,
    /// Schema identifier (`22617` for app, `2748` for FIXP).
    pub schema_id: u16,
    /// Schema version (`4` for app, `0` for FIXP).
    pub version: u16,
}

impl SbeHeader {
    /// Encodes this 8-byte header into `dst`.
    #[inline]
    pub fn write_to(self, dst: &mut Vec<u8>) {
        dst.extend_from_slice(&self.block_length.to_le_bytes());
        dst.extend_from_slice(&self.template_id.to_le_bytes());
        dst.extend_from_slice(&self.schema_id.to_le_bytes());
        dst.extend_from_slice(&self.version.to_le_bytes());
    }

    /// Decodes an 8-byte SBE header from the start of `buf`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] if `buf.len() < 8`.
    pub fn read_from(buf: &[u8]) -> Result<Self> {
        let mut r = SbeReader::new(buf);
        let block_length = r.read_u16()?;
        let template_id = r.read_u16()?;
        let schema_id = r.read_u16()?;
        let version = r.read_u16()?;
        Ok(Self {
            block_length,
            template_id,
            schema_id,
            version,
        })
    }
}

/// Wraps an SBE payload in a 6-byte big-endian SOFH frame (`0xEB50`).
///
/// # Errors
///
/// Returns [`Error::SbeCodec`] if the total frame exceeds [`SOFH_MAX_FRAME`].
pub fn encode_sofh(payload: &[u8]) -> Result<Vec<u8>> {
    let total = payload
        .len()
        .checked_add(SOFH_HEADER_LEN)
        .ok_or(Error::Overflow("sofh total length"))?;
    if total > SOFH_MAX_FRAME {
        return Err(Error::SbeCodec(format!(
            "sofh frame length {total} exceeds max {SOFH_MAX_FRAME}"
        )));
    }
    let total_u32 = u32::try_from(total).map_err(|_| Error::Overflow("sofh length u32"))?;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&total_u32.to_be_bytes());
    out.extend_from_slice(&SOFH_ENCODING_SBE_LE.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Validates a 6-byte SOFH header and returns the inner SBE payload slice.
///
/// # Errors
///
/// Returns [`Error::SbeCodec`] if the frame is truncated, too large, has a length
/// mismatch, or uses an encoding type other than `0xEB50`.
pub fn decode_sofh(frame: &[u8]) -> Result<&[u8]> {
    let hdr = frame
        .get(..SOFH_HEADER_LEN)
        .ok_or_else(|| Error::SbeCodec("truncated sofh header".to_owned()))?;
    let len_bytes: [u8; 4] = hdr
        .get(0..4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::SbeCodec("invalid sofh length bytes".to_owned()))?;
    let enc_bytes: [u8; 2] = hdr
        .get(4..6)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::SbeCodec("invalid sofh encoding bytes".to_owned()))?;

    let declared = usize::try_from(u32::from_be_bytes(len_bytes))
        .map_err(|_| Error::Overflow("sofh declared len"))?;
    let encoding = u16::from_be_bytes(enc_bytes);

    if encoding != SOFH_ENCODING_SBE_LE {
        return Err(Error::SbeCodec(format!(
            "unexpected sofh encoding type 0x{encoding:04X}, expected 0x{SOFH_ENCODING_SBE_LE:04X}"
        )));
    }
    if !(SOFH_HEADER_LEN..=SOFH_MAX_FRAME).contains(&declared) {
        return Err(Error::SbeCodec(format!(
            "invalid sofh frame length {declared}"
        )));
    }
    if frame.len() != declared {
        return Err(Error::SbeCodec(format!(
            "sofh length mismatch: declared {declared}, actual {}",
            frame.len()
        )));
    }
    frame
        .get(SOFH_HEADER_LEN..declared)
        .ok_or_else(|| Error::SbeCodec("truncated sofh payload".to_owned()))
}

/// Wraps an SBE-MD payload with its 4-byte little-endian length prefix.
///
/// # Errors
///
/// Returns [`Error::SbeCodec`] if `payload.len() > MD_MAX_FRAME`.
pub fn encode_md_frame(payload: &[u8]) -> Result<Vec<u8>> {
    if payload.len() > MD_MAX_FRAME {
        return Err(Error::SbeCodec(format!(
            "sbe-md payload length {} exceeds max {MD_MAX_FRAME}",
            payload.len()
        )));
    }
    let len_u32 = u32::try_from(payload.len()).map_err(|_| Error::Overflow("md length u32"))?;
    let cap = payload
        .len()
        .checked_add(MD_PREFIX_LEN)
        .ok_or(Error::Overflow("md frame capacity"))?;
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(&len_u32.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Validates a 4-byte LE length-prefixed SBE-MD frame and returns the payload slice.
///
/// # Errors
///
/// Returns [`Error::SbeCodec`] if the frame is truncated or has a length mismatch.
pub fn decode_md_frame(frame: &[u8]) -> Result<&[u8]> {
    let prefix = frame
        .get(..MD_PREFIX_LEN)
        .ok_or_else(|| Error::SbeCodec("truncated sbe-md length prefix".to_owned()))?;
    let len_arr: [u8; 4] = prefix
        .try_into()
        .map_err(|_| Error::SbeCodec("invalid sbe-md prefix bytes".to_owned()))?;
    let declared = usize::try_from(u32::from_le_bytes(len_arr))
        .map_err(|_| Error::Overflow("sbe-md declared len"))?;
    if declared > MD_MAX_FRAME {
        return Err(Error::SbeCodec(format!(
            "sbe-md payload length {declared} exceeds max {MD_MAX_FRAME}"
        )));
    }
    let expected_total = declared
        .checked_add(MD_PREFIX_LEN)
        .ok_or(Error::Overflow("sbe-md total len"))?;
    if frame.len() != expected_total {
        return Err(Error::SbeCodec(format!(
            "sbe-md frame length mismatch: expected {expected_total}, got {}",
            frame.len()
        )));
    }
    frame
        .get(MD_PREFIX_LEN..expected_total)
        .ok_or_else(|| Error::SbeCodec("truncated sbe-md payload".to_owned()))
}

/// Little-endian SBE binary encoder.
#[derive(Debug, Default, Clone)]
pub struct SbeWriter {
    buf: Vec<u8>,
}

impl SbeWriter {
    /// Creates a writer pre-populated with an 8-byte [`SbeHeader`].
    #[must_use]
    pub fn with_header(header: SbeHeader) -> Self {
        let cap = SBE_HEADER_LEN.saturating_add(usize::from(header.block_length));
        let mut buf = Vec::with_capacity(cap);
        header.write_to(&mut buf);
        Self { buf }
    }

    /// Consumes the writer and returns the encoded byte buffer.
    #[must_use]
    #[inline]
    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    /// Writes a single `u8`.
    #[inline]
    pub fn write_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    /// Writes a little-endian `u16`.
    #[inline]
    pub fn write_u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// Writes a little-endian `u32`.
    #[inline]
    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// Writes a little-endian `u64`.
    #[inline]
    pub fn write_u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// Writes a little-endian `i64`.
    #[inline]
    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// Writes a fixed-size byte slice verbatim.
    #[inline]
    pub fn write_fixed_bytes(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Writes a `Ticks128` composite (`lo: u64`, `hi: u64` LE).
    #[inline]
    pub fn write_ticks128(&mut self, ticks: Ticks) {
        let raw = ticks.as_u128().to_le_bytes();
        self.buf.extend_from_slice(&raw);
    }

    /// Writes a `Quanta128` composite (`lo: u64`, `hi: i64` LE).
    #[inline]
    pub fn write_quanta128(&mut self, quanta: CashQuanta) {
        let raw = quanta.as_i128().to_le_bytes();
        self.buf.extend_from_slice(&raw);
    }

    /// Writes a `Dec128` composite (`lo: u64`, `hi: i64`, `scale: u8` LE).
    #[inline]
    pub fn write_dec128(&mut self, dec: Dec128) {
        self.write_u64(dec.lo);
        self.write_i64(dec.hi);
        self.write_u8(dec.scale);
    }

    /// Writes a 4-byte `groupSizeEncoding` header (`blockLength: u16`, `numInGroup: u16`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`] if `num_in_group > u16::MAX`.
    pub fn write_group_header(&mut self, block_length: u16, num_in_group: usize) -> Result<()> {
        let count = u16::try_from(num_in_group).map_err(|_| Error::Overflow("sbe group count"))?;
        self.write_u16(block_length);
        self.write_u16(count);
        Ok(())
    }

    /// Writes a `varStringEncoding` field (`length: u16 LE`, followed by raw bytes).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Overflow`] if `data.len() > u16::MAX`.
    pub fn write_var_bytes(&mut self, data: &[u8]) -> Result<()> {
        let len = u16::try_from(data.len()).map_err(|_| Error::Overflow("sbe varString length"))?;
        self.write_u16(len);
        self.buf.extend_from_slice(data);
        Ok(())
    }
}

/// Bounds-checked little-endian SBE binary decoder.
#[derive(Debug, Clone, Copy)]
pub struct SbeReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> SbeReader<'a> {
    /// Creates a new reader at byte offset `0`.
    #[must_use]
    #[inline]
    pub const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Returns the current cursor offset in bytes.
    #[must_use]
    #[inline]
    pub const fn position(&self) -> usize {
        self.pos
    }

    /// Advances the cursor to an absolute byte offset, failing if out of bounds.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] if `offset > self.buf.len()`.
    pub fn seek(&mut self, offset: usize) -> Result<()> {
        if offset > self.buf.len() {
            return Err(Error::SbeCodec(format!(
                "sbe seek offset {offset} exceeds buffer length {}",
                self.buf.len()
            )));
        }
        self.pos = offset;
        Ok(())
    }

    /// Reads an exact slice of `len` bytes and advances the cursor.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] if fewer than `len` bytes remain.
    pub fn read_slice(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(Error::Overflow("sbe reader offset"))?;
        let slice = self.buf.get(self.pos..end).ok_or_else(|| {
            Error::SbeCodec(format!(
                "truncated sbe buffer: need {len} bytes at offset {}, total {}",
                self.pos,
                self.buf.len()
            ))
        })?;
        self.pos = end;
        Ok(slice)
    }

    /// Reads a single `u8`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_u8(&mut self) -> Result<u8> {
        let s = self.read_slice(1)?;
        s.first()
            .copied()
            .ok_or_else(|| Error::SbeCodec("missing u8 byte".to_owned()))
    }

    /// Reads a little-endian `u16`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_u16(&mut self) -> Result<u16> {
        let arr: [u8; 2] = self
            .read_slice(2)?
            .try_into()
            .map_err(|_| Error::SbeCodec("invalid u16 slice".to_owned()))?;
        Ok(u16::from_le_bytes(arr))
    }

    /// Reads a little-endian `u32`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_u32(&mut self) -> Result<u32> {
        let arr: [u8; 4] = self
            .read_slice(4)?
            .try_into()
            .map_err(|_| Error::SbeCodec("invalid u32 slice".to_owned()))?;
        Ok(u32::from_le_bytes(arr))
    }

    /// Reads a little-endian `u64`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_u64(&mut self) -> Result<u64> {
        let arr: [u8; 8] = self
            .read_slice(8)?
            .try_into()
            .map_err(|_| Error::SbeCodec("invalid u64 slice".to_owned()))?;
        Ok(u64::from_le_bytes(arr))
    }

    /// Reads a little-endian `i64`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_i64(&mut self) -> Result<i64> {
        let arr: [u8; 8] = self
            .read_slice(8)?
            .try_into()
            .map_err(|_| Error::SbeCodec("invalid i64 slice".to_owned()))?;
        Ok(i64::from_le_bytes(arr))
    }

    /// Reads a 16-byte array (for example FIXP `sessionId`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_bytes16(&mut self) -> Result<[u8; 16]> {
        self.read_slice(16)?
            .try_into()
            .map_err(|_| Error::SbeCodec("invalid 16-byte slice".to_owned()))
    }

    /// Reads a 16-byte `Ticks128` composite.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_ticks128(&mut self) -> Result<Ticks> {
        let arr: [u8; 16] = self.read_bytes16()?;
        Ok(Ticks(u128::from_le_bytes(arr)))
    }

    /// Reads a 16-byte `Quanta128` composite.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_quanta128(&mut self) -> Result<CashQuanta> {
        let arr: [u8; 16] = self.read_bytes16()?;
        Ok(CashQuanta(i128::from_le_bytes(arr)))
    }

    /// Reads a 17-byte `Dec128` composite (`lo: u64`, `hi: i64`, `scale: u8`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_dec128(&mut self) -> Result<Dec128> {
        let lo = self.read_u64()?;
        let hi = self.read_i64()?;
        let scale = self.read_u8()?;
        Ok(Dec128 { lo, hi, scale })
    }

    /// Reads a fixed-length ASCII string of `len` bytes, trimming trailing NUL (`0x00`) bytes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation or invalid UTF-8.
    pub fn read_fixed_ascii(&mut self, len: usize) -> Result<String> {
        let raw = self.read_slice(len)?;
        let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
        let trimmed = raw
            .get(..end)
            .ok_or_else(|| Error::SbeCodec("invalid fixed ascii slice".to_owned()))?;
        let s = std::str::from_utf8(trimmed)
            .map_err(|e| Error::SbeCodec(format!("invalid utf-8 in fixed string: {e}")))?;
        Ok(s.to_owned())
    }

    /// Reads a 4-byte `groupSizeEncoding` header returning `(block_length, num_in_group)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_group_header(&mut self) -> Result<(u16, u16)> {
        let block_length = self.read_u16()?;
        let num_in_group = self.read_u16()?;
        Ok((block_length, num_in_group))
    }

    /// Reads a `varStringEncoding` payload as raw bytes (`length: u16 LE` + `varData`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation.
    pub fn read_var_bytes(&mut self) -> Result<Vec<u8>> {
        let len = usize::from(self.read_u16()?);
        Ok(self.read_slice(len)?.to_vec())
    }

    /// Reads a `varStringEncoding` payload as a UTF-8 `String`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::SbeCodec`] on truncation or invalid UTF-8.
    pub fn read_var_string(&mut self) -> Result<String> {
        let bytes = self.read_var_bytes()?;
        String::from_utf8(bytes)
            .map_err(|e| Error::SbeCodec(format!("invalid utf-8 in varString: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sofh_framing_round_trips_and_rejects_bad_encoding() {
        let payload = b"hello-sbe";
        let framed = encode_sofh(payload).unwrap();
        assert_eq!(framed.len(), payload.len() + 6);
        assert_eq!(&framed[0..4], &(15u32).to_be_bytes());
        assert_eq!(&framed[4..6], &0xEB50u16.to_be_bytes());
        assert_eq!(decode_sofh(&framed).unwrap(), payload);

        let mut bad = framed;
        bad[4] = 0x00;
        assert!(matches!(decode_sofh(&bad), Err(Error::SbeCodec(_))));
    }

    #[test]
    fn md_framing_round_trips_and_rejects_mismatch() {
        let payload = [1u8, 2, 3, 4, 5];
        let framed = encode_md_frame(&payload).unwrap();
        assert_eq!(&framed[0..4], &(5u32).to_le_bytes());
        assert_eq!(decode_md_frame(&framed).unwrap(), &payload);

        let truncated = &framed[..framed.len() - 1];
        assert!(matches!(
            decode_md_frame(truncated),
            Err(Error::SbeCodec(_))
        ));
    }

    #[test]
    fn sbe_composites_round_trip_exact_bytes() {
        let hdr = SbeHeader {
            block_length: 49,
            template_id: 101,
            schema_id: SCHEMA_ID_APP,
            version: SCHEMA_VERSION_APP,
        };
        let mut w = SbeWriter::with_header(hdr);
        w.write_ticks128(Ticks(99_999_999_999_999));
        w.write_quanta128(CashQuanta(-123_456_789));
        w.write_dec128(Dec128::from_parts(12_345, 3));
        w.write_var_bytes(b"secret").unwrap();
        let bytes = w.into_bytes();

        let parsed_hdr = SbeHeader::read_from(&bytes).unwrap();
        assert_eq!(parsed_hdr, hdr);

        let mut r = SbeReader::new(&bytes);
        r.seek(SBE_HEADER_LEN).unwrap();
        assert_eq!(r.read_ticks128().unwrap(), Ticks(99_999_999_999_999));
        assert_eq!(r.read_quanta128().unwrap(), CashQuanta(-123_456_789));
        assert_eq!(r.read_dec128().unwrap(), Dec128::from_parts(12_345, 3));
        assert_eq!(r.read_var_string().unwrap(), "secret");
    }
}
