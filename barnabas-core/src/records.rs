//! A record-batch reader that does not build a record per record.
//!
//! # Why this exists
//!
//! `kafka_protocol`'s decoder produces a `Vec<Record>`, and each `Record`
//! carries producer id, producer epoch, sequence, partition leader epoch,
//! timestamp type and two flags — **every one of which is a property of the
//! batch, copied into each of its records** — plus an `IndexMap` for headers.
//!
//! Measured on one batch of a thousand 128-byte records (`BARNABAS_CELLS=decode`
//! in the bench):
//!
//! | | ns/record |
//! |---|---:|
//! | walking the records and keeping nothing | 3.0 |
//! | keeping a 24-byte record | 5.5 |
//! | keeping `Bytes` slices | 27.5 |
//! | `kafka_protocol` → `Vec<Record>` | 70 |
//!
//! Parsing is 4% of it. The rest is materialisation, which is what this module
//! avoids: batch-level facts are stored once, and a record is an offset, a
//! timestamp and two ranges into the batch buffer.
//!
//! # What it does not do
//!
//! Falls back — returns `None` — only for a batch that is not magic 2. All four
//! compression codecs and record headers are handled: compressed records are
//! decompressed into a buffer the batch then owns, and headers are recorded as
//! a byte range and parsed on demand.

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::records::Compression;

use crate::{Error, Result};

/// Default upper bound on decompressed record-batch bytes (100 MiB).
///
/// Guards against decompression bombs across gzip, snappy, lz4, and zstd.
pub const DEFAULT_MAX_DECOMPRESSED: usize = crate::frame::DEFAULT_MAX_FRAME;

/// Batch header layout (magic 2), by byte offset from the start of the batch.
mod field {
    pub const BASE_OFFSET: usize = 0;
    pub const LENGTH: usize = 8;
    pub const PARTITION_LEADER_EPOCH: usize = 12;
    pub const MAGIC: usize = 16;
    pub const CRC: usize = 17;
    pub const ATTRIBUTES: usize = 21;
    pub const LAST_OFFSET_DELTA: usize = 23;
    pub const BASE_TIMESTAMP: usize = 27;
    pub const MAX_TIMESTAMP: usize = 35;
    pub const PRODUCER_ID: usize = 43;
    pub const PRODUCER_EPOCH: usize = 51;
    pub const BASE_SEQUENCE: usize = 53;
    pub const RECORD_COUNT: usize = 57;
    /// Everything above, and where the records begin.
    pub const HEADER_LEN: usize = 61;
    /// The CRC covers from just after itself to the end of the batch.
    pub const CRC_FROM: usize = 21;
}

/// One record: where it is, not what it contains.
#[derive(Debug, Clone, Copy)]
pub struct LeanRecord {
    pub offset: i64,
    pub timestamp: i64,
    key: (u32, u32),
    value: (u32, u32),
    /// The header block: where it is, how many, and *not* what it contains.
    ///
    /// Headers are variable in number, so holding them inline would put a
    /// `Vec` in every record and undo the point of this type. Holding the
    /// region and its count costs eight bytes and nothing at all unless a
    /// caller asks for them.
    headers: (u32, u32),
    header_count: u32,
}

/// One batch, with the facts that belong to the batch held once.
#[derive(Debug, Clone)]
pub struct LeanBatch {
    /// Retained so a record's key and value can be sliced from it on demand.
    buffer: Bytes,
    pub base_offset: i64,
    /// Delta from `base_offset` to the last offset covered by this batch.
    ///
    /// Needed for compacted 0-record batches, which carry no records yet still
    /// span `[base_offset ..= base_offset + last_offset_delta]`.
    pub last_offset_delta: i32,
    pub producer_id: i64,
    pub transactional: bool,
    /// A control batch carries markers, not caller data. Batch-level in the
    /// format, which is why it is stored here and not per record.
    pub control: bool,
    pub records: Vec<LeanRecord>,
    /// Minimum and maximum decoded record offsets in this batch, tracked at
    /// decode time so [`filter_batches`] can verify offset bounds in O(1)
    /// without scanning every record.
    min_offset: i64,
    max_offset: i64,
}

impl LeanBatch {
    /// This record's key, as a slice of the batch buffer.
    #[must_use]
    pub fn key(&self, record: &LeanRecord) -> Option<Bytes> {
        self.slice(record.key)
    }

    /// This record's key as a borrowed byte slice (no atomic refcount traffic).
    #[must_use]
    pub fn key_bytes(&self, record: &LeanRecord) -> Option<&[u8]> {
        self.slice_bytes(record.key)
    }

    /// This record's value, as a slice of the batch buffer.
    ///
    /// **The `Bytes` is built here rather than at decode time.** Every slice of
    /// one buffer increments the same atomic refcount, so materialising two per
    /// record up front is two million read-modify-writes on one cache line for
    /// a million records — self-contended, and measurably as expensive as
    /// copying the bytes outright. A caller that skips a record never pays for
    /// it.
    #[must_use]
    pub fn value(&self, record: &LeanRecord) -> Option<Bytes> {
        self.slice(record.value)
    }

    /// This record's value as a borrowed byte slice (no atomic refcount traffic).
    #[must_use]
    pub fn value_bytes(&self, record: &LeanRecord) -> Option<&[u8]> {
        self.slice_bytes(record.value)
    }

    /// `u32::MAX` marks absent, which is how the format distinguishes a null
    /// key from an empty one.
    fn slice(&self, (at, len): (u32, u32)) -> Option<Bytes> {
        if at == u32::MAX {
            return None;
        }
        let at = at as usize;
        Some(self.buffer.slice(at..at + len as usize))
    }

    #[inline]
    fn slice_bytes(&self, (at, len): (u32, u32)) -> Option<&[u8]> {
        if at == u32::MAX {
            return None;
        }
        let at = at as usize;
        Some(&self.buffer[at..at + len as usize])
    }

    /// This record's headers, parsed on demand.
    ///
    /// Returns an empty vector when there are none, which is the common case
    /// and costs nothing — the region was never touched at decode time.
    ///
    /// # Errors
    /// [`Error::Codec`] if the header block is malformed.
    pub fn headers(&self, record: &LeanRecord) -> Result<Vec<(Bytes, Option<Bytes>)>> {
        if record.header_count == 0 {
            return Ok(Vec::new());
        }
        let at = record.headers.0 as usize;
        let end = at
            .checked_add(record.headers.1 as usize)
            .ok_or_else(|| Error::Codec("header block overflow".to_owned()))?;
        let block = self
            .buffer
            .get(at..end)
            .ok_or_else(|| Error::Codec("header block".to_owned()))?;

        // Each header needs at least 2 bytes (key_len varint + value_len varint).
        let cap = (record.header_count as usize).min(block.len() / 2);
        let mut out = Vec::with_capacity(cap);
        let mut pos = 0usize;
        for _ in 0..record.header_count {
            let key_len = varint(block, &mut pos)
                .ok_or_else(|| Error::Codec("header key length".to_owned()))?;
            let key_len = usize::try_from(key_len)
                .map_err(|_| Error::Codec("negative header key length".to_owned()))?;
            let key_end = pos
                .checked_add(key_len)
                .filter(|&e| e <= block.len())
                .ok_or_else(|| Error::Codec("header key overruns block".to_owned()))?;
            let key_at = at + pos;
            pos = key_end;

            let value_len = varint(block, &mut pos)
                .ok_or_else(|| Error::Codec("header value length".to_owned()))?;
            let value = if value_len == -1 {
                None
            } else if value_len >= 0 {
                let value_len = value_len as usize;
                let value_end = pos
                    .checked_add(value_len)
                    .filter(|&e| e <= block.len())
                    .ok_or_else(|| Error::Codec("header value overruns block".to_owned()))?;
                let value_at = at + pos;
                pos = value_end;
                Some(self.buffer.slice(value_at..value_at + value_len))
            } else {
                return Err(Error::Codec("negative header value length".to_owned()));
            };
            out.push((self.buffer.slice(key_at..key_at + key_len), value));
        }
        Ok(out)
    }

    /// The control-marker type, for a control batch. 0 is abort.
    ///
    /// Reads the marker's key, which is where the type lives.
    #[must_use]
    pub fn control_type(&self, record: &LeanRecord) -> Option<i16> {
        let key = self.slice_bytes(record.key)?;
        if key.len() < 4 {
            return None;
        }
        Some(i16::from_be_bytes([key[2], key[3]]))
    }
}

/// Zigzag LEB128, the integer encoding inside a record batch.
///
/// Returns `None` rather than panicking on a truncated or over-long encoding:
/// this parses bytes off a socket, and a malformed batch must not be able to
/// index out of bounds or spin.
#[inline]
fn varint(buf: &[u8], pos: &mut usize) -> Option<i64> {
    let b0 = *buf.get(*pos)?;
    if b0 < 0x80 {
        *pos += 1;
        return Some(((b0 >> 1) as i64) ^ -((b0 & 1) as i64));
    }
    let mut raw: u64 = u64::from(b0 & 0x7f);
    let mut shift = 7;
    *pos += 1;
    loop {
        if shift > 63 {
            return None;
        }
        let byte = *buf.get(*pos)?;
        // A 10th byte (shift == 63) carries only bit 0 of a 64-bit integer.
        if shift == 63 && byte > 1 {
            return None;
        }
        *pos += 1;
        raw |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    Some(((raw >> 1) as i64) ^ -((raw & 1) as i64))
}

fn i16_at(buf: &[u8], at: usize) -> Option<i16> {
    Some(i16::from_be_bytes(buf.get(at..at + 2)?.try_into().ok()?))
}

fn i32_at(buf: &[u8], at: usize) -> Option<i32> {
    Some(i32::from_be_bytes(buf.get(at..at + 4)?.try_into().ok()?))
}

fn i64_at(buf: &[u8], at: usize) -> Option<i64> {
    Some(i64::from_be_bytes(buf.get(at..at + 8)?.try_into().ok()?))
}

/// Decode every batch in `buffer` using [`DEFAULT_MAX_DECOMPRESSED`].
///
/// Returns `Ok(None)` when any batch is not magic 2 so the caller can fall back
/// to the full decoder. Returns `Err` when the bytes are corrupt or exceed the
/// decompression limit.
///
/// # Errors
/// [`Error::Codec`] if a batch is malformed, exceeds the decompression limit,
/// or fails its CRC.
pub fn decode_lean(buffer: &Bytes) -> Result<Option<Vec<LeanBatch>>> {
    decode_lean_with_limit(buffer, DEFAULT_MAX_DECOMPRESSED)
}

/// Decode every batch in `buffer`, capping decompressed batch payloads at
/// `max_decompressed` bytes.
///
/// # Errors
/// [`Error::Codec`] if a batch is malformed, exceeds `max_decompressed`, or
/// fails its CRC.
pub fn decode_lean_with_limit(
    buffer: &Bytes,
    max_decompressed: usize,
) -> Result<Option<Vec<LeanBatch>>> {
    // Keep strictly below `u32::MAX` so `u32::MAX` stays unambiguous as the
    // absent-field sentinel in `LeanRecord`.
    let limit = max_decompressed.min((u32::MAX as usize) - 1);
    let mut batches = Vec::new();
    let mut at = 0usize;

    while at < buffer.len() {
        // A fetch response is cut off at `max_bytes`, so a trailing partial
        // header or partial batch is normal and means "stop", not "corrupt".
        let Some(length) = i32_at(buffer, at + field::LENGTH) else {
            break;
        };
        let Ok(length_usize) = usize::try_from(length) else {
            return Err(Error::Codec(format!("negative batch length: {length}")));
        };
        let Some(end) = at
            .checked_add(field::LENGTH + 4)
            .and_then(|x| x.checked_add(length_usize))
        else {
            return Err(Error::Codec("batch length overflow".to_owned()));
        };
        if end > buffer.len() {
            break;
        }
        let batch = &buffer[at..end];

        // Check magic byte *before* magic-2 header length: a complete pre-magic-2
        // message can legally be shorter than 61 bytes and must fall back cleanly.
        if batch.len() > field::MAGIC && batch[field::MAGIC] != 2 {
            return Ok(None);
        }
        if batch.len() < field::HEADER_LEN {
            return Err(Error::Codec(format!(
                "record batch too short: {} bytes",
                batch.len()
            )));
        }
        let attributes = i16_at(batch, field::ATTRIBUTES)
            .ok_or_else(|| Error::Codec("batch attributes".to_owned()))?;

        let expected =
            i32_at(batch, field::CRC).ok_or_else(|| Error::Codec("batch crc".to_owned()))? as u32;
        let actual = crc32c::crc32c(&batch[field::CRC_FROM..]);
        if expected != actual {
            return Err(Error::Codec(format!(
                "record batch crc: expected {expected:#x}, got {actual:#x}"
            )));
        }

        let base_offset = i64_at(batch, field::BASE_OFFSET)
            .ok_or_else(|| Error::Codec("base offset".to_owned()))?;
        let last_offset_delta = i32_at(batch, field::LAST_OFFSET_DELTA)
            .ok_or_else(|| Error::Codec("last offset delta".to_owned()))?;
        let base_timestamp = i64_at(batch, field::BASE_TIMESTAMP)
            .ok_or_else(|| Error::Codec("base timestamp".to_owned()))?;
        let producer_id = i64_at(batch, field::PRODUCER_ID)
            .ok_or_else(|| Error::Codec("producer id".to_owned()))?;
        let raw_count = i32_at(batch, field::RECORD_COUNT)
            .ok_or_else(|| Error::Codec("record count".to_owned()))?;
        let count = usize::try_from(raw_count)
            .map_err(|_| Error::Codec(format!("negative record count: {raw_count}")))?;

        // **The records section, however it arrived.** Uncompressed, it is a
        // slice of the response buffer and nothing is copied. Compressed, it is
        // the decompressed bytes — bounded by `limit` to stop decompression bombs.
        let body: Bytes = match attributes & 0x07 {
            0 => buffer.slice(at + field::HEADER_LEN..end),
            codec => decompress(codec, &batch[field::HEADER_LEN..], limit)?,
        };
        if body.len() >= u32::MAX as usize {
            return Err(Error::Codec(
                "record batch body exceeds u32 range".to_owned(),
            ));
        }

        // Minimum valid magic-2 record is 6 bytes (len + attr + ts + off + key + val + hdr = 7,
        // conservatively cap initial reservation by `body.len() / 6` so a hostile
        // `RECORD_COUNT = i32::MAX` cannot trigger an OOM allocation).
        let mut records = Vec::with_capacity(count.min(body.len() / 6));
        let mut min_offset = i64::MAX;
        let mut max_offset = i64::MIN;
        let mut pos = 0usize;
        for _ in 0..count {
            let Some(len) = varint(&body, &mut pos) else {
                return Err(Error::Codec("record length".to_owned()));
            };
            let len_usize = usize::try_from(len)
                .map_err(|_| Error::Codec(format!("negative record length: {len}")))?;
            let record_end = pos
                .checked_add(len_usize)
                .filter(|&e| e <= body.len())
                .ok_or_else(|| Error::Codec("record overruns its batch".to_owned()))?;
            let rec_start = pos;
            let rec = &body[rec_start..record_end];
            let mut rpos = 0usize;

            if rec.is_empty() {
                return Err(Error::Codec("record missing attributes byte".to_owned()));
            }
            rpos += 1; // per-record attributes, unused in the format

            let timestamp_delta =
                varint(rec, &mut rpos).ok_or_else(|| Error::Codec("timestamp delta".to_owned()))?;
            let offset_delta =
                varint(rec, &mut rpos).ok_or_else(|| Error::Codec("offset delta".to_owned()))?;
            let offset = base_offset
                .checked_add(offset_delta)
                .ok_or_else(|| Error::Codec("record offset overflow".to_owned()))?;
            let timestamp = base_timestamp
                .checked_add(timestamp_delta)
                .ok_or_else(|| Error::Codec("record timestamp overflow".to_owned()))?;
            if offset < min_offset {
                min_offset = offset;
            }
            if offset > max_offset {
                max_offset = offset;
            }

            let key_len =
                varint(rec, &mut rpos).ok_or_else(|| Error::Codec("key length".to_owned()))?;
            let key = if key_len == -1 {
                (u32::MAX, 0)
            } else if key_len >= 0 {
                let klen = key_len as usize;
                let kend = rpos
                    .checked_add(klen)
                    .filter(|&e| e <= rec.len())
                    .ok_or_else(|| Error::Codec("record key overruns record".to_owned()))?;
                let range = ((rec_start + rpos) as u32, klen as u32);
                rpos = kend;
                range
            } else {
                return Err(Error::Codec(format!("negative key length: {key_len}")));
            };

            let value_len =
                varint(rec, &mut rpos).ok_or_else(|| Error::Codec("value length".to_owned()))?;
            let value = if value_len == -1 {
                (u32::MAX, 0)
            } else if value_len >= 0 {
                let vlen = value_len as usize;
                let vend = rpos
                    .checked_add(vlen)
                    .filter(|&e| e <= rec.len())
                    .ok_or_else(|| Error::Codec("record value overruns record".to_owned()))?;
                let range = ((rec_start + rpos) as u32, vlen as u32);
                rpos = vend;
                range
            } else {
                return Err(Error::Codec(format!("negative value length: {value_len}")));
            };

            // The header block is recorded, not parsed. See
            // [`LeanBatch::headers`].
            let raw_header_count =
                varint(rec, &mut rpos).ok_or_else(|| Error::Codec("header count".to_owned()))?;
            let header_count = u32::try_from(raw_header_count)
                .map_err(|_| Error::Codec(format!("invalid header count: {raw_header_count}")))?;
            let headers = ((rec_start + rpos) as u32, (rec.len() - rpos) as u32);

            records.push(LeanRecord {
                offset,
                timestamp,
                key,
                value,
                headers,
                header_count,
            });
            pos = record_end;
        }

        batches.push(LeanBatch {
            buffer: body,
            base_offset,
            last_offset_delta,
            producer_id,
            transactional: attributes & 0x10 != 0,
            control: attributes & 0x20 != 0,
            records,
            min_offset,
            max_offset,
        });
        at = end;
    }

    Ok(Some(batches))
}

/// Kafka's snappy is **xerial-framed**, not raw: a 16-byte magic header, then
/// `[u32 length][block]` repeated. Java's reader falls back to raw snappy when
/// the header is absent, and so does this — some producers write it that way.
const SNAPPY_MAGIC: &[u8; 16] = b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01";

fn snappy(compressed: &[u8], limit: usize) -> Result<Vec<u8>> {
    let mut dec = snap::raw::Decoder::new();
    let decompress_into =
        |dec: &mut snap::raw::Decoder, block: &[u8], out: &mut Vec<u8>| -> Result<()> {
            let block_len = snap::raw::decompress_len(block)
                .map_err(|e| Error::Codec(format!("snappy length: {e}")))?;
            if block_len > limit.saturating_sub(out.len()) {
                return Err(Error::Codec(format!(
                    "snappy decompressed size exceeds {limit} byte limit"
                )));
            }
            let start = out.len();
            out.resize(start + block_len, 0);
            let written = dec
                .decompress(block, &mut out[start..])
                .map_err(|e| Error::Codec(format!("snappy: {e}")))?;
            out.truncate(start + written);
            Ok(())
        };

    if compressed.len() < SNAPPY_MAGIC.len() || &compressed[..SNAPPY_MAGIC.len()] != SNAPPY_MAGIC {
        let mut out = Vec::new();
        decompress_into(&mut dec, compressed, &mut out)?;
        return Ok(out);
    }

    let mut out = Vec::new();
    let mut at = SNAPPY_MAGIC.len();
    while at < compressed.len() {
        let len_end = at
            .checked_add(4)
            .ok_or_else(|| Error::Codec("snappy block length overflow".to_owned()))?;
        let len = compressed
            .get(at..len_end)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_be_bytes)
            .ok_or_else(|| Error::Codec("snappy block length".to_owned()))?
            as usize;
        at = len_end;
        let block_end = at
            .checked_add(len)
            .ok_or_else(|| Error::Codec("snappy block offset overflow".to_owned()))?;
        let block = compressed
            .get(at..block_end)
            .ok_or_else(|| Error::Codec("snappy block overruns".to_owned()))?;
        decompress_into(&mut dec, block, &mut out)?;
        at = block_end;
    }
    Ok(out)
}

fn read_bounded<R: std::io::Read>(reader: R, limit: usize, codec: &str) -> Result<Vec<u8>> {
    use std::io::Read;
    let mut out = Vec::new();
    let cap = (limit as u64).saturating_add(1);
    reader
        .take(cap)
        .read_to_end(&mut out)
        .map_err(|e| Error::Codec(format!("{codec}: {e}")))?;
    if out.len() > limit {
        return Err(Error::Codec(format!(
            "{codec} decompressed size exceeds {limit} byte limit"
        )));
    }
    Ok(out)
}

/// Pure-Rust XXH32 (seed 0) used to verify the 1-byte LZ4 frame header
/// checksum (`HC`) without allocating an `LZ4F` decompression context.
fn xxh32(input: &[u8], seed: u32) -> u32 {
    const P1: u32 = 0x9E37_79B1;
    const P2: u32 = 0x85EB_CA77;
    const P3: u32 = 0xC2B2_AE3D;
    const P4: u32 = 0x27D4_EB2F;
    const P5: u32 = 0x1656_67B1;

    let mut h32 = seed.wrapping_add(P5).wrapping_add(input.len() as u32);
    let mut i = 0;
    while i + 4 <= input.len() {
        let lane = u32::from_le_bytes([input[i], input[i + 1], input[i + 2], input[i + 3]]);
        h32 = h32
            .wrapping_add(lane.wrapping_mul(P3))
            .rotate_left(17)
            .wrapping_mul(P4);
        i += 4;
    }
    while i < input.len() {
        h32 = h32
            .wrapping_add(u32::from(input[i]).wrapping_mul(P5))
            .rotate_left(11)
            .wrapping_mul(P1);
        i += 1;
    }
    h32 ^= h32 >> 15;
    h32 = h32.wrapping_mul(P2);
    h32 ^= h32 >> 13;
    h32 = h32.wrapping_mul(P3);
    h32 ^ (h32 >> 16)
}

/// Fast-path LZ4 Frame decoder for standard independent-block frames without
/// per-block or content XXH32 checksums (the exact format written by Java
/// Kafka, `librdkafka`, Redpanda, and [`BatchEncoder`]).
///
/// Calls `lz4::block::decompress_to_buffer` (`LZ4_decompress_safe`) directly,
/// avoiding `lz4::Decoder`'s per-batch 32 KiB zeroed buffer, `LZ4F` context
/// allocation, and streaming `Read` copies.
///
/// Returns `Ok(Some(bytes))` on fast-path completion, `Ok(None)` when a valid
/// frame uses features handled by the streaming fallback (linked blocks,
/// per-block/content checksums, dictionary id, or concatenated frames), and
/// `Err` on header corruption, decompression errors, or exceeding `limit`.
fn decode_lz4_fast(compressed: &[u8], limit: usize) -> Result<Option<Vec<u8>>> {
    const MAGIC: [u8; 4] = [0x04, 0x22, 0x4D, 0x18];
    if compressed.len() < 11 || compressed[0..4] != MAGIC {
        return Ok(None);
    }
    let flg = compressed[4];
    let bd = compressed[5];
    if (flg >> 6) != 1 {
        return Ok(None);
    }
    let b_indep = (flg & 0x20) != 0;
    let b_checksum = (flg & 0x10) != 0;
    let has_csize = (flg & 0x08) != 0;
    let has_ccksum = (flg & 0x04) != 0;
    let reserved = (flg & 0x02) != 0;
    let has_dict = (flg & 0x01) != 0;
    if !b_indep || b_checksum || has_ccksum || reserved || has_dict || (bd & 0x8F) != 0 {
        return Ok(None);
    }
    let block_max: usize = match (bd >> 4) & 0x07 {
        4 => 64 * 1024,
        5 => 256 * 1024,
        6 => 1024 * 1024,
        7 => 4 * 1024 * 1024,
        _ => return Ok(None),
    };
    let mut pos = 6usize;
    let content_size = if has_csize {
        if compressed.len() < pos + 9 {
            return Err(Error::Codec("truncated lz4 frame header".to_owned()));
        }
        let sz = u64::from_le_bytes(
            compressed[pos..pos + 8]
                .try_into()
                .expect("checked 8 bytes"),
        );
        pos += 8;
        if sz > limit as u64 {
            return Err(Error::Codec(format!(
                "lz4 decompressed size exceeds {limit} byte limit"
            )));
        }
        Some(sz as usize)
    } else {
        None
    };
    let hc = *compressed
        .get(pos)
        .ok_or_else(|| Error::Codec("truncated lz4 header checksum".to_owned()))?;
    let expected_hc = ((xxh32(&compressed[4..pos], 0) >> 8) & 0xff) as u8;
    if hc != expected_hc {
        return Err(Error::Codec("lz4 header checksum mismatch".to_owned()));
    }
    pos += 1;

    // Cap initial reservation so a tiny corrupt frame claiming a huge content
    // size cannot force a large upfront allocation before decompressing.
    let initial_cap = content_size
        .map(|cs| cs.min(compressed.len().saturating_mul(16).max(64 * 1024)))
        .unwrap_or_else(|| compressed.len().saturating_mul(2))
        .min(limit);
    let mut out = Vec::with_capacity(initial_cap);

    loop {
        if pos + 4 > compressed.len() {
            return Err(Error::Codec("truncated lz4 block header".to_owned()));
        }
        let bhdr = u32::from_le_bytes(
            compressed[pos..pos + 4]
                .try_into()
                .expect("checked 4 bytes"),
        );
        pos += 4;
        if bhdr == 0 {
            if pos != compressed.len() {
                // Concatenated LZ4 frames: delegate to streaming decoder.
                return Ok(None);
            }
            if let Some(expected) = content_size {
                if out.len() != expected {
                    return Err(Error::Codec(format!(
                        "lz4 content size mismatch: expected {expected}, got {}",
                        out.len()
                    )));
                }
            }
            return Ok(Some(out));
        }
        let uncompressed = (bhdr & 0x8000_0000) != 0;
        let blen = (bhdr & 0x7FFF_FFFF) as usize;
        if blen > block_max || blen > compressed.len() - pos {
            return Err(Error::Codec("lz4 block length out of bounds".to_owned()));
        }
        let block = &compressed[pos..pos + blen];
        pos += blen;

        let rem = limit.saturating_sub(out.len());
        if uncompressed {
            if blen > rem {
                return Err(Error::Codec(format!(
                    "lz4 decompressed size exceeds {limit} byte limit"
                )));
            }
            out.extend_from_slice(block);
        } else {
            let max_cap = block_max.min(rem);
            if max_cap == 0 {
                return Err(Error::Codec(format!(
                    "lz4 decompressed size exceeds {limit} byte limit"
                )));
            }
            let mut cap = content_size
                .map(|cs| cs.saturating_sub(out.len()).min(max_cap))
                .unwrap_or_else(|| blen.saturating_mul(6).max(4096).min(max_cap));
            if cap == 0 {
                return Err(Error::Codec(format!(
                    "lz4 decompressed size exceeds {limit} byte limit"
                )));
            }
            let start = out.len();
            loop {
                out.resize(start + cap, 0);
                match lz4::block::decompress_to_buffer(
                    block,
                    Some(cap as i32),
                    &mut out[start..start + cap],
                ) {
                    Ok(n) => {
                        out.truncate(start + n);
                        break;
                    }
                    Err(_) if cap < max_cap => {
                        cap = max_cap;
                    }
                    Err(e) => {
                        return Err(Error::Codec(format!("lz4: {e}")));
                    }
                }
            }
        }
    }
}

fn decode_zstd(compressed: &[u8], limit: usize) -> Result<Vec<u8>> {
    // When the payload is a single Zstd frame with a known content size (as
    // `BatchEncoder`, `librdkafka`, and Java Kafka write), validate against
    // `limit` BEFORE allocating and decompress directly without streaming
    // 128 KiB buffers. Guard against huge claimed expansion ratios on tiny
    // corrupt inputs by falling back to the bounded streaming reader.
    if let Ok(Some(exact)) = zstd::zstd_safe::get_frame_content_size(compressed) {
        if exact > limit as u64 {
            return Err(Error::Codec(format!(
                "zstd decompressed size exceeds {limit} byte limit"
            )));
        }
        let exact = exact as usize;
        let single_frame =
            zstd::zstd_safe::find_frame_compressed_size(compressed) == Ok(compressed.len());
        let sane_upfront = exact <= compressed.len().saturating_mul(32).max(256 * 1024);
        if single_frame && sane_upfront {
            return zstd::bulk::decompress(compressed, exact)
                .map_err(|e| Error::Codec(format!("zstd: {e}")));
        }
    }
    let dec = zstd::stream::read::Decoder::new(compressed)
        .map_err(|e| Error::Codec(format!("zstd: {e}")))?;
    read_bounded(dec, limit, "zstd")
}

/// Decompress a batch's records section, enforcing a strict byte limit.
///
/// The four codecs Kafka defines. Each is already in the dependency tree via
/// `kafka_protocol`, so supporting them here adds no crates — only the code to
/// call them.
fn decompress(codec: i16, compressed: &[u8], limit: usize) -> Result<Bytes> {
    let out = match codec {
        1 => read_bounded(flate2::read::GzDecoder::new(compressed), limit, "gzip")?,
        2 => snappy(compressed, limit)?,
        3 => {
            if let Some(fast) = decode_lz4_fast(compressed, limit)? {
                fast
            } else {
                let dec =
                    lz4::Decoder::new(compressed).map_err(|e| Error::Codec(format!("lz4: {e}")))?;
                read_bounded(dec, limit, "lz4")?
            }
        }
        4 => decode_zstd(compressed, limit)?,
        other => return Err(Error::Codec(format!("unknown compression codec {other}"))),
    };
    Ok(Bytes::from(out))
}

// ── lean magic-2 RecordBatch encoder ─────────────────────────────────────────

/// Borrowed input for one record encoded by [`BatchEncoder`].
#[derive(Debug, Clone, Copy)]
pub struct RecordInput<'a> {
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub timestamp: i64,
    pub headers: &'a [(&'a [u8], Option<&'a [u8]>)],
}

/// Batch-level metadata for [`BatchEncoder::encode`].
#[derive(Debug, Clone, Copy)]
pub struct BatchMeta {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub transactional: bool,
    pub compression: Compression,
}

/// Maximum scratch capacity retained in [`BatchEncoder`] between calls so one
/// unusually large batch does not pin memory forever.
const MAX_REUSE_SCRATCH: usize = 1024 * 1024;

/// Kafka xerial snappy chunk size (32 KiB, matching `SnappyOutputStream`).
const SNAPPY_CHUNK_SIZE: usize = 32 * 1024;

/// Kafka LZ4 frame block size (64 KiB, matching `KafkaLZ4BlockOutputStream`
/// and `librdkafka`).
const LZ4_BLOCK_MAX: usize = 64 * 1024;

/// 7-byte LZ4 Frame header: magic `0x184D2204`, `FLG = 0x60` (v01, independent
/// blocks, no block/content checksum, no content size), `BD = 0x40` (64 KiB max
/// block), `HC = 0x82` (`(XXH32([0x60, 0x40], 0) >> 8) & 0xff`).
const LZ4_FRAME_HEADER_64K: [u8; 7] = [0x04, 0x22, 0x4D, 0x18, 0x60, 0x40, 0x82];

/// Reusable, zero-intermediate-`Record` magic-2 `RecordBatch` encoder.
///
/// Mirrors [`decode_lean`] on the produce side: writes the 61-byte header,
/// zigzag-varint records, compression payload, and CRC32C directly into a
/// `BytesMut` without materializing `kafka_protocol::records::Record` or
/// per-record `IndexMap` headers.
pub struct BatchEncoder {
    raw_buf: BytesMut,
    comp_buf: Vec<u8>,
    snap_enc: snap::raw::Encoder,
    zstd_enc: Option<zstd::bulk::Compressor<'static>>,
}

impl Default for BatchEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl BatchEncoder {
    #[must_use]
    pub fn new() -> Self {
        Self {
            raw_buf: BytesMut::new(),
            comp_buf: Vec::new(),
            snap_enc: snap::raw::Encoder::new(),
            zstd_enc: None,
        }
    }

    /// Encode `records` into one magic-2 Kafka `RecordBatch`.
    ///
    /// # Errors
    /// [`Error::Codec`] if `records` is empty, exceeds Kafka's 32-bit batch
    /// bounds, has overflowing timestamp deltas, or compression fails.
    pub fn encode(&mut self, records: &[RecordInput<'_>], meta: BatchMeta) -> Result<Bytes> {
        self.encode_iter(records.iter().copied(), meta)
    }

    /// Encode an iterator of [`RecordInput`]s into one magic-2 Kafka
    /// `RecordBatch` without materializing an intermediate `Vec<RecordInput>`.
    ///
    /// # Errors
    /// As [`Self::encode`].
    pub fn encode_iter<'a, I>(&mut self, records: I, meta: BatchMeta) -> Result<Bytes>
    where
        I: Iterator<Item = RecordInput<'a>> + Clone,
    {
        let mut count = 0usize;
        let mut base_ts = 0i64;
        let mut max_ts = 0i64;
        let mut estimated = 0usize;
        for r in records.clone() {
            if count == 0 {
                base_ts = r.timestamp;
                max_ts = r.timestamp;
            } else if r.timestamp > max_ts {
                max_ts = r.timestamp;
            }
            count += 1;
            let h_bytes: usize = r
                .headers
                .iter()
                .map(|(k, v)| k.len() + v.map_or(0, <[u8]>::len) + 4)
                .sum();
            estimated = estimated.saturating_add(
                12 + r.key.map_or(0, <[u8]>::len) + r.value.map_or(0, <[u8]>::len) + h_bytes,
            );
        }
        if count == 0 {
            return Err(Error::Codec("cannot encode empty record batch".to_owned()));
        }
        let count_i32 = i32::try_from(count)
            .map_err(|_| Error::Codec("record count exceeds i32::MAX".to_owned()))?;

        let mut out = if meta.compression == Compression::None {
            let mut buf = BytesMut::with_capacity(field::HEADER_LEN + estimated);
            buf.put_slice(&[0u8; field::HEADER_LEN]);
            encode_records_into(&mut buf, records, base_ts, count)?;
            buf
        } else {
            self.raw_buf.clear();
            self.raw_buf.reserve(estimated);
            encode_records_into(&mut self.raw_buf, records, base_ts, count)?;

            let buf = match meta.compression {
                Compression::None => unreachable!(),
                Compression::Gzip => {
                    use std::io::Write;
                    let mut buf =
                        BytesMut::with_capacity(field::HEADER_LEN + self.raw_buf.len() / 2 + 64);
                    buf.put_slice(&[0u8; field::HEADER_LEN]);
                    let mut enc = flate2::write::GzEncoder::new(
                        (&mut buf).writer(),
                        flate2::Compression::default(),
                    );
                    enc.write_all(&self.raw_buf)
                        .map_err(|e| Error::Codec(format!("gzip encode: {e}")))?;
                    enc.finish()
                        .map_err(|e| Error::Codec(format!("gzip finish: {e}")))?;
                    buf
                }
                Compression::Snappy => {
                    if self.raw_buf.len() <= SNAPPY_CHUNK_SIZE {
                        let bound = snap::raw::max_compress_len(self.raw_buf.len());
                        if self.comp_buf.len() < bound {
                            self.comp_buf.resize(bound, 0);
                        }
                        let written = self
                            .snap_enc
                            .compress(&self.raw_buf, &mut self.comp_buf[..bound])
                            .map_err(|e| Error::Codec(format!("snappy encode: {e}")))?;
                        let written_u32 = u32::try_from(written).map_err(|_| {
                            Error::Codec("snappy block length exceeds u32::MAX".to_owned())
                        })?;
                        let mut buf = BytesMut::with_capacity(
                            field::HEADER_LEN + SNAPPY_MAGIC.len() + 4 + written,
                        );
                        buf.put_slice(&[0u8; field::HEADER_LEN]);
                        buf.extend_from_slice(SNAPPY_MAGIC);
                        buf.extend_from_slice(&written_u32.to_be_bytes());
                        buf.extend_from_slice(&self.comp_buf[..written]);
                        buf
                    } else {
                        let bound = snap::raw::max_compress_len(SNAPPY_CHUNK_SIZE);
                        if self.comp_buf.len() < bound {
                            self.comp_buf.resize(bound, 0);
                        }
                        let mut buf = BytesMut::with_capacity(
                            field::HEADER_LEN + SNAPPY_MAGIC.len() + self.raw_buf.len() + 64,
                        );
                        buf.put_slice(&[0u8; field::HEADER_LEN]);
                        buf.extend_from_slice(SNAPPY_MAGIC);
                        for chunk in self.raw_buf.chunks(SNAPPY_CHUNK_SIZE) {
                            let cbound = snap::raw::max_compress_len(chunk.len());
                            let written = self
                                .snap_enc
                                .compress(chunk, &mut self.comp_buf[..cbound])
                                .map_err(|e| Error::Codec(format!("snappy encode: {e}")))?;
                            let written_u32 = u32::try_from(written).map_err(|_| {
                                Error::Codec("snappy block length exceeds u32::MAX".to_owned())
                            })?;
                            buf.extend_from_slice(&written_u32.to_be_bytes());
                            buf.extend_from_slice(&self.comp_buf[..written]);
                        }
                        buf
                    }
                }
                Compression::Lz4 => encode_lz4_block_frame(&self.raw_buf, &mut self.comp_buf)?,
                Compression::Zstd => {
                    let zstd = match self.zstd_enc.as_mut() {
                        Some(enc) => enc,
                        None => {
                            let enc = zstd::bulk::Compressor::new(3)
                                .map_err(|e| Error::Codec(format!("zstd init: {e}")))?;
                            self.zstd_enc.insert(enc)
                        }
                    };
                    let bound = zstd::zstd_safe::compress_bound(self.raw_buf.len());
                    if self.comp_buf.len() < bound {
                        self.comp_buf.resize(bound, 0);
                    }
                    let written = zstd
                        .compress_to_buffer(&self.raw_buf, &mut self.comp_buf[..bound])
                        .map_err(|e| Error::Codec(format!("zstd encode: {e}")))?;
                    let mut buf = BytesMut::with_capacity(field::HEADER_LEN + written);
                    buf.put_slice(&[0u8; field::HEADER_LEN]);
                    buf.extend_from_slice(&self.comp_buf[..written]);
                    buf
                }
            };
            if self.raw_buf.capacity() > MAX_REUSE_SCRATCH {
                self.raw_buf = BytesMut::new();
            }
            if self.comp_buf.capacity() > MAX_REUSE_SCRATCH {
                self.comp_buf = Vec::new();
            }
            buf
        };

        let batch_len = i32::try_from(out.len() - (field::LENGTH + 4))
            .map_err(|_| Error::Codec("encoded record batch exceeds i32::MAX".to_owned()))?;
        let codec_bits: i16 = match meta.compression {
            Compression::None => 0,
            Compression::Gzip => 1,
            Compression::Snappy => 2,
            Compression::Lz4 => 3,
            Compression::Zstd => 4,
        };
        let attributes: i16 = codec_bits | if meta.transactional { 0x10 } else { 0 };

        out[field::BASE_OFFSET..field::LENGTH].copy_from_slice(&0i64.to_be_bytes());
        out[field::LENGTH..field::PARTITION_LEADER_EPOCH].copy_from_slice(&batch_len.to_be_bytes());
        out[field::PARTITION_LEADER_EPOCH..field::MAGIC].copy_from_slice(&0i32.to_be_bytes());
        out[field::MAGIC] = 2;
        out[field::ATTRIBUTES..field::LAST_OFFSET_DELTA].copy_from_slice(&attributes.to_be_bytes());
        out[field::LAST_OFFSET_DELTA..field::BASE_TIMESTAMP]
            .copy_from_slice(&(count_i32 - 1).to_be_bytes());
        out[field::BASE_TIMESTAMP..field::MAX_TIMESTAMP].copy_from_slice(&base_ts.to_be_bytes());
        out[field::MAX_TIMESTAMP..field::PRODUCER_ID].copy_from_slice(&max_ts.to_be_bytes());
        out[field::PRODUCER_ID..field::PRODUCER_EPOCH]
            .copy_from_slice(&meta.producer_id.to_be_bytes());
        out[field::PRODUCER_EPOCH..field::BASE_SEQUENCE]
            .copy_from_slice(&meta.producer_epoch.to_be_bytes());
        out[field::BASE_SEQUENCE..field::RECORD_COUNT]
            .copy_from_slice(&meta.base_sequence.to_be_bytes());
        out[field::RECORD_COUNT..field::HEADER_LEN].copy_from_slice(&count_i32.to_be_bytes());

        let crc = crc32c::crc32c(&out[field::CRC_FROM..]);
        out[field::CRC..field::ATTRIBUTES].copy_from_slice(&crc.to_be_bytes());

        Ok(out.freeze())
    }
}

/// Convenience one-shot wrapper around [`BatchEncoder::encode`].
///
/// # Errors
/// As [`BatchEncoder::encode`].
pub fn encode_lean(records: &[RecordInput<'_>], meta: BatchMeta) -> Result<Bytes> {
    BatchEncoder::new().encode(records, meta)
}

fn encode_lz4_block_frame(raw: &[u8], comp_buf: &mut Vec<u8>) -> Result<BytesMut> {
    if raw.len() <= LZ4_BLOCK_MAX {
        let bound = lz4::block::compress_bound(raw.len())
            .map_err(|e| Error::Codec(format!("lz4 bound: {e}")))?;
        if comp_buf.len() < bound {
            comp_buf.resize(bound, 0);
        }
        let compressed_len = lz4::block::compress_to_buffer(
            raw,
            Some(lz4::block::CompressionMode::DEFAULT),
            false,
            &mut comp_buf[..bound],
        )
        .map_err(|e| Error::Codec(format!("lz4 encode: {e}")))?;

        let (hdr, payload): (u32, &[u8]) = if compressed_len < raw.len() {
            (compressed_len as u32, &comp_buf[..compressed_len])
        } else {
            ((raw.len() as u32) | 0x8000_0000, raw)
        };
        let mut out = BytesMut::with_capacity(
            field::HEADER_LEN + LZ4_FRAME_HEADER_64K.len() + 4 + payload.len() + 4,
        );
        out.put_slice(&[0u8; field::HEADER_LEN]);
        out.extend_from_slice(&LZ4_FRAME_HEADER_64K);
        out.extend_from_slice(&hdr.to_le_bytes());
        out.extend_from_slice(payload);
        out.extend_from_slice(&0u32.to_le_bytes());
        return Ok(out);
    }

    let bound = lz4::block::compress_bound(LZ4_BLOCK_MAX)
        .map_err(|e| Error::Codec(format!("lz4 bound: {e}")))?;
    if comp_buf.len() < bound {
        comp_buf.resize(bound, 0);
    }
    let mut out =
        BytesMut::with_capacity(field::HEADER_LEN + LZ4_FRAME_HEADER_64K.len() + raw.len() + 32);
    out.put_slice(&[0u8; field::HEADER_LEN]);
    out.extend_from_slice(&LZ4_FRAME_HEADER_64K);
    for chunk in raw.chunks(LZ4_BLOCK_MAX) {
        let cbound = lz4::block::compress_bound(chunk.len())
            .map_err(|e| Error::Codec(format!("lz4 bound: {e}")))?;
        let compressed_len = lz4::block::compress_to_buffer(
            chunk,
            Some(lz4::block::CompressionMode::DEFAULT),
            false,
            &mut comp_buf[..cbound],
        )
        .map_err(|e| Error::Codec(format!("lz4 encode: {e}")))?;

        if compressed_len < chunk.len() {
            out.extend_from_slice(&(compressed_len as u32).to_le_bytes());
            out.extend_from_slice(&comp_buf[..compressed_len]);
        } else {
            let flag = (chunk.len() as u32) | 0x8000_0000;
            out.extend_from_slice(&flag.to_le_bytes());
            out.extend_from_slice(chunk);
        }
    }
    out.extend_from_slice(&0u32.to_le_bytes());
    Ok(out)
}

#[inline]
fn put_varint_i32(buf: &mut BytesMut, v: i32) {
    let mut z = ((v << 1) ^ (v >> 31)) as u32;
    while z >= 0x80 {
        buf.put_u8((z as u8) | 0x80);
        z >>= 7;
    }
    buf.put_u8(z as u8);
}

#[inline]
const fn varint_len_i32(v: i32) -> usize {
    let z = ((v << 1) ^ (v >> 31)) as u32;
    if z < (1 << 7) {
        1
    } else if z < (1 << 14) {
        2
    } else if z < (1 << 21) {
        3
    } else if z < (1 << 28) {
        4
    } else {
        5
    }
}

#[inline]
fn put_varint_i64(buf: &mut BytesMut, v: i64) {
    let mut z = ((v << 1) ^ (v >> 63)) as u64;
    while z >= 0x80 {
        buf.put_u8((z as u8) | 0x80);
        z >>= 7;
    }
    buf.put_u8(z as u8);
}

#[inline]
const fn varint_len_i64(v: i64) -> usize {
    let z = ((v << 1) ^ (v >> 63)) as u64;
    if z < (1 << 7) {
        1
    } else if z < (1 << 14) {
        2
    } else if z < (1 << 21) {
        3
    } else if z < (1 << 28) {
        4
    } else if z < (1 << 35) {
        5
    } else if z < (1 << 42) {
        6
    } else if z < (1 << 49) {
        7
    } else if z < (1 << 56) {
        8
    } else if z < (1 << 63) {
        9
    } else {
        10
    }
}

fn encode_records_into<'a, I>(
    buf: &mut BytesMut,
    records: I,
    base_ts: i64,
    expected_count: usize,
) -> Result<()>
where
    I: Iterator<Item = RecordInput<'a>>,
{
    let mut encoded = 0usize;
    for (i, r) in records.enumerate() {
        let ts_delta = r
            .timestamp
            .checked_sub(base_ts)
            .ok_or_else(|| Error::Codec("record timestamp delta overflow".to_owned()))?;
        let off_delta = i32::try_from(i)
            .map_err(|_| Error::Codec("record offset delta exceeds i32::MAX".to_owned()))?;

        let key_len_i32 = match r.key {
            Some(k) => i32::try_from(k.len())
                .map_err(|_| Error::Codec("record key exceeds i32::MAX".to_owned()))?,
            None => -1,
        };
        let val_len_i32 = match r.value {
            Some(v) => i32::try_from(v.len())
                .map_err(|_| Error::Codec("record value exceeds i32::MAX".to_owned()))?,
            None => -1,
        };
        let hdr_count_i32 = i32::try_from(r.headers.len())
            .map_err(|_| Error::Codec("header count exceeds i32::MAX".to_owned()))?;

        let add_len = |acc: usize, n: usize| -> Result<usize> {
            acc.checked_add(n)
                .ok_or_else(|| Error::Codec("record length exceeds usize::MAX".to_owned()))
        };
        let mut body_len = 1usize;
        body_len = add_len(body_len, varint_len_i64(ts_delta))?;
        body_len = add_len(body_len, varint_len_i32(off_delta))?;
        body_len = add_len(body_len, varint_len_i32(key_len_i32))?;
        body_len = add_len(body_len, r.key.map_or(0, <[u8]>::len))?;
        body_len = add_len(body_len, varint_len_i32(val_len_i32))?;
        body_len = add_len(body_len, r.value.map_or(0, <[u8]>::len))?;
        body_len = add_len(body_len, varint_len_i32(hdr_count_i32))?;

        for (hk, hv) in r.headers {
            let hk_len = i32::try_from(hk.len())
                .map_err(|_| Error::Codec("header key exceeds i32::MAX".to_owned()))?;
            let hv_len = match hv {
                Some(v) => i32::try_from(v.len())
                    .map_err(|_| Error::Codec("header value exceeds i32::MAX".to_owned()))?,
                None => -1,
            };
            body_len = add_len(body_len, varint_len_i32(hk_len))?;
            body_len = add_len(body_len, hk.len())?;
            body_len = add_len(body_len, varint_len_i32(hv_len))?;
            body_len = add_len(body_len, hv.map_or(0, <[u8]>::len))?;
        }

        let body_len_i32 = i32::try_from(body_len)
            .map_err(|_| Error::Codec("record length exceeds i32::MAX".to_owned()))?;

        put_varint_i32(buf, body_len_i32);
        buf.put_u8(0); // record attributes
        put_varint_i64(buf, ts_delta);
        put_varint_i32(buf, off_delta);
        put_varint_i32(buf, key_len_i32);
        if let Some(k) = r.key {
            buf.extend_from_slice(k);
        }
        put_varint_i32(buf, val_len_i32);
        if let Some(v) = r.value {
            buf.extend_from_slice(v);
        }
        put_varint_i32(buf, hdr_count_i32);
        for (hk, hv) in r.headers {
            put_varint_i32(buf, hk.len() as i32);
            buf.extend_from_slice(hk);
            match hv {
                Some(v) => {
                    put_varint_i32(buf, v.len() as i32);
                    buf.extend_from_slice(v);
                }
                None => put_varint_i32(buf, -1),
            }
        }
        encoded += 1;
    }
    if encoded != expected_count {
        return Err(Error::Codec(
            "record iterator yielded inconsistent length".to_owned(),
        ));
    }
    Ok(())
}

/// Apply the READ_COMMITTED rules **per batch**.
///
/// The ordinary filter works record by record because `kafka_protocol` flattens
/// batches away. Here `transactional`, `control` and `producer_id` are still
/// where the format puts them — on the batch — so an aborted transaction is
/// dropped a batch at a time instead of a record at a time.
///
/// Returns the batches to hand the caller and the offset the next fetch should
/// start from. As with the record-wise filter, the position advances past
/// records that were dropped (including compacted 0-record batches), never
/// advances past `last_stable_offset` under `ReadCommitted`, and never
/// regresses below `fetch_offset`.
#[must_use]
pub fn filter_batches(
    batches: Vec<LeanBatch>,
    aborted: &[crate::consumer::AbortedTransaction],
    last_stable_offset: i64,
    isolation: crate::IsolationLevel,
    fetch_offset: i64,
) -> (Vec<LeanBatch>, i64) {
    let read_committed = isolation == crate::IsolationLevel::ReadCommitted;

    // Zero-allocation fast path for the common case: no aborted transactions,
    // no control/empty batches, and every record lies within
    // `[fetch_offset, last_stable_offset)`.
    if aborted.is_empty() {
        let mut next_offset = fetch_offset;
        let mut all_pass = true;
        for batch in &batches {
            if batch.control || batch.records.is_empty() {
                all_pass = false;
                break;
            }
            if batch.min_offset < fetch_offset
                || (read_committed && batch.max_offset >= last_stable_offset)
            {
                all_pass = false;
                break;
            }
            next_offset = next_offset.max(batch.max_offset.saturating_add(1));
        }
        if all_pass {
            return (batches, next_offset);
        }
    }

    let mut sorted: Vec<crate::consumer::AbortedTransaction> = aborted.to_vec();
    sorted.sort_by_key(|a| a.first_offset);
    let mut pending = sorted.into_iter().peekable();
    let mut aborted_producers: std::collections::HashSet<i64> = std::collections::HashSet::new();

    let mut kept = Vec::with_capacity(batches.len());
    let mut next_offset = fetch_offset;

    for mut batch in batches {
        let Some(first) = batch.records.first().map(|r| r.offset) else {
            // Compacted 0-record magic-2 batch: still spans
            // `[base_offset ..= base_offset + last_offset_delta]`.
            if read_committed && batch.base_offset >= last_stable_offset {
                break;
            }
            while pending
                .peek()
                .is_some_and(|a| a.first_offset <= batch.base_offset)
            {
                let a = pending.next().expect("peeked");
                aborted_producers.insert(a.producer_id);
            }
            if batch.last_offset_delta >= 0 {
                let last = batch
                    .base_offset
                    .saturating_add(i64::from(batch.last_offset_delta));
                let hit_lso = read_committed && last >= last_stable_offset;
                let effective_last = if hit_lso {
                    last_stable_offset.saturating_sub(1)
                } else {
                    last
                };
                next_offset = next_offset.max(effective_last.saturating_add(1));
                if hit_lso {
                    break;
                }
            }
            continue;
        };

        // Everything at or above the LSO is withheld, and so is everything
        // after it — the broker sends them in order.
        if read_committed && first >= last_stable_offset {
            break;
        }

        while pending.peek().is_some_and(|a| a.first_offset <= first) {
            let a = pending.next().expect("peeked");
            aborted_producers.insert(a.producer_id);
        }

        let last = batch.records.last().map_or(first, |r| r.offset);
        let hit_lso = read_committed && last >= last_stable_offset;
        let effective_last = if hit_lso {
            last_stable_offset.saturating_sub(1)
        } else {
            last
        };
        next_offset = next_offset.max(effective_last.saturating_add(1));

        if batch.control {
            // The abort marker closes the range, so a later transaction from
            // the same producer is judged on its own.
            for record in &batch.records {
                if read_committed && record.offset >= last_stable_offset {
                    break;
                }
                if batch.control_type(record) == Some(CONTROL_ABORT) {
                    aborted_producers.remove(&batch.producer_id);
                }
            }
            if hit_lso {
                break;
            }
            continue;
        }

        if read_committed && batch.transactional && aborted_producers.contains(&batch.producer_id) {
            if hit_lso {
                break;
            }
            continue;
        }

        // A batch can begin before the requested offset, since the broker sends
        // whole batches. Only scan records when the batch's offset range can
        // actually cross the boundary.
        if batch.min_offset < fetch_offset {
            batch.records.retain(|r| r.offset >= fetch_offset);
        }
        if read_committed && batch.max_offset >= last_stable_offset {
            batch.records.retain(|r| r.offset < last_stable_offset);
        }
        if !batch.records.is_empty() {
            kept.push(batch);
        }
        if hit_lso {
            break;
        }
    }

    (kept, next_offset)
}

/// An abort marker. Matches `barnabas_core::consumer`.
const CONTROL_ABORT: i16 = 0;

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };

    fn encode(records: &[Record], compression: Compression) -> Bytes {
        let mut buf = bytes::BytesMut::new();
        RecordBatchEncoder::encode(
            &mut buf,
            records.iter(),
            &RecordEncodeOptions {
                version: 2,
                compression,
            },
        )
        .expect("encode");
        buf.freeze()
    }

    fn record(offset: i64, key: Option<&[u8]>, value: Option<&[u8]>) -> Record {
        Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: 7,
            producer_epoch: 0,
            timestamp_type: TimestampType::Creation,
            offset,
            sequence: offset as i32,
            timestamp: 1_000 + offset,
            key: key.map(Bytes::copy_from_slice),
            value: value.map(Bytes::copy_from_slice),
            headers: Default::default(),
        }
    }

    /// The property that matters: the same bytes, read two ways, agree.
    #[test]
    fn agrees_with_the_reference_decoder() {
        let records: Vec<Record> = (0..64)
            .map(|i| {
                record(
                    i,
                    Some(format!("k{i}").as_bytes()),
                    Some(format!("value-{i}").as_bytes()),
                )
            })
            .collect();
        let encoded = encode(&records, Compression::None);

        let reference = kafka_protocol::records::RecordBatchDecoder::decode(&mut encoded.clone())
            .expect("reference decode")
            .records;
        let lean = decode_lean(&encoded)
            .expect("lean decode")
            .expect("handled");

        let flat: Vec<_> = lean
            .iter()
            .flat_map(|batch| batch.records.iter().map(move |r| (batch, r)))
            .collect();
        assert_eq!(flat.len(), reference.len());

        for ((batch, lean), reference) in flat.iter().zip(&reference) {
            assert_eq!(lean.offset, reference.offset, "offset");
            assert_eq!(lean.timestamp, reference.timestamp, "timestamp");
            assert_eq!(batch.key(lean), reference.key, "key");
            assert_eq!(batch.value(lean), reference.value, "value");
            assert_eq!(batch.producer_id, reference.producer_id, "producer id");
        }
    }

    #[test]
    fn a_null_key_stays_null() {
        let encoded = encode(&[record(0, None, Some(b"v"))], Compression::None);
        let lean = decode_lean(&encoded).expect("decode").expect("handled");
        let batch = &lean[0];
        assert_eq!(batch.key(&batch.records[0]), None);
        assert_eq!(
            batch.value(&batch.records[0]),
            Some(Bytes::from_static(b"v"))
        );
    }

    /// Every codec round-trips, and against the reference decoder's output.
    #[test]
    fn every_compression_codec_round_trips() {
        for compression in [
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let records: Vec<Record> = (0..32)
                .map(|i| {
                    record(
                        i,
                        Some(format!("k{i}").as_bytes()),
                        Some(format!("value-{i}").as_bytes()),
                    )
                })
                .collect();
            let encoded = encode(&records, compression);

            let lean = decode_lean(&encoded)
                .unwrap_or_else(|e| panic!("{compression:?}: {e}"))
                .unwrap_or_else(|| panic!("{compression:?} was handed back"));
            let flat: Vec<_> = lean
                .iter()
                .flat_map(|b| b.records.iter().map(move |r| (b, r)))
                .collect();
            assert_eq!(flat.len(), records.len(), "{compression:?}");
            for ((batch, lean), reference) in flat.iter().zip(&records) {
                assert_eq!(lean.offset, reference.offset, "{compression:?} offset");
                assert_eq!(batch.value(lean), reference.value, "{compression:?} value");
            }
        }
    }

    /// Headers survive, and are read from the region rather than at decode time.
    #[test]
    fn headers_are_read_on_demand() {
        let mut with_headers = record(0, Some(b"k"), Some(b"v"));
        with_headers.headers.insert(
            kafka_protocol::protocol::StrBytes::from_static_str("trace"),
            Some(Bytes::from_static(b"abc")),
        );
        with_headers.headers.insert(
            kafka_protocol::protocol::StrBytes::from_static_str("empty"),
            None,
        );
        let encoded = encode(&[with_headers], Compression::None);

        let lean = decode_lean(&encoded).expect("decode").expect("handled");
        let batch = &lean[0];
        let headers = batch.headers(&batch.records[0]).expect("headers");
        assert_eq!(headers.len(), 2);
        assert_eq!(headers[0].0, Bytes::from_static(b"trace"));
        assert_eq!(headers[0].1, Some(Bytes::from_static(b"abc")));
        assert_eq!(headers[1].0, Bytes::from_static(b"empty"));
        assert_eq!(headers[1].1, None);
    }

    /// A record with no headers costs nothing and reports nothing.
    #[test]
    fn no_headers_is_empty() {
        let encoded = encode(&[record(0, None, Some(b"v"))], Compression::None);
        let lean = decode_lean(&encoded).expect("decode").expect("handled");
        let batch = &lean[0];
        assert!(batch
            .headers(&batch.records[0])
            .expect("headers")
            .is_empty());
    }

    /// A response cut off at `max_bytes` ends mid-batch. That fragment is not
    /// an error — the broker does it on purpose — and must simply be ignored.
    #[test]
    fn a_truncated_trailing_batch_is_ignored() {
        let encoded = encode(&[record(0, None, Some(b"v"))], Compression::None);
        let mut truncated = bytes::BytesMut::from(&encoded[..]);
        truncated.extend_from_slice(&encoded[..encoded.len() / 2]);
        let lean = decode_lean(&truncated.freeze())
            .expect("decode")
            .expect("handled");
        assert_eq!(
            lean.len(),
            1,
            "the whole batch is kept, the fragment is not"
        );
        assert_eq!(lean[0].records.len(), 1);
    }

    /// A corrupted body must be caught, not handed to the caller.
    #[test]
    fn a_bad_crc_is_an_error() {
        let encoded = encode(&[record(0, None, Some(b"value"))], Compression::None);
        let mut corrupt = bytes::BytesMut::from(&encoded[..]);
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xff;
        assert!(decode_lean(&corrupt.freeze()).is_err());
    }

    /// Helper: build a valid-CRC magic-2 batch with arbitrary header fields and body.
    fn craft_magic2_batch(
        base_offset: i64,
        attributes: i16,
        last_offset_delta: i32,
        base_timestamp: i64,
        record_count: i32,
        body: &[u8],
    ) -> Bytes {
        let mut buf = bytes::BytesMut::with_capacity(field::HEADER_LEN + body.len());
        buf.extend_from_slice(&base_offset.to_be_bytes());
        let batch_len = i32::try_from(field::HEADER_LEN - 12 + body.len()).unwrap();
        buf.extend_from_slice(&batch_len.to_be_bytes());
        buf.extend_from_slice(&0i32.to_be_bytes()); // partition_leader_epoch
        buf.extend_from_slice(&[2u8]); // magic = 2
        buf.extend_from_slice(&0u32.to_be_bytes()); // crc placeholder
        buf.extend_from_slice(&attributes.to_be_bytes());
        buf.extend_from_slice(&last_offset_delta.to_be_bytes());
        buf.extend_from_slice(&base_timestamp.to_be_bytes());
        buf.extend_from_slice(&base_timestamp.to_be_bytes()); // max_timestamp
        buf.extend_from_slice(&7i64.to_be_bytes()); // producer_id
        buf.extend_from_slice(&0i16.to_be_bytes()); // producer_epoch
        buf.extend_from_slice(&0i32.to_be_bytes()); // base_sequence
        buf.extend_from_slice(&record_count.to_be_bytes());
        buf.extend_from_slice(body);
        let crc = crc32c::crc32c(&buf[field::CRC_FROM..]);
        buf[field::CRC..field::CRC + 4].copy_from_slice(&crc.to_be_bytes());
        buf.freeze()
    }

    fn encode_varint_i64(mut v: i64, out: &mut Vec<u8>) {
        let mut z = ((v << 1) ^ (v >> 63)) as u64;
        loop {
            let mut b = (z & 0x7f) as u8;
            z >>= 7;
            if z != 0 {
                b |= 0x80;
            }
            out.push(b);
            if z == 0 {
                break;
            }
        }
        let _ = &mut v;
    }

    /// Regression test (#8a): a batch straddling `last_stable_offset` must NOT
    /// advance `next_offset` past `last_stable_offset`.
    #[test]
    fn filter_batches_does_not_advance_past_lso() {
        let encoded = encode(
            &[
                record(10, None, Some(b"a")),
                record(11, None, Some(b"b")),
                record(12, None, Some(b"c")),
            ],
            Compression::None,
        );
        let batches = decode_lean(&encoded).unwrap().unwrap();
        let (kept, next) =
            filter_batches(batches, &[], 11, crate::IsolationLevel::ReadCommitted, 10);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].records.len(), 1);
        assert_eq!(kept[0].records[0].offset, 10);
        assert_eq!(next, 11, "next_offset must stop at LSO");
    }

    /// Regression test (#8b): a batch ending below `fetch_offset` must never
    /// regress `next_offset` backwards.
    #[test]
    fn filter_batches_never_regresses_below_fetch_offset() {
        let encoded = encode(
            &[record(5, None, Some(b"a")), record(6, None, Some(b"b"))],
            Compression::None,
        );
        let batches = decode_lean(&encoded).unwrap().unwrap();
        let (kept, next) =
            filter_batches(batches, &[], 20, crate::IsolationLevel::ReadCommitted, 10);
        assert!(kept.is_empty());
        assert_eq!(next, 10);
    }

    /// Regression test (#23): a compacted 0-record magic-2 batch must still
    /// advance `next_offset` using `base_offset + last_offset_delta + 1`.
    #[test]
    fn compacted_empty_batch_advances_next_offset() {
        let raw = craft_magic2_batch(10, 0, 3, 1_000, 0, &[]);
        let batches = decode_lean(&raw).unwrap().unwrap();
        assert_eq!(batches.len(), 1);
        let (kept, next) =
            filter_batches(batches, &[], 20, crate::IsolationLevel::ReadCommitted, 10);
        assert!(kept.is_empty());
        assert_eq!(next, 14, "compacted empty batch must advance past delta");
    }

    /// Regression test (#12): a short pre-magic-2 batch (< 61 bytes) must return
    /// `Ok(None)` so the caller falls back, rather than breaking and stalling.
    #[test]
    fn short_pre_magic2_batch_falls_back_instead_of_stalling() {
        // 30-byte complete v1 message: base_offset(8) + len(4, =18) + crc(4) + magic(1, =1) + rest(13)
        let mut buf = bytes::BytesMut::new();
        buf.extend_from_slice(&0i64.to_be_bytes());
        buf.extend_from_slice(&18i32.to_be_bytes());
        buf.extend_from_slice(&0u32.to_be_bytes());
        buf.extend_from_slice(&[1u8]); // magic = 1
        buf.extend_from_slice(&[0u8; 13]);
        assert!(
            decode_lean(&buf.freeze()).unwrap().is_none(),
            "magic 1 batch shorter than 61 bytes must return Ok(None) for fallback"
        );
    }

    /// Regression test (#10): hostile magic-2 batches with huge record counts,
    /// negative lengths, OOB key/value/header lengths, or offset overflow must
    /// return `Err(Error::Codec)` without panicking or OOMing.
    #[test]
    fn hostile_magic2_batches_return_codec_error_without_panic_or_oom() {
        // (i) RECORD_COUNT = i32::MAX with empty body -> must not OOM
        let bomb_count = craft_magic2_batch(0, 0, 0, 0, i32::MAX, &[]);
        assert!(decode_lean(&bomb_count).is_err());

        // (ii) Negative batch length -> Err, not silent break
        let mut neg_len = bytes::BytesMut::new();
        neg_len.extend_from_slice(&0i64.to_be_bytes());
        neg_len.extend_from_slice(&(-1i32).to_be_bytes());
        neg_len.extend_from_slice(&[0u8; 64]);
        assert!(decode_lean(&neg_len.freeze()).is_err());

        // (iii) Negative record length -> Err
        let mut body = Vec::new();
        encode_varint_i64(-1, &mut body);
        let neg_rec = craft_magic2_batch(0, 0, 0, 0, 1, &body);
        assert!(decode_lean(&neg_rec).is_err());

        // (iv) key_len extending past record_end -> Err
        let mut body = Vec::new();
        let mut rec = Vec::new();
        rec.push(0); // attributes
        encode_varint_i64(0, &mut rec); // ts delta
        encode_varint_i64(0, &mut rec); // off delta
        encode_varint_i64(500, &mut rec); // key_len > rec len!
        encode_varint_i64(rec.len() as i64, &mut body);
        body.extend_from_slice(&rec);
        let oob_key = craft_magic2_batch(0, 0, 0, 0, 1, &body);
        assert!(decode_lean(&oob_key).is_err());

        // (v) base_offset + offset_delta overflow -> Err
        let mut body = Vec::new();
        let mut rec = Vec::new();
        rec.push(0);
        encode_varint_i64(0, &mut rec);
        encode_varint_i64(1, &mut rec); // offset_delta = 1
        encode_varint_i64(-1, &mut rec); // null key
        encode_varint_i64(-1, &mut rec); // null value
        encode_varint_i64(0, &mut rec); // 0 headers
        encode_varint_i64(rec.len() as i64, &mut body);
        body.extend_from_slice(&rec);
        let overflow_off = craft_magic2_batch(i64::MAX, 0, 1, 0, 1, &body);
        assert!(decode_lean(&overflow_off).is_err());

        // (vi) Hostile header_count = i32::MAX and OOB header value_len in headers()
        let mut body = Vec::new();
        let mut rec = Vec::new();
        rec.push(0);
        encode_varint_i64(0, &mut rec);
        encode_varint_i64(0, &mut rec);
        encode_varint_i64(-1, &mut rec);
        encode_varint_i64(-1, &mut rec);
        encode_varint_i64(i32::MAX as i64, &mut rec); // header_count = i32::MAX
        encode_varint_i64(rec.len() as i64, &mut body);
        body.extend_from_slice(&rec);
        let hdr_bomb = craft_magic2_batch(0, 0, 0, 0, 1, &body);
        if let Ok(Some(batches)) = decode_lean(&hdr_bomb) {
            assert!(batches[0].headers(&batches[0].records[0]).is_err());
        }

        // (vii) Header with value_len extending past header block -> must return Err, not panic
        let mut body = Vec::new();
        let mut rec = Vec::new();
        rec.push(0);
        encode_varint_i64(0, &mut rec);
        encode_varint_i64(0, &mut rec);
        encode_varint_i64(-1, &mut rec);
        encode_varint_i64(-1, &mut rec);
        encode_varint_i64(1, &mut rec); // 1 header
        encode_varint_i64(1, &mut rec); // key len = 1
        rec.push(b'k');
        encode_varint_i64(999, &mut rec); // value_len OOB!
        encode_varint_i64(rec.len() as i64, &mut body);
        body.extend_from_slice(&rec);
        let hdr_oob = craft_magic2_batch(0, 0, 0, 0, 1, &body);
        if let Ok(Some(batches)) = decode_lean(&hdr_oob) {
            assert!(batches[0].headers(&batches[0].records[0]).is_err());
        }

        // (viii) Over-range 10th varint byte (> 1) -> None
        let bad_varint = [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];
        let mut pos = 0;
        assert!(varint(&bad_varint, &mut pos).is_none());
    }

    /// Regression test (#11): raw snappy header claiming 2 GiB must be rejected
    /// before allocating, and all 4 codecs must obey `decode_lean_with_limit`.
    #[test]
    fn decompression_bombs_are_rejected_across_all_codecs() {
        // Raw snappy varint length = 0x80_00_00_00 (2 GiB) -> [0x80, 0x80, 0x80, 0x80, 0x08]
        let fake_snappy = [0x80u8, 0x80, 0x80, 0x80, 0x08];
        let raw = craft_magic2_batch(0, 2, 0, 0, 1, &fake_snappy);
        assert!(decode_lean(&raw).is_err());

        // Xerial snappy block with overflowing length (u32::MAX)
        let mut bad_xerial = Vec::from(&SNAPPY_MAGIC[..]);
        bad_xerial.extend_from_slice(&u32::MAX.to_be_bytes());
        let xerial_raw = craft_magic2_batch(0, 2, 0, 0, 1, &bad_xerial);
        assert!(decode_lean(&xerial_raw).is_err());

        // Highly compressible payload exceeding a small custom limit across all 4 codecs.
        let zeros = vec![0u8; 64 * 1024];
        let big = [record(0, None, Some(&zeros))];
        for codec in [
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let encoded = encode(&big, codec);
            assert!(
                decode_lean_with_limit(&encoded, 4096).is_err(),
                "{codec:?} exceeded limit without error"
            );
            assert!(
                decode_lean_with_limit(&encoded, 128 * 1024)
                    .unwrap()
                    .is_some(),
                "{codec:?} should succeed within limit"
            );
        }
    }

    #[test]
    fn batch_encoder_is_send() {
        fn assert_send<T: Send>() {}
        assert_send::<BatchEncoder>();
    }

    #[test]
    fn batch_encoder_matches_reference_decoder_across_all_codecs() {
        let headers_a: &[(&[u8], Option<&[u8]>)] = &[
            (b"trace", Some(b"xyz")),
            (b"empty-val", None),
            (b"zero", Some(b"")),
        ];
        let inputs = [
            RecordInput {
                key: Some(b"k0"),
                value: Some(b"hello-world-0"),
                timestamp: 10_000,
                headers: headers_a,
            },
            RecordInput {
                key: None,
                value: Some(b""),
                timestamp: 9_950, // negative timestamp delta relative to base_ts
                headers: &[],
            },
            RecordInput {
                key: Some(b""),
                value: None,
                timestamp: 10_250, // max_timestamp
                headers: &[(b"h", Some(b"1"))],
            },
        ];

        let mut enc = BatchEncoder::new();
        for transactional in [false, true] {
            for compression in [
                Compression::None,
                Compression::Gzip,
                Compression::Snappy,
                Compression::Lz4,
                Compression::Zstd,
            ] {
                let meta = BatchMeta {
                    producer_id: 42,
                    producer_epoch: 3,
                    base_sequence: 17,
                    transactional,
                    compression,
                };
                let wire = enc.encode(&inputs, meta).expect("lean encode");

                // Verify against kafka_protocol's independent reference decoder.
                let decoded =
                    kafka_protocol::records::RecordBatchDecoder::decode(&mut wire.clone())
                        .unwrap_or_else(|e| panic!("{compression:?} txn={transactional}: {e}"));
                assert_eq!(decoded.records.len(), inputs.len());
                for (i, (ref_rec, inp)) in decoded.records.iter().zip(&inputs).enumerate() {
                    assert_eq!(ref_rec.offset, i as i64);
                    assert_eq!(ref_rec.timestamp, inp.timestamp);
                    assert_eq!(ref_rec.producer_id, 42);
                    assert_eq!(ref_rec.producer_epoch, 3);
                    assert_eq!(ref_rec.sequence, 17 + i as i32);
                    assert_eq!(ref_rec.transactional, transactional);
                    assert!(!ref_rec.control);
                    assert_eq!(ref_rec.key.as_deref(), inp.key);
                    assert_eq!(ref_rec.value.as_deref(), inp.value);
                    assert_eq!(ref_rec.headers.len(), inp.headers.len());
                    for ((rk, rv), (ik, iv)) in ref_rec.headers.iter().zip(inp.headers) {
                        assert_eq!(rk.as_bytes(), *ik);
                        assert_eq!(rv.as_deref(), *iv);
                    }
                }

                // Verify against our own decode_lean fast path.
                let lean = decode_lean(&wire).expect("decode_lean").expect("magic 2");
                assert_eq!(lean.len(), 1);
                let b = &lean[0];
                assert_eq!(b.producer_id, 42);
                assert_eq!(b.transactional, transactional);
                assert!(!b.control);
                assert_eq!(b.records.len(), inputs.len());
                for (lr, inp) in b.records.iter().zip(&inputs) {
                    assert_eq!(lr.timestamp, inp.timestamp);
                    assert_eq!(b.key(lr).as_deref(), inp.key);
                    assert_eq!(b.value(lr).as_deref(), inp.value);
                    let hdrs = b.headers(lr).expect("headers");
                    assert_eq!(hdrs.len(), inp.headers.len());
                    for ((hk, hv), (ik, iv)) in hdrs.iter().zip(inp.headers) {
                        assert_eq!(hk.as_ref(), *ik);
                        assert_eq!(hv.as_deref(), *iv);
                    }
                }
            }
        }
    }

    #[test]
    fn batch_encoder_none_is_byte_identical_to_kafka_protocol() {
        let mut ref_rec = record(0, Some(b"key-0"), Some(b"val-0"));
        ref_rec.producer_id = 99;
        ref_rec.producer_epoch = 4;
        ref_rec.sequence = 123;
        ref_rec.transactional = true;
        ref_rec.timestamp = 5_000;
        let mut ref_rec2 = record(1, None, Some(b"val-1"));
        ref_rec2.producer_id = 99;
        ref_rec2.producer_epoch = 4;
        ref_rec2.sequence = 124;
        ref_rec2.transactional = true;
        ref_rec2.timestamp = 5_042;
        let expected = encode(&[ref_rec, ref_rec2], Compression::None);

        let actual = encode_lean(
            &[
                RecordInput {
                    key: Some(b"key-0"),
                    value: Some(b"val-0"),
                    timestamp: 5_000,
                    headers: &[],
                },
                RecordInput {
                    key: None,
                    value: Some(b"val-1"),
                    timestamp: 5_042,
                    headers: &[],
                },
            ],
            BatchMeta {
                producer_id: 99,
                producer_epoch: 4,
                base_sequence: 123,
                transactional: true,
                compression: Compression::None,
            },
        )
        .expect("encode_lean");

        assert_eq!(actual, expected);
    }

    #[test]
    fn batch_encoder_multi_block_compressible_and_incompressible_across_codecs() {
        // >130 KiB payload triggers multi-chunk Snappy (>32 KiB) and multi-block LZ4 (>64 KiB).
        // Mix a compressible block and an incompressible pseudo-random block to exercise both
        // compressed and raw-uncompressed LZ4 block flags.
        let compressible = vec![b'A'; 70 * 1024];
        let mut incompressible = Vec::with_capacity(70 * 1024);
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        for _ in 0..(70 * 1024) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            incompressible.push((x >> 32) as u8);
        }

        let inputs = [
            RecordInput {
                key: Some(b"comp"),
                value: Some(&compressible),
                timestamp: 100,
                headers: &[],
            },
            RecordInput {
                key: Some(b"rand"),
                value: Some(&incompressible),
                timestamp: 200,
                headers: &[],
            },
        ];

        let mut enc = BatchEncoder::new();
        for compression in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let wire = enc
                .encode(
                    &inputs,
                    BatchMeta {
                        producer_id: 1,
                        producer_epoch: 0,
                        base_sequence: i32::MAX - 1,
                        transactional: false,
                        compression,
                    },
                )
                .expect("encode multi-block");

            // Reference decoder (exercises liblz4 / flate2 / snap / zstd independently).
            let ref_dec = kafka_protocol::records::RecordBatchDecoder::decode(&mut wire.clone())
                .unwrap_or_else(|e| panic!("ref decode {compression:?}: {e}"));
            assert_eq!(ref_dec.records.len(), 2);
            assert_eq!(ref_dec.records[0].value.as_deref(), Some(&compressible[..]));
            assert_eq!(
                ref_dec.records[1].value.as_deref(),
                Some(&incompressible[..])
            );

            // Lean decoder fast path.
            let lean = decode_lean(&wire).expect("lean").expect("magic 2");
            assert_eq!(
                lean[0].value(&lean[0].records[0]).as_deref(),
                Some(&compressible[..])
            );
            assert_eq!(
                lean[0].value(&lean[0].records[1]).as_deref(),
                Some(&incompressible[..])
            );
        }
    }

    #[test]
    fn batch_encoder_rejects_empty_and_preserves_seq_wrap_header() {
        let mut enc = BatchEncoder::new();
        let meta = BatchMeta {
            producer_id: 7,
            producer_epoch: 1,
            base_sequence: i32::MAX - 1,
            transactional: false,
            compression: Compression::Lz4,
        };
        assert!(enc.encode(&[], meta).is_err());

        let inputs = [
            RecordInput {
                key: None,
                value: Some(b"a"),
                timestamp: 1,
                headers: &[],
            },
            RecordInput {
                key: None,
                value: Some(b"b"),
                timestamp: 2,
                headers: &[],
            },
            RecordInput {
                key: None,
                value: Some(b"c"),
                timestamp: 3,
                headers: &[],
            },
        ];
        let wire = enc.encode(&inputs, meta).expect("encode near i32::MAX");
        let base_seq = i32_at(&wire, field::BASE_SEQUENCE).unwrap();
        let count = i32_at(&wire, field::RECORD_COUNT).unwrap();
        assert_eq!(base_seq, i32::MAX - 1);
        assert_eq!(count, 3);
    }

    #[test]
    fn lz4_fast_path_guards_and_fallback_work() {
        // 1. Corrupted header checksum must return Err.
        let mut bad_hc = LZ4_FRAME_HEADER_64K.to_vec();
        bad_hc[6] ^= 0xff;
        bad_hc.extend_from_slice(&0u32.to_le_bytes());
        assert!(decode_lz4_fast(&bad_hc, 1024).is_err());

        // 2. Small limit (< 4096) must never panic in cap computation and must
        //    enforce the exact decompression limit on our fast LZ4 format.
        let zeros = vec![0u8; 8192];
        let wire = encode_lean(
            &[RecordInput {
                key: None,
                value: Some(&zeros),
                timestamp: 1,
                headers: &[],
            }],
            BatchMeta {
                producer_id: 1,
                producer_epoch: 0,
                base_sequence: 0,
                transactional: false,
                compression: Compression::Lz4,
            },
        )
        .expect("encode lz4");
        assert!(decode_lean_with_limit(&wire, 1024).is_err());
        assert!(decode_lean_with_limit(&wire, 16 * 1024).unwrap().is_some());

        // 3. Content-size mismatch must return Err.
        let mut bad_csize = vec![0x04, 0x22, 0x4D, 0x18, 0x68, 0x40]; // FLG: indep + has_csize
        bad_csize.extend_from_slice(&42u64.to_le_bytes()); // claims 42 bytes
        let hc = ((xxh32(&bad_csize[4..], 0) >> 8) & 0xff) as u8;
        bad_csize.push(hc);
        bad_csize.extend_from_slice(&0u32.to_le_bytes()); // 0 bytes actual
        assert!(decode_lz4_fast(&bad_csize, 1024).is_err());

        // 4. kafka-protocol's checksummed LZ4 frame falls back cleanly via Ok(None)
        //    to lz4::Decoder and still decodes identically.
        let legacy = encode(&[record(0, Some(b"k"), Some(b"v"))], Compression::Lz4);
        assert!(decode_lz4_fast(&legacy[field::HEADER_LEN..], 4096)
            .expect("no error")
            .is_none());
        let lean = decode_lean(&legacy).expect("decode").expect("magic 2");
        assert_eq!(
            lean[0].value(&lean[0].records[0]).as_deref(),
            Some(&b"v"[..])
        );
    }

    #[test]
    fn key_bytes_and_value_bytes_match_bytes_slices() {
        let wire = encode_lean(
            &[
                RecordInput {
                    key: Some(b"hello"),
                    value: Some(b"world"),
                    timestamp: 10,
                    headers: &[],
                },
                RecordInput {
                    key: None,
                    value: Some(b""),
                    timestamp: 11,
                    headers: &[],
                },
                RecordInput {
                    key: Some(b""),
                    value: None,
                    timestamp: 12,
                    headers: &[],
                },
            ],
            BatchMeta {
                producer_id: 1,
                producer_epoch: 0,
                base_sequence: 0,
                transactional: false,
                compression: Compression::None,
            },
        )
        .unwrap();
        let batches = decode_lean(&wire).unwrap().unwrap();
        let b = &batches[0];
        assert_eq!(b.key_bytes(&b.records[0]), Some(&b"hello"[..]));
        assert_eq!(b.value_bytes(&b.records[0]), Some(&b"world"[..]));
        assert_eq!(b.key_bytes(&b.records[1]), None);
        assert_eq!(b.value_bytes(&b.records[1]), Some(&b""[..]));
        assert_eq!(b.key_bytes(&b.records[2]), Some(&b""[..]));
        assert_eq!(b.value_bytes(&b.records[2]), None);
    }

    #[test]
    fn varint_fast_path_and_multibyte_boundaries_round_trip() {
        let cases: &[i64] = &[
            0,
            1,
            -1,
            63,
            -64,
            64,
            -65,
            127,
            -128,
            16_383,
            -16_384,
            i32::MAX as i64,
            i32::MIN as i64,
            i64::MAX,
            i64::MIN,
        ];
        for &v in cases {
            let mut buf = Vec::new();
            encode_varint_i64(v, &mut buf);
            let mut pos = 0;
            assert_eq!(varint(&buf, &mut pos), Some(v), "value {v}");
            assert_eq!(pos, buf.len());
        }
    }

    #[test]
    fn filter_batches_fast_path_preserves_lso_and_offsets() {
        let encoded = encode(
            &[
                record(10, Some(b"k"), Some(b"a")),
                record(11, None, Some(b"b")),
            ],
            Compression::None,
        );
        let batches = decode_lean(&encoded).unwrap().unwrap();
        let (kept, next) =
            filter_batches(batches, &[], 12, crate::IsolationLevel::ReadCommitted, 10);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].records.len(), 2);
        assert_eq!(next, 12);

        // When read_committed LSO is at 11, must NOT take fast path and must trim.
        let batches = decode_lean(&encoded).unwrap().unwrap();
        let (kept, next) =
            filter_batches(batches, &[], 11, crate::IsolationLevel::ReadCommitted, 10);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].records.len(), 1);
        assert_eq!(next, 11);

        // ReadUncommitted ignores LSO and keeps both via fast path.
        let batches = decode_lean(&encoded).unwrap().unwrap();
        let (kept, next) =
            filter_batches(batches, &[], 11, crate::IsolationLevel::ReadUncommitted, 10);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].records.len(), 2);
        assert_eq!(next, 12);
    }
}
