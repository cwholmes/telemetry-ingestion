use std::collections::{BTreeMap, HashMap};

/// Magic bytes for PulseStream Columnar Log format v1 ("PSCL" + version 1)
pub const MAGIC: &[u8; 4] = b"PSCL";
pub const FORMAT_VERSION: u8 = 1;

#[derive(Debug, Clone)]
pub struct ColumnarRecord {
    pub timestamp_ms: i64,
    pub level: String,
    pub service: String,
    pub host: String,
    pub latency_ms: u32,
    pub status_code: u16,
    pub pii_mask: u8,
    pub message: String,
}

pub struct EncodedChunk {
    pub compressed_bytes: Vec<u8>,
    pub raw_bytes: usize,
    pub compressed_size: usize,
    pub row_count: usize,
    pub index_terms: usize,
    pub min_ts: i64,
    pub max_ts: i64,
}

fn level_to_u8(level: &str) -> u8 {
    match level {
        "trace" => 0,
        "debug" => 1,
        "info" => 2,
        "warn" => 3,
        "error" => 4,
        "fatal" => 5,
        _ => 2,
    }
}

/// Columnar encoder with dictionary encoding, delta-encoded timestamps,
/// an inverted token index (for predicate pushdown / chunk skipping), and Zstd compression.
///
/// Binary layout (before Zstd compression):
/// - Magic: 4 bytes ("PSCL")
/// - Version: 1 byte (1)
/// - Row count: u32 LE
/// - Min/Max Timestamp: i64 LE, i64 LE
/// - Column 1 (Timestamps): Delta-encoded i64 LE array
/// - Column 2 (Levels): Packed u8 enum array
/// - Column 3 (Services): Dictionary table + u16 IDs
/// - Column 4 (Hosts): Dictionary table + u16 IDs
/// - Column 5 (Latencies): Packed u32 LE array
/// - Column 6 (Status Codes): Packed u16 LE array
/// - Column 7 (PII Masks): Packed u8 array
/// - Column 8 (Messages): Length-prefixed (u32 LE) UTF-8 strings
/// - Inverted Index: Term count (u32 LE) + sorted (term -> row_id bitmap/u32 postings)
pub fn encode_and_compress(records: &[ColumnarRecord], zstd_level: i32) -> Result<EncodedChunk, String> {
    let row_count = records.len();
    let mut raw_buf = Vec::with_capacity(row_count * 128);

    // Header
    raw_buf.extend_from_slice(MAGIC);
    raw_buf.push(FORMAT_VERSION);
    raw_buf.extend_from_slice(&(row_count as u32).to_le_bytes());

    let (min_ts, max_ts) = records.iter().fold((i64::MAX, i64::MIN), |(mn, mx), r| {
        (mn.min(r.timestamp_ms), mx.max(r.timestamp_ms))
    });
    let (min_ts, max_ts) = if row_count == 0 { (0, 0) } else { (min_ts, max_ts) };
    raw_buf.extend_from_slice(&min_ts.to_le_bytes());
    raw_buf.extend_from_slice(&max_ts.to_le_bytes());

    // Column 1: Delta-encoded timestamps (compresses extraordinarily well under Zstd)
    let mut prev_ts = min_ts;
    for r in records {
        let delta = r.timestamp_ms.wrapping_sub(prev_ts);
        raw_buf.extend_from_slice(&delta.to_le_bytes());
        prev_ts = r.timestamp_ms;
    }

    // Column 2: Levels (1 byte per row)
    for r in records {
        raw_buf.push(level_to_u8(&r.level));
    }

    // Column 3: Dictionary-encoded Services
    write_dict_column(&mut raw_buf, records.iter().map(|r| r.service.as_str()));

    // Column 4: Dictionary-encoded Hosts
    write_dict_column(&mut raw_buf, records.iter().map(|r| r.host.as_str()));

    // Column 5: Latencies (u32 LE)
    for r in records {
        raw_buf.extend_from_slice(&r.latency_ms.to_le_bytes());
    }

    // Column 6: Status Codes (u16 LE)
    for r in records {
        raw_buf.extend_from_slice(&r.status_code.to_le_bytes());
    }

    // Column 7: PII Bitmasks (u8)
    for r in records {
        raw_buf.push(r.pii_mask);
    }

    // Column 8: Contiguous Messages column
    for r in records {
        let bytes = r.message.as_bytes();
        raw_buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        raw_buf.extend_from_slice(bytes);
    }

    // Inverted Index (service, level, status_code, and high-signal message tokens -> row IDs)
    let mut index: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    for (idx, r) in records.iter().enumerate() {
        let row_id = idx as u32;
        index
            .entry(format!("lvl:{}", r.level))
            .or_default()
            .push(row_id);
        index
            .entry(format!("svc:{}", r.service))
            .or_default()
            .push(row_id);
        if r.status_code >= 400 {
            index
                .entry(format!("http:{}", r.status_code))
                .or_default()
                .push(row_id);
        }
        if r.pii_mask != 0 {
            index.entry("pii:redacted".to_string()).or_default().push(row_id);
        }
        // Index up to 8 meaningful tokens per message
        let mut token_budget = 8usize;
        for tok in r
            .message
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
        {
            if token_budget == 0 {
                break;
            }
            if tok.len() >= 4 && tok.len() <= 32 && tok.bytes().any(|b| b.is_ascii_alphabetic()) {
                let lower = tok.to_ascii_lowercase();
                let postings = index.entry(lower).or_default();
                if postings.last().copied() != Some(row_id) {
                    postings.push(row_id);
                }
                token_budget -= 1;
            }
        }
    }

    let index_terms = index.len();
    raw_buf.extend_from_slice(&(index_terms as u32).to_le_bytes());
    for (term, postings) in &index {
        let tb = term.as_bytes();
        raw_buf.extend_from_slice(&(tb.len() as u16).to_le_bytes());
        raw_buf.extend_from_slice(tb);
        raw_buf.extend_from_slice(&(postings.len() as u32).to_le_bytes());
        for &row_id in postings {
            raw_buf.extend_from_slice(&row_id.to_le_bytes());
        }
    }

    let raw_bytes = raw_buf.len();
    let clamped_level = zstd_level.clamp(1, 19);
    let compressed_bytes = zstd::bulk::compress(&raw_buf, clamped_level)
        .map_err(|e| format!("zstd compression failed: {e}"))?;
    let compressed_size = compressed_bytes.len();

    Ok(EncodedChunk {
        compressed_bytes,
        raw_bytes,
        compressed_size,
        row_count,
        index_terms,
        min_ts,
        max_ts,
    })
}

/// Decompress and inspect header metadata of a PSCL Zstd chunk (used in verification & diagnostics).
pub fn inspect_compressed_chunk(compressed: &[u8]) -> Result<(u32, i64, i64), String> {
    let decompressed =
        zstd::stream::decode_all(compressed).map_err(|e| format!("zstd decode failed: {e}"))?;
    if decompressed.len() < 25 || &decompressed[0..4] != MAGIC {
        return Err("invalid PSCL chunk header".to_string());
    }
    let row_count = u32::from_le_bytes(decompressed[5..9].try_into().unwrap());
    let min_ts = i64::from_le_bytes(decompressed[9..17].try_into().unwrap());
    let max_ts = i64::from_le_bytes(decompressed[17..25].try_into().unwrap());
    Ok((row_count, min_ts, max_ts))
}

fn write_dict_column<'a, I: Iterator<Item = &'a str>>(buf: &mut Vec<u8>, values: I) {
    let mut dict: HashMap<&'a str, u16> = HashMap::new();
    let mut entries: Vec<&'a str> = Vec::new();
    let mut ids: Vec<u16> = Vec::new();

    for val in values {
        let id = match dict.get(val) {
            Some(&existing) => existing,
            None => {
                let next_id = entries.len().min(u16::MAX as usize) as u16;
                dict.insert(val, next_id);
                entries.push(val);
                next_id
            }
        };
        ids.push(id);
    }

    buf.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    for entry in entries {
        let bytes = entry.as_bytes();
        buf.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
        buf.extend_from_slice(bytes);
    }
    for id in ids {
        buf.extend_from_slice(&id.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn columnar_zstd_achieves_strong_compression_and_roundtrips_header() {
        let mut records = Vec::new();
        for i in 0..250 {
            records.push(ColumnarRecord {
                timestamp_ms: 1_764_857_723_000 + (i * 15),
                level: if i % 20 == 0 { "error" } else { "info" }.to_string(),
                service: if i % 2 == 0 { "order-service" } else { "payment-gateway" }.to_string(),
                host: "sample-app-7f9d-pod1".to_string(),
                latency_ms: (12 + (i % 90)) as u32,
                status_code: if i % 20 == 0 { 502 } else { 200 },
                pii_mask: if i % 50 == 0 { 1 } else { 0 },
                message: format!(
                    "Processed order ORD-{i:06} for [REDACTED:EMAIL] in {}ms upstream=ledger",
                    12 + (i % 90)
                ),
            });
        }

        let chunk = encode_and_compress(&records, 3).expect("compression succeeds");
        assert_eq!(chunk.row_count, 250);
        assert!(chunk.index_terms > 10);
        // Columnar layout + Zstd should compress realistic structured logs by > 4x easily
        assert!(
            chunk.compressed_size * 4 < chunk.raw_bytes,
            "expected >4x compression, got {} -> {}",
            chunk.raw_bytes,
            chunk.compressed_size
        );

        let (rows, min_ts, max_ts) =
            inspect_compressed_chunk(&chunk.compressed_bytes).expect("valid header");
        assert_eq!(rows, 250);
        assert_eq!(min_ts, 1_764_857_723_000);
        assert_eq!(max_ts, 1_764_857_723_000 + (249 * 15));
    }
}
