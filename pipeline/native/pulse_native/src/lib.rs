mod parser;
mod redactor;
mod storage;

use rustler::{Binary, Env, NifMap, NifResult, OwnedBinary};
use std::collections::HashMap;
use std::io::Write;

#[derive(NifMap)]
pub struct ParsedEvent {
    pub format: String,
    pub timestamp: Option<String>,
    pub level: String,
    pub service: String,
    pub host: String,
    pub message: String,
    pub latency_ms: Option<u32>,
    pub status_code: Option<u16>,
    pub trace_id: Option<String>,
    pub pii_mask: u8,
    pub pii_types: Vec<String>,
    pub pii_redacted_count: u32,
    pub fields: HashMap<String, String>,
}

#[derive(NifMap)]
pub struct ColumnarInput {
    pub timestamp_ms: i64,
    pub level: String,
    pub service: String,
    pub host: String,
    pub latency_ms: u32,
    pub status_code: u16,
    pub pii_mask: u8,
    pub message: String,
}

#[derive(NifMap)]
pub struct CompressedChunkResult<'a> {
    pub payload: Binary<'a>,
    pub raw_bytes: usize,
    pub compressed_bytes: usize,
    pub compression_ratio: f64,
    pub row_count: usize,
    pub index_terms: usize,
    pub min_ts: i64,
    pub max_ts: i64,
}

fn parse_and_redact_one(raw: &str) -> ParsedEvent {
    let parsed = parser::parse_line(raw);
    let redacted = redactor::redact_pii(parsed.message.as_ref());

    // Also scrub any PII that may have leaked into structured field values
    let mut total_mask = redacted.pii_mask;
    let mut total_count = redacted.redaction_count;
    let mut clean_fields = HashMap::with_capacity(parsed.fields.len());

    for (k, v) in parsed.fields {
        let field_redacted = redactor::redact_pii(v.as_ref());
        total_mask |= field_redacted.pii_mask;
        total_count += field_redacted.redaction_count;
        clean_fields.insert(k.into_owned(), field_redacted.text.into_owned());
    }

    ParsedEvent {
        format: parsed.format.to_string(),
        timestamp: parsed.timestamp.map(|c| c.into_owned()),
        level: parsed.level.to_string(),
        service: parsed.service.into_owned(),
        host: parsed.host.into_owned(),
        message: redacted.text.into_owned(),
        latency_ms: parsed.latency_ms,
        status_code: parsed.status_code,
        trace_id: parsed.trace_id.map(|c| c.into_owned()),
        pii_mask: total_mask,
        pii_types: redactor::mask_to_labels(total_mask),
        pii_redacted_count: total_count,
        fields: clean_fields,
    }
}

/// Parses a batch of raw log lines using zero-copy `nom` combinators and scrubs
/// sensitive PII tokens using `Cow<'_, str>` (zero allocation for clean lines).
///
/// Runs on BEAM **Dirty CPU** schedulers (`schedule = "DirtyCpu"`) so large
/// regex/parsing batches never block the BEAM's preemptive normal schedulers
/// (which must remain responsive for socket I/O, LiveView diffs, and cluster heartbeats).
#[rustler::nif(schedule = "DirtyCpu")]
fn parse_and_redact_batch(lines: Vec<String>) -> Vec<ParsedEvent> {
    lines.iter().map(|raw| parse_and_redact_one(raw)).collect()
}

/// Single-line parse & redact helper (also scheduled on DirtyCpu for safety against
/// adversarial/oversized log lines).
#[rustler::nif(schedule = "DirtyCpu")]
fn parse_and_redact_line(line: String) -> ParsedEvent {
    parse_and_redact_one(&line)
}

/// Converts a batch of parsed events into a columnar binary block (`PSCL` format)
/// with dictionary encoding, delta-encoded timestamps, and an inverted token index,
/// then compresses the block with Zstd on a BEAM **Dirty CPU** scheduler.
///
/// The compressed payload is handed back to the BEAM via `OwnedBinary` as a
/// ref-counted binary, avoiding unnecessary copying across processes.
#[rustler::nif(schedule = "DirtyCpu")]
fn compress_columnar_batch<'a>(
    env: Env<'a>,
    records: Vec<ColumnarInput>,
    zstd_level: i32,
) -> NifResult<CompressedChunkResult<'a>> {
    let columnar_records: Vec<storage::ColumnarRecord> = records
        .into_iter()
        .map(|r| storage::ColumnarRecord {
            timestamp_ms: r.timestamp_ms,
            level: r.level,
            service: r.service,
            host: r.host,
            latency_ms: r.latency_ms,
            status_code: r.status_code,
            pii_mask: r.pii_mask,
            message: r.message,
        })
        .collect();

    let chunk = storage::encode_and_compress(&columnar_records, zstd_level)
        .map_err(|msg| rustler::Error::Term(Box::new(msg)))?;

    let mut owned = OwnedBinary::new(chunk.compressed_size)
        .ok_or_else(|| rustler::Error::Term(Box::new("failed to allocate BEAM binary")))?;
    owned
        .as_mut_slice()
        .write_all(&chunk.compressed_bytes)
        .map_err(|e| rustler::Error::Term(Box::new(e.to_string())))?;

    let compression_ratio = if chunk.compressed_size > 0 {
        chunk.raw_bytes as f64 / chunk.compressed_size as f64
    } else {
        1.0
    };

    Ok(CompressedChunkResult {
        payload: owned.release(env),
        raw_bytes: chunk.raw_bytes,
        compressed_bytes: chunk.compressed_size,
        compression_ratio,
        row_count: chunk.row_count,
        index_terms: chunk.index_terms,
        min_ts: chunk.min_ts,
        max_ts: chunk.max_ts,
    })
}

/// Inspects a compressed PSCL Zstd chunk header (row_count, min_ts, max_ts).
#[rustler::nif(schedule = "DirtyCpu")]
fn inspect_chunk_header(payload: Binary) -> NifResult<(u32, i64, i64)> {
    storage::inspect_compressed_chunk(payload.as_slice())
        .map_err(|msg| rustler::Error::Term(Box::new(msg)))
}

rustler::init!("Elixir.PulseStream.Native");
