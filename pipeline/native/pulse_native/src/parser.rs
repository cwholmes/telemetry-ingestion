use nom::{
    branch::alt,
    bytes::complete::{is_not, tag, take_until, take_while, take_while1},
    character::complete::{char, digit1, space0, space1},
    combinator::{opt, recognize},
    sequence::{delimited, pair, preceded, terminated, tuple},
    IResult,
};
use std::borrow::Cow;
use std::collections::HashMap;

/// Zero-copy representation of a parsed log entry.
/// Borrowed slices (`Cow::Borrowed`) point directly into the raw input line
/// with zero heap allocation whenever no escaping or transformation is needed.
#[derive(Debug, PartialEq)]
pub struct ParsedLogRef<'a> {
    pub format: &'static str,
    pub timestamp: Option<Cow<'a, str>>,
    pub level: &'static str,
    pub service: Cow<'a, str>,
    pub host: Cow<'a, str>,
    pub message: Cow<'a, str>,
    pub latency_ms: Option<u32>,
    pub status_code: Option<u16>,
    pub trace_id: Option<Cow<'a, str>>,
    pub fields: HashMap<Cow<'a, str>, Cow<'a, str>>,
}

/// Parse a raw log line into structured zero-copy fields.
/// Dispatch order prioritizes the fastest, most common structured formats first:
/// 1. JSON (`{...}`)
/// 2. Syslog RFC5424/3164 (`<PRI>...`)
/// 3. Quarkus / Java standard log (`YYYY-MM-DD HH:MM:SS,mmm LEVEL [logger] (thread) msg`)
/// 4. Logfmt (`key=value key2="quoted value"`)
/// 5. Unstructured fallback with fast level keyword inference
pub fn parse_line<'a>(raw: &'a str) -> ParsedLogRef<'a> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return ParsedLogRef {
            format: "empty",
            timestamp: None,
            level: "info",
            service: Cow::Borrowed("unknown"),
            host: Cow::Borrowed("unknown"),
            message: Cow::Borrowed(""),
            latency_ms: None,
            status_code: None,
            trace_id: None,
            fields: HashMap::new(),
        };
    }

    if trimmed.starts_with('{') && trimmed.ends_with('}') {
        if let Some(parsed) = parse_json(trimmed) {
            return parsed;
        }
    }

    if trimmed.starts_with('<') {
        if let Ok((_, parsed)) = parse_syslog(trimmed) {
            return parsed;
        }
    }

    if trimmed.len() >= 24 && trimmed.as_bytes()[4] == b'-' && trimmed.as_bytes()[7] == b'-' {
        if let Ok((_, parsed)) = parse_quarkus_log(trimmed) {
            return parsed;
        }
    }

    if trimmed.contains('=') {
        if let Ok((_, parsed)) = parse_logfmt(trimmed) {
            if parsed.fields.len() >= 2 {
                return parsed;
            }
        }
    }

    parse_unstructured(trimmed)
}

/// Normalize arbitrary severity strings to canonical lowercase levels.
pub fn normalize_level(raw: &str) -> &'static str {
    match raw.trim() {
        "TRACE" | "trace" | "TRCE" => "trace",
        "DEBUG" | "debug" | "DBG" | "dbg" => "debug",
        "INFO" | "info" | "INF" | "NOTICE" | "notice" => "info",
        "WARN" | "warn" | "WARNING" | "warning" | "WRN" => "warn",
        "ERROR" | "error" | "ERR" | "err" | "SEVERE" | "severe" => "error",
        "FATAL" | "fatal" | "CRIT" | "crit" | "CRITICAL" | "critical" | "ALERT" | "EMERG" => {
            "fatal"
        }
        _ => "info",
    }
}

/// Map RFC 5424/3164 syslog severity (PRI & 0x07) to canonical level.
fn syslog_severity_to_level(pri: u16) -> &'static str {
    match pri & 0x07 {
        0..=2 => "fatal",
        3 => "error",
        4 => "warn",
        5..=6 => "info",
        _ => "debug",
    }
}

/// Parse JSON structured log lines.
fn parse_json<'a>(input: &'a str) -> Option<ParsedLogRef<'a>> {
    let val: serde_json::Value = serde_json::from_str(input).ok()?;
    let obj = val.as_object()?;

    let timestamp = obj
        .get("timestamp")
        .or_else(|| obj.get("ts"))
        .or_else(|| obj.get("@timestamp"))
        .or_else(|| obj.get("time"))
        .and_then(|v| v.as_str())
        .map(|s| Cow::Owned(s.to_owned()));

    let level = obj
        .get("level")
        .or_else(|| obj.get("severity"))
        .or_else(|| obj.get("lvl"))
        .and_then(|v| v.as_str())
        .map(normalize_level)
        .unwrap_or("info");

    let service = obj
        .get("service")
        .or_else(|| obj.get("app"))
        .or_else(|| obj.get("logger"))
        .or_else(|| obj.get("component"))
        .and_then(|v| v.as_str())
        .map(|s| Cow::Owned(s.to_owned()))
        .unwrap_or(Cow::Borrowed("unknown"));

    let host = obj
        .get("host")
        .or_else(|| obj.get("hostname"))
        .or_else(|| obj.get("pod"))
        .and_then(|v| v.as_str())
        .map(|s| Cow::Owned(s.to_owned()))
        .unwrap_or(Cow::Borrowed("unknown"));

    let message = obj
        .get("message")
        .or_else(|| obj.get("msg"))
        .or_else(|| obj.get("event"))
        .and_then(|v| v.as_str())
        .map(|s| Cow::Owned(s.to_owned()))
        .unwrap_or_else(|| Cow::Borrowed(input));

    let latency_ms = obj
        .get("latency_ms")
        .or_else(|| obj.get("duration_ms"))
        .or_else(|| obj.get("latency"))
        .and_then(|v| {
            v.as_u64()
                .map(|n| n as u32)
                .or_else(|| v.as_f64().map(|f| f.round() as u32))
                .or_else(|| v.as_str().and_then(|s| s.parse::<u32>().ok()))
        });

    let status_code = obj
        .get("status")
        .or_else(|| obj.get("status_code"))
        .or_else(|| obj.get("http_status"))
        .and_then(|v| {
            v.as_u64()
                .map(|n| n as u16)
                .or_else(|| v.as_str().and_then(|s| s.parse::<u16>().ok()))
        });

    let trace_id = obj
        .get("trace_id")
        .or_else(|| obj.get("traceId"))
        .or_else(|| obj.get("request_id"))
        .and_then(|v| v.as_str())
        .map(|s| Cow::Owned(s.to_owned()));

    let mut fields = HashMap::with_capacity(obj.len());
    for (k, v) in obj {
        if matches!(
            k.as_str(),
            "message" | "msg" | "timestamp" | "ts" | "@timestamp" | "level" | "service" | "host"
        ) {
            continue;
        }
        let val_str = match v {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Null => continue,
            other => other.to_string(),
        };
        fields.insert(Cow::Owned(k.clone()), Cow::Owned(val_str));
    }

    Some(ParsedLogRef {
        format: "json",
        timestamp,
        level,
        service,
        host,
        message,
        latency_ms,
        status_code,
        trace_id,
        fields,
    })
}

/// Zero-copy `nom` parser for RFC 5424 & RFC 3164 Syslog lines:
/// Example RFC5424: `<165>1 2026-12-04T08:15:23Z prod-node-1 order-svc 4212 ID47 - Payment failed`
/// Example RFC3164: `<134>Dec  4 08:15:23 edge-gw-2 nginx[1042]: GET /api/orders 502`
fn parse_syslog<'a>(input: &'a str) -> IResult<&'a str, ParsedLogRef<'a>> {
    let (rest, pri_str) = delimited(char('<'), digit1, char('>'))(input)?;
    let pri: u16 = pri_str.parse().unwrap_or(14);
    let level = syslog_severity_to_level(pri);

    // Check RFC5424 version digit followed by space
    if let Ok((after_ver, _)) = terminated(digit1, space1::<&str, nom::error::Error<&str>>)(rest) {
        let (after_ts, ts) = is_not(" ")(after_ver)?;
        let (after_ts, _) = space1(after_ts)?;
        let (after_host, host) = is_not(" ")(after_ts)?;
        let (after_host, _) = space1(after_host)?;
        let (after_app, app) = is_not(" ")(after_host)?;
        let (after_app, _) = space1(after_app)?;
        let (after_pid, pid) = is_not(" ")(after_app)?;
        let (after_pid, _) = space1(after_pid)?;
        let (after_mid, msg_id) = is_not(" ")(after_pid)?;
        let (after_mid, _) = space0(after_mid)?;

        // Optional structured data (`-` or `[...]`)
        let (msg_raw, _) = opt(preceded(
            space0,
            alt((tag("-"), delimited(char('['), take_until("]"), char(']')))),
        ))(after_mid)?;
        let msg = msg_raw.trim();

        let mut fields = HashMap::new();
        if pid != "-" {
            fields.insert(Cow::Borrowed("pid"), Cow::Borrowed(pid));
        }
        if msg_id != "-" {
            fields.insert(Cow::Borrowed("msgid"), Cow::Borrowed(msg_id));
        }

        return Ok((
            "",
            ParsedLogRef {
                format: "syslog_5424",
                timestamp: if ts == "-" {
                    None
                } else {
                    Some(Cow::Borrowed(ts))
                },
                level,
                service: Cow::Borrowed(if app == "-" { "syslog" } else { app }),
                host: Cow::Borrowed(if host == "-" { "unknown" } else { host }),
                message: Cow::Borrowed(msg),
                latency_ms: extract_inline_u32(msg, "latency_ms="),
                status_code: extract_inline_u16(msg, "status="),
                trace_id: None,
                fields,
            },
        ));
    }

    // RFC3164: `<PRI>Mon DD HH:MM:SS HOST APP[PID]: MSG`
    let (rest, ts) = recognize(tuple((
        take_while1(|c: char| c.is_ascii_alphabetic()),
        space1,
        digit1,
        space1,
        take_while1(|c: char| c.is_ascii_digit() || c == ':'),
    )))(rest)?;
    let (rest, _) = space1(rest)?;
    let (rest, host) = is_not(" ")(rest)?;
    let (rest, _) = space1(rest)?;
    let (rest, app_part) = take_until(":")(rest)?;
    let (msg_raw, _) = preceded(char(':'), space0)(rest)?;

    let (service, pid) = match app_part.find('[') {
        Some(idx) => {
            let svc = &app_part[..idx];
            let pid_part = app_part[idx + 1..].trim_end_matches(']');
            (svc, Some(pid_part))
        }
        None => (app_part, None),
    };

    let mut fields = HashMap::new();
    if let Some(p) = pid {
        fields.insert(Cow::Borrowed("pid"), Cow::Borrowed(p));
    }

    Ok((
        "",
        ParsedLogRef {
            format: "syslog_3164",
            timestamp: Some(Cow::Borrowed(ts)),
            level,
            service: Cow::Borrowed(service),
            host: Cow::Borrowed(host),
            message: Cow::Borrowed(msg_raw),
            latency_ms: extract_inline_u32(msg_raw, "latency_ms="),
            status_code: extract_inline_u16(msg_raw, "status="),
            trace_id: None,
            fields,
        },
    ))
}

/// Zero-copy `nom` parser for standard Java / Quarkus log lines:
/// `2026-12-04 08:15:23,412 ERROR [com.pulsestream.sample.OrderResource] (executor-thread-1) Failed to process order`
fn parse_quarkus_log<'a>(input: &'a str) -> IResult<&'a str, ParsedLogRef<'a>> {
    let (rest, ts) = recognize(tuple((
        digit1,
        char('-'),
        digit1,
        char('-'),
        digit1,
        alt((char(' '), char('T'))),
        digit1,
        char(':'),
        digit1,
        char(':'),
        digit1,
        opt(pair(alt((char(','), char('.'))), digit1)),
        opt(char('Z')),
    )))(input)?;
    let (rest, _) = space1(rest)?;
    let (rest, level_str) = take_while1(|c: char| c.is_ascii_alphabetic())(rest)?;
    let (rest, _) = space1(rest)?;
    let (rest, logger) = delimited(char('['), is_not("]"), char(']'))(rest)?;
    let (rest, _) = space0(rest)?;
    let (rest, thread_opt) = opt(delimited(char('('), is_not(")"), char(')')))(rest)?;
    let (msg, _) = space0(rest)?;

    // Use short logger class name as service if no explicit service= key in message
    let short_logger = logger.rsplit('.').next().unwrap_or(logger);
    let mut fields = HashMap::new();
    fields.insert(Cow::Borrowed("logger"), Cow::Borrowed(logger));
    if let Some(thread) = thread_opt {
        fields.insert(Cow::Borrowed("thread"), Cow::Borrowed(thread));
    }

    Ok((
        "",
        ParsedLogRef {
            format: "quarkus",
            timestamp: Some(Cow::Borrowed(ts)),
            level: normalize_level(level_str),
            service: Cow::Borrowed(short_logger),
            host: Cow::Borrowed("quarkus-sample"),
            message: Cow::Borrowed(msg),
            latency_ms: extract_inline_u32(msg, "latency_ms="),
            status_code: extract_inline_u16(msg, "status="),
            trace_id: extract_inline_str(msg, "trace_id=").map(Cow::Borrowed),
            fields,
        },
    ))
}

/// Zero-copy `nom` parser for Logfmt (`key=value key2="quoted value"`).
fn parse_logfmt<'a>(input: &'a str) -> IResult<&'a str, ParsedLogRef<'a>> {
    let mut rest = input;
    let mut timestamp: Option<Cow<'a, str>> = None;
    let mut level = "info";
    let mut service: Cow<'a, str> = Cow::Borrowed("unknown");
    let mut host: Cow<'a, str> = Cow::Borrowed("unknown");
    let mut message: Option<Cow<'a, str>> = None;
    let mut latency_ms: Option<u32> = None;
    let mut status_code: Option<u16> = None;
    let mut trace_id: Option<Cow<'a, str>> = None;
    let mut fields = HashMap::new();

    while !rest.is_empty() {
        let (r, _) = space0(rest)?;
        if r.is_empty() {
            break;
        }
        let (r, key) = take_while1(|c: char| {
            c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.'
        })(r)?;
        let (r, _) = char('=')(r)?;
        let (r, value) = if r.starts_with('"') {
            delimited(char('"'), take_while(|c| c != '"'), char('"'))(r)?
        } else {
            take_while(|c: char| !c.is_whitespace())(r)?
        };
        rest = r;

        match key {
            "ts" | "timestamp" | "time" => timestamp = Some(Cow::Borrowed(value)),
            "level" | "lvl" | "severity" => level = normalize_level(value),
            "service" | "app" | "component" => service = Cow::Borrowed(value),
            "host" | "hostname" | "pod" => host = Cow::Borrowed(value),
            "msg" | "message" => message = Some(Cow::Borrowed(value)),
            "latency_ms" | "duration_ms" => latency_ms = value.parse::<u32>().ok(),
            "status" | "status_code" => status_code = value.parse::<u16>().ok(),
            "trace_id" | "traceId" => trace_id = Some(Cow::Borrowed(value)),
            _ => {
                fields.insert(Cow::Borrowed(key), Cow::Borrowed(value));
            }
        }
        fields.insert(Cow::Borrowed(key), Cow::Borrowed(value));
    }

    Ok((
        "",
        ParsedLogRef {
            format: "logfmt",
            timestamp,
            level,
            service,
            host,
            message: message.unwrap_or(Cow::Borrowed(input)),
            latency_ms,
            status_code,
            trace_id,
            fields,
        },
    ))
}

fn parse_unstructured<'a>(input: &'a str) -> ParsedLogRef<'a> {
    let level = if input.contains("FATAL") || input.contains("CRITICAL") {
        "fatal"
    } else if input.contains("ERROR") || input.contains("Exception") || input.contains(" failed") {
        "error"
    } else if input.contains("WARN") {
        "warn"
    } else if input.contains("DEBUG") {
        "debug"
    } else {
        "info"
    };

    ParsedLogRef {
        format: "raw",
        timestamp: None,
        level,
        service: Cow::Borrowed("unstructured"),
        host: Cow::Borrowed("unknown"),
        message: Cow::Borrowed(input),
        latency_ms: extract_inline_u32(input, "latency_ms="),
        status_code: extract_inline_u16(input, "status="),
        trace_id: extract_inline_str(input, "trace_id=").map(Cow::Borrowed),
        fields: HashMap::new(),
    }
}

fn extract_inline_str<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let idx = text.find(key)?;
    let after = &text[idx + key.len()..];
    let end = after
        .find(|c: char| c.is_whitespace() || c == ',' || c == ';' || c == ')')
        .unwrap_or(after.len());
    let val = &after[..end];
    if val.is_empty() {
        None
    } else {
        Some(val)
    }
}

fn extract_inline_u32(text: &str, key: &str) -> Option<u32> {
    extract_inline_str(text, key)?.parse::<u32>().ok()
}

fn extract_inline_u16(text: &str, key: &str) -> Option<u16> {
    extract_inline_str(text, key)?.parse::<u16>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_json_log() {
        let line = r#"{"timestamp":"2026-12-04T08:15:23Z","level":"ERROR","service":"checkout","host":"pod-1","message":"payment declined","latency_ms":412,"status":502,"trace_id":"tr-99"}"#;
        let parsed = parse_line(line);
        assert_eq!(parsed.format, "json");
        assert_eq!(parsed.level, "error");
        assert_eq!(parsed.service, "checkout");
        assert_eq!(parsed.latency_ms, Some(412));
        assert_eq!(parsed.status_code, Some(502));
        assert_eq!(parsed.trace_id.as_deref(), Some("tr-99"));
    }

    #[test]
    fn parses_logfmt_zero_copy() {
        let line = r#"ts=2026-12-04T08:15:23Z level=warn service=inventory host=node-2 latency_ms=280 status=429 msg="rate limit approaching""#;
        let parsed = parse_line(line);
        assert_eq!(parsed.format, "logfmt");
        assert_eq!(parsed.level, "warn");
        assert_eq!(parsed.service, "inventory");
        assert_eq!(parsed.latency_ms, Some(280));
        assert_eq!(parsed.status_code, Some(429));
        assert_eq!(parsed.message, "rate limit approaching");
        // Verify zero-copy borrowing directly from input!
        assert!(matches!(parsed.service, Cow::Borrowed(_)));
        assert!(matches!(parsed.message, Cow::Borrowed(_)));
    }

    #[test]
    fn parses_quarkus_log_zero_copy() {
        let line = "2026-12-04 08:15:23,412 ERROR [com.pulsestream.sample.OrderResource] (executor-thread-4) Timeout calling ledger latency_ms=890 status=504";
        let parsed = parse_line(line);
        assert_eq!(parsed.format, "quarkus");
        assert_eq!(parsed.level, "error");
        assert_eq!(parsed.service, "OrderResource");
        assert_eq!(parsed.latency_ms, Some(890));
        assert_eq!(parsed.status_code, Some(504));
        assert!(matches!(parsed.message, Cow::Borrowed(_)));
    }

    #[test]
    fn parses_syslog_rfc5424_zero_copy() {
        let line = "<131>1 2026-12-04T08:15:23Z worker-3 payment-gw 912 ID42 - Upstream reset latency_ms=520 status=503";
        let parsed = parse_line(line);
        assert_eq!(parsed.format, "syslog_5424");
        assert_eq!(parsed.level, "error");
        assert_eq!(parsed.service, "payment-gw");
        assert_eq!(parsed.host, "worker-3");
        assert_eq!(parsed.latency_ms, Some(520));
        assert!(matches!(parsed.message, Cow::Borrowed(_)));
    }
}
