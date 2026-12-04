use regex::Regex;
use std::borrow::Cow;
use std::sync::OnceLock;

/// Bitmask flags describing which PII classes were detected & redacted.
pub const PII_EMAIL: u8 = 1 << 0;
pub const PII_SSN: u8 = 1 << 1;
pub const PII_CREDIT_CARD: u8 = 1 << 2;
pub const PII_BEARER_TOKEN: u8 = 1 << 3;
pub const PII_API_KEY: u8 = 1 << 4;

struct RedactionPatterns {
    bearer_jwt: Regex,
    api_key: Regex,
    email: Regex,
    ssn: Regex,
    credit_card: Regex,
}

fn patterns() -> &'static RedactionPatterns {
    static PATTERNS: OnceLock<RedactionPatterns> = OnceLock::new();
    PATTERNS.get_or_init(|| RedactionPatterns {
        // Bearer / JWT tokens (e.g. Bearer eyJhbGciOi...)
        bearer_jwt: Regex::new(
            r"(?i)\bBearer\s+[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+|\bBearer\s+[A-Za-z0-9\-_\.=]{20,}",
        )
        .expect("valid bearer regex"),
        // Common cloud/service API keys (sk_live_..., AKIA..., ghp_..., api_key=...)
        api_key: Regex::new(
            r"(?i)\b(?:sk_live_|sk_test_|pk_live_|AKIA|ghp_|xoxb-)[A-Za-z0-9_\-]{12,}|\b(?:api[_-]?key|secret[_-]?key|access[_-]?token)\s*[:=]\s*[A-Za-z0-9_\-\.]{12,}",
        )
        .expect("valid api_key regex"),
        // Standard email addresses
        email: Regex::new(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")
            .expect("valid email regex"),
        // US Social Security Numbers (XXX-XX-XXXX)
        ssn: Regex::new(r"\b\d{3}-\d{2}-\d{4}\b").expect("valid ssn regex"),
        // 13-19 digit credit card numbers (with optional dashes or spaces)
        credit_card: Regex::new(r"\b(?:\d[ -]*?){13,16}\b").expect("valid credit_card regex"),
    })
}

pub struct RedactionResult<'a> {
    pub text: Cow<'a, str>,
    pub pii_mask: u8,
    pub redaction_count: u32,
}

/// Zero-allocation-when-clean PII redactor.
///
/// Fast-path byte checks (`@`, `Bearer`, `-`, digits) skip regex execution when
/// a token class cannot possibly appear, returning `Cow::Borrowed(input)` with
/// zero heap allocation for clean log lines.
pub fn redact_pii<'a>(input: &'a str) -> RedactionResult<'a> {
    let pats = patterns();
    let mut current: Cow<'a, str> = Cow::Borrowed(input);
    let mut mask: u8 = 0;
    let mut count: u32 = 0;

    // 1. Bearer / JWT tokens
    if current.contains("Bearer") || current.contains("bearer") || current.contains("BEARER") {
        let matches = pats.bearer_jwt.find_iter(current.as_ref()).count() as u32;
        if matches > 0 {
            let replaced = pats
                .bearer_jwt
                .replace_all(current.as_ref(), "Bearer [REDACTED:TOKEN]")
                .into_owned();
            current = Cow::Owned(replaced);
            mask |= PII_BEARER_TOKEN;
            count += matches;
        }
    }

    // 2. API Keys / Secrets
    if current.contains("sk_")
        || current.contains("pk_")
        || current.contains("AKIA")
        || current.contains("ghp_")
        || current.contains("xoxb-")
        || current.contains("key")
        || current.contains("KEY")
        || current.contains("token")
        || current.contains("TOKEN")
    {
        let matches = pats.api_key.find_iter(current.as_ref()).count() as u32;
        if matches > 0 {
            let replaced = pats
                .api_key
                .replace_all(current.as_ref(), "[REDACTED:API_KEY]")
                .into_owned();
            current = Cow::Owned(replaced);
            mask |= PII_API_KEY;
            count += matches;
        }
    }

    // 3. Email addresses
    if current.as_bytes().contains(&b'@') {
        let matches = pats.email.find_iter(current.as_ref()).count() as u32;
        if matches > 0 {
            let replaced = pats
                .email
                .replace_all(current.as_ref(), "[REDACTED:EMAIL]")
                .into_owned();
            current = Cow::Owned(replaced);
            mask |= PII_EMAIL;
            count += matches;
        }
    }

    // 4. SSNs (XXX-XX-XXXX)
    if current.as_bytes().contains(&b'-') {
        let matches = pats.ssn.find_iter(current.as_ref()).count() as u32;
        if matches > 0 {
            let replaced = pats
                .ssn
                .replace_all(current.as_ref(), "[REDACTED:SSN]")
                .into_owned();
            current = Cow::Owned(replaced);
            mask |= PII_SSN;
            count += matches;
        }
    }

    // 5. Credit Card Numbers (validated with Luhn checksum to avoid redacting order/trace IDs!)
    if has_consecutive_digit_run(current.as_bytes()) {
        let mut cc_hits = 0u32;
        let replaced = pats
            .credit_card
            .replace_all(current.as_ref(), |caps: &regex::Captures| {
                let candidate = &caps[0];
                if luhn_valid(candidate) {
                    cc_hits += 1;
                    "[REDACTED:CC]".to_string()
                } else {
                    candidate.to_string()
                }
            });
        if cc_hits > 0 {
            current = Cow::Owned(replaced.into_owned());
            mask |= PII_CREDIT_CARD;
            count += cc_hits;
        }
    }

    RedactionResult {
        text: current,
        pii_mask: mask,
        redaction_count: count,
    }
}

pub fn mask_to_labels(mask: u8) -> Vec<String> {
    let mut labels = Vec::new();
    if mask & PII_EMAIL != 0 {
        labels.push("email".to_string());
    }
    if mask & PII_SSN != 0 {
        labels.push("ssn".to_string());
    }
    if mask & PII_CREDIT_CARD != 0 {
        labels.push("credit_card".to_string());
    }
    if mask & PII_BEARER_TOKEN != 0 {
        labels.push("bearer_token".to_string());
    }
    if mask & PII_API_KEY != 0 {
        labels.push("api_key".to_string());
    }
    labels
}

fn has_consecutive_digit_run(bytes: &[u8]) -> bool {
    let mut digits = 0usize;
    for &b in bytes {
        if b.is_ascii_digit() {
            digits += 1;
            if digits >= 13 {
                return true;
            }
        } else if b != b'-' && b != b' ' {
            digits = 0;
        }
    }
    false
}

/// Standard Luhn check to distinguish real PANs from arbitrary 16-digit IDs.
fn luhn_valid(s: &str) -> bool {
    let digits: Vec<u32> = s.bytes().filter_map(|b| {
        if b.is_ascii_digit() {
            Some((b - b'0') as u32)
        } else {
            None
        }
    }).collect();

    if digits.len() < 13 || digits.len() > 19 {
        return false;
    }

    let mut sum = 0u32;
    let mut double = false;
    for &d in digits.iter().rev() {
        let mut val = d;
        if double {
            val *= 2;
            if val > 9 {
                val -= 9;
            }
        }
        sum += val;
        double = !double;
    }
    sum % 10 == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_line_is_zero_allocation() {
        let clean = "Order ORD-99212 completed in 18ms status=200";
        let res = redact_pii(clean);
        assert!(matches!(res.text, Cow::Borrowed(_)));
        assert_eq!(res.pii_mask, 0);
        assert_eq!(res.redaction_count, 0);
    }

    #[test]
    fn scrubs_all_pii_types() {
        let dirty = "User alice@example.com ssn=123-45-6789 card=4532-0151-1283-0366 auth=Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjMifQ.sig123456 key=sk_live_51AbCdEfGhIjKlMnOpQr";
        let res = redact_pii(dirty);
        assert!(res.text.contains("[REDACTED:EMAIL]"));
        assert!(res.text.contains("[REDACTED:SSN]"));
        assert!(res.text.contains("[REDACTED:CC]"));
        assert!(res.text.contains("Bearer [REDACTED:TOKEN]"));
        assert!(res.text.contains("[REDACTED:API_KEY]"));
        assert!(!res.text.contains("alice@example.com"));
        assert!(!res.text.contains("123-45-6789"));
        assert!(!res.text.contains("4532-0151-1283-0366"));
        assert_eq!(res.redaction_count, 5);
        assert_eq!(
            res.pii_mask,
            PII_EMAIL | PII_SSN | PII_CREDIT_CARD | PII_BEARER_TOKEN | PII_API_KEY
        );
    }
}
