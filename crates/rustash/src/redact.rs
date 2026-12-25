//! `Upstash-Redact-Fields` parsing and redaction helpers shared across publish,
//! callbacks, messages, DLQ snapshots, and event storage.

use base64::Engine;
use serde_json::{json, Map, Value};

use crate::duration::{VResult, ValidationError};
use crate::ids;
use crate::model::{body_to_base64, body_to_text};

/// Parse `Upstash-Redact-Fields`. Accepts `body`, `header` (official QStash syntax),
/// `headers` (legacy alias), and `header[<Name>]` directives.
pub fn parse_redact_fields(input: &str) -> VResult<Value> {
    let mut result = Map::new();
    for part in input.split(',').map(|p| p.trim()).filter(|p| !p.is_empty()) {
        if part == "body" {
            result.insert("body".into(), json!(true));
            continue;
        }
        if part == "header" || part == "headers" {
            result.insert("headers".into(), json!(true));
            continue;
        }
        if part.starts_with("header[") && part.ends_with(']') && part.len() > 8 {
            let name = part[7..part.len() - 1].to_ascii_lowercase();
            let entry = result
                .entry("headerNames".to_string())
                .or_insert_with(|| Value::Array(vec![]));
            entry.as_array_mut().unwrap().push(json!(name));
            continue;
        }
        return Err(ValidationError(format!(
            "invalid Upstash-Redact-Fields directive \"{}\"",
            part
        )));
    }
    Ok(Value::Object(result))
}

fn should_redact_body(redact: Option<&Value>) -> bool {
    redact
        .and_then(|r| r.get("body"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

/// Redacted body as UTF-8 text (or `REDACTED:<sha256>` when body redaction is enabled).
pub fn redact_body_text(body: Option<&[u8]>, redact: Option<&Value>) -> Option<String> {
    if should_redact_body(redact) {
        return body.map(|b| format!("REDACTED:{}", ids::sha256_hex(b)));
    }
    body_to_text(body)
}

/// Redacted body encoded in standard base64 (or base64 of `REDACTED:<sha256>`).
pub fn redact_body_base64(body: Option<&[u8]>, redact: Option<&Value>) -> Option<String> {
    if should_redact_body(redact) {
        return body.map(|b| {
            base64::engine::general_purpose::STANDARD
                .encode(format!("REDACTED:{}", ids::sha256_hex(b)))
        });
    }
    body_to_base64(body)
}

/// Redact matching header values to `REDACTED:<sha256>`, preserving key casing and order.
pub fn redact_headers(headers: &Value, redact: Option<&Value>) -> Value {
    let Some(redact) = redact else {
        return headers.clone();
    };
    let red_all = redact
        .get("headers")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let names: Vec<String> = redact
        .get("headerNames")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    if !red_all && names.is_empty() {
        return headers.clone();
    }
    let Some(map) = headers.as_object() else {
        return headers.clone();
    };
    let mut out = Map::new();
    for (name, values) in map {
        let hit = red_all || names.iter().any(|n| n.eq_ignore_ascii_case(name));
        if hit {
            if let Some(arr) = values.as_array() {
                out.insert(
                    name.clone(),
                    Value::Array(
                        arr.iter()
                            .map(|v| {
                                let s = v.as_str().unwrap_or_default();
                                json!(format!("REDACTED:{}", ids::sha256_hex(s.as_bytes())))
                            })
                            .collect(),
                    ),
                );
            } else {
                let s = values.as_str().unwrap_or_default();
                out.insert(
                    name.clone(),
                    json!(format!("REDACTED:{}", ids::sha256_hex(s.as_bytes()))),
                );
            }
        } else {
            out.insert(name.clone(), values.clone());
        }
    }
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_header_singular_and_plural_and_named() {
        let a = parse_redact_fields("body, header, header[X-Secret]").unwrap();
        assert_eq!(a["body"], json!(true));
        assert_eq!(a["headers"], json!(true));
        assert_eq!(a["headerNames"], json!(["x-secret"]));

        let b = parse_redact_fields("headers").unwrap();
        assert_eq!(b["headers"], json!(true));

        assert!(parse_redact_fields("bogus").is_err());
    }

    #[test]
    fn redacts_body_and_named_headers() {
        let r = json!({"body": true, "headerNames": ["x-secret"]});
        let want_b = format!("REDACTED:{}", ids::sha256_hex(b"secret"));
        assert_eq!(
            redact_body_text(Some(b"secret"), Some(&r)),
            Some(want_b.clone())
        );
        assert_eq!(
            redact_body_base64(Some(b"secret"), Some(&r)),
            Some(base64::engine::general_purpose::STANDARD.encode(&want_b))
        );
        assert_eq!(redact_body_text(None, Some(&r)), None);

        let h = json!({"X-Secret": ["tok"], "X-Open": ["ok"]});
        let out = redact_headers(&h, Some(&r));
        assert_eq!(
            out["X-Secret"],
            json!([format!("REDACTED:{}", ids::sha256_hex(b"tok"))])
        );
        assert_eq!(out["X-Open"], json!(["ok"]));
    }

    #[test]
    fn redacts_all_headers_when_enabled() {
        let r = json!({"headers": true});
        let h = json!({"X-A": ["1"], "X-B": "2"});
        let out = redact_headers(&h, Some(&r));
        assert_eq!(
            out["X-A"],
            json!([format!("REDACTED:{}", ids::sha256_hex(b"1"))])
        );
        assert_eq!(
            out["X-B"],
            json!(format!("REDACTED:{}", ids::sha256_hex(b"2")))
        );
    }
}
