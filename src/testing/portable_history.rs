//! Admission of complete, closed revision-1 portable replay envelopes.

use super::history::invalid;
use crate::{Result, Value, DEFAULT_CODEC};
use ring::hmac;
use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde_json::{value::RawValue, Map, Number};
use sha2::{Digest, Sha256};
use std::fmt::{self, Write};

pub(super) const SCHEMA: &str = "durable-workflow.portable.history-export";

pub(super) fn parse_json(bytes: &[u8]) -> Result<Value> {
    serde_json::from_slice::<&RawValue>(bytes)
        .and_then(|raw| parse_value(raw, 0))
        .map_err(|_| invalid("portable history contains invalid JSON or duplicate object keys"))
}

fn parse_value(raw: &RawValue, depth: usize) -> serde_json::Result<Value> {
    if depth >= 128 {
        return Err(de::Error::custom(
            "portable history JSON is nested too deeply",
        ));
    }
    let text = raw.get();
    match text.as_bytes().first() {
        Some(b'{') => serde_json::Deserializer::from_str(text).deserialize_map(UniqueObject(depth)),
        Some(b'[') => serde_json::from_str::<Vec<&RawValue>>(text)?
            .into_iter()
            .map(|item| parse_value(item, depth + 1))
            .collect::<serde_json::Result<Vec<_>>>()
            .map(Value::Array),
        _ => serde_json::from_str(text),
    }
}

struct UniqueObject(usize);

impl<'de> Visitor<'de> for UniqueObject {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object with unique keys")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut members: A) -> std::result::Result<Value, A::Error> {
        let mut fields = Map::new();
        // Decode keys before comparing them, while borrowing each original
        // value until its object members can be checked in the same way.
        while let Some((key, raw)) = members.next_entry::<String, &'de RawValue>()? {
            if fields.contains_key(&key) {
                return Err(de::Error::custom("duplicate JSON object key"));
            }
            let value = parse_value(raw, self.0 + 1).map_err(de::Error::custom)?;
            fields.insert(key, value);
        }
        Ok(Value::Object(fields))
    }
}

pub(super) fn is_candidate(value: &Value) -> bool {
    value["schema"] == SCHEMA || value.get("replay_body").is_some()
}

pub(super) fn is_tracked(body: &Value) -> bool {
    ["workflow_task_turns", "workflow_task_turn_inputs"]
        .iter()
        .any(|field| body.get(*field).is_some())
}

pub(super) fn verified_body<'a>(export: &'a Value, signing_key: Option<&str>) -> Result<&'a Value> {
    let body = verified_envelope(export, signing_key)?;
    validate_body(body)?;
    Ok(body)
}

/// The four-member framing, revision and outer integrity, without the
/// replay requirements on the body.
pub(super) fn verified_envelope<'a>(
    export: &'a Value,
    signing_key: Option<&str>,
) -> Result<&'a Value> {
    let outer = export
        .as_object()
        .filter(|outer| outer.len() == 4)
        .ok_or_else(|| invalid("portable history export requires exactly four envelope fields"))?;
    if export["schema"] != SCHEMA || export["schema_version"].as_u64() != Some(1) {
        return Err(invalid(
            "unsupported portable history export schema or revision",
        ));
    }
    let body = &export["replay_body"];
    if !body.is_object() || !export["integrity"].is_object() {
        return Err(invalid(
            "portable history export requires a replay body and integrity",
        ));
    }

    let mut canonical = String::new();
    canonical_object(&mut canonical, outer, true)?;
    if !has_checksum(&export["integrity"], &canonical) {
        let earlier: Map<String, Value> = outer
            .iter()
            .map(|(key, value)| (key.clone(), as_php_array(value)))
            .collect();
        canonical.clear();
        canonical_object(&mut canonical, &earlier, true)?;
    }
    verify_integrity(&export["integrity"], &canonical, signing_key)?;
    Ok(body)
}

fn has_checksum(integrity: &Value, canonical: &str) -> bool {
    integrity["checksum"] == format!("{:x}", Sha256::digest(canonical))
}

/// What Servers 3.0 to 3.76.0 compute the checksum over, wrongly. An empty map
/// is a list there, and so is a map with the keys "0", "1" and so on, although
/// the file shows maps.
///
/// Delete this in the first release after the one for Server 3.77.0. Then no
/// supported Server writes such files.
fn as_php_array(value: &Value) -> Value {
    match value {
        Value::Array(items) => items.iter().map(as_php_array).collect(),
        Value::Object(fields) => {
            let list: Option<Vec<Value>> = (0..fields.len())
                .map(|index| fields.get(&index.to_string()).map(as_php_array))
                .collect();
            list.map_or_else(
                || {
                    fields
                        .iter()
                        .map(|(key, value)| (key.clone(), as_php_array(value)))
                        .collect()
                },
                Value::Array,
            )
        }
        other => other.clone(),
    }
}

fn verify_integrity(integrity: &Value, canonical: &str, signing_key: Option<&str>) -> Result<()> {
    if integrity["canonicalization"] != "json-recursive-ksort-v1"
        || integrity["checksum_algorithm"] != "sha256"
        || !has_checksum(integrity, canonical)
    {
        return Err(invalid("portable history checksum verification failed"));
    }
    if !integrity["key_id"].is_null() && !nonempty_string(&integrity["key_id"]) {
        return Err(invalid("portable history signature has an invalid key ID"));
    }
    let algorithm = &integrity["signature_algorithm"];
    let signature = &integrity["signature"];
    if algorithm.is_null() && signature.is_null() {
        return if signing_key.is_none() {
            Ok(())
        } else {
            Err(invalid("portable history signature is missing"))
        };
    }
    let key = signing_key
        .filter(|key| !key.is_empty() && algorithm == "hmac-sha256")
        .ok_or_else(|| {
            invalid("portable history signature requires HMAC-SHA256 and a signing key")
        })?;
    let signature = signature
        .as_str()
        .and_then(lower_hex_signature)
        .ok_or_else(|| invalid("portable history contains an invalid HMAC-SHA256 signature"))?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, key.as_bytes());
    hmac::verify(&key, canonical.as_bytes(), &signature)
        .map_err(|_| invalid("portable history signature verification failed"))
}

fn lower_hex_signature(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|octet| matches!(octet, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    let mut decoded = [0; 32];
    for (index, octet) in decoded.iter_mut().enumerate() {
        *octet = u8::from_str_radix(&value[2 * index..2 * index + 2], 16).ok()?;
    }
    Some(decoded)
}

fn validate_body(body: &Value) -> Result<()> {
    if [
        "schema",
        "schema_version",
        "integrity",
        "workflow_task_open_turn",
    ]
    .iter()
    .any(|field| body.get(*field).is_some())
    {
        return Err(invalid(
            "portable history requires an unframed body with closed turns",
        ));
    }
    if let Some(turns) = body.get("workflow_task_turns") {
        if !turns.as_array().is_some_and(|turns| {
            turns
                .iter()
                .all(|turn| turn["history_end_sequence"].as_u64().is_some())
        }) {
            return Err(invalid("portable history requires closed workflow turns"));
        }
    }
    let workflow = &body["workflow"];
    if ["workflow_type", "instance_id", "run_id"]
        .iter()
        .any(|field| !nonempty_string(&workflow[*field]))
    {
        return Err(invalid(
            "portable history export is missing its workflow identity",
        ));
    }
    if body["history_complete"] != true
        || workflow["details_state"] == "pruned"
        || !unredacted(&body["redaction"])
    {
        return Err(invalid(
            "portable replay requires complete, unredacted history",
        ));
    }
    let payloads = &body["payloads"];
    if payloads["codec"] != DEFAULT_CODEC
        || payloads["arguments"]["available"] != true
        || payloads["arguments"]["data"].is_null()
    {
        return Err(invalid("portable replay requires recorded Avro arguments"));
    }
    let events = body["history_events"]
        .as_array()
        .filter(|events| {
            !events.is_empty()
                && workflow["last_history_sequence"].as_u64() == Some(events.len() as u64)
        })
        .ok_or_else(|| invalid("portable replay requires a complete ordered event stream"))?;
    for (index, event) in events.iter().enumerate() {
        if event["sequence"].as_u64() != Some(index as u64 + 1) || !event["payload"].is_object() {
            return Err(invalid("portable replay requires ordered event objects"));
        }
        match (event.get("type"), event.get("event_type")) {
            (Some(kind), None) | (None, Some(kind)) if nonempty_string(kind) => {}
            _ => return Err(invalid("portable replay requires one event type per event")),
        }
    }
    Ok(())
}

fn nonempty_string(value: &Value) -> bool {
    value.as_str().is_some_and(|text| !text.trim().is_empty())
}

fn unredacted(redaction: &Value) -> bool {
    redaction.is_null()
        || (redaction.is_object()
            && (redaction["applied"].is_null() || redaction["applied"] == false)
            && (redaction["paths"].is_null()
                || redaction["paths"].as_array().is_some_and(Vec::is_empty)))
}

// json-recursive-ksort-v1 sorts object keys, preserves array order, and
// uses the established PHP JSON string and floating-point representation.
fn canonical_object(out: &mut String, value: &Map<String, Value>, envelope: bool) -> Result<()> {
    let mut entries: Vec<_> = value
        .iter()
        .filter(|(key, _)| !envelope || *key != "integrity")
        .collect();
    entries.sort_unstable_by_key(|(left, _)| *left);
    out.push('{');
    for (index, (key, value)) in entries.into_iter().enumerate() {
        if index != 0 {
            out.push(',');
        }
        canonical_string(out, key);
        out.push(':');
        canonical_value(out, value)?;
    }
    out.push('}');
    Ok(())
}

fn canonical_value(out: &mut String, value: &Value) -> Result<()> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::String(text) => canonical_string(out, text),
        Value::Number(number) => canonical_number(out, number)?,
        Value::Object(object) => canonical_object(out, object, false)?,
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    out.push(',');
                }
                canonical_value(out, item)?;
            }
            out.push(']');
        }
    }
    Ok(())
}

fn canonical_string(out: &mut String, value: &str) {
    let quoted = serde_json::to_string(value).expect("strings serialize to JSON");
    for unit in quoted.encode_utf16() {
        if unit < 128 {
            out.push(char::from(unit as u8));
        } else {
            write!(out, "\\u{unit:04x}").expect("writing to a String succeeds");
        }
    }
}

fn canonical_number(out: &mut String, number: &Number) -> Result<()> {
    if let Some(integer) = number.as_i64() {
        write!(out, "{integer}").expect("writing to a String succeeds");
    } else if let Some(integer) = number.as_u64() {
        write!(out, "{integer}").expect("writing to a String succeeds");
    } else {
        let value = number
            .as_f64()
            .filter(|value| value.is_finite())
            .ok_or_else(|| invalid("portable history numbers must be finite"))?;
        let scientific = format!("{value:e}");
        let (mantissa, power) = scientific
            .split_once('e')
            .expect("scientific format has an exponent");
        let power: i32 = power.parse().expect("scientific exponent fits i32");
        if (-4..17).contains(&power) {
            push_decimal(out, &value.to_string());
        } else {
            push_decimal(out, mantissa);
            write!(out, "e{power:+}").expect("writing to a String succeeds");
        }
    }
    Ok(())
}

fn push_decimal(out: &mut String, formatted: &str) {
    out.push_str(formatted);
    if !formatted.contains('.') {
        out.push_str(".0");
    }
}

#[cfg(test)]
mod tests;
