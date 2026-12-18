//! Optional Avro JSON payloads at the HTTP boundary (server#1598).
//!
//! Binary single-object Avro stays the SDK's payload codec. A client built
//! with [`crate::ClientBuilder::avro_json`] may send a payload as
//! `{"codec":"avro-json","value":<datum>}` on a route whose Server switch is
//! advertised, and an opted-in worker may receive Avro JSON payloads. This
//! module converts one payload between the two forms over the fixed Value
//! schema, and replaces every Avro JSON payload in a Server answer with the
//! canonical binary envelope before any other SDK code reads it.
//!
//! The writer converts only the SDK's canonical frames, whose map entries are
//! in UTF-8 key order (the order of a [`std::collections::BTreeMap`] of Rust
//! strings, which the SDK's own encoder uses). It writes an exact signed
//! 64-bit `long`, a finite `double` that keeps `-0.0`, and `bytes` as the code
//! points U+0000 to U+00FF. The reader follows the Server's: JSON whitespace
//! only, duplicate names refused, an exact decimal `long`, fully qualified
//! union branches, and each map's entries written in the order its JSON
//! members arrived (server#1794). A Server projects a map in its stored
//! order, so the binary frame read from an Avro JSON answer is the stored
//! frame byte for byte, even when another SDK stored the map unsorted. Both
//! directions are checked against the Server's shared vectors
//! (`tests/fixtures/avro-json/`).

pub(crate) mod transport;

pub(crate) use transport::State;

use crate::{AvroValue, Error};
use apache_avro::types::Value as AvroDatum;
use serde_json::{json, Map, Value};
use std::collections::HashSet;

/// The Avro JSON payload codec name.
pub(crate) const CODEC: &str = "avro-json";
const BINARY_CODEC: &str = "avro";
const NAMESPACE: &str = "durable_workflow.protocol.";
/// Levels below the root Value.
const MAX_DEPTH: usize = 64;
/// Values in one payload, including the root.
const MAX_VALUES: usize = 16_384;
/// JSON nesting the reader accepts in one document. A Value at the deepest
/// level is about four JSON levels below its parent.
const MAX_JSON_NESTING: usize = 1_024;

const BRANCHES: [(&str, &str); 7] = [
    ("BooleanValue", "boolean"),
    ("LongValue", "long"),
    ("DoubleValue", "double"),
    ("BytesValue", "bytes"),
    ("StringValue", "string"),
    ("ArrayValue", "items"),
    ("MapValue", "entries"),
];

/// Why a payload is not one valid Value, named as in the Server's vectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodecError {
    InvalidDatum,
    DuplicateMapKey,
    InvalidLong,
    InvalidDouble,
    InvalidBytes,
    DepthLimit,
    ValueLimit,
    /// The binary frame is not one plain Value, or is not canonical.
    NotConvertible,
}

impl CodecError {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::InvalidDatum => "invalid_datum",
            Self::DuplicateMapKey => "duplicate_map_key",
            Self::InvalidLong => "invalid_long",
            Self::InvalidDouble => "invalid_double",
            Self::InvalidBytes => "invalid_bytes",
            Self::DepthLimit => "depth_limit",
            Self::ValueLimit => "value_limit",
            Self::NotConvertible => "not_convertible",
        }
    }
}

// Binary -> Avro JSON ------------------------------------------------------

/// The Avro JSON datum of one base64 binary Value frame.
///
/// Refuses a frame that is not one complete plain Value (a protected frame,
/// JSON, a non-finite double), a Value over the Server's depth or count
/// bounds, and a frame whose bytes differ from the canonical encoding of its
/// Value. The last rule keeps conversion lossless: the Server stores the
/// canonical frame, so a converted payload is stored with exactly the bytes
/// the binary request would have stored.
pub(crate) fn blob_to_datum(blob: &str) -> Result<Value, CodecError> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let value = crate::decode_avro_value_blob(blob).map_err(|_| CodecError::NotConvertible)?;
    let canonical = crate::encode_avro_value(&value).map_err(|_| CodecError::NotConvertible)?;
    let same = match (STANDARD.decode(blob), STANDARD.decode(&canonical.blob)) {
        (Ok(original), Ok(canonical)) => original == canonical,
        _ => false,
    };
    if !same {
        return Err(CodecError::NotConvertible);
    }
    let mut budget = Budget::default();
    datum(&value, 0, &mut budget)
}

fn datum(value: &AvroValue, depth: usize, budget: &mut Budget) -> Result<Value, CodecError> {
    spend(depth, budget)?;
    let (branch, inner) = match value {
        AvroValue::Null => return Ok(json!({"value": null})),
        AvroValue::Boolean(value) => ("BooleanValue", Value::Bool(*value)),
        AvroValue::Long(value) => ("LongValue", Value::Number((*value).into())),
        AvroValue::Double(value) => (
            "DoubleValue",
            serde_json::Number::from_f64(*value)
                .map(Value::Number)
                .ok_or(CodecError::InvalidDouble)?,
        ),
        AvroValue::Bytes(bytes) => (
            "BytesValue",
            Value::String(bytes.iter().map(|byte| char::from(*byte)).collect()),
        ),
        AvroValue::String(text) => ("StringValue", Value::String(text.clone())),
        AvroValue::Array(items) => (
            "ArrayValue",
            Value::Array(
                items
                    .iter()
                    .map(|item| datum(item, depth + 1, budget))
                    .collect::<Result<_, _>>()?,
            ),
        ),
        AvroValue::Map(entries) => {
            let mut map = Map::new();
            // BTreeMap order is byte order, which is UTF-8 key order.
            for (key, item) in entries {
                map.insert(key.clone(), datum(item, depth + 1, budget)?);
            }
            ("MapValue", Value::Object(map))
        }
    };
    let field = BRANCHES
        .iter()
        .find(|(name, _)| *name == branch)
        .map(|(_, field)| *field)
        .expect("known Value branch");
    let mut record = Map::new();
    record.insert(field.to_owned(), inner);
    let mut union = Map::new();
    union.insert(format!("{NAMESPACE}{branch}"), Value::Object(record));
    Ok(json!({"value": Value::Object(union)}))
}

/// The values one payload may still hold, and the deepest level a value was
/// found at.
struct Budget {
    values: usize,
    deepest: usize,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            values: MAX_VALUES,
            deepest: 0,
        }
    }
}

fn spend(depth: usize, budget: &mut Budget) -> Result<(), CodecError> {
    if depth > MAX_DEPTH {
        return Err(CodecError::DepthLimit);
    }
    budget.values = budget.values.checked_sub(1).ok_or(CodecError::ValueLimit)?;
    budget.deepest = budget.deepest.max(depth);
    Ok(())
}

/// The Avro JSON envelope for an exact inline `{"codec":"avro","blob":…}`
/// envelope, or `None` to keep it binary: anything else (an external
/// reference, a bare blob, a protected or non-Value frame), and an envelope
/// whose JSON text would exceed `payload_limit` bytes.
pub(crate) fn convert_envelope(envelope: &Value, payload_limit: usize) -> Option<Value> {
    let fields = envelope.as_object()?;
    if fields.len() != 2 || fields.get("codec")?.as_str()? != BINARY_CODEC {
        return None;
    }
    let datum = blob_to_datum(fields.get("blob")?.as_str()?).ok()?;
    let converted = json!({"codec": CODEC, "value": datum});
    let size = serde_json::to_vec(&converted).ok()?.len();
    (size <= payload_limit).then_some(converted)
}

// Avro JSON text -> binary --------------------------------------------------

/// Read one Avro JSON Value datum the way the Server does and return its
/// base64 frame, with each map's entries in member order.
#[cfg(test)]
pub(crate) fn datum_text_to_blob(text: &str) -> Result<String, CodecError> {
    let node = Parser::document(text).map_err(|_| CodecError::InvalidDatum)?;
    node_to_blob(&node)
}

fn node_to_blob(node: &Node<'_>) -> Result<String, CodecError> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let mut budget = Budget::default();
    let datum = read_value(node, 0, &mut budget)?;
    // The SDK encoder's ordered-map schema writes each map as its entries in
    // the datum's order, which here is JSON member order.
    let schema =
        crate::avro_value_ordered_map_encoding_schema().map_err(|_| CodecError::InvalidDatum)?;
    // Apache Avro recurses once per level to write and drop the datum, so a
    // deep one is written on a stack sized for it, as the binary encoder does
    // (sdk-rust#579). A value at level `deepest` sits inside that many arrays
    // or maps, and may be an empty one itself.
    let body = crate::avro_decode::on_stack_for_depth(
        budget.deepest + 1,
        crate::avro_decode::Direction::Encode,
        || Ok(apache_avro::to_avro_datum(schema, datum).ok()),
    )
    .ok()
    .flatten()
    .ok_or(CodecError::InvalidDatum)?;
    let mut frame = Vec::with_capacity(body.len() + 10);
    frame.extend_from_slice(&crate::AVRO_SINGLE_OBJECT_MAGIC);
    frame.extend_from_slice(&crate::AVRO_VALUE_SCHEMA_FINGERPRINT);
    frame.extend_from_slice(&body);
    Ok(STANDARD.encode(frame))
}

/// One Value datum in the encoder's ordered-map form, so each map keeps the
/// order of its JSON members instead of being re-sorted through
/// [`AvroValue::Map`].
fn read_value(node: &Node<'_>, depth: usize, budget: &mut Budget) -> Result<AvroDatum, CodecError> {
    spend(depth, budget)?;
    let union = single_member(node, "value")?;
    let (branch, record) = match &union.json {
        Json::Null => return Ok(value_record(AvroDatum::Union(0, Box::new(AvroDatum::Null)))),
        Json::Object(members) => match members.as_slice() {
            [(name, record)] => (name.as_str(), record),
            _ => return Err(CodecError::InvalidDatum),
        },
        _ => return Err(CodecError::InvalidDatum),
    };
    let (index, (branch, field)) = branch
        .strip_prefix(NAMESPACE)
        .and_then(|branch| {
            BRANCHES
                .iter()
                .enumerate()
                .find(|(_, (name, _))| *name == branch)
        })
        .ok_or(CodecError::InvalidDatum)?;
    let inner = single_member(record, field)?;
    let inner = match (*branch, &inner.json) {
        ("BooleanValue", Json::Bool(value)) => AvroDatum::Boolean(*value),
        ("BooleanValue", _) => return Err(CodecError::InvalidDatum),
        ("LongValue", Json::Bare(text)) => AvroDatum::Long(read_long(text)?),
        ("LongValue", _) => return Err(CodecError::InvalidLong),
        ("DoubleValue", Json::Bare(text)) => AvroDatum::Double(read_double(text)?),
        ("DoubleValue", _) => return Err(CodecError::InvalidDouble),
        ("BytesValue", Json::String(text)) => text
            .chars()
            .map(|character| u8::try_from(u32::from(character)))
            .collect::<Result<Vec<_>, _>>()
            .map(AvroDatum::Bytes)
            .map_err(|_| CodecError::InvalidBytes)?,
        ("BytesValue", _) => return Err(CodecError::InvalidBytes),
        ("StringValue", Json::String(text)) => AvroDatum::String(text.clone()),
        ("ArrayValue", Json::Array(items)) => AvroDatum::Array(
            items
                .iter()
                .map(|item| read_value(item, depth + 1, budget))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        ("MapValue", Json::Object(members)) => {
            let mut keys = HashSet::with_capacity(members.len());
            let mut entries = Vec::with_capacity(members.len());
            for (key, item) in members {
                if !keys.insert(key.as_str()) {
                    return Err(CodecError::DuplicateMapKey);
                }
                entries.push(AvroDatum::Record(vec![
                    ("key".to_owned(), AvroDatum::String(key.clone())),
                    ("value".to_owned(), read_value(item, depth + 1, budget)?),
                ]));
            }
            AvroDatum::Array(entries)
        }
        _ => return Err(CodecError::InvalidDatum),
    };
    // Branch 0 is null; the record branches follow in `BRANCHES` order.
    let index = u32::try_from(index + 1).expect("seven Value branches");
    Ok(value_record(AvroDatum::Union(
        index,
        Box::new(AvroDatum::Record(vec![((*field).to_owned(), inner)])),
    )))
}

/// The `Value` record around one union branch.
fn value_record(union: AvroDatum) -> AvroDatum {
    AvroDatum::Record(vec![("value".to_owned(), union)])
}

/// The only member of a record object, which must be named `name`.
fn single_member<'n, 'a>(node: &'n Node<'a>, name: &str) -> Result<&'n Node<'a>, CodecError> {
    match &node.json {
        Json::Object(members) => match members.as_slice() {
            [(key, value)] if key == name => Ok(value),
            _ => Err(CodecError::InvalidDatum),
        },
        _ => Err(CodecError::InvalidDatum),
    }
}

fn read_long(text: &str) -> Result<i64, CodecError> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    let decimal = !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && (digits == "0" || !digits.starts_with('0'));
    if !decimal {
        return Err(CodecError::InvalidLong);
    }
    text.parse::<i64>().map_err(|_| CodecError::InvalidLong)
}

fn read_double(text: &str) -> Result<f64, CodecError> {
    if !json_number(text) {
        return Err(CodecError::InvalidDouble);
    }
    text.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or(CodecError::InvalidDouble)
}

/// Whether `text` is exactly one JSON number.
fn json_number(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut index = usize::from(bytes.first() == Some(&b'-'));
    let digits = |index: &mut usize| {
        let start = *index;
        while bytes.get(*index).is_some_and(u8::is_ascii_digit) {
            *index += 1;
        }
        *index - start
    };
    let integer_start = index;
    match digits(&mut index) {
        0 => return false,
        count if count > 1 && bytes[integer_start] == b'0' => return false,
        _ => {}
    }
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        if digits(&mut index) == 0 {
            return false;
        }
    }
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        index += 1;
        if matches!(bytes.get(index), Some(b'+' | b'-')) {
            index += 1;
        }
        if digits(&mut index) == 0 {
            return false;
        }
    }
    index == bytes.len()
}

// Answers ------------------------------------------------------------------

/// Replace every Avro JSON payload in a Server answer with its canonical
/// binary envelope. Returns `None` when the answer holds none, so the
/// original bytes are read unchanged.
///
/// Only the envelopes are rewritten, in place, so every other member keeps
/// its exact JSON text. An Avro JSON envelope that is not exactly `codec` and
/// `value`, or whose value is not one Value, fails the answer with
/// `invalid_avro_json_payload`.
pub(crate) fn normalize_answer(bytes: &[u8]) -> crate::Result<Option<Vec<u8>>> {
    if !contains(bytes, CODEC.as_bytes()) {
        return Ok(None);
    }
    // Not a JSON document this reader accepts: leave it to the ordinary
    // decoder, which refuses it the same way.
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Ok(None);
    };
    let Ok(root) = Parser::document(text) else {
        return Ok(None);
    };
    let mut replacements = Vec::new();
    collect_envelopes(&root, &mut replacements)?;
    if replacements.is_empty() {
        return Ok(None);
    }
    let mut normalized = Vec::with_capacity(bytes.len());
    let mut cursor = 0;
    for (start, end, replacement) in replacements {
        normalized.extend_from_slice(&bytes[cursor..start]);
        normalized.extend_from_slice(replacement.as_bytes());
        cursor = end;
    }
    normalized.extend_from_slice(&bytes[cursor..]);
    Ok(Some(normalized))
}

/// Finds every Avro JSON envelope in document order. A document nests up to
/// `MAX_JSON_NESTING` levels, so the walk keeps its own stack rather than
/// recursing per level.
fn collect_envelopes(
    root: &Node<'_>,
    replacements: &mut Vec<(usize, usize, String)>,
) -> crate::Result<()> {
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        match &node.json {
            Json::Object(members) => {
                let envelope = members.iter().any(|(key, value)| {
                    key == "codec" && matches!(&value.json, Json::String(codec) if codec == CODEC)
                });
                if !envelope {
                    pending.extend(members.iter().rev().map(|(_, value)| value));
                    continue;
                }
                let datum = match members.as_slice() {
                    [(first, a), (second, b)] => match (first.as_str(), second.as_str()) {
                        ("codec", "value") => Some(b),
                        ("value", "codec") => Some(a),
                        _ => None,
                    },
                    _ => None,
                }
                .ok_or_else(|| invalid_answer("the envelope must have exactly codec and value"))?;
                let blob = node_to_blob(datum).map_err(|error| invalid_answer(error.code()))?;
                replacements.push((
                    node.start,
                    node.end,
                    json!({"codec": BINARY_CODEC, "blob": blob}).to_string(),
                ));
            }
            Json::Array(items) => pending.extend(items.iter().rev()),
            _ => {}
        }
    }
    Ok(())
}

fn invalid_answer(reason: &str) -> Error {
    Error::Codec(format!(
        "invalid_avro_json_payload: a Server answer carried an Avro JSON payload that is not one Value ({reason})"
    ))
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

// A small JSON reader -------------------------------------------------------

/// One JSON value with its byte span in the document. Numbers and other bare
/// tokens keep their exact text, so the datum reader can tell `7` from `7.0`
/// and report a malformed number under the member that holds it.
struct Node<'a> {
    start: usize,
    end: usize,
    json: Json<'a>,
}

enum Json<'a> {
    Null,
    Bool(bool),
    Bare(&'a str),
    String(String),
    Array(Vec<Node<'a>>),
    /// Members in document order, duplicates kept.
    Object(Vec<(String, Node<'a>)>),
}

struct Parser<'a> {
    text: &'a str,
    position: usize,
}

struct Malformed;

enum Start<'a> {
    Value(Node<'a>),
    Array(usize),
    Object(usize),
}

/// An array or object whose members are still being read.
enum Open<'a> {
    Array(usize, Vec<Node<'a>>),
    Object(usize, Vec<(String, Node<'a>)>, String),
}

impl<'a> Parser<'a> {
    /// Read one JSON document. The reader keeps its own stack, so a deeply
    /// nested Avro JSON payload cannot exhaust the thread's stack.
    fn document(text: &'a str) -> Result<Node<'a>, Malformed> {
        let mut parser = Self { text, position: 0 };
        let mut open: Vec<Open<'a>> = Vec::new();
        parser.whitespace();
        loop {
            let mut node = match parser.value_start()? {
                Start::Value(node) => node,
                Start::Array(start) => {
                    open.push(Open::Array(start, Vec::new()));
                    if open.len() > MAX_JSON_NESTING {
                        return Err(Malformed);
                    }
                    continue;
                }
                Start::Object(start) => {
                    open.push(Open::Object(start, Vec::new(), parser.key()?));
                    if open.len() > MAX_JSON_NESTING {
                        return Err(Malformed);
                    }
                    continue;
                }
            };
            // Attach the finished value to its container, closing every
            // container it completes.
            loop {
                parser.whitespace();
                let Some(container) = open.last_mut() else {
                    return if parser.position == text.len() {
                        Ok(node)
                    } else {
                        Err(Malformed)
                    };
                };
                let close = match container {
                    Open::Array(_, items) => {
                        items.push(node);
                        b']'
                    }
                    Open::Object(_, members, key) => {
                        members.push((std::mem::take(key), node));
                        b'}'
                    }
                };
                match parser.peek() {
                    Some(b',') => {
                        parser.position += 1;
                        parser.whitespace();
                        if let Some(Open::Object(_, _, key)) = open.last_mut() {
                            *key = parser.key()?;
                        }
                        break;
                    }
                    Some(byte) if byte == close => {
                        parser.position += 1;
                        node = match open.pop().expect("open container") {
                            Open::Array(start, items) => Node {
                                start,
                                end: parser.position,
                                json: Json::Array(items),
                            },
                            Open::Object(start, members, _) => Node {
                                start,
                                end: parser.position,
                                json: Json::Object(members),
                            },
                        };
                    }
                    _ => return Err(Malformed),
                }
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.position).copied()
    }

    fn whitespace(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.position += 1;
        }
    }

    fn expect(&mut self, byte: u8) -> Result<(), Malformed> {
        if self.peek() == Some(byte) {
            self.position += 1;
            Ok(())
        } else {
            Err(Malformed)
        }
    }

    /// An object member's name and its colon, before the value.
    fn key(&mut self) -> Result<String, Malformed> {
        self.whitespace();
        if self.peek() != Some(b'"') {
            return Err(Malformed);
        }
        let key = self.string()?;
        self.whitespace();
        self.expect(b':')?;
        self.whitespace();
        Ok(key)
    }

    /// A complete scalar or empty container, or the start of a container
    /// with members, read up to its first member.
    fn value_start(&mut self) -> Result<Start<'a>, Malformed> {
        let start = self.position;
        let json = match self.peek().ok_or(Malformed)? {
            open @ (b'{' | b'[') => {
                self.position += 1;
                self.whitespace();
                let (close, empty) = if open == b'{' {
                    (b'}', Json::Object(Vec::new()))
                } else {
                    (b']', Json::Array(Vec::new()))
                };
                if self.peek() != Some(close) {
                    return Ok(if open == b'{' {
                        Start::Object(start)
                    } else {
                        Start::Array(start)
                    });
                }
                self.position += 1;
                empty
            }
            b'"' => Json::String(self.string()?),
            _ => {
                let bytes = self.text.as_bytes();
                while bytes.get(self.position).is_some_and(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.')
                }) {
                    self.position += 1;
                }
                match &self.text[start..self.position] {
                    "" => return Err(Malformed),
                    "null" => Json::Null,
                    "true" => Json::Bool(true),
                    "false" => Json::Bool(false),
                    token => Json::Bare(token),
                }
            }
        };
        Ok(Start::Value(Node {
            start,
            end: self.position,
            json,
        }))
    }

    fn string(&mut self) -> Result<String, Malformed> {
        self.expect(b'"')?;
        let bytes = self.text.as_bytes();
        let mut text = String::new();
        loop {
            let run = self.position;
            while bytes
                .get(self.position)
                .is_some_and(|byte| !matches!(byte, b'"' | b'\\') && *byte >= 0x20)
            {
                self.position += 1;
            }
            text.push_str(&self.text[run..self.position]);
            match self.peek().ok_or(Malformed)? {
                b'"' => {
                    self.position += 1;
                    return Ok(text);
                }
                b'\\' => {
                    self.position += 1;
                    let escape = self.peek().ok_or(Malformed)?;
                    self.position += 1;
                    match escape {
                        b'"' => text.push('"'),
                        b'\\' => text.push('\\'),
                        b'/' => text.push('/'),
                        b'b' => text.push('\u{8}'),
                        b'f' => text.push('\u{c}'),
                        b'n' => text.push('\n'),
                        b'r' => text.push('\r'),
                        b't' => text.push('\t'),
                        b'u' => text.push(self.unicode_escape()?),
                        _ => return Err(Malformed),
                    }
                }
                // An unescaped control character.
                _ => return Err(Malformed),
            }
        }
    }

    fn hex4(&mut self) -> Result<u32, Malformed> {
        let digits = self
            .text
            .get(self.position..self.position + 4)
            .ok_or(Malformed)?;
        if !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Malformed);
        }
        self.position += 4;
        u32::from_str_radix(digits, 16).map_err(|_| Malformed)
    }

    /// The code point of a `\u` escape, joining a surrogate pair. An
    /// unpaired surrogate is malformed.
    fn unicode_escape(&mut self) -> Result<char, Malformed> {
        let first = self.hex4()?;
        let point = match first {
            0xD800..=0xDBFF => {
                if self.text.as_bytes().get(self.position..self.position + 2) != Some(b"\\u") {
                    return Err(Malformed);
                }
                self.position += 2;
                let second = self.hex4()?;
                if !(0xDC00..=0xDFFF).contains(&second) {
                    return Err(Malformed);
                }
                0x10000 + ((first - 0xD800) << 10) + (second - 0xDC00)
            }
            0xDC00..=0xDFFF => return Err(Malformed),
            point => point,
        };
        char::from_u32(point).ok_or(Malformed)
    }
}

#[cfg(test)]
mod tests;
