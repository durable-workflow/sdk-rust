use super::transport::{self, route, Route};
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use sha2::{Digest, Sha256};

const VECTORS: &str = include_str!("../../tests/fixtures/avro-json/avro-json-value-v1.json");
const VECTORS_V2: &str = include_str!("../../tests/fixtures/avro-json/avro-json-value-v2.json");
const POST: reqwest::Method = reqwest::Method::POST;

fn vectors() -> Value {
    serde_json::from_str(VECTORS).unwrap()
}

fn vectors_v2() -> Value {
    serde_json::from_str(VECTORS_V2).unwrap()
}

fn blob(value: &AvroValue) -> String {
    crate::encode_avro_value(value).unwrap().blob
}

fn envelope(value: &AvroValue) -> Value {
    json!({"codec": "avro", "blob": blob(value)})
}

fn datum_text(value: &AvroValue) -> String {
    blob_to_datum(&blob(value)).unwrap().to_string()
}

fn check_pinned(text: &str, sha256: &str, version: u64, valid: usize) {
    assert_eq!(format!("{:x}", Sha256::digest(text.as_bytes())), sha256);
    let vectors: Value = serde_json::from_str(text).unwrap();
    assert_eq!(
        vectors["fixture_schema"],
        format!("durable-workflow.server-parity-avro-json-value/v{version}")
    );
    assert_eq!(
        vectors["protocol"],
        json!({"codec": "avro", "fingerprint": crate::AVRO_VALUE_SCHEMA_FINGERPRINT_HEX})
    );
    assert_eq!(vectors["valid"].as_array().unwrap().len(), valid);
    assert_eq!(vectors["invalid"].as_array().unwrap().len(), 40);
}

#[test]
fn the_vectors_are_the_pinned_server_files() {
    check_pinned(
        VECTORS,
        "4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f",
        1,
        26,
    );
    check_pinned(
        VECTORS_V2,
        "974c20d169f5c5927df2ef8f7da0d8cb62e35c403a589b6d3329d467e5361626",
        2,
        28,
    );
}

/// Checks one valid vector's binary-to-JSON direction: a canonical frame
/// writes Avro JSON that reads back as the same frame, and any other frame
/// stays binary while its Avro JSON reads as the same value. Returns whether
/// the frame was canonical.
fn check_binary_to_json(id: &str, text: &str, wire: &str) -> bool {
    let decoded = crate::decode_avro_value_blob(wire).unwrap();
    let from_json = crate::decode_avro_value_blob(&datum_text_to_blob(text).unwrap()).unwrap();
    assert_eq!(from_json, decoded, "{id}: JSON and binary are one value");
    if blob(&decoded) != wire {
        assert_eq!(
            blob_to_datum(wire),
            Err(CodecError::NotConvertible),
            "{id}: a frame that is not canonical stays binary"
        );
        return false;
    }
    let written = blob_to_datum(wire).unwrap_or_else(|error| panic!("{id}: {error:?}"));
    assert_eq!(
        datum_text_to_blob(&written.to_string()).as_deref(),
        Ok(wire),
        "{id}: binary to JSON and back"
    );
    true
}

#[test]
fn every_valid_v2_vector_converts_both_ways() {
    let vectors = vectors_v2();
    let mut kept_binary = Vec::new();
    for vector in vectors["valid"].as_array().unwrap() {
        let id = vector["id"].as_str().unwrap();
        let text = vector["avro_json"].as_str().unwrap();
        let wire = vector["wire_base64"].as_str().unwrap();
        assert_eq!(
            datum_text_to_blob(text).as_deref(),
            Ok(wire),
            "{id}: JSON to binary in member order"
        );
        if !check_binary_to_json(id, text, wire) {
            kept_binary.push(id);
        }
    }
    // The SDK's maps are BTreeMaps, so it never writes these member-order
    // frames itself; it reads them byte for byte.
    assert_eq!(
        kept_binary,
        ["nested-map-reversed", "map-member-order-kept"]
    );
}

#[test]
fn every_valid_v1_vector_reads_as_the_same_value() {
    let v2 = vectors_v2();
    let v2_wire = |id: &str| {
        v2["valid"]
            .as_array()
            .unwrap()
            .iter()
            .find(|vector| vector["id"] == id)
            .map(|vector| vector["wire_base64"].as_str().unwrap().to_owned())
            .unwrap()
    };
    for vector in vectors()["valid"].as_array().unwrap() {
        let id = vector["id"].as_str().unwrap();
        let text = vector["avro_json"].as_str().unwrap();
        let wire = vector["wire_base64"].as_str().unwrap();
        let read = datum_text_to_blob(text).unwrap();
        if id == "nested-map-reversed" {
            // v1 pinned the sorted frame for reversed members. Read in member
            // order, they give v2's frame, which is the same value.
            assert_ne!(read, wire, "{id}");
            assert_eq!(read, v2_wire(id), "{id}");
            assert_eq!(
                crate::decode_avro_value_blob(&read).unwrap(),
                crate::decode_avro_value_blob(wire).unwrap(),
                "{id}"
            );
        } else {
            assert_eq!(read, wire, "{id}: JSON to binary");
        }
        assert!(
            check_binary_to_json(id, text, wire),
            "{id}: v1 frames are canonical"
        );
    }
}

#[test]
fn every_invalid_vector_is_refused_with_the_server_error() {
    for vectors in [vectors(), vectors_v2()] {
        for vector in vectors["invalid"].as_array().unwrap() {
            let id = vector["id"].as_str().unwrap();
            let text = vector["avro_json"].as_str().unwrap();
            let error = datum_text_to_blob(text).expect_err(id);
            assert_eq!(error.code(), vector["error"].as_str().unwrap(), "{id}");
        }
    }
}

#[test]
fn binary_to_json_keeps_exact_numbers_bytes_and_utf8_key_order() {
    assert_eq!(
        datum_text(&AvroValue::Long(i64::MIN)),
        r#"{"value":{"durable_workflow.protocol.LongValue":{"long":-9223372036854775808}}}"#
    );
    assert_eq!(
        datum_text(&AvroValue::Long(9_007_199_254_740_993)),
        r#"{"value":{"durable_workflow.protocol.LongValue":{"long":9007199254740993}}}"#
    );
    assert_eq!(
        datum_text(&AvroValue::Double(-0.0)),
        r#"{"value":{"durable_workflow.protocol.DoubleValue":{"double":-0.0}}}"#
    );
    assert_eq!(
        datum_text(&AvroValue::Double(0.1)),
        r#"{"value":{"durable_workflow.protocol.DoubleValue":{"double":0.1}}}"#
    );
    assert_eq!(
        datum_text(&AvroValue::Bytes(vec![0x00, 0xff])),
        "{\"value\":{\"durable_workflow.protocol.BytesValue\":{\"bytes\":\"\\u0000\u{ff}\"}}}"
    );
    // UTF-8 byte order: "Z" < "a" < "é" < U+FFFF < U+10000. UTF-16 code
    // unit order would put U+10000 before U+FFFF.
    let keys = ["\u{10000}", "\u{ffff}", "é", "a", "Z"];
    let map = AvroValue::Map(
        keys.iter()
            .map(|key| ((*key).to_owned(), AvroValue::Null))
            .collect(),
    );
    let text = datum_text(&map);
    let positions: Vec<usize> = ["\"Z\"", "\"a\"", "\"é\"", "\"\u{ffff}\"", "\"\u{10000}\""]
        .iter()
        .map(|key| text.find(key).unwrap())
        .collect();
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]), "{text}");
    for value in [
        AvroValue::Double(-0.0),
        AvroValue::Double(f64::MIN_POSITIVE),
        AvroValue::Double(1e300),
        AvroValue::Long(i64::MAX),
        AvroValue::Bytes((0..=255).collect()),
        map,
    ] {
        assert_eq!(datum_text_to_blob(&datum_text(&value)), Ok(blob(&value)));
    }
}

/// A map frame whose entries are written "b" then "a": a valid Value whose
/// canonical frame differs.
fn unsorted_map_frame() -> String {
    let mut bytes = vec![0xc3, 0x01];
    bytes.extend_from_slice(&crate::AVRO_VALUE_SCHEMA_FINGERPRINT);
    // Union branch 7 (MapValue), one block of two entries, each a null Value.
    bytes.extend_from_slice(&[0x0e, 0x04, 0x02, b'b', 0x00, 0x02, b'a', 0x00, 0x00]);
    STANDARD.encode(bytes)
}

#[test]
fn only_a_canonical_plain_value_frame_converts() {
    let unsorted = unsorted_map_frame();
    assert!(crate::decode_avro_value_blob(&unsorted).is_ok());
    assert_eq!(blob_to_datum(&unsorted), Err(CodecError::NotConvertible));
    assert_eq!(
        blob_to_datum(&STANDARD.encode(br#"{"plain":"json"}"#)),
        Err(CodecError::NotConvertible)
    );
    let mut protected = crate::client_payload::PROTECTED_VALUE_V1_HEADER.to_vec();
    protected.extend_from_slice(&[0; 40]);
    assert_eq!(
        blob_to_datum(&STANDARD.encode(protected)),
        Err(CodecError::NotConvertible)
    );
    assert_eq!(
        blob_to_datum("not base64!"),
        Err(CodecError::NotConvertible)
    );
}

fn nested_arrays(levels: usize) -> AvroValue {
    (0..levels).fold(AvroValue::Null, |value, _| AvroValue::Array(vec![value]))
}

/// Converting a value at the Server's depth bound either way fits Tokio's
/// 2 MiB worker stack, since the binary codec writes deep values on a stack
/// sized for them (sdk-rust#579).
fn on_a_two_mebibyte_stack(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(test)
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn the_server_depth_and_count_bounds_apply_both_ways() {
    on_a_two_mebibyte_stack(depth_and_count_bounds);
}

fn depth_and_count_bounds() {
    assert!(blob_to_datum(&blob(&nested_arrays(64))).is_ok());
    assert_eq!(
        blob_to_datum(&blob(&nested_arrays(65))),
        Err(CodecError::DepthLimit)
    );
    let mut deep = r#"{"value":null}"#.to_owned();
    for _ in 0..65 {
        deep = format!(
            r#"{{"value":{{"durable_workflow.protocol.ArrayValue":{{"items":[{deep}]}}}}}}"#
        );
    }
    assert_eq!(datum_text_to_blob(&deep), Err(CodecError::DepthLimit));
    // The deepest datum the reader takes is written as the binary encoder
    // writes it.
    let deepest = deep
        .strip_prefix(r#"{"value":{"durable_workflow.protocol.ArrayValue":{"items":["#)
        .and_then(|deep| deep.strip_suffix("]}}}"))
        .unwrap();
    assert_eq!(datum_text_to_blob(deepest), Ok(blob(&nested_arrays(64))));

    let wide = |count: usize| AvroValue::Array(vec![AvroValue::Null; count]);
    assert!(blob_to_datum(&blob(&wide(MAX_VALUES - 1))).is_ok());
    assert_eq!(
        blob_to_datum(&blob(&wide(MAX_VALUES))),
        Err(CodecError::ValueLimit)
    );
    let text = format!(
        r#"{{"value":{{"durable_workflow.protocol.ArrayValue":{{"items":[{}]}}}}}}"#,
        vec![r#"{"value":null}"#; MAX_VALUES].join(",")
    );
    assert_eq!(datum_text_to_blob(&text), Err(CodecError::ValueLimit));
}

#[test]
fn convert_envelope_takes_only_an_exact_inline_envelope_within_the_limit() {
    let value = AvroValue::String("hello".into());
    let converted = convert_envelope(&envelope(&value), 1024).unwrap();
    assert_eq!(converted["codec"], "avro-json");
    assert_eq!(
        converted["value"],
        json!({"value":{"durable_workflow.protocol.StringValue":{"string":"hello"}}})
    );
    let size = serde_json::to_vec(&converted).unwrap().len();
    assert!(convert_envelope(&envelope(&value), size).is_some());
    assert!(convert_envelope(&envelope(&value), size - 1).is_none());

    let mut extra = envelope(&value);
    extra["payload_codec"] = json!("avro");
    let external = json!({"codec":"avro","external_payload":{"reference_id":"ep_1"}});
    for kept in [
        extra,
        external,
        json!(blob(&value)),
        json!({"codec":"json","blob":blob(&value)}),
        json!({"codec":"avro","blob":unsorted_map_frame()}),
        Value::Null,
    ] {
        assert_eq!(convert_envelope(&kept, usize::MAX), None, "{kept}");
    }
}

#[test]
fn an_answer_without_avro_json_is_read_unchanged() {
    let answer = br#"{"task":{"arguments":{"codec":"avro","blob":"wwHioz3/VYAiNwA="}}}"#;
    assert_eq!(normalize_answer(answer).unwrap(), None);
    // The name alone, outside an envelope, changes nothing.
    let answer = br#"{"message":"avro-json is off","codec":"avro"}"#;
    assert_eq!(normalize_answer(answer).unwrap(), None);
    // Not JSON: the ordinary decoder reports it.
    assert_eq!(normalize_answer(b"avro-json <html>").unwrap(), None);
}

#[test]
fn answers_are_normalized_in_place_to_canonical_binary() {
    let map = AvroValue::Map(
        [("b", AvroValue::Long(2)), ("a", AvroValue::Double(-0.0))]
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    );
    let answer = format!(
        r#"{{"server_time":1.50e2, "task":{{"arguments":{{"value":{datum},"codec":"avro-json"}},
        "history_events":[{{"payload":{{"result":{{"codec":"avro-json","value":{null}}}}}}},
        {{"payload":{{"result":{{"codec":"avro","blob":"{kept}"}}}}}}]}}}}"#,
        datum = datum_text(&map),
        null = datum_text(&AvroValue::Null),
        kept = blob(&AvroValue::Boolean(true)),
    );
    let normalized = normalize_answer(answer.as_bytes()).unwrap().unwrap();
    let text = String::from_utf8(normalized).unwrap();
    assert!(
        text.starts_with(r#"{"server_time":1.50e2, "task":{"arguments":{"blob":""#),
        "{text}"
    );
    assert!(!text.contains("avro-json"), "{text}");
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["task"]["arguments"], envelope(&map));
    assert_eq!(
        value["task"]["history_events"][0]["payload"]["result"],
        envelope(&AvroValue::Null)
    );
    assert_eq!(
        value["task"]["history_events"][1]["payload"]["result"],
        envelope(&AvroValue::Boolean(true))
    );
}

/// server#1794: a map another SDK stored unsorted (a binary Python or PHP
/// worker, or an Avro JSON signal written "b" then "a") is projected in its
/// stored order. The answer is read back to exactly the stored frame, the
/// frame a binary worker receives, and decodes to the same value.
#[test]
fn an_unsorted_stored_map_is_read_back_to_its_stored_frame() {
    let stored = unsorted_map_frame();
    let projected = r#"{"value":{"durable_workflow.protocol.MapValue":{"entries":{"b":{"value":null},"a":{"value":null}}}}}"#;
    let answer = format!(
        r#"{{"task":{{"arguments":{{"codec":"avro-json","value":{projected}}},
        "history_events":[{{"payload":{{"result":{{"codec":"avro","blob":"{stored}"}}}}}}]}}}}"#
    );
    let normalized = normalize_answer(answer.as_bytes()).unwrap().unwrap();
    let value: Value = serde_json::from_slice(&normalized).unwrap();
    assert_eq!(value["task"]["arguments"]["blob"], stored);
    assert_eq!(
        value["task"]["arguments"],
        value["task"]["history_events"][0]["payload"]["result"]
    );
    let sorted = AvroValue::Map(
        [("a", AvroValue::Null), ("b", AvroValue::Null)]
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    );
    assert_eq!(crate::decode_avro_value_blob(&stored).unwrap(), sorted);
    assert_ne!(stored, blob(&sorted));
    // Nested maps keep their members' order too.
    let nested = format!(
        r#"{{"value":{{"durable_workflow.protocol.ArrayValue":{{"items":[{projected}]}}}}}}"#
    );
    let frame = STANDARD
        .decode(datum_text_to_blob(&nested).unwrap())
        .unwrap();
    let inner = STANDARD.decode(&stored).unwrap();
    // Array branch 6, one block of one item, the map's datum, the end block.
    let mut expected = inner[..10].to_vec();
    expected.extend_from_slice(&[0x0c, 0x02]);
    expected.extend_from_slice(&inner[10..]);
    expected.push(0x00);
    assert_eq!(frame, expected);
}

#[test]
fn a_deep_avro_json_answer_normalizes_past_serde_json_nesting() {
    on_a_two_mebibyte_stack(deep_answer);
}

fn deep_answer() {
    let deep = nested_arrays(64);
    let answer = format!(
        r#"{{"task":{{"arguments":{{"codec":"avro-json","value":{}}}}}}}"#,
        datum_text(&deep)
    );
    assert!(serde_json::from_str::<Value>(&answer).is_err());
    let normalized = normalize_answer(answer.as_bytes()).unwrap().unwrap();
    let value: Value = serde_json::from_slice(&normalized).unwrap();
    assert_eq!(value["task"]["arguments"], envelope(&deep));

    // The deepest datum under as many JSON arrays as the reader takes: the
    // datum opens four JSON objects or arrays for each of its 64 levels and
    // one for its null, and the envelope one more.
    let levels = MAX_JSON_NESTING - 4 * 64 - 2;
    let answer = format!(
        r#"{}{{"codec":"avro-json","value":{}}}{}"#,
        "[".repeat(levels),
        datum_text(&deep),
        "]".repeat(levels)
    );
    let normalized = normalize_answer(answer.as_bytes()).unwrap().unwrap();
    let expected = format!(
        "{}{}{}",
        "[".repeat(levels),
        json!({"codec": "avro", "blob": blob(&deep)}),
        "]".repeat(levels)
    );
    assert_eq!(String::from_utf8(normalized).unwrap(), expected);
}

#[test]
fn an_invalid_avro_json_answer_is_refused() {
    for answer in [
        r#"{"a":{"codec":"avro-json","value":{"value":7}}}"#,
        r#"{"a":{"codec":"avro-json","value":{"value":null},"extra":1}}"#,
        r#"{"a":{"codec":"avro-json"}}"#,
        r#"{"a":{"codec":"avro-json","codec":"avro-json"}}"#,
        r#"[{"codec":"avro-json","value":{"value":{"durable_workflow.protocol.LongValue":{"long":1.5}}}}]"#,
        r#"{"codec":"avro-json","value":{"value":{"durable_workflow.protocol.MapValue":{"entries":{"x":{"value":null},"x":{"value":null}}}}}}"#,
    ] {
        let error = normalize_answer(answer.as_bytes()).expect_err(answer);
        assert!(
            matches!(&error, Error::Codec(message) if message.starts_with("invalid_avro_json_payload")),
            "{answer}: {error:?}"
        );
    }
}

fn keyed(key: &str) -> Value {
    json!({key: "key-1", "input": {}, "signal_input": {}})
}

#[test]
fn the_route_table_follows_the_server_contract() {
    let cases: [(&str, &str, &str, &str); 7] = [
        (
            "/workflows/w/signal/s",
            "request_id",
            transport::SIGNAL_INPUT,
            "/input",
        ),
        (
            "/workflows/w/runs/r/signal/s",
            "request_id",
            transport::SELECTED_RUN_SIGNAL_INPUT,
            "/input",
        ),
        (
            "/workflows/w/signal-with-start/s",
            "request_id",
            transport::SIGNAL_WITH_START_INPUT,
            "/signal_input",
        ),
        (
            "/workflows/w/update/u",
            "request_id",
            transport::UPDATE_INPUT,
            "/input",
        ),
        (
            "/workflows/w/runs/r/update/u",
            "request_id",
            transport::UPDATE_INPUT,
            "/input",
        ),
        (
            "/workflows/w/message-streams/inbox/messages",
            "message_id",
            transport::MESSAGE_STREAM_INPUT,
            "/input",
        ),
        (
            "/workflows/w%2Fx/signal/s%20t",
            "request_id",
            transport::SIGNAL_INPUT,
            "/input",
        ),
    ];
    for (path, key, member, slot) in cases {
        assert_eq!(
            route(&POST, path, &keyed(key)),
            Some(Route {
                member,
                slots: vec![slot.to_owned()],
                completion: false
            }),
            "{path}"
        );
        // Unkeyed, empty-keyed, other methods: binary.
        assert_eq!(route(&POST, path, &json!({"input": {}})), None, "{path}");
        assert_eq!(
            route(&POST, path, &json!({key: "", "input": {}})),
            None,
            "{path}"
        );
        assert_eq!(
            route(&POST, path, &json!({key: 7, "input": {}})),
            None,
            "{path}"
        );
        assert_eq!(
            route(&reqwest::Method::PUT, path, &keyed(key)),
            None,
            "{path}"
        );
    }
    for (path, slot) in [
        ("/worker/activity-tasks/t/complete", "/result"),
        ("/worker/activity-tasks/t/fail", "/failure/details"),
        ("/worker/activity-tasks/t/heartbeat", "/details"),
        ("/worker/query-tasks/q/complete", "/result_envelope"),
    ] {
        let expected = if path.contains("query-tasks") {
            transport::WORKFLOW_WORKER_INPUT
        } else {
            transport::ACTIVITY_WORKER_INPUT
        };
        assert_eq!(
            route(&POST, path, &json!({})).map(|route| (route.member, route.slots)),
            Some((expected, vec![slot.to_owned()])),
            "{path}"
        );
    }
    // Gate-less payloads and unrelated routes stay binary.
    for path in [
        "/workflows",
        "/workflows/w/query/q",
        "/workflows/w/runs/r/query/q",
        "/workflows/w/signal/s/extra",
        "/workflows//signal/s",
        "/schedules",
        "/worker/activity-tasks/poll",
        "/worker/workflow-tasks/t/fail",
        "/worker/workflow-tasks/t/local-activities/a/outcome",
        "/worker/query-tasks/q/fail",
        "/worker/activity-tasks/t/continuation/history",
    ] {
        assert_eq!(route(&POST, path, &keyed("request_id")), None, "{path}");
    }
}

#[test]
fn workflow_commands_convert_each_payload_member() {
    let commands = json!([
        {"type": "complete_workflow", "result": {}},
        {"type": "schedule_activity", "arguments": {}},
        {"type": "start_child_workflow", "arguments": {}},
        {"type": "continue_as_new", "arguments": {}},
        {"type": "complete_update", "result": {}},
        {"type": "record_side_effect", "result": {}},
        {"type": "record_local_activity", "arguments": {}, "result": {}},
        {"type": "start_service_operation", "request_payload": {}},
        {"type": "upsert_memo", "entries": {}},
        {"type": "signal_external_workflow", "arguments": {}},
        {"type": "start_timer", "result": {}},
        {"type": "fail_workflow", "failure": {}},
        {"no_type": true},
    ]);
    let expected: Vec<String> = [
        "0/result",
        "1/arguments",
        "2/arguments",
        "3/arguments",
        "4/result",
        "5/result",
        "6/arguments",
        "6/result",
        "7/request_payload",
        "8/entries",
        "9/arguments",
    ]
    .iter()
    .map(|slot| format!("/commands/{slot}"))
    .collect();
    for path in [
        "/worker/workflow-tasks/t/complete",
        "/worker/workflow-tasks/t/cancellation-scopes/checkpoint",
    ] {
        let route = route(&POST, path, &json!({"commands": commands})).unwrap();
        assert_eq!(route.member, transport::WORKFLOW_WORKER_INPUT);
        assert!(route.completion);
        assert_eq!(route.slots, expected);
    }
    assert_eq!(
        route(
            &POST,
            "/worker/workflow-tasks/t/complete",
            &json!({"commands": [{"type": "start_timer"}]})
        ),
        None
    );
    let continuation = route(
        &POST,
        "/worker/activity-tasks/t/continuation/complete",
        &json!({"result": {}, "continuation": {"commands": [{"type": "complete_workflow"}]}}),
    )
    .unwrap();
    assert_eq!(
        continuation.slots,
        ["/result", "/continuation/commands/0/result"]
    );
}

#[test]
fn convert_keeps_the_original_and_skips_what_must_stay_binary() {
    let value = AvroValue::Array(vec![AvroValue::String("a".into())]);
    let body = json!({"request_id": "k", "input": envelope(&value)});
    let route = route(&POST, "/workflows/w/signal/s", &body).unwrap();
    let (converted, count) = transport::convert(&body, &route, usize::MAX);
    assert_eq!(count, 1);
    assert_eq!(converted["input"]["codec"], "avro-json");
    assert_eq!(converted["request_id"], "k");
    assert_eq!(body["input"], envelope(&value));
    let (_, count) = transport::convert(&body, &route, 10);
    assert_eq!(count, 0, "over the payload limit");
    let external = json!({"request_id": "k", "input": {"codec": "avro", "external_payload": {}}});
    assert_eq!(transport::convert(&external, &route, usize::MAX).1, 0);
}

#[test]
fn a_converted_body_must_fit_and_read_back() {
    assert!(transport::accept(b"{}", b"{\"a\":1}", 100));
    assert!(transport::accept(b"{\"a\":\"xxxxxxxx\"}", b"{\"a\":1}", 2));
    assert!(!transport::accept(b"{}", b"{\"a\":1}", 2));
    let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
    assert!(!transport::accept(b"{}", deep.as_bytes(), usize::MAX));
}

fn refusal(status: u16, body: Value) -> bool {
    transport::refused_codec(
        reqwest::StatusCode::from_u16(status).unwrap(),
        body.to_string().as_bytes(),
    )
}

#[test]
fn both_native_refusal_shapes_are_recognized() {
    // Activity-task and query-task routes.
    assert!(refusal(
        422,
        json!({"reason": "unsupported_payload_codec", "message": "Avro JSON is not enabled."})
    ));
    // Control and workflow-task routes.
    assert!(refusal(
        422,
        json!({"reason": "validation_failed", "message": "The given data was invalid.",
            "errors": {"commands.0.result.codec": ["unsupported_payload_codec: avro-json is not enabled"]}})
    ));
    assert!(refusal(
        422,
        json!({"reason": "validation_failed",
            "message": "unsupported_payload_codec: The input codec is not supported."})
    ));
    assert!(refusal(
        422,
        json!({"reason": "validation_failed", "message": "invalid",
            "validation_errors": {"input": "unsupported_payload_codec"}})
    ));
    assert!(refusal(422, json!({"code": "unsupported_payload_codec"})));
    // Everything else is reported as before.
    for (status, body) in [
        (400, json!({"reason": "unsupported_payload_codec"})),
        (409, json!({"reason": "unsupported_payload_codec"})),
        (
            422,
            json!({"reason": "validation_failed", "message": "The commands field is required.",
                "errors": {"commands": ["The commands field is required."]}}),
        ),
        (
            422,
            json!({"reason": "validation_failed",
                "errors": {"input": ["the input mentions unsupported_payload_codec"]}}),
        ),
        (422, json!({"reason": "invalid_avro_json_request"})),
        (422, json!("unsupported_payload_codec")),
    ] {
        assert!(!refusal(status, body.clone()), "{status} {body}");
    }
    assert!(!transport::refused_codec(
        reqwest::StatusCode::UNPROCESSABLE_ENTITY,
        b"unsupported_payload_codec"
    ));
}

#[test]
fn a_member_counts_only_when_it_is_exactly_supported_at_its_version() {
    let v1 = transport::SIGNAL_INPUT;
    assert!(transport::advertised(
        v1,
        Some(&json!({"supported": true, "version": 1}))
    ));
    assert!(transport::advertised(
        v1,
        Some(&json!({"supported": true, "version": 1, "extra": "kept"}))
    ));
    for descriptor in [
        json!(true),
        json!({"supported": true}),
        json!({"supported": "true", "version": 1}),
        json!({"supported": true, "version": 2}),
        json!({"supported": true, "version": 1.0}),
        json!({"supported": true, "version": "1"}),
        json!({"supported": false, "version": 1}),
    ] {
        assert!(
            !transport::advertised(v1, Some(&descriptor)),
            "{descriptor}"
        );
    }
    assert!(!transport::advertised(v1, None));

    // The version 2 response descriptors count only at version 2.
    for v2 in [
        transport::WORKFLOW_TASK_RESPONSES_V2,
        transport::ACTIVITY_ARGUMENTS_V2,
    ] {
        assert!(transport::advertised(
            v2,
            Some(&json!({"supported": true, "version": 2}))
        ));
        for descriptor in [
            json!({"supported": true, "version": 1}),
            json!({"supported": true, "version": 3}),
            json!({"supported": true, "version": 2.0}),
            json!({"supported": true}),
            json!({"supported": false, "version": 2}),
        ] {
            assert!(
                !transport::advertised(v2, Some(&descriptor)),
                "{v2} {descriptor}"
            );
        }
    }
}

/// A descriptor at the member's own version: 2 for the version 2 response
/// descriptors, 1 for the rest.
fn descriptor(name: &str) -> Value {
    let version = if name.ends_with("_v2") { 2 } else { 1 };
    json!({"supported": true, "version": version})
}

fn discovery(members: &[&str], worker: &[&str]) -> Value {
    let supported = |names: &[&str]| -> Value {
        names
            .iter()
            .map(|name| ((*name).to_owned(), descriptor(name)))
            .collect::<Map<_, _>>()
            .into()
    };
    json!({"capabilities": supported(members),
        "worker_protocol": {"server_capabilities": supported(worker)},
        "limits": {"max_payload_bytes": 4096, "max_workflow_task_completion_bytes": 8192}})
}

#[test]
fn discovery_gates_each_member_until_a_refusal_or_the_next_read() {
    let state = State::default();
    assert!(state.stale());
    let signal = route(&POST, "/workflows/w/signal/s", &keyed("request_id")).unwrap();
    let completion = route(
        &POST,
        "/worker/workflow-tasks/t/complete",
        &json!({"commands": [{"type": "complete_workflow"}]}),
    )
    .unwrap();
    state.observe(&discovery(
        &[transport::SIGNAL_INPUT, transport::WORKFLOW_WORKER_INPUT],
        &[transport::WORKFLOW_TASK_RESPONSES],
    ));
    assert!(!state.stale());
    assert_eq!(transport_available(&state, &signal), Some((4096, 4096)));
    assert_eq!(transport_available(&state, &completion), Some((4096, 8192)));
    assert!(state.worker_advertised(transport::WORKFLOW_TASK_RESPONSES));
    assert!(!state.worker_advertised(transport::ACTIVITY_ARGUMENTS));
    assert!(!state.worker_advertised(transport::WORKFLOW_TASK_RESPONSES_V2));

    // Version 2 descriptors count at version 2 only.
    let mut v2 = discovery(
        &[transport::SIGNAL_INPUT, transport::WORKFLOW_WORKER_INPUT],
        &[
            transport::WORKFLOW_TASK_RESPONSES,
            transport::WORKFLOW_TASK_RESPONSES_V2,
            transport::ACTIVITY_ARGUMENTS_V2,
        ],
    );
    state.observe(&v2);
    assert!(state.worker_advertised(transport::WORKFLOW_TASK_RESPONSES));
    assert!(state.worker_advertised(transport::WORKFLOW_TASK_RESPONSES_V2));
    assert!(state.worker_advertised(transport::ACTIVITY_ARGUMENTS_V2));
    v2["worker_protocol"]["server_capabilities"][transport::WORKFLOW_TASK_RESPONSES_V2] =
        json!({"supported": true, "version": 1});
    state.observe(&v2);
    assert!(!state.worker_advertised(transport::WORKFLOW_TASK_RESPONSES_V2));
    state.observe(&discovery(
        &[transport::SIGNAL_INPUT, transport::WORKFLOW_WORKER_INPUT],
        &[transport::WORKFLOW_TASK_RESPONSES],
    ));

    state.refuse(transport::SIGNAL_INPUT);
    assert_eq!(transport_available(&state, &signal), None);
    assert!(transport_available(&state, &completion).is_some());

    state.backdate(transport::DISCOVERY_TTL - Duration::from_secs(1));
    assert!(!state.stale());
    state.backdate(Duration::from_secs(1));
    assert!(state.stale());
    state.observe(&discovery(&[transport::SIGNAL_INPUT], &[]));
    assert!(transport_available(&state, &signal).is_some());
    assert_eq!(transport_available(&state, &completion), None);

    // A failed read advertises nothing, with the Server's default limit.
    state.observe(&Value::Null);
    assert_eq!(transport_available(&state, &signal), None);
    assert!(!state.stale());
}

fn transport_available(state: &State, route: &Route) -> Option<(usize, usize)> {
    state.available(route)
}

use std::time::Duration;

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

fn ack(worker: &str, flags: &[&str]) -> Value {
    let mut ack = discovery(&[], flags)["worker_protocol"].clone();
    ack["registered"] = json!(true);
    ack["worker_id"] = json!(worker);
    ack["registration_token"] = json!(TOKEN);
    ack
}

fn listed(flags: &[&str]) -> Vec<String> {
    flags.iter().map(|flag| (*flag).to_owned()).collect()
}

#[test]
fn a_confirmed_registration_token_rides_on_the_listed_requests() {
    let state = State::default();
    let both = [
        transport::WORKFLOW_TASK_RESPONSES,
        transport::ACTIVITY_ARGUMENTS,
        crate::activity_delivery::CAPABILITY,
    ];
    state.remember_registration("w1", &listed(&both), &ack("w1", &both));
    let token = |path: &str, body: Value| state.token(&POST, path, &body);
    for path in [
        "/worker/workflow-tasks/poll",
        "/worker/query-tasks/poll",
        "/worker/update-validation-tasks/poll",
        "/worker/activity-tasks/poll",
    ] {
        assert_eq!(
            token(path, json!({"worker_id": "w1"})).as_deref(),
            Some(TOKEN),
            "{path}"
        );
        assert_eq!(token(path, json!({"worker_id": "w2"})), None, "{path}");
    }
    for path in [
        "/worker/workflow-tasks/t/history",
        "/worker/workflow-tasks/t/complete",
        "/worker/activity-tasks/t/complete",
        "/worker/activity-tasks/t/continuation/complete",
        "/worker/activity-tasks/t/continuation/history",
    ] {
        assert_eq!(
            token(path, json!({"lease_owner": "w1"})).as_deref(),
            Some(TOKEN),
            "{path}"
        );
    }
    for path in [
        "/worker/workflow-tasks/t/fail",
        "/worker/activity-tasks/t/fail",
        "/worker/activity-tasks/t/heartbeat",
        "/worker/heartbeat",
        "/worker/register",
        "/workflows/w/signal/s",
    ] {
        assert_eq!(
            token(path, json!({"worker_id": "w1", "lease_owner": "w1"})),
            None,
            "{path}"
        );
    }
    assert_eq!(
        state.token(
            &reqwest::Method::GET,
            "/worker/workflow-tasks/poll",
            &json!({"worker_id": "w1"})
        ),
        None
    );

    // Only the confirmed flag's requests carry it.
    let responses = [transport::WORKFLOW_TASK_RESPONSES];
    state.remember_registration("w1", &listed(&both), &ack("w1", &responses));
    assert!(token("/worker/workflow-tasks/poll", json!({"worker_id": "w1"})).is_some());
    assert_eq!(
        token("/worker/activity-tasks/poll", json!({"worker_id": "w1"})),
        None
    );

    // Activity arguments need provisional delivery confirmed too.
    let arguments = [transport::ACTIVITY_ARGUMENTS];
    state.remember_registration("w1", &listed(&both), &ack("w1", &arguments));
    assert_eq!(
        token("/worker/activity-tasks/poll", json!({"worker_id": "w1"})),
        None
    );
    state.remember_registration("w1", &listed(&arguments), &ack("w1", &both));
    assert_eq!(
        token("/worker/activity-tasks/poll", json!({"worker_id": "w1"})),
        None
    );
    state.remember_registration("w1", &listed(&both), &ack("w1", &both));
    assert!(token("/worker/activity-tasks/poll", json!({"worker_id": "w1"})).is_some());

    state.forget_registration("w1");
    assert_eq!(
        token("/worker/workflow-tasks/poll", json!({"worker_id": "w1"})),
        None
    );
}

#[test]
fn either_version_of_a_confirmed_flag_grants_the_projection() {
    let state = State::default();
    let token = |path: &str| state.token(&POST, path, &json!({"worker_id": "w1"}));
    let v2 = [
        transport::WORKFLOW_TASK_RESPONSES_V2,
        transport::ACTIVITY_ARGUMENTS_V2,
        crate::activity_delivery::CAPABILITY,
    ];
    state.remember_registration("w1", &listed(&v2), &ack("w1", &v2));
    assert!(token("/worker/workflow-tasks/poll").is_some());
    assert!(token("/worker/activity-tasks/poll").is_some());

    // A version 2 flag confirmed at version 1 is not confirmed.
    let mut stale = ack("w1", &[crate::activity_delivery::CAPABILITY]);
    for flag in &v2[..2] {
        stale["server_capabilities"][*flag] = json!({"supported": true, "version": 1});
    }
    state.remember_registration("w1", &listed(&v2), &stale);
    assert_eq!(token("/worker/workflow-tasks/poll"), None);
    assert_eq!(token("/worker/activity-tasks/poll"), None);

    // Listing v2 does not borrow a confirmation of v1, which was not listed.
    let v1 = [
        transport::WORKFLOW_TASK_RESPONSES,
        transport::ACTIVITY_ARGUMENTS,
        crate::activity_delivery::CAPABILITY,
    ];
    state.remember_registration("w1", &listed(&v2), &ack("w1", &v1));
    assert_eq!(token("/worker/workflow-tasks/poll"), None);
    assert_eq!(token("/worker/activity-tasks/poll"), None);
}

#[test]
fn an_unconfirmed_registration_keeps_no_token() {
    let flags = [transport::WORKFLOW_TASK_RESPONSES];
    let poll = json!({"worker_id": "w1"});
    let check = |listed_flags: &[&str], ack: Value| {
        let state = State::default();
        state.remember_registration("w1", &listed(&flags), &self::ack("w1", &flags));
        state.remember_registration("w1", &listed(listed_flags), &ack);
        state.token(&POST, "/worker/workflow-tasks/poll", &poll)
    };
    assert!(check(&flags, ack("w1", &flags)).is_some());
    // Not listed by the worker.
    assert_eq!(check(&[], ack("w1", &flags)), None);
    // Not confirmed by the acknowledgement.
    assert_eq!(check(&flags, ack("w1", &[])), None);
    let mut refused = ack("w1", &flags);
    refused["capabilities"] = json!(["lease_registration_token"]);
    assert_eq!(check(&flags, refused), None);
    // Another worker, or not registered.
    assert_eq!(check(&flags, ack("w2", &flags)), None);
    let mut unregistered = ack("w1", &flags);
    unregistered["registered"] = json!(false);
    assert_eq!(check(&flags, unregistered), None);
    // A malformed token.
    for token in [
        json!("ABCDEF0123456789ABCDEF0123456789"),
        json!("short"),
        json!(7),
    ] {
        let mut malformed = ack("w1", &flags);
        malformed["registration_token"] = token;
        assert_eq!(check(&flags, malformed), None);
    }
}

/// Workflow code gets a side effect's or local activity's own value on the
/// first run and the stored value on replay. Converting these members to
/// Avro JSON must not change what is stored, so replay reads the same bytes
/// as in binary mode.
#[test]
fn values_read_back_on_replay_are_stored_byte_for_byte() {
    // A struct serializes its fields in declaration order, "z" before "a".
    #[derive(serde::Serialize)]
    struct Ordered {
        z: i64,
        a: Vec<f64>,
        m: std::collections::BTreeMap<&'static str, bool>,
    }
    let value = crate::AvroValue::from_serialize(&Ordered {
        z: i64::MAX,
        a: vec![-0.0, 0.1],
        m: [("é", true), ("Z", false)].into_iter().collect(),
    })
    .unwrap();
    let binary = envelope(&value);
    // The SDK's binary frame is already canonical: map keys in UTF-8 order.
    assert_eq!(
        binary,
        envelope(
            &crate::AvroValue::from_serialize(
                &json!({"a": [-0.0, 0.1], "m": {"Z": false, "é": true}, "z": i64::MAX})
            )
            .unwrap()
        )
    );
    let body = json!({"commands": [
        {"type": "record_side_effect", "result": binary},
        {"type": "record_local_activity", "arguments": binary, "result": binary},
        {"type": "complete_workflow", "result": binary},
    ]});
    let completion = route(&POST, "/worker/workflow-tasks/t/complete", &body).unwrap();
    let continuation_body = json!({"result": binary,
        "continuation": {"commands": [{"type": "record_side_effect", "result": binary}]}});
    let continuation = route(
        &POST,
        "/worker/activity-tasks/t/continuation/complete",
        &continuation_body,
    )
    .unwrap();
    for (body, route) in [(body, completion), (continuation_body, continuation)] {
        let (converted, count) = transport::convert(&body, &route, usize::MAX);
        assert_eq!(count, route.slots.len());
        for slot in &route.slots {
            let sent = converted.pointer(slot).unwrap();
            assert_eq!(sent["codec"], "avro-json", "{slot}");
            // What the Server stores for the Avro JSON send.
            assert_eq!(
                datum_text_to_blob(&sent["value"].to_string()).as_deref(),
                Ok(binary["blob"].as_str().unwrap()),
                "{slot}"
            );
        }
    }
}
