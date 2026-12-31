use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::BTreeMap,
    env, fs,
    path::Path,
    time::Duration,
};

use durable_workflow::testing::{WorkflowEnvironment, WorkflowHistory};
use durable_workflow::{
    decode_avro_value, encode_avro_value, encode_payload, ActivityTask, AvroValue, Client,
    ParallelGroupMetadata, PayloadEnvelope, QueryTask, SearchAttributeUpdate,
    SearchAttributeUpdateError, Worker, WorkflowStreamAppendItem, WorkflowTask,
    AVRO_VALUE_SCHEMA_FINGERPRINT_HEX, DEFAULT_CODEC, MESSAGE_STREAM_SCHEMA,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Counts the memory that each thread holds, and the most that it has held.
struct CountingAllocator;

thread_local! {
    static HELD: Cell<isize> = const { Cell::new(0) };
    static MOST: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    let _ = HELD.try_with(|held| {
        held.set(held.get() + bytes);
        let _ = MOST.try_with(|most| most.set(most.get().max(held.get())));
    });
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

const FIXTURE_DIRECTORY: &str = "tests/fixtures/codec-regressions";
const FIXTURE_MANIFEST: &str = include_str!("fixtures/codec-regressions/manifest.txt");
const IDENTITY_SCHEMA: &str = "durable-workflow.codec-value-identity/v1";
const IDENTITY_REQUEST_ENV: &str = "DURABLE_WORKFLOW_CODEC_VALUE_IDENTITY_REQUEST";
const IDENTITY_RESPONSE_ENV: &str = "DURABLE_WORKFLOW_CODEC_VALUE_IDENTITY_RESPONSE";
const CROSS_LANGUAGE_AVRO_OUTPUT_ENV: &str = "DURABLE_WORKFLOW_CROSS_LANGUAGE_AVRO_OUTPUT";

fn tagged_value(value: &Value) -> AvroValue {
    match value["type"].as_str().expect("tagged value type") {
        "null" => AvroValue::Null,
        "boolean" => AvroValue::Boolean(value["value"].as_bool().expect("boolean value")),
        "long" => AvroValue::Long(
            value["value"]
                .as_str()
                .expect("long string")
                .parse()
                .expect("i64 value"),
        ),
        "double" => AvroValue::Double(
            value["value"]
                .as_str()
                .expect("double string")
                .parse()
                .expect("f64 value"),
        ),
        "bytes" => AvroValue::Bytes(
            base64::Engine::decode(
                &base64::engine::general_purpose::STANDARD,
                value["base64"].as_str().expect("base64 bytes"),
            )
            .expect("decode base64 bytes"),
        ),
        "string" => AvroValue::String(value["value"].as_str().expect("string value").to_string()),
        "array" => AvroValue::Array(
            value["items"]
                .as_array()
                .expect("array items")
                .iter()
                .map(tagged_value)
                .collect(),
        ),
        "map" => AvroValue::Map(
            value["entries"]
                .as_array()
                .expect("map entries")
                .iter()
                .map(|entry| {
                    (
                        entry["key"].as_str().expect("map key").to_string(),
                        tagged_value(&entry["value"]),
                    )
                })
                .collect::<BTreeMap<_, _>>(),
        ),
        kind => panic!("unsupported tagged corpus value {kind}"),
    }
}

fn canonical_avro_value(value: AvroValue) -> Value {
    match value {
        AvroValue::Null => serde_json::json!({"type": "null"}),
        AvroValue::Boolean(value) => {
            serde_json::json!({"type": "boolean", "value": value})
        }
        AvroValue::Long(value) => serde_json::json!({"type": "long", "value": value}),
        AvroValue::Double(value) => serde_json::json!({
            "type": "double",
            "bits": format!("{:016x}", value.to_bits()),
        }),
        AvroValue::Bytes(value) => serde_json::json!({
            "type": "bytes",
            "base64": base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                value,
            ),
        }),
        AvroValue::String(value) => serde_json::json!({"type": "string", "value": value}),
        AvroValue::Array(values) => serde_json::json!({
            "type": "array",
            "items": values
                .into_iter()
                .map(canonical_avro_value)
                .collect::<Vec<_>>(),
        }),
        AvroValue::Map(values) => serde_json::json!({
            "type": "map",
            "entries": values
                .into_iter()
                .map(|(key, value)| serde_json::json!({
                    "key": key,
                    "value": canonical_avro_value(value),
                }))
                .collect::<Vec<_>>(),
        }),
    }
}

fn process_identity_request(request_path: &Path, response_path: &Path) -> Result<(), String> {
    let request: Value = serde_json::from_str(
        &fs::read_to_string(request_path)
            .map_err(|error| format!("read {}: {error}", request_path.display()))?,
    )
    .map_err(|error| format!("parse {}: {error}", request_path.display()))?;
    if request["schema"] != IDENTITY_SCHEMA {
        return Err("codec value identity request has an unsupported schema".to_string());
    }
    let request_id = request["request_id"]
        .as_str()
        .ok_or_else(|| "codec value identity request has no request_id".to_string())?;
    let value = request
        .get("value")
        .ok_or_else(|| "codec value identity request has no value".to_string())?;
    let response = serde_json::json!({
        "schema": IDENTITY_SCHEMA,
        "request_id": request_id,
        "value": canonical_avro_value(tagged_value(value)),
    });
    fs::write(
        response_path,
        serde_json::to_vec(&response)
            .map_err(|error| format!("encode codec value identity response: {error}"))?,
    )
    .map_err(|error| format!("write {}: {error}", response_path.display()))
}

fn check_task_boundary(fixture: &Value) {
    let Some(boundary) = fixture.get("task_boundary") else {
        return;
    };

    match boundary["operation"].as_str() {
        Some("complete_workflow_task") => {
            let expected_error = boundary["error"]
                .as_str()
                .expect("task-boundary stable error");
            let command = boundary
                .get("command")
                .cloned()
                .expect("task-boundary command");
            let client = Client::builder("http://127.0.0.1:9")
                .timeout(Duration::from_millis(100))
                .build()
                .expect("task-boundary client");
            let error = tokio::runtime::Runtime::new()
                .expect("task-boundary runtime")
                .block_on(client.complete_workflow_task(
                    "codec-regression",
                    "codec-regression-worker",
                    1,
                    vec![command],
                ))
                .expect_err("invalid command must fail before transport");
            assert!(error.to_string().contains(expected_error), "{error}");
        }
        Some("deserialize_worker_tasks") => {
            let expected_error = boundary["error"]
                .as_str()
                .expect("task-boundary stable error");
            for case in boundary["cases"].as_array().expect("task-boundary cases") {
                let task = case.get("task").cloned().expect("task-boundary task");
                let codec = match case["family"].as_str() {
                    Some("workflow") => {
                        serde_json::from_value::<WorkflowTask>(task)
                            .expect("workflow task must remain settleable")
                            .payload_codec
                    }
                    Some("activity") => {
                        serde_json::from_value::<ActivityTask>(task)
                            .expect("activity task must remain settleable")
                            .payload_codec
                    }
                    Some("query") => {
                        serde_json::from_value::<QueryTask>(task)
                            .expect("query task must remain settleable")
                            .payload_codec
                    }
                    family => panic!("unsupported task family {family:?}"),
                };
                let error = encode_payload(&Value::Null, &codec)
                    .expect_err("invalid task codec must reach the stable codec validator");
                assert!(
                    error.to_string().contains(expected_error),
                    "{} returned an unrelated diagnostic: {error}",
                    case["id"]
                );
            }
        }
        Some("typed_search_attribute_update") => {
            let invalid_key = boundary["invalid_key"]
                .as_str()
                .expect("invalid search-attribute key");
            // The Server refuses this key, and then the run waits for corrected code.
            assert!(SearchAttributeUpdate::new()
                .keyword(invalid_key, "waiting")
                .is_ok());
            let non_finite_key = boundary["non_finite_key"]
                .as_str()
                .expect("non-finite search-attribute key");
            assert!(matches!(
                SearchAttributeUpdate::new().float(non_finite_key, f64::NAN),
                Err(SearchAttributeUpdateError::NonFiniteFloat(_))
            ));
        }
        operation => panic!("unsupported task-boundary corpus operation {operation:?}"),
    }
}

fn check_recorded_payload_binding(fixture: &Value) {
    let Some(evidence) = fixture.get("recorded_binding") else {
        return;
    };
    const WORKFLOW: &str = "corpus.recorded-payload-binding";
    const SIGNAL: &str = "codec.input";
    assert_eq!(evidence["declared_kind"], "map");
    let sequence = evidence["sequence"]
        .as_u64()
        .expect("recorded signal sequence");
    let decoded = decode_avro_value(&PayloadEnvelope {
        codec: DEFAULT_CODEC.to_string(),
        blob: fixture["framing"]["wire_base64"]
            .as_str()
            .unwrap()
            .to_string(),
    })
    .expect("decode the valid fixture value");
    let arguments = encode_avro_value(&AvroValue::Array(vec![decoded])).unwrap();
    let truncated = PayloadEnvelope {
        codec: DEFAULT_CODEC.to_string(),
        blob: evidence["truncated_frame_base64"]
            .as_str()
            .unwrap()
            .to_string(),
    };
    let mut environment = WorkflowEnvironment::new().unwrap();
    environment.register_workflow(WORKFLOW, |context, _| async move {
        let _ = context.signals_as::<(BTreeMap<String, i64>,)>(SIGNAL);
        Ok(Value::Null)
    });

    for (envelope, expected) in [
        (arguments, &evidence["decoded_value_codec_error"]),
        (truncated, &evidence["truncated_frame_codec_error"]),
    ] {
        let history = WorkflowHistory::from_history(WORKFLOW, (), serde_json::json!([{
            "event_type": "SignalReceived",
            "sequence": sequence,
            "payload": {"signal_id": "codec-proof", "signal_name": SIGNAL, "arguments": envelope},
        }, {
            "event_type": "SignalApplied",
            "sequence": sequence + 1,
            "payload": {"signal_id": "codec-proof", "signal_name": SIGNAL},
        }])).unwrap();
        let error = environment
            .replay(&history)
            .expect_err("invalid recorded signal must fault");
        // The corpus also runs on older SDK code, where these fields and the
        // report of an unfit signal don't exist. So read the error's text.
        let shown = format!("{error:?}");
        let place = [
            format!("sequence: {sequence}"),
            format!("sequence: Some({sequence})"),
        ];
        assert!(
            shown.contains("Signal") && place.iter().any(|place| shown.contains(place)),
            "expected the fault of the recorded signal, got {shown}"
        );
        let classified =
            shown.contains("value_kind_mismatch: true") || shown.contains("the wrong type");
        assert_eq!(
            classified.then_some("value_kind_mismatch"),
            expected.as_str(),
            "recorded payload codec classification"
        );
    }
}

fn check_workflow_stream_encoding(fixture: &Value) {
    let Some(contract) = fixture.get("workflow_stream") else {
        return;
    };
    let payload = contract
        .get("typed_payload")
        .cloned()
        .expect("workflow stream typed payload");
    let item = WorkflowStreamAppendItem::new(payload.clone())
        .expect("encode workflow stream typed payload");
    let envelope: PayloadEnvelope = serde_json::from_value(
        item.payload_envelope
            .expect("workflow stream payload envelope"),
    )
    .expect("parse workflow stream payload envelope");
    assert_eq!(envelope.codec, DEFAULT_CODEC);
    assert_eq!(
        durable_workflow::decode_payload::<Value>(&envelope)
            .expect("decode workflow stream typed payload"),
        payload,
    );

    let reference = contract["payload_reference"]
        .as_str()
        .expect("workflow stream payload reference");
    let referenced = WorkflowStreamAppendItem::from_reference(reference);
    assert_eq!(referenced.payload_reference.as_deref(), Some(reference));
    assert!(referenced.payload_envelope.is_none());
}

fn check_message_stream_delivery_encoding(fixture: &Value) {
    let Some(contract) = fixture.get("message_stream_delivery") else {
        return;
    };
    assert_eq!(contract["schema"], MESSAGE_STREAM_SCHEMA);
    assert_eq!(contract["stream_name"], "orders");
    assert_eq!(contract["message_id"], "message-2");
    assert_eq!(contract["position"], 2);

    let envelope: PayloadEnvelope = serde_json::from_value(
        contract
            .get("payload_envelope")
            .cloned()
            .expect("message-stream payload envelope"),
    )
    .expect("parse message-stream payload envelope");
    assert_eq!(envelope.codec, DEFAULT_CODEC);
    assert_eq!(
        decode_avro_value(&envelope).expect("decode typed message-stream arguments"),
        tagged_value(&fixture["value"]),
    );
}

fn check_parallel_group_replay(fixture: &Value) {
    let Some(replay) = fixture.get("parallel_group_replay") else {
        return;
    };
    let scheduled: Vec<ParallelGroupMetadata> = serde_json::from_value(
        replay
            .get("scheduled_path")
            .cloned()
            .expect("parallel-group scheduled path"),
    )
    .expect("parse parallel-group scheduled path");
    let completed: Vec<ParallelGroupMetadata> = serde_json::from_value(
        replay
            .get("completed_path")
            .cloned()
            .expect("parallel-group completed path"),
    )
    .expect("parse parallel-group completed path");

    assert_eq!(
        scheduled, completed,
        "schedule and completion paths must match"
    );
    assert_eq!(scheduled.len(), 2, "fixture must retain one nested path");
    assert_eq!(scheduled[0].parallel_group_id, "parallel-calls:1:3");
    assert_eq!(scheduled[1].parallel_group_id, "parallel-calls:2:2");
    assert_eq!(replay["member_path"], serde_json::json!([1, 0]));
}

/// The list of arguments is one more level. The workflow ignores the error, so
/// the run must not end without the step.
fn check_workflow_argument(fixture: &Value) {
    let Some(contract) = fixture.get("workflow_argument") else {
        return;
    };
    let levels = contract["levels"].as_u64().expect("argument levels");
    let mut environment = WorkflowEnvironment::new().expect("workflow environment");
    environment.register_activity("step", |_, _| async { Ok(Value::Null) });
    environment.register_workflow("argument", move |ctx, _| async move {
        let argument = (0..levels).fold(AvroValue::Null, |value, _| AvroValue::Array(vec![value]));
        let _ = ctx.activity("step", (argument,)).await;
        Ok(Value::Null)
    });
    let ended = tokio::runtime::Runtime::new()
        .expect("runtime")
        .block_on(environment.run_workflow("argument", Vec::<Value>::new()));
    let error = ended.expect_err("the task must fail").to_string();
    let expected = contract["error"].as_str().expect("stable encode error");
    assert!(error.contains(expected), "{error}");
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct TypedHandlerRequest {
    message: String,
}

fn check_typed_handler(fixture: &Value) {
    let Some(contract) = fixture.get("typed_handler") else {
        return;
    };
    let wire = fixture["framing"]["wire_base64"]
        .as_str()
        .expect("typed-handler Avro wire");
    let envelope = PayloadEnvelope {
        codec: DEFAULT_CODEC.to_string(),
        blob: wire.to_string(),
    };
    let request: TypedHandlerRequest =
        durable_workflow::decode_payload(&envelope).expect("decode typed-handler request");
    assert_eq!(request.message, contract["message"]);
    assert_eq!(
        encode_payload(&request, DEFAULT_CODEC)
            .expect("encode typed-handler result")
            .blob,
        wire,
    );

    let client = Client::new("http://127.0.0.1:8080").expect("typed-handler client");
    let mut worker = Worker::new(client, "codec-regression");
    worker.register_typed_workflow(
        contract["workflow_type"]
            .as_str()
            .expect("typed workflow type"),
        |_ctx, request: TypedHandlerRequest| async move { Ok(request) },
    );
    worker.register_typed_activity(
        contract["activity_type"]
            .as_str()
            .expect("typed activity type"),
        |_ctx, request: TypedHandlerRequest| async move { Ok(request) },
    );
}

fn check_signed_zero_identity(fixture: &Value) {
    let Some(contract) = fixture.get("signed_zero_identity") else {
        return;
    };
    let map_key = contract["map_key"].as_str().expect("signed-zero map key");
    let negative = tagged_value(&fixture["value"]);
    let AvroValue::Map(mut positive_entries) = negative.clone() else {
        panic!("signed-zero identity fixture must contain a map");
    };
    assert_eq!(
        positive_entries.get(map_key),
        Some(&AvroValue::Double(-0.0)),
        "signed-zero fixture must retain negative-zero bits"
    );
    positive_entries.insert(map_key.to_string(), AvroValue::Double(0.0));
    let positive = AvroValue::Map(positive_entries);

    assert_ne!(
        negative, positive,
        "canonical typed Avro identity must distinguish signed zero"
    );
    assert_eq!(
        encode_avro_value(&positive)
            .expect("encode positive-zero counterpart")
            .blob,
        contract["positive_wire_base64"]
    );
    assert_ne!(
        fixture["framing"]["wire_base64"], contract["positive_wire_base64"],
        "signed-zero identities must use distinct public envelopes"
    );
}

/// Leave a payload for the official libraries of other languages to read.
fn write_cross_language_payload(fixture: &Value) {
    if fixture.get("encoder_authority").is_none() {
        return;
    }
    if let Some(output) = env::var_os(CROSS_LANGUAGE_AVRO_OUTPUT_ENV) {
        let encoded = encode_avro_value(&tagged_value(&fixture["value"]))
            .expect("encode cross-language Avro consumer fixture");
        assert_eq!(
            encoded.blob, fixture["framing"]["wire_base64"],
            "Rust-produced consumer bytes must retain the checked-in golden identity"
        );
        let bytes =
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, &encoded.blob)
                .expect("decode Rust-produced cross-language Avro bytes");
        fs::write(Path::new(&output), bytes).expect("write cross-language Avro consumer fixture");
    }
}

fn check_empty_collection_map_fields(fixture: &Value) {
    if fixture["id"] != "avro-value-v1-empty-collections" {
        return;
    }

    #[derive(Deserialize)]
    struct MapFields {
        php_list: BTreeMap<String, u8>,
        rust_map: BTreeMap<String, u8>,
    }

    let envelope = PayloadEnvelope {
        codec: DEFAULT_CODEC.to_string(),
        blob: fixture["framing"]["wire_base64"]
            .as_str()
            .unwrap()
            .to_owned(),
    };
    let fields = durable_workflow::decode_payload::<MapFields>(&envelope)
        .expect("a PHP empty list and a Rust empty map can both fill typed map fields");
    assert!(fields.php_list.is_empty());
    assert!(fields.rust_map.is_empty());
}

/// The deepest value becomes an application's type and a payload again, on a
/// thread with half of Tokio's default stack.
fn check_deepest_own_type(fixture: &Value) {
    if fixture["nested"].is_null() {
        return;
    }
    let envelope = PayloadEnvelope {
        codec: DEFAULT_CODEC.to_string(),
        blob: fixture["framing"]["wire_base64"]
            .as_str()
            .unwrap()
            .to_owned(),
    };
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(move || {
            let value: Value = durable_workflow::decode_payload(&envelope).expect("decode");
            assert_eq!(
                encode_payload(&value, DEFAULT_CODEC).expect("encode").blob,
                envelope.blob
            );
        })
        .expect("spawn")
        .join()
        .expect("convert the deepest value");
}

fn check_json_number_encoding(fixture: &Value) {
    if fixture["value"]["serde_input"] != "serde_json/arbitrary_precision" {
        return;
    }

    // Reproduce serde_json::Number's Serialize representation without
    // changing the feature set used for the rest of the corpus.
    struct JsonNumber<'a>(&'a str);
    impl Serialize for JsonNumber<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeStruct;
            const NUMBER: &str = "$serde_json::private::Number";
            let mut number = serializer.serialize_struct(NUMBER, 1)?;
            number.serialize_field(NUMBER, self.0)?;
            number.end()
        }
    }

    let input: BTreeMap<_, _> = fixture["value"]["entries"]
        .as_array()
        .expect("JSON number map entries")
        .iter()
        .map(|entry| {
            let key = entry["key"].as_str().expect("JSON number map key");
            let text = entry["value"]["value"].as_str().expect("JSON number text");
            (key, JsonNumber(text))
        })
        .collect();
    assert_eq!(
        encode_payload(&input, DEFAULT_CODEC)
            .expect("encode JSON numbers")
            .blob,
        fixture["framing"]["wire_base64"],
        "arbitrary-precision serde_json numbers must reach the Avro wire as numbers",
    );
}

fn check_corpus() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join(FIXTURE_DIRECTORY);
    let mut manifest = FIXTURE_MANIFEST
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    manifest.sort();
    let mut observed = fs::read_dir(&directory)
        .expect("read codec fixture directory")
        .map(|entry| {
            entry
                .expect("fixture entry")
                .file_name()
                .to_string_lossy()
                .to_string()
        })
        .filter(|name| name.ends_with(".json"))
        .collect::<Vec<_>>();
    observed.sort();
    assert_eq!(
        observed, manifest,
        "fixture manifest must name every JSON fixture"
    );

    for name in manifest {
        let fixture: Value = serde_json::from_str(
            &fs::read_to_string(directory.join(&name)).expect("read codec regression fixture"),
        )
        .expect("parse codec regression fixture");
        assert_eq!(
            fixture["fixture_schema"],
            "durable-workflow.codec-regression/v1"
        );
        assert!(fixture["bindings"]
            .as_array()
            .expect("bindings")
            .contains(&Value::String("rust".to_string())));
        assert_eq!(
            fixture["protocol"]["fingerprint"],
            AVRO_VALUE_SCHEMA_FINGERPRINT_HEX
        );

        let mut value = tagged_value(&fixture["value"]);
        if let Some(count) = fixture["repeat"].as_u64() {
            value = AvroValue::Array(vec![value; count as usize]); // too long to be written out
        }
        for _ in 0..fixture["nested"].as_u64().unwrap_or(0) {
            value = AvroValue::Map(BTreeMap::from([("k".to_string(), value)])); // too deep to be written out
        }
        let wire = fixture["framing"]["wire_base64"].as_str();
        let operation = fixture["failure_policy"]["operation"]
            .as_str()
            .expect("failure operation");
        let expected_error = fixture["failure_policy"]["error"].as_str();

        match operation {
            "round_trip" => {
                let wire = wire.expect("round-trip wire");
                let held = HELD.get();
                MOST.set(held);
                let encoded = encode_avro_value(&value).expect("encode fixture");
                let most = (MOST.get() - held) as u64;
                let limit = fixture["most_memory_to_encode"]
                    .as_u64()
                    .unwrap_or(u64::MAX);
                assert!(most <= limit, "{name}: {most} bytes to encode it");
                assert_eq!(encoded.blob, wire, "{name}");
                let envelope = PayloadEnvelope {
                    codec: DEFAULT_CODEC.to_string(),
                    blob: wire.to_string(),
                };
                let held = HELD.get();
                MOST.set(held);
                let decoded = decode_avro_value(&envelope).expect("decode fixture");
                let most = (MOST.get() - held) as u64;
                let limit = fixture["most_memory"].as_u64().unwrap_or(u64::MAX);
                assert!(most <= limit, "{name}: {most} bytes to decode it");
                assert_eq!(decoded, value, "{name}");
                assert_eq!(
                    encode_avro_value(&decoded).expect("reencode fixture").blob,
                    wire,
                    "{name}"
                );
            }
            "decode_reject" => {
                let error = decode_avro_value(&PayloadEnvelope {
                    codec: DEFAULT_CODEC.to_string(),
                    blob: wire.expect("rejection wire").to_string(),
                })
                .expect_err("decode must reject")
                .to_string();
                assert!(error.contains(expected_error.expect("stable decode error")));
            }
            "encode_reject" => {
                let error = encode_avro_value(&value)
                    .expect_err("encode must reject")
                    .to_string();
                assert!(error.contains(expected_error.expect("stable encode error")));
            }
            other => panic!("unsupported failure policy {other}"),
        }

        check_empty_collection_map_fields(&fixture);
        check_deepest_own_type(&fixture);
        check_json_number_encoding(&fixture);
        check_task_boundary(&fixture);
        check_recorded_payload_binding(&fixture);
        check_workflow_stream_encoding(&fixture);
        check_message_stream_delivery_encoding(&fixture);
        check_parallel_group_replay(&fixture);
        check_workflow_argument(&fixture);
        check_typed_handler(&fixture);
        check_signed_zero_identity(&fixture);
        write_cross_language_payload(&fixture);
    }
}

#[test]
fn checked_in_codec_regression_corpus_uses_apache_avro() {
    match (
        env::var_os(IDENTITY_REQUEST_ENV),
        env::var_os(IDENTITY_RESPONSE_ENV),
    ) {
        (Some(request), Some(response)) => {
            process_identity_request(Path::new(&request), Path::new(&response))
                .unwrap_or_else(|error| panic!("{error}"));
        }
        (None, None) => check_corpus(),
        _ => {
            panic!("{IDENTITY_REQUEST_ENV} and {IDENTITY_RESPONSE_ENV} must be configured together")
        }
    }
}

#[test]
fn ignored_tagged_value_members_do_not_change_encode_rejection() {
    let value = serde_json::json!({"type": "double", "value": "NaN"});
    let decorated = serde_json::json!({"type": "double", "value": "NaN", "consumer_ignored": true});

    let value = tagged_value(&value);
    let decorated = tagged_value(&decorated);

    assert_eq!(
        canonical_avro_value(value.clone()),
        canonical_avro_value(decorated.clone()),
    );
    assert_eq!(
        encode_avro_value(&value)
            .expect_err("non-finite double must be rejected")
            .to_string(),
        encode_avro_value(&decorated)
            .expect_err("decorated non-finite double must be rejected")
            .to_string(),
    );
}
