//! Decode limits for binary Avro Value payloads (sdk-rust#573). The cases
//! follow sdk-go's `avro/limits_test.go`, so every SDK refuses the same
//! frames with the same codes.

use super::*;

const VALUE_LIMIT: &str = "avro_value_limit_exceeded";
const BLOCK_COUNT: &str = "avro_block_count_exceeds_input";
const FRAMING: &str = "invalid_payload_framing";

fn frame(datum: &[u8]) -> Vec<u8> {
    let mut bytes = AVRO_SINGLE_OBJECT_MAGIC.to_vec();
    bytes.extend_from_slice(&AVRO_VALUE_SCHEMA_FINGERPRINT);
    bytes.extend_from_slice(datum);
    bytes
}

fn append_long(bytes: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    while zigzag >= 0x80 {
        bytes.push((zigzag as u8) | 0x80);
        zigzag >>= 7;
    }
    bytes.push(zigzag as u8);
}

/// The frame of an array of `count` nulls in one block.
fn null_array_frame(count: usize) -> Vec<u8> {
    let mut datum = vec![0x0c];
    append_long(&mut datum, count as i64);
    datum.resize(datum.len() + count, 0x00);
    datum.push(0x00);
    frame(&datum)
}

/// The frame of `levels` arrays, each holding the next, around a null.
fn nested_array_frame(levels: usize) -> Vec<u8> {
    let mut datum = [0x0c, 0x02].repeat(levels);
    datum.push(0x00);
    datum.resize(datum.len() + levels, 0x00);
    frame(&datum)
}

/// The frame of `levels` maps, each holding the next under key `k`, around a
/// null.
fn nested_map_frame(levels: usize) -> Vec<u8> {
    let mut datum = [0x0e, 0x02, 0x02, b'k'].repeat(levels);
    datum.push(0x00);
    datum.resize(datum.len() + levels, 0x00);
    frame(&datum)
}

fn envelope(bytes: &[u8]) -> PayloadEnvelope {
    PayloadEnvelope {
        codec: DEFAULT_CODEC.to_string(),
        blob: BASE64.encode(bytes),
    }
}

fn decode_within(bytes: &[u8], limits: AvroDecodeLimits) -> Result<AvroValue> {
    decode_avro_value_with_limits(&envelope(bytes), limits)
}

fn decode(bytes: &[u8]) -> Result<AvroValue> {
    decode_within(bytes, AvroDecodeLimits::new())
}

fn values(limit: usize) -> AvroDecodeLimits {
    AvroDecodeLimits::new().with_max_values(limit)
}

fn depth(limit: usize) -> AvroDecodeLimits {
    AvroDecodeLimits::new().with_max_depth(limit)
}

#[track_caller]
fn assert_code<T: std::fmt::Debug>(result: Result<T>, code: &str) {
    match result {
        Err(Error::Codec(message)) => assert!(
            message.starts_with(&format!("{code}: ")),
            "expected {code}, got {message}"
        ),
        other => panic!("expected {code}, got {other:?}"),
    }
}

#[test]
fn defaults_are_shared_by_every_sdk() {
    assert_eq!(AvroDecodeLimits::DEFAULT_MAX_VALUES, 1_048_576);
    assert_eq!(AvroDecodeLimits::MAX_DEPTH, 1024);
    let defaults = AvroDecodeLimits::default();
    assert_eq!(defaults, AvroDecodeLimits::new());
    assert_eq!(defaults.max_values(), 1_048_576);
    assert_eq!(defaults.max_depth(), 1024);
    assert_eq!(avro_decode_limits(), defaults);

    // Zero selects a default, and depth can only be lowered.
    assert_eq!(values(0), defaults);
    assert_eq!(depth(0), defaults);
    assert_eq!(depth(1025), defaults);
    assert_eq!(depth(usize::MAX), defaults);
    assert_eq!(depth(64).max_depth(), 64);
    assert_eq!(values(7).max_values(), 7);
}

/// Each value counts once, whatever its kind, and so does each map key.
#[test]
fn value_limit_counts_values_and_keys() {
    let map = |entries: Vec<(&str, AvroValue)>| {
        AvroValue::Map(
            entries
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect(),
        )
    };
    let cases = [
        ("scalar", AvroValue::Long(7), 1),
        ("empty array", AvroValue::Array(vec![]), 1),
        (
            "array",
            AvroValue::Array(vec![
                AvroValue::Null,
                AvroValue::Boolean(true),
                AvroValue::String("s".to_string()),
            ]),
            4,
        ),
        (
            "map",
            map(vec![("a", AvroValue::Null), ("b", AvroValue::Long(1))]),
            5,
        ),
        (
            "nested",
            AvroValue::Array(vec![
                map(vec![("k", AvroValue::Array(vec![AvroValue::Null]))]),
                AvroValue::Bytes(vec![]),
            ]),
            6,
        ),
        ("empty map", map(vec![]), 1),
        (
            "map of arrays",
            map(vec![
                ("a", AvroValue::Array(vec![])),
                (
                    "b",
                    AvroValue::Array(vec![AvroValue::Long(1), AvroValue::Long(2)]),
                ),
            ]),
            7,
        ),
    ];
    for (name, value, count) in cases {
        let encoded = encode_avro_value(&value).expect(name);
        let decoded = decode_avro_value_with_limits(&encoded, values(count))
            .unwrap_or_else(|error| panic!("{name} at the limit of {count}: {error}"));
        assert_eq!(decoded, value, "{name}");
        if count > 1 {
            assert_code(
                decode_avro_value_with_limits(&encoded, values(count - 1)),
                VALUE_LIMIT,
            );
        }
    }
}

/// A repeated map key still counts each decoded key and value.
#[test]
fn value_limit_counts_repeated_map_keys() {
    let bytes = frame(&[
        0x0e, 0x04, 0x02, b'k', 0x04, 0x02, 0x02, b'k', 0x04, 0x04, 0x00,
    ]);
    let decoded = decode_within(&bytes, values(5)).expect("five values");
    // The last value of a repeated key wins, as in the other SDKs.
    assert_eq!(
        decoded,
        AvroValue::Map(BTreeMap::from([("k".to_string(), AvroValue::Long(2))]))
    );
    assert_code(decode_within(&bytes, values(4)), VALUE_LIMIT);
}

/// Arrays up to the default limit still decode; one more value is refused.
#[test]
fn default_value_limit_admits_the_largest_array() {
    let limit = AvroDecodeLimits::DEFAULT_MAX_VALUES;
    // The array itself is one value, so it may hold one item fewer.
    let largest = decode(&null_array_frame(limit - 1)).expect("decode at the default limit");
    let AvroValue::Array(items) = largest else {
        panic!("decoded a non-array");
    };
    assert_eq!(items.len(), limit - 1);

    let over = null_array_frame(limit);
    assert_code(decode(&over), VALUE_LIMIT);
    assert_code(decode_avro_value(&envelope(&over)), VALUE_LIMIT);
    assert_code(decode_payload::<Vec<()>>(&envelope(&over)), VALUE_LIMIT);
    // Raising the limit admits the larger frame.
    decode_within(&over, values(limit + 1)).expect("raised limit");
}

/// A small frame cannot declare millions of items: each one needs a byte, so
/// the block count check refuses the frame before any item is decoded, and the
/// value limit stops a frame that spends a byte on every item.
#[test]
fn many_cheap_items_are_refused() {
    // 1,000,000 nulls declared, one present.
    assert_code(
        decode(&frame(&[0x0c, 0x80, 0x89, 0x7a, 0x00, 0x00])),
        BLOCK_COUNT,
    );

    // Many small blocks of nulls, each honest, add up past the limit.
    let mut datum = vec![0x0c];
    for _ in 0..64 {
        datum.extend_from_slice(&[0x02, 0x00]);
    }
    datum.push(0x00);
    let bytes = frame(&datum);
    assert_code(decode_within(&bytes, values(64)), VALUE_LIMIT);
    let decoded = decode_within(&bytes, values(65)).expect("65 values");
    assert_eq!(decoded, AvroValue::Array(vec![AvroValue::Null; 64]));
}

/// The value count belongs to one decode call, not to the limits or the
/// process.
#[test]
fn value_limit_is_per_call() {
    let bytes = null_array_frame(3);
    for _ in 0..3 {
        decode_within(&bytes, values(4)).expect("each call counts from zero");
    }
}

/// The value limit holds for values that nest instead of growing one array.
#[test]
fn value_limit_counts_nested_values() {
    let bytes = nested_array_frame(100);
    assert_code(decode_within(&bytes, values(100)), VALUE_LIMIT);
    decode_within(&bytes, values(101)).expect("101 values");
}

#[test]
fn block_counts_beyond_the_input_are_refused() {
    let cases: [(&str, &[u8]); 8] = [
        (
            "array count past end",
            &[0x0c, 0xfe, 0xff, 0xff, 0xff, 0x0f],
        ),
        ("array count one past end", &[0x0c, 0x06, 0x00, 0x00]),
        (
            "map count past end",
            &[0x0e, 0x80, 0x89, 0x7a, 0x00, 0x00, 0x00],
        ),
        (
            "max i64 array count",
            &[
                0x0c, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
            ],
        ),
        (
            "negative count past declared bytes",
            &[0x0c, 0xff, 0xff, 0xff, 0xff, 0x0f, 0x00, 0x00],
        ),
        (
            "second block count past end",
            &[0x0c, 0x02, 0x00, 0x80, 0x89, 0x7a, 0x00],
        ),
        (
            "nested count past end",
            &[0x0c, 0x02, 0x0c, 0x80, 0x89, 0x7a, 0x00, 0x00],
        ),
        (
            "negative max i64 with size in end",
            &[
                0x0c, 0xfd, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x02, 0x00, 0x00,
            ],
        ),
    ];
    for (name, datum) in cases {
        let result = decode(&frame(datum));
        assert!(
            matches!(&result, Err(Error::Codec(message)) if message.starts_with(BLOCK_COUNT)),
            "{name}: {result:?}"
        );
    }
}

/// Counts and sizes that cannot be read as a block header are framing errors.
#[test]
fn malformed_block_headers_stay_framing_errors() {
    let cases: [(&str, &[u8]); 11] = [
        (
            "min i64 array count",
            &[
                0x0c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
            ],
        ),
        (
            "min i64 map count",
            &[
                0x0e, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
            ],
        ),
        (
            "count over 64 bits",
            &[
                0x0c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02,
            ],
        ),
        (
            "count over 10 bytes",
            &[
                0x0c, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00,
            ],
        ),
        (
            "block size over 64 bits",
            &[
                0x0c, 0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02,
            ],
        ),
        (
            "max i64 block size",
            &[
                0x0c, 0x01, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x00, 0x00,
            ],
        ),
        ("negative block size", &[0x0c, 0x01, 0x01, 0x00, 0x00]),
        ("truncated count", &[0x0c, 0x80]),
        ("block size past remaining", &[0x0c, 0x01, 0x14, 0x00, 0x00]),
        // A declared block size must match the bytes its items use, as Go's
        // and Python's readers require (avro-value-v1-block-size-mismatch-rejected).
        ("block size mismatch", &[0x0c, 0x01, 0x00, 0x00, 0x00]),
        (
            "block size too large",
            &[0x0c, 0x01, 0x04, 0x00, 0x00, 0x00],
        ),
    ];
    for (name, datum) in cases {
        let result = decode(&frame(datum));
        assert!(
            matches!(&result, Err(Error::Codec(message)) if message.starts_with(FRAMING)),
            "{name}: {result:?}"
        );
    }
}

/// A block with an honest declared size still decodes.
#[test]
fn sized_blocks_decode() {
    // Two nulls in a block of count -2 and size 2, then a long in a block of
    // count -1 and size 2.
    let bytes = frame(&[0x0c, 0x03, 0x04, 0x00, 0x00, 0x01, 0x04, 0x04, 0x0e, 0x00]);
    assert_eq!(
        decode(&bytes).expect("sized blocks"),
        AvroValue::Array(vec![AvroValue::Null, AvroValue::Null, AvroValue::Long(7)])
    );
}

/// The scan refuses other malformed values Apache Avro would read loosely.
#[test]
fn malformed_values_are_framing_errors() {
    let cases: [(&str, &[u8]); 4] = [
        ("boolean byte 2", &[0x02, 0x02]),
        (
            "long over 64 bits",
            &[
                0x04, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f,
            ],
        ),
        ("negative string length", &[0x0a, 0x01]),
        ("invalid map key", &[0x0e, 0x02, 0x02, 0xff, 0x00, 0x00]),
    ];
    for (name, datum) in cases {
        let result = decode(&frame(datum));
        assert!(
            matches!(&result, Err(Error::Codec(message)) if message.starts_with(FRAMING)),
            "{name}: {result:?}"
        );
    }
}

/// A hostile block count is refused before Apache Avro reserves room for it.
/// The allocation side is checked in `tests/avro_decode_limits.rs`.
#[test]
fn block_count_refusal_precedes_the_decode() {
    // 500,000,000 is under Apache Avro's own 512 MiB length cap, so Apache
    // Avro alone would reserve room for that many values.
    let mut datum = vec![0x0c];
    append_long(&mut datum, 500_000_000);
    datum.extend_from_slice(&[0x00, 0x00]);
    assert_code(decode(&frame(&datum)), BLOCK_COUNT);
}

#[test]
fn depth_limit_is_configurable_downward() {
    decode(&nested_array_frame(1024)).expect("the default admits 1,024 levels");
    assert_code(decode(&nested_array_frame(1025)), FRAMING);
    decode(&nested_map_frame(1024)).expect("the default admits 1,024 map levels");
    assert_code(decode(&nested_map_frame(1025)), FRAMING);

    // The Server's Avro JSON limit.
    decode_within(&nested_array_frame(64), depth(64)).expect("64 levels");
    assert_code(decode_within(&nested_array_frame(65), depth(64)), FRAMING);
    decode_within(&nested_map_frame(2), depth(2)).expect("two map levels");
    assert_code(decode_within(&nested_map_frame(2), depth(1)), FRAMING);

    // The limit can't be raised past what the encoder writes.
    assert_code(
        decode_within(&nested_array_frame(1025), depth(2048)),
        FRAMING,
    );

    let error = decode(&nested_array_frame(1025)).expect_err("too deep");
    assert_eq!(
        error.to_string(),
        "codec error: invalid_payload_framing: Avro Value nesting exceeds 1024 levels"
    );
}

/// The scan keeps its own stack, so even a very deep frame is refused
/// without recursion.
#[test]
fn very_deep_frames_are_refused_without_recursion() {
    let bytes = nested_array_frame(200_000);
    let refusal = std::thread::Builder::new()
        .stack_size(64 * 1024)
        .spawn(move || {
            crate::avro_decode::scan_datum(&bytes[10..], AvroDecodeLimits::new())
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
        .expect("spawn")
        .join()
        .expect("no overflow");
    assert_eq!(
        refusal.expect_err("too deep"),
        "codec error: invalid_payload_framing: Avro Value nesting exceeds 1024 levels"
    );
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
enum Tree {
    Leaf(()),
    Items(Vec<Tree>),
    Named { k: Box<Tree> },
}

/// Reading doesn't recurse, but everything done with a value afterwards does,
/// also converting it to an application's own type and back. A thread with
/// Tokio's 2 MiB default has to manage the deepest one until it is gone. An
/// optimized build has to do so with half of that, so a lost margin shows.
#[test]
fn deepest_values_live_and_die_on_a_small_stack() {
    let stack = if cfg!(debug_assertions) { 2 } else { 1 } * 1024 * 1024;
    // An array, the deepest value that still fits into it, and a branch that
    // doesn't exist: the finished value is dropped with the error.
    let mut damaged = nested_array_frame(1023);
    damaged.splice(10..10, [0x0c, 0x04]);
    damaged.push(0x7e);
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            for bytes in [nested_array_frame(1024), nested_map_frame(1024)] {
                let value = decode(&bytes).expect("1,024 levels decode");
                let copy = value.clone();
                assert!(copy == value);
                assert!(format!("{copy:?}").len() > 1024);
                assert!(serde_json::to_string(&copy).expect("serialize").len() > 1024);
                let json = copy.into_json().expect("JSON");
                let typed: Value = value.deserialize().expect("deserialize");
                assert!(typed.clone() == json);
                let tree: Tree = decode(&bytes).unwrap().deserialize().expect("own type");
                assert!(tree == tree.clone());
                assert_eq!(
                    encode_payload(&tree, DEFAULT_CODEC).expect("encode"),
                    envelope(&bytes)
                );
            }
            assert_eq!(
                decode(&damaged).expect_err("damaged").to_string(),
                "codec error: invalid_payload_framing: invalid Value union branch 63"
            );
        })
        .expect("spawn")
        .join()
        .expect("no overflow");
}

/// A workflow gets the deepest value from an activity, and once more from its
/// history. The SDK copies recorded results on the way. A worker has less than
/// Tokio's 2 MiB left when it does so, hence half of that in every build.
#[test]
fn deepest_values_replay_on_a_small_stack() {
    fn environment() -> crate::testing::WorkflowEnvironment {
        let mut environment = crate::testing::WorkflowEnvironment::new().expect("environment");
        environment.register_workflow("deepest", |ctx, _| async move {
            let result = ctx.activity("deepest", json!([])).await?;
            let mut value = &result;
            let mut levels = 0;
            while let Some(inner) = value.get("k") {
                value = inner;
                levels += 1;
            }
            Ok(json!(levels))
        });
        environment.register_activity("deepest", |_, _| async {
            Ok((0..1024).fold(Value::Null, |inner, _| {
                Value::Object([("k".to_string(), inner)].into_iter().collect())
            }))
        });
        environment
    }
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(|| {
            let mut first = environment();
            let ran = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(first.run_workflow("deepest", ()))
                .expect("run");
            assert_eq!(ran, json!(1024));
            let history = first.last_history().expect("history");
            assert!(environment().replay(history).expect("replay").completed);
        })
        .expect("spawn")
        .join()
        .expect("replay the deepest value");
}

#[test]
fn scan_reports_the_deepest_nesting() {
    let limits = AvroDecodeLimits::new();
    let scan = |bytes: &[u8]| crate::avro_decode::scan_datum(&bytes[10..], limits);
    assert_eq!(scan(&frame(&[0x00])).unwrap(), 0);
    assert_eq!(scan(&null_array_frame(3)).unwrap(), 1);
    assert_eq!(scan(&nested_array_frame(40)).unwrap(), 40);
    assert_eq!(scan(&nested_map_frame(9)).unwrap(), 9);
}

#[test]
fn typed_decode_takes_limits() {
    let bytes = null_array_frame(3);
    assert_code(
        decode_payload_with_limits::<Vec<()>>(&envelope(&bytes), values(3)),
        VALUE_LIMIT,
    );
    assert_eq!(
        decode_payload_with_limits::<Vec<()>>(&envelope(&bytes), values(4)).unwrap(),
        vec![(); 3]
    );
}

/// Legitimate large arrays and maps decode within the defaults.
#[test]
fn large_legitimate_payloads_decode() {
    let longs = AvroValue::Array((0..100_000).map(AvroValue::Long).collect());
    let encoded = encode_avro_value(&longs).expect("encode longs");
    assert_eq!(decode_avro_value(&encoded).expect("decode longs"), longs);

    let map = AvroValue::Map(
        (0..20_000)
            .map(|index| {
                (
                    format!("key-{index}"),
                    AvroValue::Array(vec![AvroValue::String(index.to_string())]),
                )
            })
            .collect(),
    );
    let encoded = encode_avro_value(&map).expect("encode map");
    assert_eq!(decode_avro_value(&encoded).expect("decode map"), map);
}
