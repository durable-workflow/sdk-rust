//! Encoding deeply nested values (sdk-rust#579). The encoder and the decoder
//! don't recurse. Serde does, so a deep value is converted on a stack sized
//! for it.

use super::*;
use crate::avro_decode::{walk, Check, Step};

const NESTING: &str = "invalid_payload_framing: Avro Value nesting exceeds 1024 levels";
const TWO_MEBIBYTES: usize = 2 * 1024 * 1024;

/// `levels` arrays, each holding the next, around a null.
fn nested_arrays(levels: usize) -> AvroValue {
    (0..levels).fold(AvroValue::Null, |value, _| AvroValue::Array(vec![value]))
}

/// `levels` maps, each holding the next under key `k`, around a null.
fn nested_maps(levels: usize) -> AvroValue {
    (0..levels).fold(AvroValue::Null, |value, _| {
        AvroValue::Map(BTreeMap::from([("k".to_string(), value)]))
    })
}

/// Arrays and maps in turn, `levels` in all, with a sibling at every level.
fn nested_mixed(levels: usize) -> AvroValue {
    (0..levels).fold(AvroValue::String("leaf".into()), |value, level| {
        if level % 2 == 0 {
            AvroValue::Array(vec![AvroValue::Long(level as i64), value])
        } else {
            AvroValue::Map(BTreeMap::from([
                ("a".to_string(), value),
                ("b".to_string(), AvroValue::Boolean(true)),
            ]))
        }
    })
}

/// `levels` JSON arrays, or objects, each holding the next, around a null.
fn nested_json(levels: usize, objects: bool) -> Value {
    (0..levels).fold(Value::Null, |value, _| {
        if objects {
            // Not `json!`, which would serialize the whole value each time.
            Value::Object(serde_json::Map::from_iter([("k".to_string(), value)]))
        } else {
            Value::Array(vec![value])
        }
    })
}

/// The frame of `levels` arrays around a null, written out by hand.
fn nested_array_frame(levels: usize) -> Vec<u8> {
    let mut bytes = AVRO_SINGLE_OBJECT_MAGIC.to_vec();
    bytes.extend_from_slice(&AVRO_VALUE_SCHEMA_FINGERPRINT);
    bytes.extend_from_slice(&[0x0c, 0x02].repeat(levels));
    bytes.push(0x00);
    bytes.resize(bytes.len() + levels, 0x00);
    bytes
}

/// The frame of `levels` maps around a null under key `k`, written out by
/// hand.
fn nested_map_frame(levels: usize) -> Vec<u8> {
    let mut bytes = AVRO_SINGLE_OBJECT_MAGIC.to_vec();
    bytes.extend_from_slice(&AVRO_VALUE_SCHEMA_FINGERPRINT);
    bytes.extend_from_slice(&[0x0e, 0x02, 0x02, b'k'].repeat(levels));
    bytes.push(0x00);
    bytes.resize(bytes.len() + levels, 0x00);
    bytes
}

fn frame_bytes(envelope: &PayloadEnvelope) -> Vec<u8> {
    BASE64.decode(&envelope.blob).expect("base64 frame")
}

/// Runs `test` on a thread with Tokio's default worker stack.
fn on_a_two_mebibyte_thread(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(TWO_MEBIBYTES)
        .spawn(test)
        .expect("spawn")
        .join()
        .expect("no overflow");
}

/// Takes a deep value apart one level at a time, since dropping one far past
/// the limit would recurse.
fn dismantle(mut value: AvroValue) {
    loop {
        value = match value {
            AvroValue::Array(mut items) => match items.pop() {
                Some(item) => item,
                None => return,
            },
            AvroValue::Map(mut entries) => match entries.pop_first() {
                Some((_, item)) => item,
                None => return,
            },
            _ => return,
        };
    }
}

fn dismantle_json(mut value: Value) {
    loop {
        value = match value {
            Value::Array(mut items) => match items.pop() {
                Some(item) => item,
                None => return,
            },
            Value::Object(mut members) => match members.remove("k") {
                Some(item) => item,
                None => return,
            },
            _ => return,
        };
    }
}

#[track_caller]
fn assert_nesting_refused<T: std::fmt::Debug>(result: Result<T>) {
    match result {
        Err(Error::Codec(message)) => assert_eq!(message, NESTING),
        other => panic!("expected {NESTING}, got {other:?}"),
    }
}

/// A worker can echo back the deepest payload the decoder accepts: the value
/// encodes, decodes, clones and drops on a 2 MiB Tokio worker stack.
#[test]
fn deepest_values_encode_on_a_two_mebibyte_thread() {
    on_a_two_mebibyte_thread(|| {
        for value in [nested_arrays(1024), nested_maps(1024), nested_mixed(1024)] {
            let encoded = encode_avro_value(&value).expect("1,024 levels encode");
            let decoded = decode_avro_value(&encoded).expect("1,024 levels decode");
            assert!(decoded == value, "round trip at 1,024 levels");
            let copy = decoded.clone();
            drop(decoded);
            drop(copy);
            drop(value);
        }
    });
}

/// Typed payloads take the same path: a 1,024-level JSON value decoded from
/// a payload is serialized, encoded and decoded again on a 2 MiB stack.
#[test]
fn deepest_typed_values_encode_on_a_two_mebibyte_thread() {
    on_a_two_mebibyte_thread(|| {
        for objects in [false, true] {
            let value = nested_json(1024, objects);
            let encoded = encode_payload(&value, DEFAULT_CODEC).expect("1,024 levels encode");
            let decoded: Value = decode_payload(&encoded).expect("1,024 levels decode");
            assert!(decoded == value, "typed round trip at 1,024 levels");
            let again = encode_payload(&decoded, DEFAULT_CODEC).expect("echo encodes");
            assert_eq!(again, encoded);
            drop(decoded);
            drop(value);
        }
    });
}

/// Deep values are written exactly as the wire format lays them out, on
/// either side of the depth from which Serde gets a larger stack.
#[test]
fn deep_values_encode_byte_for_byte() {
    for levels in [0, 1, 7, 8, 9, 31, 32, 33, 64, 65, 200, 1023, 1024] {
        let arrays = encode_avro_value(&nested_arrays(levels)).expect("arrays");
        assert_eq!(frame_bytes(&arrays), nested_array_frame(levels), "{levels}");
        let maps = encode_avro_value(&nested_maps(levels)).expect("maps");
        assert_eq!(frame_bytes(&maps), nested_map_frame(levels), "{levels}");
        let typed = encode_payload(&nested_json(levels, false), DEFAULT_CODEC).expect("typed");
        assert_eq!(typed, arrays, "{levels}");
        let objects = encode_payload(&nested_json(levels, true), DEFAULT_CODEC).expect("typed");
        assert_eq!(objects, maps, "{levels}");
    }
}

/// The encoder refuses a value no SDK decodes, with the decoder's refusal.
#[test]
fn values_deeper_than_the_limit_are_refused() {
    on_a_two_mebibyte_thread(|| {
        assert_nesting_refused(encode_avro_value(&nested_arrays(1025)));
        assert_nesting_refused(encode_avro_value(&nested_maps(1025)));
        assert_nesting_refused(encode_avro_value(&nested_mixed(1025)));
        assert_nesting_refused(encode_avro_value(&AvroValue::Array(vec![
            AvroValue::Null,
            nested_maps(1024),
        ])));
        assert_nesting_refused(PayloadEnvelope::avro_value(&nested_arrays(1025)));
        assert_nesting_refused(encode_payload(&nested_json(1025, false), DEFAULT_CODEC));
        assert_nesting_refused(encode_payload(&nested_json(1025, true), DEFAULT_CODEC));

        // The decoder refuses the same depth with the same message.
        let decoded = decode_avro_value(&PayloadEnvelope {
            codec: DEFAULT_CODEC.to_string(),
            blob: BASE64.encode(nested_array_frame(1025)),
        });
        assert_nesting_refused(decoded);
    });
}

/// Neither measuring an Avro value nor serializing a typed one recurses past
/// the limit, so a value far deeper is refused on a small stack instead of
/// overflowing it.
#[test]
fn very_deep_values_are_refused_without_recursion() {
    let value = nested_arrays(200_000);
    let value = std::thread::Builder::new()
        .stack_size(64 * 1024)
        .spawn(move || {
            assert_nesting_refused(crate::avro_decode::check_value(&value));
            assert_nesting_refused(encode_avro_value(&value));
            value
        })
        .expect("spawn")
        .join()
        .expect("no overflow");
    dismantle(value);

    for objects in [false, true] {
        let value = nested_json(200_000, objects);
        let value = std::thread::Builder::new()
            .stack_size(TWO_MEBIBYTES)
            .spawn(move || {
                assert_nesting_refused(encode_payload(&value, DEFAULT_CODEC));
                value
            })
            .expect("spawn")
            .join()
            .expect("no overflow");
        dismantle_json(value);
    }
}

/// How deep `value` nests: the lowest limit that lets it through.
fn depth(value: &AvroValue) -> usize {
    (1..=AvroDecodeLimits::MAX_DEPTH)
        .find(|levels| {
            let mut check = Check::new(AvroDecodeLimits::new().with_max_depth(*levels));
            walk(value, |step| match step {
                Step::Value(value, around) => check.value(value, around),
                Step::Key(_) | Step::End => Ok(()),
            })
            .is_ok()
        })
        .expect("a depth within the limit")
}

#[test]
fn the_encoder_counts_levels_as_the_decoder_does() {
    // The deepest branch counts, wherever it is.
    let value = AvroValue::Map(BTreeMap::from([
        ("a".to_string(), nested_arrays(3)),
        ("b".to_string(), AvroValue::Null),
        ("c".to_string(), nested_arrays(5)),
        ("d".to_string(), nested_arrays(2)),
    ]));
    for (value, levels) in [
        (AvroValue::Array(vec![nested_arrays(1)]), 2),
        (
            AvroValue::Map(BTreeMap::from([("k".into(), nested_maps(1))])),
            2,
        ),
        (nested_arrays(40), 40),
        (nested_maps(9), 9),
        (nested_mixed(33), 33),
        (value, 6),
    ] {
        assert_eq!(depth(&value), levels);
        let frame = frame_bytes(&encode_avro_value(&value).unwrap());
        let read = |levels| {
            let limits = AvroDecodeLimits::new().with_max_depth(levels);
            crate::avro_decode::read_datum(&frame[10..], limits)
        };
        assert_eq!(read(levels).unwrap(), value);
        assert!(read(levels - 1).is_err());
    }
    assert_eq!(
        NESTING,
        format!(
            "invalid_payload_framing: Avro Value nesting exceeds {} levels",
            AvroDecodeLimits::MAX_DEPTH
        )
    );
}

/// Serde enums with data become maps keyed by the variant, a level of their
/// own, and the typed encoder counts them as the value's nesting does.
#[test]
fn typed_nesting_counts_enum_variants() {
    #[derive(Serialize)]
    enum Newtype {
        Leaf,
        Node(Box<Newtype>),
    }

    #[derive(Serialize)]
    enum Tuple {
        Leaf,
        Node(Box<Tuple>, u8),
    }

    #[derive(Serialize)]
    enum Fields {
        Leaf,
        Node { next: Box<Fields> },
    }

    #[derive(Serialize)]
    struct Linked {
        next: Option<Box<Linked>>,
    }

    fn newtype(levels: usize) -> Newtype {
        (0..levels).fold(Newtype::Leaf, |value, _| Newtype::Node(Box::new(value)))
    }
    fn tuple(levels: usize) -> Tuple {
        (0..levels).fold(Tuple::Leaf, |value, _| Tuple::Node(Box::new(value), 7))
    }
    fn fields(levels: usize) -> Fields {
        (0..levels).fold(Fields::Leaf, |value, _| Fields::Node {
            next: Box::new(value),
        })
    }
    fn linked(levels: usize) -> Linked {
        (1..levels).fold(Linked { next: None }, |value, _| Linked {
            next: Some(Box::new(value)),
        })
    }

    #[track_caller]
    fn check<T: Serialize>(value: &T, levels: usize) {
        let converted = AvroValue::from_serialize(value).expect("within the limit");
        assert_eq!(depth(&converted), levels);
        encode_avro_value(&converted).expect("encodes");
    }

    on_a_two_mebibyte_thread(|| {
        // A newtype variant is one map; tuple and struct variants are a map
        // around an array or a map.
        check(&newtype(1024), 1024);
        check(&tuple(512), 1024);
        check(&fields(512), 1024);
        // Options and boxes add no level.
        check(&linked(1024), 1024);

        assert_nesting_refused(AvroValue::from_serialize(&newtype(1025)));
        assert_nesting_refused(AvroValue::from_serialize(&tuple(513)));
        assert_nesting_refused(AvroValue::from_serialize(&fields(513)));
        assert_nesting_refused(AvroValue::from_serialize(&linked(1025)));
    });
}

/// Converting a serialized value keeps every rule of the recursive
/// conversion it replaced: options and newtypes unwrap, the last of
/// repeated keys wins, and the first bad value decides the error.
#[test]
fn typed_values_convert_as_before() {
    #[derive(Serialize)]
    struct Wrapper(Option<Vec<u8>>);

    #[derive(Serialize)]
    enum Shape {
        Unit,
        Newtype(i8),
        Tuple(u16, char),
        Struct { side: f32 },
    }

    let value = json!({
        "list": [1, -2, 3.5, "x", null, true, [], {}],
        "nested": {"b": [{"c": [null]}], "a": 9},
    });
    let converted = AvroValue::from_serialize(&value).unwrap();
    assert_eq!(
        converted,
        AvroValue::Map(BTreeMap::from([
            (
                "list".to_string(),
                AvroValue::Array(vec![
                    AvroValue::Long(1),
                    AvroValue::Long(-2),
                    AvroValue::Double(3.5),
                    AvroValue::String("x".into()),
                    AvroValue::Null,
                    AvroValue::Boolean(true),
                    AvroValue::Array(vec![]),
                    AvroValue::Map(BTreeMap::new()),
                ]),
            ),
            (
                "nested".to_string(),
                AvroValue::Map(BTreeMap::from([
                    ("a".to_string(), AvroValue::Long(9)),
                    (
                        "b".to_string(),
                        AvroValue::Array(vec![AvroValue::Map(BTreeMap::from([(
                            "c".to_string(),
                            AvroValue::Array(vec![AvroValue::Null]),
                        )]))]),
                    ),
                ])),
            ),
        ]))
    );

    assert_eq!(
        AvroValue::from_serialize(&Wrapper(Some(vec![1, 2]))).unwrap(),
        AvroValue::Array(vec![AvroValue::Long(1), AvroValue::Long(2)])
    );
    assert_eq!(
        AvroValue::from_serialize(&Wrapper(None)).unwrap(),
        AvroValue::Null
    );
    assert_eq!(
        AvroValue::from_serialize(&(
            Shape::Unit,
            Shape::Newtype(-1),
            Shape::Tuple(2, 'z'),
            Shape::Struct { side: 0.5 }
        ))
        .unwrap(),
        AvroValue::Array(vec![
            AvroValue::String("Unit".into()),
            AvroValue::Map(BTreeMap::from([(
                "Newtype".to_string(),
                AvroValue::Long(-1)
            )])),
            AvroValue::Map(BTreeMap::from([(
                "Tuple".to_string(),
                AvroValue::Array(vec![AvroValue::Long(2), AvroValue::String("z".into())])
            )])),
            AvroValue::Map(BTreeMap::from([(
                "Struct".to_string(),
                AvroValue::Map(BTreeMap::from([(
                    "side".to_string(),
                    AvroValue::Double(0.5)
                )]))
            )])),
        ])
    );

    // The first bad value in serialization order decides the error.
    let error =
        AvroValue::from_serialize(&(BTreeMap::from([(1u8, 2u8)]), u64::MAX, f64::NAN)).unwrap_err();
    assert!(error.to_string().contains("invalid_map_key"), "{error}");
    let error = AvroValue::from_serialize(&(vec![u64::MAX], f64::NAN)).unwrap_err();
    assert!(error.to_string().contains("integer_overflow"), "{error}");
    let error = AvroValue::from_serialize(&vec![
        BTreeMap::from([("a", f64::NAN)]),
        BTreeMap::from([("b", 1.0)]),
    ])
    .unwrap_err();
    assert!(error.to_string().contains("non_finite_float"), "{error}");
}
