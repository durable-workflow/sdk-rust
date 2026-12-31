//! Process-wide Avro decode limits and allocation bounds (sdk-rust#573).
//!
//! These tests run in their own binary because one of them changes the
//! process-wide limits and another counts allocations.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use durable_workflow::{
    avro_decode_limits, decode_avro_value, decode_payload, encode_avro_value,
    set_avro_decode_limits, AvroDecodeLimits, AvroValue, Error, PayloadEnvelope, DEFAULT_CODEC,
};

/// Counts the bytes each thread allocates, so tests running in parallel do
/// not see each other's allocations.
struct CountingAllocator;

thread_local! {
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATED.try_with(|allocated| allocated.set(allocated.get() + layout.size()));
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

fn allocated() -> usize {
    ALLOCATED.with(Cell::get)
}

const HEADER: [u8; 10] = [0xc3, 0x01, 0xe2, 0xa3, 0x3d, 0xff, 0x55, 0x80, 0x22, 0x37];

fn envelope(datum: &[u8]) -> PayloadEnvelope {
    let mut bytes = HEADER.to_vec();
    bytes.extend_from_slice(datum);
    PayloadEnvelope {
        codec: DEFAULT_CODEC.to_string(),
        blob: BASE64.encode(bytes),
    }
}

fn codec_message<T: std::fmt::Debug>(result: Result<T, Error>) -> String {
    match result {
        Err(Error::Codec(message)) => message,
        other => panic!("expected a codec error, got {other:?}"),
    }
}

/// A frame of a few bytes cannot make the decoder reserve room for the items
/// it declares. Apache Avro alone would reserve room for 500,000,000 values
/// here, many gigabytes.
#[test]
fn hostile_block_counts_are_refused_without_large_allocations() {
    let hostile = [
        // An array declaring i64::MAX items.
        envelope(&[
            0x0c, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
        ]),
        // An array declaring 500,000,000 items.
        envelope(&[0x0c, 0x80, 0x94, 0xeb, 0xdc, 0x03, 0x00, 0x00]),
        // A map declaring 500,000,000 entries.
        envelope(&[0x0e, 0x80, 0x94, 0xeb, 0xdc, 0x03, 0x00, 0x00]),
    ];
    let before = allocated();
    for _ in 0..100 {
        for envelope in &hostile {
            let message = codec_message(decode_avro_value(envelope));
            assert!(
                message.starts_with("avro_block_count_exceeds_input: "),
                "{message}"
            );
        }
    }
    let grown = allocated() - before;
    assert!(grown < 1 << 20, "300 refusals allocated {grown} bytes");
}

/// The process-wide limits reach every decode that does not pass its own.
#[test]
fn process_limits_apply_to_every_decode() {
    let three_nulls = envelope(&[0x0c, 0x06, 0x00, 0x00, 0x00, 0x00]);
    let three_levels = envelope(&[0x0c, 0x02, 0x0c, 0x02, 0x0c, 0x02, 0x00, 0x00, 0x00, 0x00]);
    assert_eq!(avro_decode_limits(), AvroDecodeLimits::default());
    decode_avro_value(&three_nulls).expect("defaults");
    decode_avro_value(&three_levels).expect("defaults");

    set_avro_decode_limits(AvroDecodeLimits::new().with_max_values(3).with_max_depth(2));
    assert_eq!(avro_decode_limits().max_values(), 3);
    assert_eq!(avro_decode_limits().max_depth(), 2);
    let message = codec_message(decode_avro_value(&three_nulls));
    assert!(
        message.starts_with("avro_value_limit_exceeded: "),
        "{message}"
    );
    let message = codec_message(decode_payload::<Vec<()>>(&three_nulls));
    assert!(
        message.starts_with("avro_value_limit_exceeded: "),
        "{message}"
    );
    let message = codec_message(decode_avro_value(&three_levels));
    assert!(
        message.starts_with("invalid_payload_framing: Avro Value nesting exceeds 2 levels"),
        "{message}"
    );

    // The encoder writes nothing that these limits don't let a worker read.
    let nulls = |count| AvroValue::Array(vec![AvroValue::Null; count]);
    encode_avro_value(&nulls(2)).expect("at the limit");
    let message = codec_message(encode_avro_value(&nulls(3)));
    assert!(
        message.starts_with("avro_value_limit_exceeded: "),
        "{message}"
    );
    let entry = |value| AvroValue::Map([("key".to_string(), value)].into());
    encode_avro_value(&entry(AvroValue::Null)).expect("a key counts, too");
    let message = codec_message(encode_avro_value(&entry(nulls(1))));
    assert!(
        message.starts_with("avro_value_limit_exceeded: "),
        "{message}"
    );
    let nested = (0..2).fold(nulls(0), |value, _| AvroValue::Array(vec![value]));
    let message = codec_message(encode_avro_value(&nested));
    assert!(
        message.starts_with("invalid_payload_framing: Avro Value nesting exceeds 2 levels"),
        "{message}"
    );

    set_avro_decode_limits(AvroDecodeLimits::default());
    assert_eq!(avro_decode_limits(), AvroDecodeLimits::default());
    decode_avro_value(&three_nulls).expect("defaults restored");
    decode_avro_value(&three_levels).expect("defaults restored");
}
