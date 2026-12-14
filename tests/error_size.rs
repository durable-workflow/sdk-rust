//! `durable_workflow::Error` stays small enough that `Result<T, Error>` does not
//! trip Clippy's `result_large_err` lint in applications (#505). CI also runs
//! this with `serde_json/preserve_order`, which another crate in an
//! application can enable and which makes `serde_json::Value` larger.

/// Clippy's default `large-error-threshold`: errors this large or larger are
/// reported by `result_large_err`.
const CLIPPY_LARGE_ERROR_THRESHOLD: usize = 128;

#[test]
fn error_is_below_the_clippy_large_error_threshold() {
    let size = std::mem::size_of::<durable_workflow::Error>();
    assert!(
        size < CLIPPY_LARGE_ERROR_THRESHOLD,
        "durable_workflow::Error is {size} bytes; box the payload of the variant that grew"
    );
}
