//! Decode limits for binary Avro Value payloads (sdk-rust#573).
//!
//! Every Durable Workflow SDK applies the same limits, so a payload decodes, or
//! is refused, the same way in each language. Apache Avro's decoder has no
//! value-count or nesting limit, reserves room for an array or map block
//! before reading its items, and recurses once per nested value. So the SDK
//! first walks the datum with [`scan_datum`], which builds nothing and keeps
//! an explicit stack, and hands Apache Avro only a datum that is well formed
//! and within the limits. A datum nested deeper than the caller's stack is
//! known to allow is decoded on a thread with a stack sized for it.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{Error, Result};

/// Limits on the work of decoding one binary Avro Value payload.
///
/// The defaults are the same in every Durable Workflow SDK:
/// [`DEFAULT_MAX_VALUES`](Self::DEFAULT_MAX_VALUES) values and a nesting depth
/// of [`MAX_DEPTH`](Self::MAX_DEPTH). Each limit applies to one payload decode
/// on its own.
///
/// Every decode in the process uses the limits set with
/// [`set_avro_decode_limits`], the defaults unless it was called.
/// [`decode_avro_value_with_limits`](crate::decode_avro_value_with_limits) and
/// [`decode_payload_with_limits`](crate::decode_payload_with_limits) take them
/// for one call.
///
/// ```
/// use durable_workflow::AvroDecodeLimits;
///
/// // The Server's Avro JSON depth limit.
/// let limits = AvroDecodeLimits::new().with_max_depth(64);
/// assert_eq!(limits.max_values(), AvroDecodeLimits::DEFAULT_MAX_VALUES);
/// assert_eq!(limits.max_depth(), 64);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AvroDecodeLimits {
    max_values: usize,
    max_depth: usize,
}

impl AvroDecodeLimits {
    /// The default limit on the values one payload decodes to: 1,048,576.
    pub const DEFAULT_MAX_VALUES: usize = 1 << 20;

    /// The default nesting limit for arrays and maps, which is also the
    /// highest one: 1,024. The SDK encoders never write deeper values, and
    /// recorded histories may hold values this deep, so the default is not
    /// lowered.
    pub const MAX_DEPTH: usize = 1024;

    /// The default limits.
    pub const fn new() -> Self {
        Self {
            max_values: Self::DEFAULT_MAX_VALUES,
            max_depth: Self::MAX_DEPTH,
        }
    }

    /// Limit the values one payload may decode to.
    ///
    /// Each value counts once, whatever its kind: the top-level value, every
    /// array item and every map value, nested ones included. Each map key
    /// counts once as well, so a top-level array may hold one item fewer than
    /// the limit. A payload over the limit is refused with
    /// `avro_value_limit_exceeded`. Zero selects
    /// [`DEFAULT_MAX_VALUES`](Self::DEFAULT_MAX_VALUES).
    #[must_use]
    pub const fn with_max_values(mut self, max_values: usize) -> Self {
        self.max_values = if max_values == 0 {
            Self::DEFAULT_MAX_VALUES
        } else {
            max_values
        };
        self
    }

    /// Lower the nesting limit for arrays and maps: a limit of `n` admits `n`
    /// arrays or maps nested inside one another. A deeper payload is refused
    /// with `invalid_payload_framing`.
    ///
    /// The limit can only be lowered. Zero, or a number above
    /// [`MAX_DEPTH`](Self::MAX_DEPTH), selects `MAX_DEPTH`. Setting 64 matches
    /// the Server's limit for Avro JSON payloads. A lower limit also refuses
    /// deeper values already recorded in workflow histories, so lower it only
    /// when no recorded payload is that deep.
    #[must_use]
    pub const fn with_max_depth(mut self, max_depth: usize) -> Self {
        self.max_depth = if max_depth == 0 || max_depth > Self::MAX_DEPTH {
            Self::MAX_DEPTH
        } else {
            max_depth
        };
        self
    }

    /// The limit on the values one payload may decode to.
    pub const fn max_values(&self) -> usize {
        self.max_values
    }

    /// The nesting limit for arrays and maps.
    pub const fn max_depth(&self) -> usize {
        self.max_depth
    }
}

impl Default for AvroDecodeLimits {
    fn default() -> Self {
        Self::new()
    }
}

static PROCESS_MAX_VALUES: AtomicUsize = AtomicUsize::new(AvroDecodeLimits::DEFAULT_MAX_VALUES);
static PROCESS_MAX_DEPTH: AtomicUsize = AtomicUsize::new(AvroDecodeLimits::MAX_DEPTH);

/// Set the limits every binary Avro payload decode in this process uses.
///
/// This covers every client, worker and offline replay, since they decode
/// payloads, history values and external payloads alike with these limits.
/// Set them once at startup, before any client or worker runs.
/// `set_avro_decode_limits(AvroDecodeLimits::default())` restores the
/// defaults.
pub fn set_avro_decode_limits(limits: AvroDecodeLimits) {
    PROCESS_MAX_VALUES.store(limits.max_values, Ordering::Relaxed);
    PROCESS_MAX_DEPTH.store(limits.max_depth, Ordering::Relaxed);
}

/// The limits binary Avro payload decodes in this process use; see
/// [`set_avro_decode_limits`].
pub fn avro_decode_limits() -> AvroDecodeLimits {
    AvroDecodeLimits::new()
        .with_max_values(PROCESS_MAX_VALUES.load(Ordering::Relaxed))
        .with_max_depth(PROCESS_MAX_DEPTH.load(Ordering::Relaxed))
}

// Union branch indexes of the Value schema, in schema order.
const BRANCH_NULL: i64 = 0;
const BRANCH_BOOLEAN: i64 = 1;
const BRANCH_LONG: i64 = 2;
const BRANCH_DOUBLE: i64 = 3;
const BRANCH_BYTES: i64 = 4;
const BRANCH_STRING: i64 = 5;
const BRANCH_ARRAY: i64 = 6;
const BRANCH_MAP: i64 = 7;

fn framing(message: impl std::fmt::Display) -> Error {
    Error::Codec(format!("invalid_payload_framing: {message}"))
}

fn truncated() -> Error {
    framing("truncated Avro Value datum")
}

/// An array or map whose items are being read.
struct Container {
    map: bool,
    /// Items left in the current block.
    left: usize,
    /// Where the current block's items start.
    start: usize,
    /// The current block's declared byte size, if its header has one.
    size: Option<usize>,
}

struct Scanner<'a> {
    data: &'a [u8],
    pos: usize,
    values: usize,
    limits: AvroDecodeLimits,
}

impl Scanner<'_> {
    fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    fn skip(&mut self, count: usize) -> Result<()> {
        if count > self.remaining() {
            return Err(truncated());
        }
        self.pos += count;
        Ok(())
    }

    fn long(&mut self) -> Result<i64> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let Some(&byte) = self.data.get(self.pos) else {
                return Err(truncated());
            };
            self.pos += 1;
            if shift == 63 && byte > 1 {
                break;
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
            }
        }
        Err(framing("Avro long exceeds 64 bits"))
    }

    /// Reads a bytes or string length and checks it against the input.
    fn length(&mut self) -> Result<usize> {
        let length = self.long()?;
        if length < 0 {
            return Err(framing(format_args!("negative Avro length {length}")));
        }
        let length = length as u64;
        if length > self.remaining() as u64 {
            return Err(truncated());
        }
        Ok(length as usize)
    }

    fn text(&mut self) -> Result<()> {
        let length = self.length()?;
        let text = &self.data[self.pos..self.pos + length];
        self.pos += length;
        if std::str::from_utf8(text).is_err() {
            return Err(framing("Avro Value string is not valid UTF-8"));
        }
        Ok(())
    }

    /// Reads an array or map block header: its item count and, after a
    /// negative count, its declared byte size.
    ///
    /// Every array item and map entry of the Value schema takes at least one
    /// byte, its union branch, so a count beyond the bytes left cannot be
    /// honest. It is refused with `avro_block_count_exceeds_input` before
    /// Apache Avro could reserve room for it. Malformed headers are framing
    /// errors.
    fn block(&mut self) -> Result<(usize, Option<usize>)> {
        let count = self.long()?;
        let mut size = None;
        let count = if count < 0 {
            if count == i64::MIN {
                return Err(framing("invalid Avro block count"));
            }
            let declared = self.long()?;
            if declared < 0 {
                return Err(framing(format_args!("negative Avro block size {declared}")));
            }
            if declared as u64 > self.remaining() as u64 {
                return Err(framing(format_args!(
                    "Avro block size {declared} exceeds the {} remaining bytes",
                    self.remaining()
                )));
            }
            size = Some(declared as usize);
            count.unsigned_abs()
        } else {
            count as u64
        };
        if count > self.remaining() as u64 {
            return Err(Error::Codec(format!(
                "avro_block_count_exceeds_input: Avro block count {count} exceeds the {} remaining bytes",
                self.remaining()
            )));
        }
        Ok((count as usize, size))
    }

    /// Records one more decoded value and refuses it past the limit.
    fn count(&mut self) -> Result<()> {
        self.values += 1;
        if self.values > self.limits.max_values {
            return Err(Error::Codec(format!(
                "avro_value_limit_exceeded: Avro Value datum holds more than {} values",
                self.limits.max_values
            )));
        }
        Ok(())
    }

    /// Walks one Value and everything nested in it, in wire order, and
    /// returns the deepest nesting of arrays and maps.
    fn value(&mut self) -> Result<usize> {
        let mut containers: Vec<Container> = Vec::new();
        let mut deepest = 0;
        loop {
            self.count()?;
            match self.long()? {
                BRANCH_NULL => {}
                BRANCH_BOOLEAN => {
                    let Some(&byte) = self.data.get(self.pos) else {
                        return Err(truncated());
                    };
                    self.pos += 1;
                    if byte > 1 {
                        return Err(framing(format_args!(
                            "invalid Avro boolean byte {byte:#04x}"
                        )));
                    }
                }
                BRANCH_LONG => {
                    self.long()?;
                }
                BRANCH_DOUBLE => {
                    let Some(bytes) = self.data.get(self.pos..self.pos + 8) else {
                        return Err(truncated());
                    };
                    let mut le = [0u8; 8];
                    le.copy_from_slice(bytes);
                    self.pos += 8;
                    if !f64::from_le_bytes(le).is_finite() {
                        return Err(framing("Avro Value doubles must be finite"));
                    }
                }
                BRANCH_BYTES => {
                    let length = self.length()?;
                    self.skip(length)?;
                }
                BRANCH_STRING => self.text()?,
                branch @ (BRANCH_ARRAY | BRANCH_MAP) => {
                    if containers.len() >= self.limits.max_depth {
                        return Err(framing(format_args!(
                            "Avro Value nesting exceeds {} levels",
                            self.limits.max_depth
                        )));
                    }
                    containers.push(Container {
                        map: branch == BRANCH_MAP,
                        left: 0,
                        start: 0,
                        size: None,
                    });
                    deepest = deepest.max(containers.len());
                }
                branch => return Err(framing(format_args!("invalid Value union branch {branch}"))),
            }

            // Find the next value to read: the next item of the innermost
            // open container, after closing every container that has ended.
            loop {
                let Some(container) = containers.last_mut() else {
                    return Ok(deepest);
                };
                if container.left == 0 {
                    if let Some(size) = container.size.take() {
                        let used = self.pos - container.start;
                        if used != size {
                            return Err(framing(format_args!(
                                "Avro block declared {size} bytes but its items used {used}"
                            )));
                        }
                    }
                    let (count, size) = self.block()?;
                    let container = containers.last_mut().expect("open container");
                    if count == 0 {
                        containers.pop();
                        continue;
                    }
                    container.left = count;
                    container.start = self.pos;
                    container.size = size;
                }
                let container = containers.last_mut().expect("open container");
                container.left -= 1;
                if container.map {
                    self.count()?;
                    self.text()?;
                }
                break;
            }
        }
    }
}

/// Checks that `datum`, the bytes after a Value frame's header, holds exactly
/// one well-formed Value within `limits`, and returns its deepest nesting of
/// arrays and maps.
///
/// The walk follows the wire order, so the first fault in the datum decides
/// the error, as in the other SDKs. It allocates only its stack of open
/// arrays and maps, which the depth limit bounds.
pub(crate) fn scan_datum(datum: &[u8], limits: AvroDecodeLimits) -> Result<usize> {
    let mut scanner = Scanner {
        data: datum,
        pos: 0,
        values: 0,
        limits,
    };
    let deepest = scanner.value()?;
    if scanner.remaining() != 0 {
        return Err(framing(format_args!(
            "{} trailing bytes after Avro Value datum",
            scanner.remaining()
        )));
    }
    Ok(deepest)
}

/// Nesting that Apache Avro may decode on the caller's thread. Each level
/// costs a few kilobytes of stack in an optimized build and tens of
/// kilobytes in a debug build, so this stays well within the 2 MiB stack of
/// a Tokio worker or a test thread.
const INLINE_DEPTH: usize = if cfg!(debug_assertions) { 8 } else { 32 };

/// Stack for each level of nesting decoded on a dedicated thread, with
/// room to spare over what each level was measured to need.
const STACK_PER_LEVEL: usize = if cfg!(debug_assertions) {
    192 * 1024
} else {
    32 * 1024
};

const STACK_BASE: usize = 2 * 1024 * 1024;

/// Runs `decode` for a datum with `depth` levels of nesting. Apache Avro
/// recurses once per level, so a deep datum is decoded on a scoped thread
/// whose stack is sized for it rather than on the caller's stack, which a
/// datum within the 1,024 level limit could otherwise overflow.
pub(crate) fn on_stack_for_depth<T: Send>(
    depth: usize,
    decode: impl FnOnce() -> Result<T> + Send,
) -> Result<T> {
    if depth <= INLINE_DEPTH {
        return decode();
    }
    let stack = STACK_BASE + depth * STACK_PER_LEVEL;
    std::thread::scope(|scope| {
        let worker = std::thread::Builder::new()
            .name("durable-workflow-avro-decode".to_string())
            .stack_size(stack)
            .spawn_scoped(scope, decode)
            .map_err(|error| {
                Error::Codec(format!(
                    "avro_decode_unavailable: could not start a {stack} byte decode stack for an Avro Value nested {depth} levels deep: {error}"
                ))
            })?;
        match worker.join() {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    })
}
