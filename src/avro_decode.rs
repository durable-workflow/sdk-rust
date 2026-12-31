//! Decode limits for binary Avro Value payloads (sdk-rust#573).
//!
//! Every Durable Workflow SDK applies the same limits, so a payload decodes, or
//! is refused, the same way in each language. [`read_datum`] checks a datum
//! and builds its value in one pass, and [`check_datum`] only checks it. Both
//! keep their own stack of open arrays and maps, and reserve no memory for the
//! items that a datum claims to have.
//!
//! The encoder keeps to the same limits with [`Check`]. Serde recurses once per
//! nested value, so a deep one is converted on a stack sized for it
//! (sdk-rust#579).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{AvroValue, Error, Result};

/// Limits on the work of decoding one binary Avro Value payload. The encoder
/// refuses a value that exceeds them.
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

    fn too_many_values(&self) -> Error {
        Error::Codec(format!(
            "avro_value_limit_exceeded: Avro Value datum holds more than {} values",
            self.max_values
        ))
    }

    fn nested_too_deeply(&self) -> Error {
        framing(format_args!(
            "Avro Value nesting exceeds {} levels",
            self.max_depth
        ))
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
pub(crate) const BRANCH_NULL: i64 = 0;
pub(crate) const BRANCH_BOOLEAN: i64 = 1;
pub(crate) const BRANCH_LONG: i64 = 2;
pub(crate) const BRANCH_DOUBLE: i64 = 3;
pub(crate) const BRANCH_BYTES: i64 = 4;
pub(crate) const BRANCH_STRING: i64 = 5;
pub(crate) const BRANCH_ARRAY: i64 = 6;
pub(crate) const BRANCH_MAP: i64 = 7;

fn framing(message: impl std::fmt::Display) -> Error {
    Error::Codec(format!("invalid_payload_framing: {message}"))
}

fn truncated() -> Error {
    framing("truncated Avro Value datum")
}

/// What has been read of an array or map.
enum Items {
    Array(Vec<AvroValue>),
    /// With the key of the entry that is being read.
    Map(BTreeMap<String, AvroValue>, String),
}

/// An array or map whose items are being read.
struct Container {
    items: Items,
    /// Items left in the current block.
    left: usize,
    /// Where the current block's items start.
    start: usize,
    /// The current block's declared byte size, if its header has one.
    size: Option<usize>,
}

impl Container {
    fn add(&mut self, value: AvroValue) {
        match &mut self.items {
            Items::Array(items) => items.push(value),
            Items::Map(entries, key) => {
                entries.insert(std::mem::take(key), value);
            }
        }
    }

    fn into_value(self) -> AvroValue {
        match self.items {
            Items::Array(items) => AvroValue::Array(items),
            Items::Map(entries, _) => AvroValue::Map(entries),
        }
    }
}

/// With `BUILD`, the values are built. Otherwise they are only checked, and a
/// value without content stands for each of them.
struct Reader<'a, const BUILD: bool> {
    data: &'a [u8],
    pos: usize,
    values: usize,
    limits: AvroDecodeLimits,
}

impl<'a, const BUILD: bool> Reader<'a, BUILD> {
    fn remaining(&self) -> usize {
        self.data.len() - self.pos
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

    /// Reads the bytes of a bytes value, a string or a map key.
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let length = self.long()?;
        if length < 0 {
            return Err(framing(format_args!("negative Avro length {length}")));
        }
        let length = length as u64;
        if length > self.remaining() as u64 {
            return Err(truncated());
        }
        let start = self.pos;
        self.pos += length as usize;
        Ok(&self.data[start..self.pos])
    }

    fn text(&mut self) -> Result<String> {
        let text = std::str::from_utf8(self.bytes()?)
            .map_err(|_| framing("Avro Value string is not valid UTF-8"))?;
        Ok(if BUILD {
            text.to_owned()
        } else {
            String::new()
        })
    }

    /// Reads an array or map block header: its item count and, after a
    /// negative count, its declared byte size.
    ///
    /// Every array item and map entry of the Value schema takes at least one
    /// byte, its union branch, so a count beyond the bytes left cannot be
    /// honest. It is refused with `avro_block_count_exceeds_input`. Malformed
    /// headers are framing errors.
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
            return Err(self.limits.too_many_values());
        }
        Ok(())
    }

    /// Reads one Value and everything nested in it, in wire order.
    fn value(&mut self) -> Result<AvroValue> {
        let mut containers: Vec<Container> = Vec::new();
        loop {
            self.count()?;
            // Nothing is finished yet when an array or map begins.
            let mut finished = match self.long()? {
                BRANCH_NULL => Some(AvroValue::Null),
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
                    Some(AvroValue::Boolean(byte == 1))
                }
                BRANCH_LONG => Some(AvroValue::Long(self.long()?)),
                BRANCH_DOUBLE => {
                    let Some(bytes) = self.data.get(self.pos..self.pos + 8) else {
                        return Err(truncated());
                    };
                    let mut le = [0u8; 8];
                    le.copy_from_slice(bytes);
                    self.pos += 8;
                    let number = f64::from_le_bytes(le);
                    if !number.is_finite() {
                        return Err(framing("Avro Value doubles must be finite"));
                    }
                    Some(AvroValue::Double(number))
                }
                BRANCH_BYTES => {
                    let bytes = self.bytes()?;
                    Some(AvroValue::Bytes(if BUILD {
                        bytes.to_vec()
                    } else {
                        Vec::new()
                    }))
                }
                BRANCH_STRING => Some(AvroValue::String(self.text()?)),
                branch @ (BRANCH_ARRAY | BRANCH_MAP) => {
                    if containers.len() >= self.limits.max_depth {
                        return Err(self.limits.nested_too_deeply());
                    }
                    containers.push(Container {
                        items: if branch == BRANCH_MAP {
                            Items::Map(BTreeMap::new(), String::new())
                        } else {
                            Items::Array(Vec::new())
                        },
                        left: 0,
                        start: 0,
                        size: None,
                    });
                    None
                }
                branch => return Err(framing(format_args!("invalid Value union branch {branch}"))),
            };

            // Add the finished value to the innermost open container, close
            // every container that has ended, and find the next item to read.
            loop {
                let Some(container) = containers.last_mut() else {
                    return Ok(finished.expect("a value outside of any container is finished"));
                };
                if let Some(value) = finished.take().filter(|_| BUILD) {
                    container.add(value);
                }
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
                    if count == 0 {
                        finished = containers.pop().map(Container::into_value);
                        continue;
                    }
                    container.left = count;
                    container.start = self.pos;
                    container.size = size;
                }
                container.left -= 1;
                if let Items::Map(_, key) = &mut container.items {
                    self.count()?;
                    *key = self.text()?;
                }
                break;
            }
        }
    }
}

/// Reads `datum`, the bytes after a Value frame's header. It has to hold
/// exactly one well-formed Value within `limits`.
///
/// The first fault in wire order decides the error, as in the other SDKs.
pub(crate) fn read_datum(datum: &[u8], limits: AvroDecodeLimits) -> Result<AvroValue> {
    read::<true>(datum, limits)
}

/// Whether [`read_datum`] reads this datum, and its error if it doesn't.
pub(crate) fn check_datum(datum: &[u8], limits: AvroDecodeLimits) -> Result<()> {
    read::<false>(datum, limits).map(drop)
}

/// Reads a record of a number and `N` fields of bytes or text.
#[cfg(feature = "payload-protection")]
pub(crate) fn read_fields<const N: usize>(datum: &[u8]) -> Result<(i64, [&[u8]; N])> {
    let mut reader = Reader::<false> {
        data: datum,
        pos: 0,
        values: 0,
        limits: AvroDecodeLimits::new(),
    };
    let number = reader.long()?;
    let mut fields = [&datum[..0]; N];
    for field in &mut fields {
        *field = reader.bytes()?;
    }
    if reader.remaining() > 0 {
        return Err(framing("bytes after the last field"));
    }
    Ok((number, fields))
}

fn read<const BUILD: bool>(datum: &[u8], limits: AvroDecodeLimits) -> Result<AvroValue> {
    let mut reader = Reader::<BUILD> {
        data: datum,
        pos: 0,
        values: 0,
        limits,
    };
    let value = reader.value()?;
    if reader.remaining() != 0 {
        return Err(framing(format_args!(
            "{} trailing bytes after Avro Value datum",
            reader.remaining()
        )));
    }
    Ok(value)
}

/// Nesting that is converted without more stack. Each level costs a
/// few kilobytes of stack in an optimized build and tens of kilobytes in a
/// debug build, so this stays well within the 2 MiB stack of a Tokio worker or
/// a test thread.
const INLINE_DEPTH: usize = if cfg!(debug_assertions) { 8 } else { 32 };

/// Stack for each level of nesting, with room to spare: an application's own
/// type can have large frames. The memory is reserved, not used.
const STACK_PER_LEVEL: usize = if cfg!(debug_assertions) {
    192 * 1024
} else {
    32 * 1024
};

const STACK_BASE: usize = 2 * 1024 * 1024;

/// Runs `work`, which handles a value with `depth` levels of nesting and
/// recurses once per level, as Serde does to convert it to an application's
/// type. A deep value gets a stack of its own,
/// sized for it. On the caller's stack a value within the 1,024 level limit
/// could overflow, which ends the whole process.
pub(crate) fn on_stack_for_depth<T>(depth: usize, work: impl FnOnce() -> T) -> T {
    if depth <= INLINE_DEPTH {
        return work();
    }
    stacker::grow(STACK_BASE + depth * STACK_PER_LEVEL, work)
}

/// Runs `work`, which handles one array or map of a value and comes back here
/// for each one in it. It continues on more stack whenever little is left.
pub(crate) fn on_enough_stack<T>(work: impl FnOnce() -> T) -> T {
    stacker::maybe_grow(256 * 1024, STACK_BASE, work)
}

/// Why a value nested deeper than [`AvroDecodeLimits::MAX_DEPTH`] is
/// refused: the decoder's own refusal at its default limit.
pub(crate) const NESTING_EXCEEDED: &str =
    "invalid_payload_framing: Avro Value nesting exceeds 1024 levels";

/// What [`walk`] comes to.
pub(crate) enum Step<'a> {
    /// A value and the number of arrays and maps around it.
    Value(&'a AvroValue, usize),
    /// The key of the map entry whose value comes next.
    Key(&'a str),
    /// The end of the innermost open array or map.
    End,
}

/// The items still to walk in an open array or map.
enum Unread<'a> {
    Array(std::slice::Iter<'a, AvroValue>),
    Map(std::collections::btree_map::Iter<'a, String, AvroValue>),
}

/// Visits `value` and everything nested in it. The walk keeps its own stack of
/// open arrays and maps, so it never recurses however deep the value is.
pub(crate) fn walk<'a>(
    mut value: &'a AvroValue,
    mut visit: impl FnMut(Step<'a>) -> Result<()>,
) -> Result<()> {
    let mut open: Vec<Unread<'_>> = Vec::new();
    loop {
        visit(Step::Value(value, open.len()))?;
        match value {
            AvroValue::Array(items) => open.push(Unread::Array(items.iter())),
            AvroValue::Map(entries) => open.push(Unread::Map(entries.iter())),
            _ => {}
        }
        // The next value is the next item of the innermost open array or
        // map, after closing every one that has ended.
        value = loop {
            let item = match open.last_mut() {
                None => return Ok(()),
                Some(Unread::Array(items)) => items.next(),
                Some(Unread::Map(entries)) => match entries.next() {
                    Some((key, item)) => {
                        visit(Step::Key(key))?;
                        Some(item)
                    }
                    None => None,
                },
            };
            if let Some(item) = item {
                break item;
            }
            visit(Step::End)?;
            open.pop();
        };
    }
}

/// The nesting that `value` adds inside `around` arrays and maps.
fn nesting(value: &AvroValue, around: usize) -> usize {
    around + usize::from(matches!(value, AvroValue::Array(_) | AvroValue::Map(_)))
}

/// Runs `work`, which converts `value`, with enough stack for its nesting.
pub(crate) fn with_stack_for<T>(value: AvroValue, work: impl FnOnce(AvroValue) -> T) -> T {
    let mut deepest = 0;
    let _ = walk(&value, |step| {
        if let Step::Value(value, around) = step {
            deepest = deepest.max(nesting(value, around));
        }
        Ok(())
    });
    on_stack_for_depth(deepest, || work(value))
}

/// Whether a payload can hold a value, counted as the decoder counts.
///
/// A value that exceeds [`avro_decode_limits`] is refused with the decoder's
/// error, since a worker couldn't read it back and its run would stand still.
/// A double that isn't finite is refused too: these are the only values that
/// no payload can hold.
pub(crate) struct Check {
    limits: AvroDecodeLimits,
    values: usize,
}

impl Check {
    pub(crate) fn new(limits: AvroDecodeLimits) -> Self {
        Self { limits, values: 1 }
    }

    /// Takes the next value of a [`walk`].
    pub(crate) fn value(&mut self, value: &AvroValue, around: usize) -> Result<()> {
        match value {
            AvroValue::Array(items) => self.values += items.len(),
            AvroValue::Map(entries) => self.values += 2 * entries.len(),
            AvroValue::Double(number) if !number.is_finite() => {
                return Err(Error::Codec(
                    "non_finite_float: Avro Value doubles must be finite".to_string(),
                ));
            }
            _ => {}
        }
        if self.values > self.limits.max_values {
            return Err(self.limits.too_many_values());
        }
        if nesting(value, around) > self.limits.max_depth {
            return Err(self.limits.nested_too_deeply());
        }
        Ok(())
    }
}

/// The error of [`Check`] for `value`, if a payload can't hold it.
pub(crate) fn check_value(value: &AvroValue) -> Result<()> {
    let mut check = Check::new(avro_decode_limits());
    walk(value, |step| match step {
        Step::Value(value, around) => check.value(value, around),
        Step::Key(_) | Step::End => Ok(()),
    })
}
