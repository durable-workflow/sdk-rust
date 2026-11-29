//! Shared RFC 3339 parsing and canonical UTC output for Server timestamps.

use jiff::Timestamp;

pub(crate) fn parse_timestamp(value: &str) -> Result<Timestamp, ()> {
    let (clock, offset) = rfc3339_parts(value)?;
    // Jiff clamps a leap second to the preceding second. An authority check
    // must either preserve the exact instant or refuse it.
    if clock.as_bytes()[17..19] == *b"60" {
        return Err(());
    }
    if let Some(digits) = offset.strip_prefix('−') {
        return [clock, "-", digits].concat().parse().map_err(|_| ());
    }
    if clock.len() + offset.len() == value.len() {
        value.parse().map_err(|_| ())
    } else {
        [clock, offset].concat().parse().map_err(|_| ())
    }
}

pub(crate) fn valid_timestamp_text(value: &str) -> bool {
    // Text-only fields keep their original bytes. Check the civil date
    // without normalizing its offset or turning it into a bounded UTC instant.
    rfc3339_parts(value).is_ok_and(|(clock, _)| clock.parse::<jiff::civil::DateTime>().is_ok())
}

fn rfc3339_parts(value: &str) -> Result<(&str, &str), ()> {
    let bytes = value.as_bytes();
    if bytes.len() < 20
        || !matches!(bytes[10], b'T' | b't' | b' ')
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || ![
            &bytes[..4],
            &bytes[5..7],
            &bytes[8..10],
            &bytes[11..13],
            &bytes[14..16],
            &bytes[17..19],
        ]
        .into_iter()
        .flatten()
        .all(u8::is_ascii_digit)
    {
        return Err(());
    }

    let mut offset_start = 19;
    if bytes[offset_start] == b'.' {
        let digits = bytes[20..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        if digits == 0 {
            return Err(());
        }
        offset_start = 20 + digits;
    }
    let offset = &value[offset_start..];
    if !matches!(offset, "Z" | "z") {
        let digits = offset.strip_prefix(['+', '-', '−']).ok_or(())?;
        match digits.as_bytes() {
            [tens, units, b':', minute_tens, minute_units]
                if [tens, units, minute_tens, minute_units]
                    .into_iter()
                    .all(u8::is_ascii_digit)
                    && 10 * (tens - b'0') + (units - b'0') <= 23
                    && *minute_tens <= b'5' => {}
            _ => return Err(()),
        }
    }
    // Older SDKs accepted extra fractional digits and kept the first nine.
    Ok((&value[..offset_start.min(29)], offset))
}

pub(crate) fn from_unix_parts(seconds: i64, nanos: u32) -> Option<Timestamp> {
    if nanos >= 1_000_000_000 {
        return None;
    }
    Timestamp::from_nanosecond(i128::from(seconds) * 1_000_000_000 + i128::from(nanos)).ok()
}

pub(crate) fn unix_parts(time: Timestamp) -> (i64, u32) {
    let nanos = time.as_nanosecond();
    (
        nanos.div_euclid(1_000_000_000) as i64,
        nanos.rem_euclid(1_000_000_000) as u32,
    )
}

pub(crate) fn format_microseconds(time: Timestamp) -> String {
    time.strftime("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

pub(crate) fn format_variable_precision(time: Timestamp) -> String {
    let prefix = match time.as_nanosecond().rem_euclid(1_000_000_000) {
        0 => "%Y-%m-%dT%H:%M:%S+00:00",
        nanos if nanos % 1_000_000 == 0 => "%Y-%m-%dT%H:%M:%S%.3f+00:00",
        nanos if nanos % 1_000 == 0 => "%Y-%m-%dT%H:%M:%S%.6f+00:00",
        _ => "%Y-%m-%dT%H:%M:%S%.9f+00:00",
    };
    time.strftime(prefix).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_offsets_fraction_and_negative_epoch_preserve_wire_values() {
        let offset = parse_timestamp("2026-11-29t01:30:00.123456789123+01:30").unwrap();
        assert_eq!(
            offset,
            parse_timestamp("2026-11-29 00:00:00.123456789z").unwrap()
        );
        assert_eq!(format_microseconds(offset), "2026-11-29T00:00:00.123456Z");
        assert_eq!(
            format_variable_precision(offset),
            "2026-11-29T00:00:00.123456789+00:00"
        );

        let previous_second = from_unix_parts(-1, 999_999_000).unwrap();
        assert_eq!(unix_parts(previous_second), (-1, 999_999_000));
        assert_eq!(
            format_microseconds(previous_second),
            "1969-12-31T23:59:59.999999Z"
        );
        assert_eq!(
            format_variable_precision(Timestamp::UNIX_EPOCH),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn raw_timestamp_fields_preserve_leap_seconds_and_boundary_offsets() {
        for valid in [
            "2016-12-31T23:59:60.123456789Z",
            "9999-12-31T23:59:59−23:59",
            "2026-11-29T00:00:00−04:00",
        ] {
            assert!(valid_timestamp_text(valid), "{valid}");
        }
        assert_eq!(
            parse_timestamp("2026-11-29T00:00:00−04:00"),
            parse_timestamp("2026-11-29T04:00:00Z")
        );
        assert!(!valid_timestamp_text("2026-11-29T00:00:00−04:60"));
        assert!(!valid_timestamp_text("2026-02-30T00:00:00Z"));
    }

    #[test]
    fn rfc3339_does_not_gain_jiff_shorthand_or_normalize_invalid_authority() {
        for invalid in [
            "2026-11-29T00:00Z",
            "2026-11-29T00:00:00",
            "2026-11-29T00:00:00+01",
            "2026-11-29T00:00:00+0130",
            "2026-11-29T00:00:00+24:00",
            "2026-11-29T00:00:00.\u{00e9}Z",
            "2026-11-29T00:00:00.Z",
            "2026-11-29T00:00:00Z[UTC]",
            "2016-12-31T23:59:60Z",
        ] {
            assert!(parse_timestamp(invalid).is_err(), "{invalid}");
        }
    }
}
