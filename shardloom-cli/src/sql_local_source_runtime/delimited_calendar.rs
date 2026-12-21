//! Sufficient proofs for declared, unrequested cells only. A rejection here
//! always leaves spellings, coercion and errors to the bound scalar codec.
//! Canonical four-digit years and UTC clocks fit the epoch-day and microsecond
//! domains without conversion. Explicit offsets still need the codec.

use shardloom_core::temporal::civil::days_in_month;

#[inline]
fn pair(tens: u8, ones: u8) -> Option<u8> {
    if tens.is_ascii_digit() && ones.is_ascii_digit() {
        Some((tens - b'0') * 10 + (ones - b'0'))
    } else {
        None
    }
}

#[inline]
pub(super) fn date(bytes: &[u8]) -> bool {
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    let (Some(century), Some(year), Some(month), Some(day)) = (
        pair(bytes[0], bytes[1]),
        pair(bytes[2], bytes[3]),
        pair(bytes[5], bytes[6]),
        pair(bytes[8], bytes[9]),
    ) else {
        return false;
    };
    let year = i64::from(century) * 100 + i64::from(year);
    year != 0 && day != 0 && day <= days_in_month(year, month)
}

#[inline]
pub(super) fn utc_micros(bytes: &[u8]) -> bool {
    if !(20..=27).contains(&bytes.len())
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || !date(&bytes[..10])
    {
        return false;
    }
    let fraction = match &bytes[19..] {
        [b'Z'] => true,
        [b'.', digits @ .., b'Z'] => !digits.is_empty() && digits.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    fraction
        && matches!(pair(bytes[11], bytes[12]), Some(0..=23))
        && matches!(pair(bytes[14], bytes[15]), Some(0..=59))
        && matches!(pair(bytes[17], bytes[18]), Some(0..=59))
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_core::expression::{parse_iso_date32, parse_iso_timestamp_micros};

    #[test]
    fn accepted_calendar_cells_always_parse_with_the_declared_codec() {
        // Include ordinary leap years, non-leap centuries, year zero, the
        // calendar limits and both sides of every month boundary.
        for year in [0, 1, 100, 400, 1900, 1969, 2000, 2024, 2100, 9999] {
            for month in 0..=13 {
                for day in [0, 1, 27, 28, 29, 30, 31, 32] {
                    let value = format!("{year:04}-{month:02}-{day:02}");
                    assert_eq!(
                        date(value.as_bytes()),
                        parse_iso_date32(&value).is_ok(),
                        "{value}"
                    );
                    let ts = format!("{value}T23:59:59.125Z");
                    assert_eq!(
                        utc_micros(ts.as_bytes()),
                        parse_iso_timestamp_micros(&ts).is_ok(),
                        "{ts}"
                    );
                }
            }
        }
        for fraction in ["", ".0", ".12", ".123", ".1234", ".12345", ".123456"] {
            let text = format!("2000-02-29T12:34:56{fraction}Z");
            assert!(utc_micros(text.as_bytes()));
            let mut candidate = text.into_bytes();
            for index in 0..candidate.len() {
                let initial = candidate[index];
                for byte in 0..=u8::MAX {
                    candidate[index] = byte;
                    if utc_micros(&candidate) {
                        let value = std::str::from_utf8(&candidate).unwrap();
                        assert!(parse_iso_timestamp_micros(value).is_ok(), "{value}");
                    }
                }
                candidate[index] = initial;
            }
        }
        assert!(!utc_micros(b"2020-03-01T00:00:00+01:00"));
        assert!(!utc_micros(b"2020-03-01T00:00:00.1234567Z"));
        assert!(!utc_micros(b"2020-03-01T00:00:00.Z"));
    }
}
