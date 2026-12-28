// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Parses BigQuery `TIMESTAMP` strings into microseconds since the Unix epoch.

use time::format_description::StaticFormatDescription;
use time::macros::format_description;
use time::{Date, OffsetDateTime, Time, UtcOffset};

const MICROS_PER_SECOND: i64 = 1_000_000;

const DATE_FMT: StaticFormatDescription =
    format_description!("[year]-[month padding:none]-[day padding:none]");
const TIME_FMT: StaticFormatDescription =
    format_description!("[hour padding:none]:[minute padding:none]:[second padding:none]");
const OFFSET_FMTS: &[StaticFormatDescription] = &[
    format_description!("[offset_hour sign:mandatory padding:none]:[offset_minute]"), // +5:00
    format_description!("[offset_hour sign:mandatory][offset_minute]"),               // -0530
    format_description!("[offset_hour sign:mandatory padding:none]"),                 // -8
];

/// Parses a `TIMESTAMP` string into microseconds since `1970-01-01T00:00:00Z`.
///
/// Accepts:
/// - a base-10 `i64` string of epoch microseconds;
/// - a date (`YYYY-[M]M-[D]D`), treated as midnight UTC; or
/// - a GoogleSQL/RFC 3339 timestamp with `' '`, `'T'`, or `'t'` between date
///   and time (`[H]H:[M]M:[S]S`, up to 6 fractional digits) and an optional
///   zone (`Z`, `z`, ` UTC`, or a `±[H]H`, `±[H]H:MM`, or `±HHMM` offset,
///   optionally prefixed by ` UTC`, up to `±23:59`).
///
/// BigQuery's `0001..=9999` timestamp range is validated by the server.
pub(super) fn parse_timestamp(s: &str) -> Option<i64> {
    if let Ok(micros) = s.parse::<i64>() {
        return Some(micros);
    }

    let (date, time, offset) = match s.split_once([' ', 'T', 't']) {
        None => (parse_date(s)?, Time::MIDNIGHT, UtcOffset::UTC),
        Some((date, rest)) => {
            // Keep any space in `zone`: GoogleSQL allows " UTC[±offset]", not " Z" or " ±offset".
            let tz_start = rest.find([' ', 'Z', 'z', '+', '-']).unwrap_or(rest.len());
            let (time, zone) = rest.split_at(tz_start);
            (parse_date(date)?, parse_time(time)?, parse_zone(zone)?)
        }
    };

    // `unix_timestamp()` floors toward -inf (safe for pre-1970 fractional seconds).
    let dt = OffsetDateTime::new_in_offset(date, time, offset);
    dt.unix_timestamp()
        .checked_mul(MICROS_PER_SECOND)?
        .checked_add(i64::from(dt.microsecond()))
}

fn parse_date(s: &str) -> Option<Date> {
    // Require an unsigned 4-digit year (`0000..=9999`), even with `time/large-dates`.
    let (year, _) = s.split_once('-')?;
    if year.len() != 4 || !year.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Date::parse(s, DATE_FMT).ok()
}

fn parse_time(s: &str) -> Option<Time> {
    let (hms, micros) = match s.split_once('.') {
        Some((hms, frac)) => (hms, parse_micros(frac)?),
        None => (s, 0),
    };
    Time::parse(hms, TIME_FMT)
        .ok()?
        .replace_microsecond(micros)
        .ok()
}

// `time`'s `[subsecond]` allows 7+ digits; GoogleSQL rejects >6.
fn parse_micros(frac: &str) -> Option<u32> {
    if !(1..=6).contains(&frac.len()) || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(frac.parse::<u32>().ok()? * 10_u32.pow(6 - frac.len() as u32))
}

fn parse_zone(s: &str) -> Option<UtcOffset> {
    let offset_str = match s {
        "" | "Z" | "z" | " UTC" => return Some(UtcOffset::UTC),
        _ => s.strip_prefix(" UTC").unwrap_or(s),
    };
    let offset = OFFSET_FMTS
        .iter()
        .find_map(|fmt| UtcOffset::parse(offset_str, fmt).ok())?;
    // `UtcOffset` allows hours up to ±25; cap at RFC 3339's ±23:59.
    (offset.whole_hours().abs() <= 23).then_some(offset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;
    use time::format_description::well_known::Rfc3339;

    const HOUR: i64 = 3_600 * MICROS_PER_SECOND;
    const MINUTE: i64 = 60 * MICROS_PER_SECOND;
    // 2026-10-30T12:00:00Z
    const OCT_30_NOON: i64 = 1_793_361_600 * MICROS_PER_SECOND;

    #[test_case("-62135596800000000", -62_135_596_800 * MICROS_PER_SECOND)]
    #[test_case("1970-01-01t00:00:00z", 0)]
    #[test_case("2026-10-30 12:00:00 UTC", OCT_30_NOON)]
    #[test_case("2026-10-30 12:00:00 UTC-05:00", OCT_30_NOON + 5 * HOUR)]
    #[test_case("2026-10-30 12:00:00.123456", OCT_30_NOON + 123_456)]
    #[test_case("2026-10-30", OCT_30_NOON - 12 * HOUR)]
    #[test_case(
        "1970-1-2 3:4:5.5-8",
        (24 + 3 + 8) * HOUR + 4 * MINUTE + 5 * MICROS_PER_SECOND + 500_000
    )]
    #[test_case("2026-10-30T12:00:00+05", OCT_30_NOON - 5 * HOUR)]
    #[test_case("2026-10-30T12:00:00+5:00", OCT_30_NOON - 5 * HOUR)]
    #[test_case(
        "2026-10-30T12:00:00.05-0030",
        OCT_30_NOON + 30 * MINUTE + 50_000
    )]
    #[test_case("1970-01-01T00:59:59.999999+01:00", -1)]
    fn valid_timestamps(input: &str, want: i64) {
        assert_eq!(parse_timestamp(input), Some(want), "{input}");
    }

    // Structure & whitespace.
    #[test_case("")]
    #[test_case("9223372036854775808")]
    #[test_case(" 2026-10-30T12:00:00Z")]
    #[test_case("2026-10-30T12:00:00Z ")]
    #[test_case("2026-10-30 +02:00")]
    // Date & time.
    #[test_case("+2026-10-30T12:00:00Z")]
    #[test_case("-0001-01-01T00:00:00Z")]
    #[test_case("10000-01-01T00:00:00Z")]
    #[test_case("2026-02-29T00:00:00Z")]
    #[test_case("2026-10-30T12:00Z")]
    #[test_case("2026-10-30T23:59:60Z")]
    // Fractional seconds.
    #[test_case("2026-10-30T12:00:00.Z")]
    #[test_case("2026-10-30T12:00:00.1.2Z")]
    #[test_case("2026-10-30T12:00:00.1234560Z")]
    // Time zones & offsets.
    #[test_case("2026-10-30 12:00:00 +05:30")]
    #[test_case("2026-10-30 12:00:00 Z")]
    #[test_case("2026-10-30T12:00:00UTC")]
    #[test_case("2026-10-30 12:00:00 utc")]
    #[test_case("2026-10-30 12:00:00 UTCZ")]
    #[test_case("2026-10-30 12:00:00 America/Los_Angeles")]
    #[test_case("2026-10-30T12:00:00+530")]
    #[test_case("2026-10-30T12:00:00+05:3")]
    #[test_case("2026-10-30T12:00:00+24:00")]
    #[test_case("2026-10-30T12:00:00-24:00")]
    #[test_case("2026-10-30T12:00:00😀")]
    fn invalid_timestamps(input: &str) {
        assert_eq!(parse_timestamp(input), None, "{input}");
    }

    #[test]
    fn matches_rfc3339_oracle() -> anyhow::Result<()> {
        let dates = [
            "0000-02-29",
            "0001-01-01",
            "1969-12-31",
            "1970-01-01",
            "2024-02-29",
            "9999-12-31",
        ];
        let times = ["00:00:00", "12:34:56.5", "23:59:59.05", "23:59:59.123456"];
        let zones = [
            "Z", "+00:00", "-00:00", "-00:30", "+05:30", "-08:00", "+23:59", "-23:59",
        ];

        for d in dates {
            for t in times {
                for z in zones {
                    let s = format!("{d}T{t}{z}");
                    let odt = OffsetDateTime::parse(&s, &Rfc3339)?;
                    assert_eq!(
                        parse_timestamp(&s),
                        Some((odt.unix_timestamp_nanos() / 1_000) as i64),
                        "{s}"
                    );
                }
            }
        }
        Ok(())
    }
}
