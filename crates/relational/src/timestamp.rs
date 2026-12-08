//! A second-precision Gregorian date and time, without a time zone.

use std::{fmt, str::FromStr};

use thiserror::Error;
use time::{OffsetDateTime, PrimitiveDateTime, macros::format_description};

const FORMAT: &[time::format_description::BorrowedFormatItem<'_>] =
    format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");

/// A client-supplied timestamp in years 0001 through 9999, represented by
/// signed whole seconds relative to 1970-01-01 00:00:00 on the same calendar.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp(i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("expected timestamp YYYY-MM-DD HH:MM:SS in years 0001 through 9999")]
pub struct TimestampError;

impl Timestamp {
    pub fn from_unix_seconds(seconds: i64) -> Result<Self, TimestampError> {
        if (-62_135_596_800..=253_402_300_799).contains(&seconds) {
            Ok(Self(seconds))
        } else {
            Err(TimestampError)
        }
    }

    pub const fn unix_seconds(self) -> i64 {
        self.0
    }
}

impl FromStr for Timestamp {
    type Err = TimestampError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.len() != 19 || !text.as_bytes()[..4].iter().all(u8::is_ascii_digit) {
            return Err(TimestampError);
        }
        let date =
            PrimitiveDateTime::parse(text, FORMAT).map_err(|_invalid_date| TimestampError)?;
        Self::from_unix_seconds(date.assume_utc().unix_timestamp())
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let date =
            OffsetDateTime::from_unix_timestamp(self.0).map_err(|_out_of_range| fmt::Error)?;
        f.write_str(&date.format(FORMAT).map_err(|_format_error| fmt::Error)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_round_trips_second_precision_and_validates_calendar() {
        for text in [
            "0001-01-01 00:00:00",
            "1900-01-01 00:00:00",
            "2000-02-29 01:02:03",
            "2100-12-31 23:59:59",
            "9999-12-31 23:59:59",
        ] {
            let value: Timestamp = text.parse().unwrap();
            assert_eq!(value.to_string(), text);
            assert_eq!(Timestamp::from_unix_seconds(value.unix_seconds()), Ok(value));
        }
        assert_eq!("1969-12-31 23:59:59".parse::<Timestamp>().unwrap().unix_seconds(), -1);
        for text in [
            "1900-02-29 00:00:00",
            "2100-02-29 00:00:00",
            "1970-01-01 00:00:60",
            "1970-01-01 00:00:00.1",
            "1970-01-01 00:00:00Z",
            "0000-01-01 00:00:00",
        ] {
            assert_eq!(text.parse::<Timestamp>(), Err(TimestampError));
        }
        assert_eq!(Timestamp::from_unix_seconds(i64::MAX), Err(TimestampError));
    }
}
