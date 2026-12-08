//! Exact base-ten scalar arithmetic shared by SQL and relational callers.

use std::{cmp::Ordering, fmt, str::FromStr};

use thiserror::Error;

pub const MAX_DECIMAL_PRECISION: u8 = 18;

/// A signed coefficient times `10^-scale`, with at most 18 digits in either
/// the coefficient or the scale. Equality and ordering ignore trailing zeroes.
#[derive(Debug, Clone, Copy)]
pub struct Decimal {
    coefficient: i64,
    scale: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum DecimalError {
    #[error("invalid decimal literal")]
    InvalidLiteral,
    #[error("invalid decimal precision or scale")]
    InvalidType,
    #[error("decimal overflow")]
    Overflow,
    #[error("division by zero")]
    DivisionByZero,
}

impl Decimal {
    pub const MIN_DIVISION_SCALE: u8 = 6;

    pub fn new(coefficient: i64, scale: u8) -> Result<Self, DecimalError> {
        Self::checked(i128::from(coefficient), scale)
    }

    pub const fn coefficient(self) -> i64 {
        self.coefficient
    }

    pub const fn scale(self) -> u8 {
        self.scale
    }

    pub const fn valid_type(precision: u8, scale: u8) -> bool {
        precision > 0 && precision <= MAX_DECIMAL_PRECISION && scale <= precision
    }

    /// Rescale for assignment; round ties away from zero before checking precision.
    pub fn quantize(self, precision: u8, scale: u8) -> Result<Self, DecimalError> {
        if !Self::valid_type(precision, scale) {
            return Err(DecimalError::InvalidType);
        }
        let coefficient = if scale >= self.scale {
            self.at_scale(scale)
        } else {
            round_ratio(i128::from(self.coefficient), power(self.scale - scale))
        };
        if coefficient.abs() >= power(precision) {
            return Err(DecimalError::Overflow);
        }
        Self::checked(coefficient, scale)
    }

    pub fn checked_add(self, rhs: Self) -> Result<Self, DecimalError> {
        let scale = self.scale.max(rhs.scale);
        Self::checked(self.at_scale(scale) + rhs.at_scale(scale), scale)
    }

    pub fn checked_sub(self, rhs: Self) -> Result<Self, DecimalError> {
        self.checked_add(-rhs)
    }

    pub fn checked_mul(self, rhs: Self) -> Result<Self, DecimalError> {
        Self::checked(
            i128::from(self.coefficient) * i128::from(rhs.coefficient),
            self.scale + rhs.scale,
        )
    }

    /// Round the quotient to `max(6, lhs.scale, rhs.scale)` fractional digits.
    pub fn checked_div(self, rhs: Self) -> Result<Self, DecimalError> {
        if rhs.coefficient == 0 {
            return Err(DecimalError::DivisionByZero);
        }
        let scale = self.scale.max(rhs.scale).max(Self::MIN_DIVISION_SCALE);
        let denominator = i128::from(rhs.coefficient.unsigned_abs());
        let numerator = i128::from(self.coefficient.unsigned_abs());
        let mut quotient = numerator / denominator;
        let mut remainder = numerator % denominator;
        // Generate only as many digits as needed. Scaling the numerator all at
        // once could overflow i128 even when the final coefficient fits.
        for _ in 0..(scale - self.scale + rhs.scale) {
            remainder *= 10;
            quotient = quotient * 10 + remainder / denominator;
            if quotient >= power(MAX_DECIMAL_PRECISION) {
                return Err(DecimalError::Overflow);
            }
            remainder %= denominator;
        }
        quotient += round_ratio(remainder, denominator);
        if (self.coefficient < 0) != (rhs.coefficient < 0) {
            quotient = -quotient;
        }
        Self::checked(quotient, scale)
    }

    /// Scale-independent key representation. All valid coefficients fit i128
    /// at this scale, even when they would not fit as an expression result.
    pub(crate) fn key_coefficient(self) -> i128 {
        self.at_scale(MAX_DECIMAL_PRECISION)
    }

    fn at_scale(self, scale: u8) -> i128 {
        i128::from(self.coefficient) * power(scale - self.scale)
    }

    fn checked(coefficient: i128, scale: u8) -> Result<Self, DecimalError> {
        if scale > MAX_DECIMAL_PRECISION || coefficient.abs() >= power(MAX_DECIMAL_PRECISION) {
            return Err(DecimalError::Overflow);
        }
        let coefficient =
            i64::try_from(coefficient).map_err(|_out_of_range| DecimalError::Overflow)?;
        Ok(Self { coefficient, scale })
    }
}

fn power(exponent: u8) -> i128 {
    10_i128.pow(u32::from(exponent))
}

fn round_ratio(numerator: i128, denominator: i128) -> i128 {
    let quotient = numerator / denominator;
    if 2 * (numerator % denominator).abs() >= denominator {
        quotient + numerator.signum()
    } else {
        quotient
    }
}

impl From<i32> for Decimal {
    fn from(value: i32) -> Self {
        Self { coefficient: i64::from(value), scale: 0 }
    }
}

impl std::ops::Neg for Decimal {
    type Output = Self;

    fn neg(self) -> Self {
        Self { coefficient: -self.coefficient, scale: self.scale }
    }
}

impl FromStr for Decimal {
    type Err = DecimalError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (digits, sign) = match text.as_bytes().first() {
            Some(b'-') => (&text[1..], -1),
            Some(b'+') => (&text[1..], 1),
            _ => (text, 1),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        if (whole.is_empty() && fraction.is_empty())
            || !whole.bytes().chain(fraction.bytes()).all(|byte| byte.is_ascii_digit())
        {
            return Err(DecimalError::InvalidLiteral);
        }
        let scale = u8::try_from(fraction.len()).map_err(|_out_of_range| DecimalError::Overflow)?;
        if scale > MAX_DECIMAL_PRECISION {
            return Err(DecimalError::Overflow);
        }
        let mut coefficient = 0;
        for byte in whole.bytes().chain(fraction.bytes()) {
            coefficient = coefficient * 10 + i128::from(byte - b'0');
            if coefficient >= power(MAX_DECIMAL_PRECISION) {
                return Err(DecimalError::Overflow);
            }
        }
        Self::checked(sign * coefficient, scale)
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scale == 0 {
            return write!(f, "{}", self.coefficient);
        }
        let magnitude = i128::from(self.coefficient.unsigned_abs());
        let divisor = power(self.scale);
        let sign = if self.coefficient < 0 { "-" } else { "" };
        let width = usize::from(self.scale);
        write!(f, "{sign}{}.{:0width$}", magnitude / divisor, magnitude % divisor)
    }
}

impl PartialEq for Decimal {
    fn eq(&self, rhs: &Self) -> bool {
        self.cmp(rhs) == Ordering::Equal
    }
}
impl Eq for Decimal {}
impl PartialOrd for Decimal {
    fn partial_cmp(&self, rhs: &Self) -> Option<Ordering> {
        Some(self.cmp(rhs))
    }
}
impl Ord for Decimal {
    fn cmp(&self, rhs: &Self) -> Ordering {
        self.key_coefficient().cmp(&rhs.key_coefficient())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    #[test]
    fn decimal_comparison_aligns_scales_without_restricting_result_precision() {
        assert_eq!(dec("10000000000000000"), dec("010000000000000000.0"));
        assert!(dec("-999999999999999999") < dec("-0.000000000000000001"));
        assert_eq!(dec("0.10"), dec(".1"));
        assert_eq!(dec(".50").to_string(), "0.50");
    }

    #[test]
    fn quantize_rounds_half_away_before_checking_precision() {
        assert_eq!(dec("-0.00005").quantize(4, 4).unwrap().to_string(), "-0.0001");
        assert_eq!(dec("9999999999.995").quantize(12, 2), Err(DecimalError::Overflow));
        assert_eq!(dec("0.99994").quantize(4, 4).unwrap().to_string(), "0.9999");
        assert_eq!(dec("0.99995").quantize(4, 4), Err(DecimalError::Overflow));
    }

    #[test]
    fn arithmetic_checks_overflow_and_rounds_only_division() {
        assert_eq!(dec("0.1").checked_add(dec("0.20")).unwrap().to_string(), "0.30");
        assert_eq!(dec("0.31").checked_sub(dec("0.3")).unwrap(), dec("0.01"));
        assert_eq!(dec("10.01").checked_mul(dec("0.16")).unwrap(), dec("1.6016"));
        assert_eq!(dec("-1").checked_div(dec("128")).unwrap().to_string(), "-0.007813");
        assert_eq!(
            dec("1.00000000000000000").checked_div(dec("1.00000000000000000")).unwrap(),
            dec("1")
        );
        assert_eq!(dec("1").checked_div(dec("0")), Err(DecimalError::DivisionByZero));
        assert_eq!(dec("999999999999999999").checked_add(dec("1")), Err(DecimalError::Overflow));
        assert_eq!(
            dec("999999999999999999").checked_div(dec("0.000000000000000001")),
            Err(DecimalError::Overflow)
        );
        assert_eq!(
            dec("0.000000000000000001").checked_mul(dec("0.1")),
            Err(DecimalError::Overflow)
        );
    }

    #[test]
    fn parser_does_not_fall_back_to_float() {
        assert_eq!("1000000000000000000".parse::<Decimal>(), Err(DecimalError::Overflow));
        assert_eq!("0.0000000000000000001".parse::<Decimal>(), Err(DecimalError::Overflow));
        for text in ["1e3", "1.2.3", "-.", "+", " 1"] {
            assert_eq!(text.parse::<Decimal>(), Err(DecimalError::InvalidLiteral));
        }
    }
}
