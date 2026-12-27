use std::{
    fmt,
    hash::{Hash, Hasher},
};

/// A `Decimal(P, S)` value of more than 18 digits, which [`Decimal`](crate::types::Decimal)
/// cannot hold.
///
/// ClickHouse stores up to 38 digits in 16 bytes and up to 76 in 32.
#[derive(Copy, Clone, Debug)]
pub struct WideDecimal {
    unscaled: [u8; 32],
    precision: u8,
    scale: u8,
}

/// The bytes one value of a `Decimal` of this precision takes, if it is a [`WideDecimal`].
pub(crate) fn wide_decimal_width(precision: u8) -> Option<usize> {
    match precision {
        19..=38 => Some(16),
        39..=76 => Some(32),
        _ => None,
    }
}

impl WideDecimal {
    /// A value from its unscaled integer, in little-endian two's complement.
    ///
    /// Returns `None` unless `precision` is 19 to 76, `scale` is at most `precision`, and the
    /// integer fits in the bytes ClickHouse stores that precision in.
    pub fn new(unscaled: [u8; 32], precision: u8, scale: u8) -> Option<Self> {
        let width = wide_decimal_width(precision)?;
        let value = Self::from_stored(&unscaled[..width], precision, scale);
        (scale <= precision && value.unscaled == unscaled).then_some(value)
    }

    /// `stored` is the value as a column of this precision stores it.
    pub(crate) fn from_stored(stored: &[u8], precision: u8, scale: u8) -> Self {
        let negative = stored.last().is_some_and(|byte| byte & 0x80 != 0);
        let mut unscaled = [if negative { 0xff } else { 0 }; 32];
        unscaled[..stored.len()].copy_from_slice(stored);
        Self {
            unscaled,
            precision,
            scale,
        }
    }

    pub(crate) fn stored(&self) -> &[u8] {
        &self.unscaled
    }

    /// The unscaled integer, in little-endian two's complement.
    pub fn to_le_bytes(&self) -> [u8; 32] {
        self.unscaled
    }

    /// The digits the column's type holds.
    pub fn precision(&self) -> u8 {
        self.precision
    }

    /// The digits after the decimal point.
    pub fn scale(&self) -> u8 {
        self.scale
    }
}

impl WideDecimal {
    /// Whether the value is negative, and the digits of its unscaled integer, last digit first.
    fn digits(&self) -> (bool, Vec<u8>) {
        let negative = self.unscaled[31] & 0x80 != 0;
        let mut magnitude = self.unscaled;
        if negative {
            let mut carry = true;
            for byte in &mut magnitude {
                (*byte, carry) = (!*byte).overflowing_add(carry as u8);
            }
        }

        let mut digits = Vec::new();
        while magnitude.iter().any(|byte| *byte != 0) {
            let mut remainder = 0_u16;
            for byte in magnitude.iter_mut().rev() {
                let dividend = remainder << 8 | u16::from(*byte);
                *byte = (dividend / 10) as u8;
                remainder = dividend % 10;
            }
            digits.push(remainder as u8);
        }
        (negative, digits)
    }

    /// The number without the zeros at the end of its fraction: 1.50 is 1.5.
    fn normalized(&self) -> (bool, Vec<u8>, usize) {
        let (negative, mut digits) = self.digits();
        let scale = usize::from(self.scale);
        let zeros = digits.iter().take_while(|digit| **digit == 0).count();
        let dropped = if digits.is_empty() {
            scale
        } else {
            zeros.min(scale)
        };
        digits.drain(..dropped.min(digits.len()));
        (negative, digits, scale - dropped)
    }
}

/// Compares the numbers, as [`Decimal`](crate::types::Decimal) does.
impl PartialEq for WideDecimal {
    fn eq(&self, other: &Self) -> bool {
        self.normalized() == other.normalized()
    }
}

impl Eq for WideDecimal {}

impl Hash for WideDecimal {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.normalized().hash(state);
    }
}

impl fmt::Display for WideDecimal {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let (negative, digits) = self.digits();
        let mut digits: Vec<u8> = digits.into_iter().map(|digit| b'0' + digit).collect();
        let scale = usize::from(self.scale);
        digits.resize(digits.len().max(scale + 1), b'0');
        if scale > 0 {
            digits.insert(scale, b'.');
        }
        digits.reverse();

        f.write_str(if negative { "-" } else { "" })?;
        f.write_str(&String::from_utf8_lossy(&digits))
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn wide(unscaled: i128, precision: u8, scale: u8) -> WideDecimal {
        WideDecimal::from_stored(&unscaled.to_le_bytes(), precision, scale)
    }

    #[test]
    fn a_value_displays_every_digit() {
        for (unscaled, scale, expected) in [
            (0, 0, "0"),
            (0, 3, "0.000"),
            (-5, 2, "-0.05"),
            (25_000_000_000, 10, "2.5000000000"),
            (
                -99_999_999_999_999_999_999_999_999_999_999_999_999,
                10,
                "-9999999999999999999999999999.9999999999",
            ),
            (12, 0, "12"),
        ] {
            assert_eq!(wide(unscaled, 38, scale).to_string(), expected);
        }

        // 2^255 - 1 and -2^255.
        let mut bytes = [0xff; 32];
        bytes[31] = 0x7f;
        let max = "57896044618658097711785492504343953926634992332820282019728792003956564819967";
        assert_eq!(
            WideDecimal::new(bytes, 76, 0).map(|v| v.to_string()),
            Some(max.to_string())
        );
        let mut bytes = [0; 32];
        bytes[31] = 0x80;
        let min = "-57896044618658097711785492504343953926634992332820282019728792003956564819968";
        assert_eq!(
            WideDecimal::new(bytes, 76, 0).map(|v| v.to_string()),
            Some(min.to_string())
        );
    }

    #[test]
    fn equal_values_are_the_same_map_key() {
        use crate::types::{Value, ValueRef};
        use std::collections::HashMap;

        for (stored, same) in [
            (wide(150, 38, 2), wide(15, 38, 1)),
            (wide(150, 38, 2), wide(150, 39, 2)),
            (wide(-150, 38, 2), wide(-15_000, 76, 4)),
            (wide(0, 38, 2), wide(0, 39, 0)),
            (wide(100, 38, 0), wide(1000, 38, 1)),
        ] {
            let map = HashMap::from([(Value::from(stored), 1)]);
            assert_eq!(map.get(&Value::from(same)), Some(&1), "{stored} {same}");
            let (stored, same) = (Value::from(stored), Value::from(same));
            let map = HashMap::from([(ValueRef::from(&stored), 1)]);
            assert_eq!(map.get(&ValueRef::from(&same)), Some(&1), "{stored} {same}");
        }
        for (a, b) in [(150, 151), (150, -150), (150, 1500), (0, 1)] {
            assert_ne!(wide(a, 38, 2), wide(b, 38, 2));
        }
        assert_ne!(wide(100, 38, 0), wide(1, 38, 0));
    }

    #[test]
    fn a_value_its_column_cannot_store_is_refused() {
        let mut two_to_the_128 = [0; 32];
        two_to_the_128[16] = 1;
        assert!(WideDecimal::new(two_to_the_128, 38, 0).is_none());
        assert!(WideDecimal::new(two_to_the_128, 39, 0).is_some());
        assert!(WideDecimal::new([0xff; 32], 38, 38).is_some());
        assert!(WideDecimal::new([0; 32], 18, 0).is_none());
        assert!(WideDecimal::new([0; 32], 77, 0).is_none());
        assert!(WideDecimal::new([0; 32], 38, 39).is_none());
    }
}
