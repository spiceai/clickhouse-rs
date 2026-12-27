use chrono_tz::Tz;

use crate::{
    binary::{Encoder, ReadEx},
    errors::{DriverError, Result},
    types::{
        column::column_data::{BoxColumnData, ColumnData},
        SqlType, Value, ValueRef,
    },
};

/// A `Decimal` column of more than 18 digits, as the server sends it.
#[derive(Clone)]
pub(crate) struct WideDecimalColumnData {
    buffer: Vec<u8>,
    width: usize,
    precision: u8,
    scale: u8,
}

impl WideDecimalColumnData {
    pub(crate) fn with_capacity(capacity: usize, width: usize, precision: u8, scale: u8) -> Self {
        Self {
            buffer: Vec::with_capacity(capacity * width),
            width,
            precision,
            scale,
        }
    }

    pub(crate) fn load<T: ReadEx>(
        reader: &mut T,
        size: usize,
        width: usize,
        precision: u8,
        scale: u8,
    ) -> Result<Self> {
        let len = size.checked_mul(width).ok_or(DriverError::Deserialize(
            "column size overflows usize".into(),
        ))?;
        Ok(Self {
            buffer: reader.read_vec(len)?,
            width,
            precision,
            scale,
        })
    }
}

impl ColumnData for WideDecimalColumnData {
    fn sql_type(&self) -> SqlType {
        SqlType::Decimal(self.precision, self.scale)
    }

    fn save(&self, encoder: &mut Encoder, start: usize, end: usize) {
        encoder.write_bytes(&self.buffer[start * self.width..end * self.width]);
    }

    fn len(&self) -> usize {
        self.buffer.len() / self.width
    }

    fn push(&mut self, value: Value) {
        match value {
            Value::WideDecimal(v) if (v.precision(), v.scale()) == (self.precision, self.scale) => {
                self.buffer.extend(&v.to_le_bytes()[..self.width]);
            }
            _ => panic!(
                "value should be Decimal({}, {}) ({value:?})",
                self.precision, self.scale
            ),
        }
    }

    fn at(&self, index: usize) -> ValueRef {
        let start = index * self.width;
        ValueRef::WideDecimal(
            &self.buffer[start..start + self.width],
            self.precision,
            self.scale,
        )
    }

    fn clone_instance(&self) -> BoxColumnData {
        Box::new(self.clone())
    }

    fn get_timezone(&self) -> Option<Tz> {
        None
    }
}
