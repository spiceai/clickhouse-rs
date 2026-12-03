use std::{borrow::Cow, io, mem::MaybeUninit};

use crate::{
    errors::{DriverError, Error, Result},
    types::{column::StringPool, StatBuffer, Unmarshal},
};

/// The longest protocol string `read_string` and `skip_string` accept: server and column
/// names, type names, time zones and exception text.
pub(crate) const MAX_STRING_LEN: usize = 1 << 20;

/// The most a reader reserves for a length the server declares before any of those bytes
/// arrive; past that, its buffer grows with the bytes read.
pub(crate) const MAX_RESERVATION: usize = 1 << 20;

pub(crate) trait ReadEx {
    fn read_bytes(&mut self, rv: &mut [u8]) -> Result<()>;
    fn read_scalar<V>(&mut self) -> Result<V>
    where
        V: Copy + Unmarshal<V> + StatBuffer;
    fn read_string(&mut self) -> Result<String>;
    fn skip_string(&mut self) -> Result<()>;
    fn read_uvarint(&mut self) -> Result<u64>;
    fn read_str_into_buffer(&mut self, pool: &mut StringPool) -> Result<()>;
    /// Appends `len` bytes to `buf`, growing it as the bytes are read.
    fn read_bytes_to_vec(&mut self, len: usize, buf: &mut Vec<u8>) -> Result<()>;
    /// Reads `len` bytes into a new vector that grows as the bytes are read and ends without
    /// spare capacity.
    fn read_vec(&mut self, len: usize) -> Result<Vec<u8>>;
}

const MAX_STACK_BUFFER_LEN: usize = 1024;

impl<T> ReadEx for T
where
    T: io::Read,
{
    fn read_bytes(&mut self, rv: &mut [u8]) -> Result<()> {
        let mut i = 0;
        while i < rv.len() {
            let res_nread = {
                let buf = &mut rv[i..];
                self.read(buf)
            };
            match res_nread {
                Ok(0) => {
                    let ret = io::Error::new(io::ErrorKind::WouldBlock, "would block");
                    return Err(ret.into());
                }
                Ok(nread) => i += nread,
                Err(e) => return Err(From::from(e)),
            }
        }
        Ok(())
    }

    fn read_scalar<V>(&mut self) -> Result<V>
    where
        V: Copy + Unmarshal<V> + StatBuffer,
    {
        let mut buffer = V::buffer();
        self.read_bytes(buffer.as_mut())?;
        Ok(V::unmarshal(buffer.as_ref()))
    }

    fn read_string(&mut self) -> Result<String> {
        let str_len = read_string_len(self)?;
        let mut buffer = vec![0_u8; str_len];
        self.read_bytes(buffer.as_mut())?;
        Ok(String::from_utf8(buffer)?)
    }

    fn skip_string(&mut self) -> Result<()> {
        let str_len = read_string_len(self)?;

        if str_len <= MAX_STACK_BUFFER_LEN {
            unsafe {
                let mut buffer: [MaybeUninit<u8>; MAX_STACK_BUFFER_LEN] =
                    MaybeUninit::uninit().assume_init();
                self.read_bytes(
                    &mut *(&mut buffer[..str_len] as *mut [MaybeUninit<u8>] as *mut [u8]),
                )?;
            }
        } else {
            let mut buffer = vec![0_u8; str_len];
            self.read_bytes(buffer.as_mut())?;
        }

        Ok(())
    }

    fn read_uvarint(&mut self) -> Result<u64> {
        let mut x = 0_u64;
        let mut s = 0_u32;
        let mut i = 0_usize;
        loop {
            let b: u8 = self.read_scalar()?;

            if b < 0x80 {
                if i > 9 || i == 9 && b > 1 {
                    return Err(Error::Driver(DriverError::Overflow));
                }
                return Ok(x | (u64::from(b) << s));
            }

            x |= u64::from(b & 0x7f) << s;
            s += 7;

            i += 1;
        }
    }

    fn read_str_into_buffer(&mut self, pool: &mut StringPool) -> Result<()> {
        let str_len = self.read_uvarint()? as usize;
        if str_len <= MAX_RESERVATION {
            let buffer = pool.allocate(str_len);
            self.read_bytes(buffer)?;
        } else {
            pool.push(self.read_vec(str_len)?);
        }
        Ok(())
    }

    fn read_bytes_to_vec(&mut self, len: usize, buf: &mut Vec<u8>) -> Result<()> {
        let mut remaining = len;
        while remaining > 0 {
            let start = buf.len();
            let chunk = remaining.min(MAX_RESERVATION);
            buf.resize(start + chunk, 0);
            self.read_bytes(&mut buf[start..])?;
            remaining -= chunk;
        }
        Ok(())
    }

    fn read_vec(&mut self, len: usize) -> Result<Vec<u8>> {
        let mut buf = Vec::with_capacity(len.min(MAX_RESERVATION));
        self.read_bytes_to_vec(len, &mut buf)?;
        buf.shrink_to_fit();
        Ok(buf)
    }
}

fn read_string_len<R: ReadEx>(reader: &mut R) -> Result<usize> {
    let str_len = reader.read_uvarint()?;
    if str_len > MAX_STRING_LEN as u64 {
        return Err(Error::Driver(DriverError::Deserialize(Cow::from(format!(
            "string of {str_len} bytes is longer than the {MAX_STRING_LEN}-byte limit"
        )))));
    }
    Ok(str_len as usize)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::{alloc_probe::largest_allocation, binary::Encoder};

    fn with_length(len: usize, bytes: &[u8]) -> Vec<u8> {
        let mut encoder = Encoder::new();
        encoder.uvarint(len as u64);
        encoder.write_bytes(bytes);
        encoder.get_buffer()
    }

    fn is_length_error(err: &Error) -> bool {
        matches!(err, Error::Driver(DriverError::Deserialize(_)))
    }

    #[test]
    fn read_string_accepts_the_length_limit_and_refuses_one_byte_more() {
        let value = "a".repeat(MAX_STRING_LEN);
        let source = with_length(MAX_STRING_LEN, value.as_bytes());
        assert_eq!(Cursor::new(&source).read_string().unwrap(), value);

        let source = with_length(MAX_STRING_LEN + 1, b"");
        let err = Cursor::new(&source).read_string().unwrap_err();
        assert!(is_length_error(&err), "{err}");
    }

    #[test]
    fn skip_string_accepts_the_length_limit_and_refuses_one_byte_more() {
        let source = with_length(MAX_STRING_LEN, &vec![b'a'; MAX_STRING_LEN]);
        let mut cursor = Cursor::new(&source);
        cursor.skip_string().unwrap();
        assert_eq!(cursor.position() as usize, source.len());

        let source = with_length(MAX_STRING_LEN + 1, b"");
        let err = Cursor::new(&source).skip_string().unwrap_err();
        assert!(is_length_error(&err), "{err}");
    }

    #[test]
    fn a_column_string_reserves_at_most_the_bound_before_its_bytes_arrive() {
        let source = with_length(4 * MAX_RESERVATION, b"only these bytes arrived");
        let mut pool = StringPool::with_capacity(1);
        let (result, largest) =
            largest_allocation(|| Cursor::new(&source).read_str_into_buffer(&mut pool));
        assert!(result.unwrap_err().is_would_block());
        assert!(largest <= MAX_RESERVATION, "reserved {largest} bytes");
    }

    #[test]
    fn a_column_string_longer_than_the_bound_reads_once_its_bytes_arrive() {
        let value = vec![7_u8; 3 * MAX_RESERVATION + 1];
        let source = with_length(value.len(), &value);
        let mut pool = StringPool::with_capacity(1);
        let err = Cursor::new(&source[..source.len() - 1])
            .read_str_into_buffer(&mut pool)
            .unwrap_err();
        assert!(err.is_would_block());

        let mut pool = StringPool::with_capacity(1);
        Cursor::new(&source)
            .read_str_into_buffer(&mut pool)
            .unwrap();
        assert_eq!(pool.get(0), &value[..]);
    }
}

#[test]
fn test_read_uvarint() {
    use super::ReadEx;
    use std::io::Cursor;

    let bytes = [194_u8, 10];
    let mut cursor = Cursor::new(bytes);

    let actual = cursor.read_uvarint().unwrap();

    assert_eq!(actual, 1346)
}
