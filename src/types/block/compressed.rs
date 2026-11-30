use std::{
    io,
    io::Read,
    mem,
    os::raw::{c_char, c_int},
};

use byteorder::{LittleEndian, WriteBytesExt};
use clickhouse_rs_cityhash_sys::{city_hash_128, UInt128};
use lz4::liblz4::LZ4_decompress_safe;

use crate::{
    binary::ReadEx,
    errors::{Error, Result},
};

const DBMS_MAX_COMPRESSED_SIZE: u32 = 0x4000_0000; // 1GB

/// The size of the method byte and the two sizes at the start of a compressed frame.
const HEADER_SIZE: usize = 9;

/// A frame may decode to this size at any ratio.
const MAX_DECOMPRESSED_SIZE_AT_ANY_RATIO: usize = 64 << 20;

/// LZ4 output is at most about 255 times its input.
const MAX_LZ4_RATIO: usize = 255;

pub(crate) struct CompressedReader<'a, R> {
    reader: &'a mut R,
    cursor: io::Cursor<Vec<u8>>,
}

pub(crate) fn make<R>(reader: &mut R) -> CompressedReader<R> {
    CompressedReader {
        reader,
        cursor: io::Cursor::new(Vec::new()),
    }
}

impl<'a, R> CompressedReader<'a, R>
where
    R: Read + ReadEx,
{
    fn is_empty(&self) -> bool {
        let len = self.cursor.get_ref().len();
        let pos = self.cursor.position() as usize;
        len == pos
    }

    fn fill(&mut self) -> Result<()> {
        let cursor = mem::replace(&mut self.cursor, io::Cursor::new(Vec::new()));
        let buffer = cursor.into_inner();

        let tmp = decompress_buffer(&mut self.reader, buffer)?;
        self.cursor = io::Cursor::new(tmp);
        Ok(())
    }
}

impl<'a, R> Read for CompressedReader<'a, R>
where
    R: Read + ReadEx,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.is_empty() {
            self.fill()?;
        }

        self.cursor.read(buf)
    }
}

fn decompress_buffer<R>(reader: &mut R, mut buffer: Vec<u8>) -> Result<Vec<u8>>
where
    R: ReadEx,
{
    let h = UInt128 {
        lo: reader.read_scalar()?,
        hi: reader.read_scalar()?,
    };

    let method: u8 = reader.read_scalar()?;
    if method != 0x82 {
        let message: String = format!("unsupported compression method {method}");
        return Err(raise_error(message));
    }

    let compressed: u32 = reader.read_scalar()?;
    let original: u32 = reader.read_scalar()?;

    if compressed > DBMS_MAX_COMPRESSED_SIZE {
        return Err(raise_error("compressed data too big".to_string()));
    }
    let payload = (compressed as usize)
        .checked_sub(HEADER_SIZE)
        .ok_or_else(|| raise_error("compressed data too small".to_string()))?;

    let original = original as usize;
    if original > c_int::MAX as usize
        || (original > MAX_DECOMPRESSED_SIZE_AT_ANY_RATIO
            && original > payload.saturating_mul(MAX_LZ4_RATIO))
    {
        return Err(raise_error("decompressed data too big".to_string()));
    }

    buffer.clear();
    buffer.write_u8(0x82)?;
    buffer.write_u32::<LittleEndian>(compressed)?;
    buffer.write_u32::<LittleEndian>(original as u32)?;
    reader.read_bytes_to_vec(payload, &mut buffer)?;

    if h != city_hash_128(&buffer) {
        return Err(raise_error("data was corrupted".to_string()));
    }

    let mut data = vec![0_u8; original];
    let status = unsafe {
        LZ4_decompress_safe(
            (buffer.as_mut_ptr() as *const c_char).add(HEADER_SIZE),
            data.as_mut_ptr() as *mut c_char,
            payload as c_int,
            original as c_int,
        )
    };

    if status < 0 || status as usize != original {
        return Err(raise_error("can't decompress data".to_string()));
    }

    Ok(data)
}

fn raise_error(message: String) -> Error {
    message.into()
}

#[cfg(test)]
mod test {
    use byteorder::WriteBytesExt;
    use lz4::liblz4::{LZ4_compressBound, LZ4_compress_default};

    use super::*;
    use crate::binary::MAX_RESERVATION;

    /// The LZ4 payload of `test_decompress`, which decodes to 23 bytes.
    const PAYLOAD: [u8; 25] = [
        240, 8, 1, 0, 2, 255, 255, 255, 255, 0, 1, 1, 1, 115, 6, 83, 116, 114, 105, 110, 103, 3,
        97, 98, 99,
    ];

    fn frame(compressed: u32, original: u32, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![0x82];
        frame.write_u32::<LittleEndian>(compressed).unwrap();
        frame.write_u32::<LittleEndian>(original).unwrap();
        frame.extend_from_slice(payload);
        let hash = city_hash_128(&frame);
        let mut source = Vec::new();
        source.write_u64::<LittleEndian>(hash.lo).unwrap();
        source.write_u64::<LittleEndian>(hash.hi).unwrap();
        source.extend(frame);
        source
    }

    fn lz4(data: &[u8]) -> Vec<u8> {
        let mut out = vec![0_u8; unsafe { LZ4_compressBound(data.len() as c_int) } as usize];
        let size = unsafe {
            LZ4_compress_default(
                data.as_ptr() as *const c_char,
                out.as_mut_ptr() as *mut c_char,
                data.len() as c_int,
                out.len() as c_int,
            )
        };
        out.truncate(size as usize);
        out
    }

    fn decompress(source: &[u8]) -> Result<Vec<u8>> {
        decompress_buffer(&mut io::Cursor::new(source), Vec::new())
    }

    #[test]
    fn a_frame_declaring_more_than_the_ratio_bound_is_refused() {
        let compressed = (HEADER_SIZE + PAYLOAD.len()) as u32;
        let original = MAX_DECOMPRESSED_SIZE_AT_ANY_RATIO as u32 + 1;
        let err = decompress(&frame(compressed, original, &PAYLOAD)).unwrap_err();
        assert_eq!(err.to_string(), "Other error: `decompressed data too big`");
    }

    #[test]
    fn a_frame_reserves_at_most_the_bound_before_its_payload_arrives() {
        let compressed = (HEADER_SIZE + 4 * MAX_RESERVATION) as u32;
        let mut source = frame(compressed, 23, &PAYLOAD);
        source.truncate(source.len() - 1);
        let (result, largest) = crate::alloc_probe::largest_allocation(|| decompress(&source));
        assert!(result.unwrap_err().is_would_block());
        assert!(
            largest <= HEADER_SIZE + MAX_RESERVATION,
            "reserved {largest} bytes"
        );
    }

    #[test]
    fn a_frame_declaring_more_than_lz4_can_decode_is_refused() {
        let original = c_int::MAX as usize + 1;
        let payload = vec![0_u8; original / MAX_LZ4_RATIO + 1];
        let compressed = (HEADER_SIZE + payload.len()) as u32;
        let err = decompress(&frame(compressed, original as u32, &payload)).unwrap_err();
        assert_eq!(err.to_string(), "Other error: `decompressed data too big`");
    }

    #[test]
    fn a_frame_shorter_than_its_header_is_refused() {
        let err = decompress(&frame(HEADER_SIZE as u32 - 1, 23, &[])).unwrap_err();
        assert_eq!(err.to_string(), "Other error: `compressed data too small`");
    }

    #[test]
    fn a_frame_that_decodes_to_fewer_bytes_than_it_declares_is_refused() {
        let compressed = (HEADER_SIZE + PAYLOAD.len()) as u32;
        let err = decompress(&frame(compressed, 24, &PAYLOAD)).unwrap_err();
        assert_eq!(err.to_string(), "Other error: `can't decompress data`");
    }

    #[test]
    fn a_frame_above_the_floor_at_lz4s_highest_ratio_decodes() {
        let data = vec![0_u8; MAX_DECOMPRESSED_SIZE_AT_ANY_RATIO + 1];
        let payload = lz4(&data);
        let compressed = (HEADER_SIZE + payload.len()) as u32;
        let actual = decompress(&frame(compressed, data.len() as u32, &payload)).unwrap();
        assert!(actual == data);
    }

    #[test]
    fn test_decompress() {
        let expected = [
            1u8, 0, 2, 255, 255, 255, 255, 0, 1, 1, 1, 115, 6, 83, 116, 114, 105, 110, 103, 3, 97,
            98, 99,
        ];

        let source = [
            245_u8, 5, 222, 235, 225, 158, 59, 108, 225, 31, 65, 215, 66, 66, 36, 92, 130, 34, 0,
            0, 0, 23, 0, 0, 0, 240, 8, 1, 0, 2, 255, 255, 255, 255, 0, 1, 1, 1, 115, 6, 83, 116,
            114, 105, 110, 103, 3, 97, 98, 99,
        ];

        let mut cursor = io::Cursor::new(&source[..]);
        let actual = decompress_buffer(&mut cursor, Vec::new()).unwrap();

        assert_eq!(actual, expected);
    }
}
