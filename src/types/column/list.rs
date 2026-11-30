use std::{fmt, mem, ptr, slice};

use crate::{
    binary::{ReadEx, MAX_RESERVATION},
    errors::{DriverError, Result},
    types::{Marshal, StatBuffer, Unmarshal},
};

#[derive(Clone)]
pub struct List<T>
where
    T: StatBuffer + Unmarshal<T> + Marshal + Copy + Sync + 'static,
{
    data: Vec<T>,
}

impl<T> List<T>
where
    T: StatBuffer + Unmarshal<T> + Marshal + Copy + Sync + 'static,
{
    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn at(&self, index: usize) -> T {
        self.data[index]
    }

    pub fn push(&mut self, value: T) {
        self.data.push(value);
    }

    #[cfg(test)]
    pub fn new() -> List<T> {
        List { data: Vec::new() }
    }

    pub fn with_capacity(capacity: usize) -> List<T> {
        Self {
            data: Vec::with_capacity(capacity),
        }
    }

    /// Reads `size` values, growing the list as they are read, and returns it without spare
    /// capacity.
    pub(crate) fn read<R: ReadEx>(reader: &mut R, size: usize) -> Result<List<T>> {
        let width = mem::size_of::<T>();
        size.checked_mul(width).ok_or(DriverError::Deserialize(
            "column size overflows usize".into(),
        ))?;
        let chunk = (MAX_RESERVATION / width.max(1)).max(1);
        let mut list = List::<T>::with_capacity(size.min(chunk));
        while list.len() < size {
            let start = list.len();
            let end = start + (size - start).min(chunk);
            list.data.reserve(end - start);
            // Zero bytes are a valid value of every element type a column holds.
            unsafe {
                ptr::write_bytes(list.data.as_mut_ptr().add(start), 0, end - start);
                list.set_len(end);
            }
            reader.read_bytes(&mut list.as_mut()[start * width..])?;
        }
        list.data.shrink_to_fit();
        Ok(list)
    }

    pub(super) unsafe fn set_len(&mut self, new_len: usize) {
        self.data.set_len(new_len);
    }

    pub(super) unsafe fn as_ptr(&self) -> *const T {
        self.data.as_ptr()
    }

    pub fn map<N, F>(&self, f: F) -> List<N>
    where
        N: StatBuffer + Unmarshal<N> + Marshal + Copy + Sync + 'static,
        F: Fn(T) -> N,
    {
        let new_capacity = std::cmp::max(self.data.capacity(), self.len() + 1);
        let mut new_list = List::<N>::with_capacity(new_capacity);
        for i in 0..self.len() {
            new_list.push(f(self.at(i)));
        }
        new_list
    }
}

impl List<u64> {
    /// Reads the end offsets of `rows` arrays and returns them with the element count.
    pub(crate) fn read_offsets<R: ReadEx>(reader: &mut R, rows: usize) -> Result<(Self, usize)> {
        let offsets = Self::read(reader, rows)?;
        let mut end = 0;
        for i in 0..offsets.len() {
            if offsets.at(i) < end {
                return Err(DriverError::Deserialize("array offsets decrease".into()).into());
            }
            end = offsets.at(i);
        }
        Ok((offsets, end as usize))
    }
}

impl<T> fmt::Debug for List<T>
where
    T: StatBuffer + Unmarshal<T> + Marshal + Copy + Sync + 'static + fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{:?}", self.data)
    }
}

impl<T> AsRef<[u8]> for List<T>
where
    T: StatBuffer + Unmarshal<T> + Marshal + Copy + Sync + 'static,
{
    fn as_ref(&self) -> &[u8] {
        let ptr = self.data.as_ptr() as *const u8;
        let size = self.len() * mem::size_of::<T>();
        unsafe { slice::from_raw_parts(ptr, size) }
    }
}

impl<T> AsMut<[u8]> for List<T>
where
    T: StatBuffer + Unmarshal<T> + Marshal + Copy + Sync + 'static,
{
    fn as_mut(&mut self) -> &mut [u8] {
        let ptr = self.data.as_mut_ptr() as *mut u8;
        let size = self.len() * mem::size_of::<T>();
        unsafe { slice::from_raw_parts_mut(ptr, size) }
    }
}

#[cfg(test)]
mod test {
    use rand::random;
    use std::io::Cursor;

    use super::*;
    use std::f64::EPSILON;

    #[test]
    fn a_read_just_over_the_bound_keeps_no_spare_capacity() {
        let len = MAX_RESERVATION + 1;
        let bytes = vec![7_u8; len];
        let buf = Cursor::new(&bytes).read_vec(len).unwrap();
        assert_eq!(buf, bytes);
        assert_eq!(buf.capacity(), buf.len());

        let rows = MAX_RESERVATION / 8 + 1;
        let source: Vec<u8> = (0..rows as u64).flat_map(u64::to_le_bytes).collect();
        let list = List::<u64>::read(&mut Cursor::new(&source), rows).unwrap();
        assert_eq!(list.at(rows - 1), rows as u64 - 1);
        assert_eq!(list.data.capacity(), list.len());
    }

    #[test]
    fn test_push_and_len() {
        let mut list = List::with_capacity(100_500);

        for i in 0..100_500 {
            assert_eq!(list.len(), i as usize);
            list.push(i);
        }
    }

    #[test]
    fn test_push_and_get() {
        let mut list = List::<f64>::new();
        let mut vs = vec![0.0_f64; 100];

        for (count, _) in (0..100).enumerate() {
            assert_eq!(list.len(), count);

            for (i, v) in vs.iter().take(count).enumerate() {
                assert!((list.at(i) - *v).abs() < EPSILON);
            }

            let k = random();
            list.push(k);
            vs[count] = k;
        }
    }
}
