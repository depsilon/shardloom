//! Keep a page's borrowed little-endian dictionary alive across code tiles.
//! Parquet consumes the levels and bounds the codes to the non-null population.
//! No validity expansion, row coordinates or intermediate values buffer.

use crate::local_primitives::IntegerTotal;
use bytes::Bytes;
use parquet::{
    arrow::physical_values::{ColumnValueDecoder, DictIndexDecoder},
    basic::{Encoding, Type},
    errors::{ParquetError, Result},
    schema::types::ColumnDescPtr,
};

pub(super) struct Values {
    physical: Type,
    dictionary: Option<Bytes>,
    page: Page,
}

enum Page {
    Empty,
    Codes(DictIndexDecoder),
    Plain(Bytes),
}

fn invalid(message: &str) -> ParquetError {
    ParquetError::General(message.into())
}

impl ColumnValueDecoder for Values {
    type Buffer = IntegerTotal;

    fn new(column: &ColumnDescPtr) -> Self {
        Self {
            physical: column.physical_type(),
            dictionary: None,
            page: Page::Empty,
        }
    }

    fn set_dict(&mut self, data: Bytes, entries: u32, encoding: Encoding, _: bool) -> Result<()> {
        if self.dictionary.is_some()
            || !matches!(
                encoding,
                Encoding::PLAIN | Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
            )
        {
            return Err(invalid("invalid or duplicate integer dictionary"));
        }
        let width = match self.physical {
            Type::INT32 => 4,
            Type::INT64 => 8,
            _ => return Err(invalid("unsupported integer dictionary width")),
        };
        if (entries as usize).checked_mul(width) != Some(data.len()) {
            return Err(invalid("invalid integer dictionary length"));
        }
        self.dictionary = Some(data);
        Ok(())
    }

    fn set_data(
        &mut self,
        encoding: Encoding,
        data: Bytes,
        levels: usize,
        values: Option<usize>,
    ) -> Result<()> {
        self.page = match encoding {
            Encoding::PLAIN => Page::Plain(data),
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY if self.dictionary.is_some() => {
                Page::Codes(DictIndexDecoder::new(data, levels, values)?)
            }
            _ => return Err(invalid("invalid integer encoding or missing dictionary")),
        };
        Ok(())
    }

    fn read(&mut self, out: &mut Self::Buffer, n: usize) -> Result<usize> {
        match self.physical {
            Type::INT32 => self.fold(out, n, i32::from_le_bytes),
            Type::INT64 => self.fold(out, n, i64::from_le_bytes),
            _ => Err(invalid("unsupported physical integer column")),
        }
    }

    fn skip_values(&mut self, _: usize) -> Result<usize> {
        Err(invalid("complete integer reductions cannot skip input"))
    }
}

impl Values {
    fn fold<const N: usize, T: Into<i64>>(
        &mut self,
        total: &mut IntegerTotal,
        n: usize,
        decode: impl Fn([u8; N]) -> T,
    ) -> Result<usize> {
        match &mut self.page {
            Page::Codes(decoder) => {
                let bytes = self
                    .dictionary
                    .as_ref()
                    .ok_or_else(|| invalid("missing dictionary"))?;
                let (dictionary, _) = bytes.as_chunks::<N>();
                decoder.read(n, |codes| {
                    for &code in codes {
                        let entry = dictionary
                            .get(
                                usize::try_from(code)
                                    .map_err(|_| invalid("negative integer dictionary index"))?,
                            )
                            .ok_or_else(|| invalid("integer dictionary index out of bounds"))?;
                        total.push(decode(*entry).into());
                    }
                    Ok(())
                })
            }
            Page::Plain(bytes) => {
                let (entries, _) = bytes.as_chunks::<N>();
                let values = entries
                    .get(..n)
                    .ok_or_else(|| invalid("short plain integer page"))?;
                for &value in values {
                    total.push(decode(value).into());
                }
                *bytes = bytes.slice(n * N..);
                Ok(n)
            }
            Page::Empty => Err(invalid("missing integer page")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn values() -> Values {
        Values {
            physical: Type::INT64,
            dictionary: None,
            page: Page::Empty,
        }
    }

    #[test]
    fn integer_pages_reject_late_bad_codes_and_missing_or_duplicate_dictionaries() {
        let mut reader = values();
        let valid = Bytes::from_static(&[1, 6, 0]);
        let mut total = IntegerTotal::default();
        assert!(
            reader
                .set_data(Encoding::RLE_DICTIONARY, valid.clone(), 3, None)
                .is_err()
        );
        assert!(
            reader
                .set_dict(Bytes::new(), 1, Encoding::PLAIN, false)
                .is_err()
        );
        let dict = Bytes::copy_from_slice(&i64::MAX.to_le_bytes());
        reader
            .set_dict(dict.clone(), 1, Encoding::PLAIN, false)
            .unwrap();
        assert!(reader.set_dict(dict, 1, Encoding::PLAIN, false).is_err());
        reader
            .set_data(Encoding::RLE_DICTIONARY, valid, 3, None)
            .unwrap();
        assert_eq!(reader.read(&mut total, 3).unwrap(), 3);
        assert_eq!(total.sum, 3 * i128::from(i64::MAX));
        reader
            .set_data(
                Encoding::PLAIN,
                Bytes::copy_from_slice(&i64::MIN.to_le_bytes()),
                1,
                Some(1),
            )
            .unwrap();
        assert_eq!(reader.read(&mut total, 1).unwrap(), 1);
        assert!(reader.read(&mut total, 1).is_err());
        let codes = Bytes::from_static(&[1, 4, 0, 2, 1]);
        reader
            .set_data(Encoding::PLAIN_DICTIONARY, codes, 3, Some(3))
            .unwrap();
        assert_eq!(reader.read(&mut total, 2).unwrap(), 2);
        assert!(reader.read(&mut total, 1).is_err());
        assert_eq!(
            (total.count, total.sum),
            (6, 5 * i128::from(i64::MAX) + i128::from(i64::MIN))
        );
    }
}
