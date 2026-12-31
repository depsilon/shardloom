//! Keep a page's borrowed little-endian dictionary alive across code tiles.
//! Parquet consumes the levels and bounds the codes to the non-null population.
//! No validity expansion, row coordinates or intermediate values buffer.

use crate::local_primitives::SignedReduction;
use bytes::Bytes;
use parquet::{
    arrow::physical_values::{ColumnValueDecoder, DictIndexDecoder, DictionaryBlock},
    basic::{Encoding, Type},
    errors::{ParquetError, Result},
    schema::types::ColumnDescPtr,
};

pub(super) struct Values {
    physical: Type,
    dictionary: Option<Bytes>,
    page: Page,
    remaining: Option<usize>,
    seen_data: bool,
    #[cfg(test)]
    work: Work,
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
    type Buffer = Destination;

    fn new(column: &ColumnDescPtr) -> Self {
        Self {
            physical: column.physical_type(),
            dictionary: None,
            page: Page::Empty,
            remaining: None,
            seen_data: false,
            #[cfg(test)]
            work: Work::default(),
        }
    }

    fn set_dict(&mut self, data: Bytes, entries: u32, encoding: Encoding, _: bool) -> Result<()> {
        if self.seen_data
            || self.dictionary.is_some()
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
        #[cfg(test)]
        {
            self.work.dictionary_entries += entries as usize;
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
        self.finish()?;
        if values.is_some_and(|valid| valid > levels) {
            return Err(invalid("integer value population exceeds its levels"));
        }
        #[cfg(test)]
        if matches!(self.page, Page::Codes(_)) && encoding == Encoding::PLAIN {
            self.work.to_plain += 1;
        }
        self.page = match encoding {
            Encoding::PLAIN => Page::Plain(data),
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY if self.dictionary.is_some() => {
                Page::Codes(DictIndexDecoder::new(data, levels, values)?)
            }
            _ => return Err(invalid("invalid integer encoding or missing dictionary")),
        };
        self.remaining = values;
        self.seen_data = true;
        Ok(())
    }

    fn read(&mut self, out: &mut Destination, n: usize) -> Result<usize> {
        let remaining = self
            .remaining
            .map(|left| {
                left.checked_sub(n)
                    .ok_or_else(|| invalid("excess integer values for page"))
            })
            .transpose()?;
        match (self.physical, out.extrema) {
            (Type::INT32, false) => self.fold::<false, 4, _>(out, n, i32::from_le_bytes)?,
            (Type::INT32, true) => self.fold::<true, 4, _>(out, n, i32::from_le_bytes)?,
            (Type::INT64, false) => self.fold::<false, 8, _>(out, n, i64::from_le_bytes)?,
            (Type::INT64, true) => self.fold::<true, 8, _>(out, n, i64::from_le_bytes)?,
            _ => return Err(invalid("unsupported physical integer column")),
        }
        self.remaining = remaining;
        Ok(n)
    }

    fn skip_values(&mut self, _: usize) -> Result<usize> {
        Err(invalid("complete integer reductions cannot skip input"))
    }
}

#[cfg(test)]
#[derive(Default, Debug, PartialEq, Eq)]
pub(in super::super) struct Work {
    pub(in super::super) dictionary_entries: usize,
    pub(in super::super) codes: usize,
    pub(in super::super) repeated: usize,
    pub(in super::super) plain: usize,
    pub(in super::super) to_plain: usize,
}

#[cfg(test)]
impl Work {
    pub(super) fn merge(&mut self, other: &Self) {
        self.dictionary_entries += other.dictionary_entries;
        self.codes += other.codes;
        self.repeated += other.repeated;
        self.plain += other.plain;
        self.to_plain += other.to_plain;
    }
}

pub(crate) struct Destination {
    pub(crate) reduction: SignedReduction,
    extrema: bool,
}

impl Destination {
    pub(super) fn new(extrema: bool) -> Self {
        Self {
            reduction: SignedReduction::default(),
            extrema,
        }
    }
}

impl Values {
    // V1 gives the live population through levels. Do not request padding
    // from the last packed tile. V2 also declares the exact non-null total.
    pub(super) fn finish(&self) -> Result<()> {
        if self.remaining.is_some_and(|n| n != 0)
            || matches!(&self.page, Page::Plain(bytes) if !bytes.is_empty())
        {
            return Err(invalid("incomplete integer page or excess plain data"));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn work(&self) -> &Work {
        &self.work
    }

    fn fold<const EXTREMA: bool, const N: usize, T: Into<i64>>(
        &mut self,
        out: &mut Destination,
        n: usize,
        decode: impl Fn([u8; N]) -> T,
    ) -> Result<()> {
        match &mut self.page {
            Page::Codes(decoder) => {
                let bytes = self
                    .dictionary
                    .as_ref()
                    .ok_or_else(|| invalid("missing dictionary"))?;
                let (dictionary, _) = bytes.as_chunks::<N>();
                let mut left = n;
                while left != 0 {
                    let taken = match decoder.next_block(left)? {
                        Some(DictionaryBlock::Repeated { code, count }) => {
                            let value = dictionary
                                .get(code as usize)
                                .ok_or_else(|| invalid("integer dictionary index out of bounds"))?;
                            out.reduction
                                .repeat::<EXTREMA>(decode(*value).into(), count)
                                .map_err(invalid)?;
                            #[cfg(test)]
                            {
                                self.work.repeated += count;
                            }
                            count
                        }
                        Some(DictionaryBlock::Packed(codes)) => {
                            out.reduction
                                .codes::<EXTREMA, _, _>(
                                    codes,
                                    dictionary,
                                    |_| true,
                                    |_| true,
                                    |v| decode(v).into(),
                                )
                                .map_err(invalid)?;
                            codes.len()
                        }
                        None => return Err(invalid("short integer dictionary page")),
                    };
                    left -= taken;
                }
                #[cfg(test)]
                {
                    self.work.codes += n;
                }
            }
            Page::Plain(bytes) => {
                let (entries, _) = bytes.as_chunks::<N>();
                let values = entries
                    .get(..n)
                    .ok_or_else(|| invalid("short plain integer page"))?;
                out.reduction
                    .plain::<EXTREMA, _>(values, |v| decode(v).into())
                    .map_err(invalid)?;
                *bytes = bytes.slice(n * N..);
                #[cfg(test)]
                {
                    self.work.plain += n;
                }
            }
            Page::Empty => return Err(invalid("missing integer page")),
        }
        Ok(())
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
            remaining: None,
            seen_data: false,
            work: Work::default(),
        }
    }

    #[test]
    fn integer_pages_reject_late_bad_codes_and_missing_or_duplicate_dictionaries() {
        let mut reader = values();
        let valid = Bytes::from_static(&[1, 6, 0]);
        let mut total = Destination::new(true);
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
        assert_eq!(
            total.reduction.facts().sum.unwrap(),
            3 * i128::from(i64::MAX)
        );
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
            (
                total.reduction.facts().count,
                total.reduction.facts().sum.unwrap()
            ),
            (6, 5 * i128::from(i64::MAX) + i128::from(i64::MIN))
        );
    }

    #[test]
    fn integer_pages_weight_runs_ignore_unused_labels_and_finish_one_mixed_cursor() {
        let mut reader = values();
        let dict = [i64::MIN, 7, 7, i64::MAX];
        let raw = dict
            .into_iter()
            .flat_map(i64::to_le_bytes)
            .collect::<Vec<_>>();
        reader
            .set_dict(raw.into(), 4, Encoding::PLAIN, false)
            .unwrap();
        // 1025 references to 1, then three live positions 2, 1, 2.
        // The padding includes unused extrema and must never affect the result.
        let codes = Bytes::from_static(&[2, 0x82, 0x10, 1, 3, 0xe6, 0xff]);
        reader
            .set_data(Encoding::RLE_DICTIONARY, codes, 1040, Some(1028))
            .unwrap();
        let mut total = Destination::new(true);
        for n in [1024, 4] {
            assert_eq!(reader.read(&mut total, n).unwrap(), n);
        }
        let facts = total.reduction.facts();
        assert_eq!(facts.bounds, Some((7, 7)));
        assert_eq!(facts.sum, Some(7196));
        assert_eq!(facts.count, 1028);
        reader
            .set_data(
                Encoding::PLAIN,
                Bytes::copy_from_slice(&(-8i64).to_le_bytes()),
                4,
                None,
            )
            .unwrap();
        assert!(reader.finish().is_err());
        reader.read(&mut total, 1).unwrap();
        reader.finish().unwrap();
        assert_eq!(total.reduction.facts().bounds, Some((-8, 7)));
        assert_eq!(total.reduction.facts().sum, Some(7188));
        assert_eq!(
            reader.work(),
            &Work {
                dictionary_entries: 4,
                codes: 1028,
                repeated: 1025,
                plain: 1,
                to_plain: 1,
            }
        );
    }

    #[test]
    fn integer_pages_validate_level_population_and_discard_truncated_values() {
        let mut reader = values();
        let mut out = Destination::new(false);
        assert!(
            reader
                .set_data(Encoding::PLAIN, Bytes::new(), 1, Some(2))
                .is_err()
        );
        reader
            .set_data(Encoding::PLAIN, Bytes::new(), 7, Some(0))
            .unwrap();
        reader.read(&mut out, 0).unwrap();
        reader.finish().unwrap();
        reader
            .set_data(Encoding::PLAIN, Bytes::from_static(&[1; 7]), 1, Some(1))
            .unwrap();
        assert!(reader.read(&mut out, 1).is_err());
        assert!(reader.finish().is_err());
        assert!(
            reader
                .set_data(Encoding::PLAIN, Bytes::new(), 2, None)
                .is_err()
        );
        assert_eq!(out.reduction.facts().count, 0);
    }
}
