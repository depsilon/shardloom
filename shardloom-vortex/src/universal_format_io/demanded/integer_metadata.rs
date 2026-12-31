//! Exact facts for complete signed-integer columns. Readers supply physical
//! evidence. Aggregate selection, arithmetic and output stay in the engine.

use super::{DataType, NativeExecutionContext, PreparedColumnarSource, Result, failed};
use arrow_schema::Field;
use vortex::array::dtype::PType;

pub(crate) struct IntegerColumn<'a> {
    pub(crate) name: &'a str,
    pub(crate) ptype: PType,
    pub(crate) needs_sum: bool,
    pub(crate) needs_bounds: bool,
    pub(crate) facts: IntegerFacts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IntegerFacts {
    pub(crate) count: u64,
    pub(crate) bounds: Option<(i64, i64)>,
    pub(crate) sum: Option<i128>,
}

impl Default for IntegerFacts {
    fn default() -> Self {
        Self {
            count: 0,
            bounds: None,
            sum: Some(0),
        }
    }
}

impl IntegerFacts {
    /// Both extrema must occur. A missing sum is recoverable only for a
    /// constant domain, including a group with no non-NULL values.
    pub(super) fn checked(
        field: &Field,
        rows: u64,
        count: u64,
        bounds: Option<(i64, i64)>,
        sum: Option<i64>,
    ) -> Option<Self> {
        if count > rows || (count < rows && !field.is_nullable()) {
            return None;
        }
        if count == 0 {
            return (bounds.is_none() && sum.is_none_or(|s| s == 0)).then(Self::default);
        }
        let (lo, hi) = bounds?;
        let fits = |value| match field.data_type() {
            DataType::Int8 => i8::try_from(value).is_ok(),
            DataType::Int16 => i16::try_from(value).is_ok(),
            DataType::Int32 => i32::try_from(value).is_ok(),
            DataType::Int64 => true,
            _ => false,
        };
        if lo > hi || !fits(lo) || !fits(hi) || (count == 1 && lo != hi) {
            return None;
        }
        let n = i128::from(count);
        let low = i128::from(lo);
        let high = i128::from(hi);
        let sum = sum
            .map(i128::from)
            .or_else(|| (lo == hi).then_some(n * low));
        if let Some(total) = sum
            && !(low * (n - 1) + high..=high * (n - 1) + low).contains(&total)
        {
            return None;
        }
        Some(Self { count, bounds, sum })
    }

    pub(crate) fn merge(&mut self, part: Self) -> Option<()> {
        self.count = self.count.checked_add(part.count)?;
        if let Some((lo, hi)) = part.bounds {
            self.bounds = Some(
                self.bounds
                    .map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi))),
            );
        }
        // A checked u64 population of signed i64 values fits in i128.
        self.sum = self.sum.zip(part.sum).map(|(a, b)| a + b);
        Some(())
    }
}

impl PreparedColumnarSource {
    pub(super) fn supports_integer_metadata(&self) -> bool {
        (self.source.physical_parquet
            || self.source.regions == super::source::RegionAccess::Stripes)
            && self.source.table.is_none()
            && self.source.schema_discovery_read_bytes == 0
            && self
                .source
                .collection
                .files
                .iter()
                .all(|f| f.partitions.is_empty())
    }

    pub(super) fn complete_integer_metadata(
        &self,
        columns: &mut [IntegerColumn<'_>],
        rows: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        // If narrowing was denied (for example under a small grant),
        // an unaccounted field can still owe conversion or validation.
        if self.projection.len() != columns.len() {
            return Ok(false);
        }
        for column in columns {
            context.check_cancelled()?;
            let Ok(index) = self.source.schema.index_of(column.name) else {
                return Ok(false);
            };
            if !self.projection.contains(&index) {
                return Ok(false);
            }
            let field = self.source.schema.field(index);
            if !field.metadata().is_empty()
                || !matches!(
                    (field.data_type(), column.ptype),
                    (DataType::Int8, PType::I8)
                        | (DataType::Int16, PType::I16)
                        | (DataType::Int32, PType::I32)
                        | (DataType::Int64, PType::I64)
                )
            {
                return Ok(false);
            }
            let mut total = IntegerFacts::default();
            for file in &self.source.files {
                context.check_cancelled()?;
                // Never use the position in a union schema to index a file.
                if file.schema.field_with_name(column.name).ok() != Some(field) {
                    return Ok(false);
                }
                let part = if let Some(metadata) = &file.orc {
                    super::orc::integer_facts(metadata, field, context.cancellation())?
                } else if let Some(metadata) = &file.parquet {
                    super::statistics::integer_facts(
                        metadata,
                        field,
                        column.needs_sum,
                        context.cancellation(),
                    )?
                } else {
                    return Ok(false);
                };
                let Some(part) = part else { return Ok(false) };
                if column.needs_sum && part.sum.is_none() {
                    return Ok(false);
                }
                total
                    .merge(part)
                    .ok_or_else(|| failed("integer statistics population overflow"))?;
            }
            if total.count > rows || (total.count < rows && !field.is_nullable()) {
                return Ok(false);
            }
            column.facts = total;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_integer_metadata_requires_consistent_values_and_inclusive_bounds() {
        let small = Field::new("n", DataType::Int8, true);
        let check =
            |count, lo, hi, sum| IntegerFacts::checked(&small, 4, count, Some((lo, hi)), sum);
        for (count, lo, hi, total) in [
            (4, -129, 1, 0),
            (4, -1, 128, 0),
            (5, 1, 1, 5),
            (1, 0, 1, 0),
            (2, 1, 0, 1),
            (0, 0, 0, 0),
            (4, 3, 3, 11),
            (4, 1, 6, 8),
            (4, 1, 6, 20),
        ] {
            assert!(check(count, lo, hi, Some(total)).is_none());
        }
        for sum in [9, 19] {
            let facts = check(4, 1, 6, Some(sum)).unwrap();
            assert_eq!(facts.sum, Some(i128::from(sum)));
        }
        assert_eq!(check(4, -5, -5, None).unwrap().sum, Some(-20));
        assert_eq!(check(4, -5, 5, None).unwrap().sum, None);
        let wide = Field::new("n", DataType::Int64, false);
        assert!(IntegerFacts::checked(&wide, 4, 3, Some((0, 1)), None).is_none());
        let mut full =
            IntegerFacts::checked(&wide, u64::MAX, u64::MAX, Some((i64::MIN, i64::MIN)), None)
                .unwrap();
        assert_eq!(full.sum, Some(i128::from(u64::MAX) * i128::from(i64::MIN)));
        let one = IntegerFacts::checked(&wide, 1, 1, Some((0, 0)), None).unwrap();
        assert!(full.merge(one).is_none());
    }
}
