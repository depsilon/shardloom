//! Exact decimal totals shared by the existing native reduction state owners.
//! Promote checked narrow state before overflow; only final results must fit
//! Decimal128 precision. The logical output type never depends on state width.

use shardloom_core::decimal_output::{DecimalOutput, DecimalRounding};
use shardloom_core::{Result, ShardLoomError, expression::Decimal128Operand};
use vortex::array::{dtype::DecimalDType, scalar::DecimalValue};

pub(super) fn declared_dtype(output: DecimalOutput) -> DecimalDType {
    DecimalDType::new(
        output.precision(),
        i8::try_from(output.scale()).expect("validated scale"),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Total {
    sum: DecimalValue,
    count: u64,
}

impl Default for Total {
    fn default() -> Self {
        Self {
            sum: DecimalValue::I128(0),
            count: 0,
        }
    }
}

pub(super) fn output_dtype(source: DecimalDType, average: bool) -> Result<DecimalDType> {
    validate(0, source)?;
    Ok(DecimalDType::new(
        38,
        if average {
            // At least six fractional places. Use up to twelve where the
            // input still fits, and never discard finer source precision.
            let spare = i8::try_from(38 - source.precision()).expect("decimal precision");
            source.scale().max((source.scale() + spare).clamp(6, 12))
        } else {
            source.scale()
        },
    ))
}

pub(super) fn interpolation_dtype(source: DecimalDType) -> Result<DecimalDType> {
    validate(0, source)?;
    Ok(DecimalDType::new(38, source.scale().max(6)))
}

impl Total {
    /// Private spill state preserves the wide intermediate total without
    /// applying a public Decimal128 result's precision or average checks.
    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn spill_parts(&self) -> ([u8; 32], u64) {
        (self.sum.as_i256().to_le_bytes(), self.count)
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn from_spill_parts(sum: [u8; 32], count: u64) -> Self {
        Self {
            sum: DecimalValue::I256(vortex::array::dtype::i256::from_le_bytes(sum)),
            count,
        }
    }

    pub(super) fn count(&self) -> u64 {
        self.count
    }

    pub(super) fn add(&mut self, value: i128, source: DecimalDType) -> Result<()> {
        validate(value, source)?;
        let count = self
            .count
            .checked_add(1)
            .ok_or_else(|| failed("count overflow"))?;
        let sum = add_exact(&self.sum, &DecimalValue::I128(value))
            .ok_or_else(|| failed("wide total overflow"))?;
        *self = Self { sum, count };
        Ok(())
    }

    pub(super) fn remove(&mut self, value: i128, source: DecimalDType) -> Result<()> {
        validate(value, source)?;
        let count = self
            .count
            .checked_sub(1)
            .ok_or_else(|| failed("empty window removal"))?;
        let sum = subtract_exact(&self.sum, &DecimalValue::I128(value))
            .ok_or_else(|| failed("wide total overflow"))?;
        if count == 0 && !sum.is_zero() {
            return Err(failed("empty window retained a nonzero total"));
        }
        *self = Self { sum, count };
        Ok(())
    }

    /// Prove no prefix of a bounded input can overflow the count, widen
    /// the sum, or overflow a lane. Retain the original update sequence for
    /// restored wide state and for either boundary of the narrow domain.
    #[cfg(unix)]
    pub(super) fn admits_partial(&self, absolute: u128, rows: usize) -> bool {
        let DecimalValue::I128(sum) = self.sum else {
            return false;
        };
        self.count.checked_add(rows as u64).is_some()
            && sum
                .unsigned_abs()
                .checked_add(absolute)
                .is_some_and(|v| v <= i128::MAX as u128)
    }

    /// An admitted, prevalidated partial can exceed the source precision.
    /// Only individual inputs and finalized public results have that limit.
    #[cfg(unix)]
    pub(super) fn merge_partial(&mut self, sum: i128, count: u64) -> Result<()> {
        self.merge(&Self {
            sum: DecimalValue::I128(sum),
            count,
        })
    }

    /// Callers merge cells from the same bound decimal input domain.
    pub(super) fn merge(&mut self, other: &Self) -> Result<()> {
        let count = self
            .count
            .checked_add(other.count)
            .ok_or_else(|| failed("count overflow"))?;
        let sum = add_exact(&self.sum, &other.sum).ok_or_else(|| failed("wide total overflow"))?;
        *self = Self { sum, count };
        Ok(())
    }

    pub(super) fn finish_with(
        &self,
        source: DecimalDType,
        average: bool,
        output: Option<DecimalOutput>,
    ) -> Result<Option<i128>> {
        let dtype = output_dtype(source, average)?;
        if self.count == 0 {
            return Ok(None);
        }
        let output = match output {
            Some(output) => output,
            None if average => DecimalOutput::new(
                dtype.precision(),
                u8::try_from(dtype.scale()).map_err(|_| failed("negative average scale"))?,
                DecimalRounding::HalfEven,
            )?,
            None => {
                let value = self
                    .sum
                    .cast::<i128>()
                    .ok_or_else(|| failed("final precision overflow"))?;
                validate(value, dtype).map_err(|_| failed("final precision overflow"))?;
                return Ok(Some(value));
            }
        };
        output
            .total(
                self.sum.as_i256().to_le_bytes(),
                u8::try_from(source.scale()).map_err(|_| failed("negative decimal scale"))?,
                if average { self.count } else { 1 },
            )
            .map(|value| Some(value.value()))
    }

    pub(super) fn finish(&self, source: DecimalDType, average: bool) -> Result<Option<i128>> {
        self.finish_with(source, average, None)
    }
}

fn add_exact(left: &DecimalValue, right: &DecimalValue) -> Option<DecimalValue> {
    if let (DecimalValue::I128(left), DecimalValue::I128(right)) = (left, right)
        && let Some(sum) = left.checked_add(*right)
    {
        return Some(DecimalValue::I128(sum));
    }
    // Retry using the unchanged operands. Once either operand is wide, retain
    // that representation even when later cancellation yields a narrow value.
    DecimalValue::I256(left.as_i256()).checked_add(right)
}

fn subtract_exact(left: &DecimalValue, right: &DecimalValue) -> Option<DecimalValue> {
    if let (DecimalValue::I128(left), DecimalValue::I128(right)) = (left, right)
        && let Some(sum) = left.checked_sub(*right)
    {
        return Some(DecimalValue::I128(sum));
    }
    DecimalValue::I256(left.as_i256()).checked_sub(right)
}

fn validate(value: i128, dtype: DecimalDType) -> Result<()> {
    let scale = u8::try_from(dtype.scale()).map_err(|_| failed("negative decimal scale"))?;
    Decimal128Operand::decimal(value, dtype.precision(), scale).map(|_| ())
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native decimal reduction {message}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
#[path = "native_decimal_adaptive_tests.rs"]
mod adaptive_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_decimal_reduction_preserves_cancellation_and_oversized_average() {
        let dtype = DecimalDType::new(38, 6);
        let maximum = 10i128.pow(38) - 1;
        let mut total = Total::default();
        total.add(maximum, dtype).unwrap();
        total.add(maximum, dtype).unwrap();
        assert!(
            total
                .finish(dtype, false)
                .unwrap_err()
                .to_string()
                .contains("precision overflow")
        );
        assert_eq!(total.finish(dtype, true).unwrap(), Some(maximum));
        total.add(-maximum, dtype).unwrap();
        assert_eq!(total.finish(dtype, false).unwrap(), Some(maximum));
        total.remove(-maximum, dtype).unwrap();
        total.remove(maximum, dtype).unwrap();
        total.remove(maximum, dtype).unwrap();
        assert_eq!(total.finish(dtype, false).unwrap(), None);
        assert_eq!(total.count(), 0);
    }

    #[test]
    fn native_decimal_reduction_exact_average_scale_and_weighted_merge() {
        let dtype = DecimalDType::new(10, 2);
        let mut left = Total::default();
        left.add(100, dtype).unwrap();
        let mut right = Total::default();
        for value in [200, 300, 400] {
            right.add(value, dtype).unwrap();
        }
        left.merge(&right).unwrap();
        assert_eq!(left.finish(dtype, true).unwrap(), Some(2_500_000_000_000));
        assert_eq!(
            output_dtype(dtype, true).unwrap(),
            DecimalDType::new(38, 12)
        );
        assert_eq!(
            output_dtype(DecimalDType::new(38, 38), true).unwrap(),
            DecimalDType::new(38, 38)
        );
        let mut repeating = Total::default();
        for value in [1, 0, 0] {
            repeating.add(value, dtype).unwrap();
        }
        assert_eq!(repeating.finish(dtype, true).unwrap(), Some(3_333_333_333));
        let exact = DecimalOutput::new(38, 12, DecimalRounding::Exact).unwrap();
        assert!(
            repeating
                .finish_with(dtype, true, Some(exact))
                .unwrap_err()
                .to_string()
                .contains("nonzero fractional digits")
        );
        let mut negative = Total::default();
        for value in [-100, -201] {
            negative.add(value, dtype).unwrap();
        }
        assert_eq!(
            negative.finish(dtype, true).unwrap(),
            Some(-1_505_000_000_000)
        );
    }

    #[test]
    fn native_decimal_reduction_denied_changes_are_atomic_and_metadata_checked() {
        let dtype = DecimalDType::new(2, 0);
        let mut total = Total::default();
        assert!(total.remove(1, dtype).is_err());
        assert!(total.add(100, dtype).is_err());
        assert_eq!(total, Total::default());
        total.add(99, dtype).unwrap();
        let before = total;
        assert!(total.remove(98, dtype).is_err());
        assert_eq!(total, before);
        let mut full = Total {
            count: u64::MAX,
            ..Total::default()
        };
        let before = full;
        assert!(full.add(0, dtype).is_err());
        assert_eq!(full, before);
        assert!(full.merge(&total).is_err());
        assert_eq!(full, before);
        for invalid in [DecimalDType::new(39, 0), DecimalDType::new(2, -1)] {
            assert!(output_dtype(invalid, false).is_err());
        }
    }

    #[cfg(all(feature = "vortex-write", unix))]
    #[test]
    fn native_decimal_spill_preserves_wide_signed_state_and_late_finalization() {
        use vortex::array::dtype::i256;
        for value in [i256::MIN, i256::MAX, i256::from_parts(37, -19), i256::ZERO] {
            let total = Total {
                sum: DecimalValue::I256(value),
                count: u64::MAX,
            };
            let (bytes, count) = total.spill_parts();
            assert_eq!(Total::from_spill_parts(bytes, count), total);
        }
        let dtype = DecimalDType::new(38, 6);
        let maximum = 10i128.pow(38) - 1;
        for sign in [-1, 1] {
            let mut total = Total::default();
            total.add(sign * maximum, dtype).unwrap();
            total.add(sign * maximum, dtype).unwrap();
            let (bytes, count) = total.spill_parts();
            let mut restored = Total::from_spill_parts(bytes, count);
            assert_eq!(restored, total);
            assert!(restored.finish(dtype, false).is_err());
            assert_eq!(restored.finish(dtype, true).unwrap(), Some(sign * maximum));
            restored.add(-sign * maximum, dtype).unwrap();
            assert_eq!(restored.finish(dtype, false).unwrap(), Some(sign * maximum));
        }
    }
}
