//! One bounded pass over the values the caller already holds. The origin
//! of a window is a logical row, independent of how replay fragments it.
use super::{Objective, Occupancy};
use crate::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;
use std::hash::Hash;
use vortex::array::{
    ArrayRef,
    arrays::{Bool, bool::BoolArrayExt as _},
    validity::Validity,
};
use vortex::error::VortexResult;

pub(super) struct Sample {
    rows: usize,
    half: usize,
    valid: [usize; 2],
    windows: [Occupancy; 2],
    total: Occupancy,
    small: [i128; 16],
    distinct: usize,
    width: Option<usize>,
    stable_bytes: bool,
}

impl Sample {
    pub(super) fn new(rows: usize) -> Self {
        Self {
            rows: 0,
            half: rows.min(MAX_PROFILE_SAMPLE_ROWS).div_ceil(2),
            valid: [0; 2],
            windows: [Occupancy::new(), Occupancy::new()],
            total: Occupancy::new(),
            small: [0; 16],
            distinct: 0,
            width: None,
            stable_bytes: true,
        }
    }
}

impl super::NumericVisitor for Sample {
    fn observe<T: Copy + Hash + Into<i128>>(
        &mut self,
        values: &[T],
        origin: usize,
        leaf: &ArrayRef,
    ) -> VortexResult<bool> {
        let width = std::mem::size_of::<T>();
        if self.width.replace(width).is_some_and(|w| w != width) {
            return Ok(false);
        }
        // Separation concerns the destination's physical width. Stored
        // Decimal128 may still hold a wide buffer. Read every coefficient
        // at its actual width and require a proven INT64 lowering separately.
        self.stable_bytes &= matches!(leaf.dtype(), vortex::array::dtype::DType::Decimal(dtype, _)
            if (10..=18).contains(&dtype.precision()));
        let take = values.len().min(MAX_PROFILE_SAMPLE_ROWS - self.rows);
        let mask = match leaf.validity()? {
            Validity::Array(array) => {
                let Some(bits) = array.as_opt::<Bool>().filter(|_| {
                    array.is_host() && !array.dtype().is_nullable() && array.len() == leaf.len()
                }) else {
                    return Ok(false);
                };
                Some(bits.to_bit_buffer())
            }
            Validity::AllInvalid => {
                self.rows += take;
                return Ok(true);
            }
            _ => None,
        };
        for (i, &value) in values[..take].iter().enumerate() {
            if mask.as_ref().is_some_and(|mask| !mask.value(origin + i)) {
                continue;
            }
            let window = usize::from(self.rows + i >= self.half);
            self.valid[window] += 1;
            let coefficient = value.into();
            if self.distinct <= self.small.len()
                && !self.small[..self.distinct].contains(&coefficient)
            {
                if let Some(slot) = self.small.get_mut(self.distinct) {
                    *slot = coefficient;
                }
                self.distinct += 1;
            }
            self.stable_bytes &= coefficient.unsigned_abs() < 1_u128 << 48;
            self.total.observe(value);
            self.windows[window].observe(value);
        }
        self.rows += take;
        Ok(true)
    }
}

impl Sample {
    pub(super) fn facts(&self) -> Facts {
        Facts {
            rows: self.rows,
            valid: self.valid.iter().sum(),
            distinct_lower_bound: self.total.distinct,
            dense: self.valid.iter().all(|&count| count >= 128),
            small: self.distinct <= self.small.len(),
            stable_diverse_bytes: self.stable_bytes
                && self
                    .windows
                    .iter()
                    .zip(self.valid)
                    .all(|(local, n)| local.distinct > n / 2),
        }
    }
}

/// Scoped observations, never metadata proofs for unexamined rows.
#[derive(Clone, Copy)]
pub(crate) struct Facts {
    rows: usize,
    valid: usize,
    distinct_lower_bound: usize,
    dense: bool,
    small: bool,
    stable_diverse_bytes: bool,
}

impl Facts {
    pub(crate) fn objective(self) -> Objective {
        if self.rows < 512 || !self.dense {
            Objective::Existing
        } else if self.small {
            Objective::PreferDictionary
        } else if self.stable_diverse_bytes && self.distinct_lower_bound > self.valid / 2 {
            Objective::SeparateBytes
        } else {
            Objective::Existing
        }
    }
}

#[cfg(feature = "vortex-write")]
pub(crate) use replay::{ReplayProfile, ReplaySamples};

#[cfg(feature = "vortex-write")]
mod replay {
    use super::{Facts, MAX_PROFILE_SAMPLE_ROWS, Sample};
    use crate::local_primitives::native_capacity::ReservedVec;
    use crate::resident_session::NativeExecutionContext;
    use shardloom_core::Result;
    use vortex::array::{
        ArrayRef,
        arrays::{Struct, struct_::StructArrayExt as _},
        dtype::DType,
    };

    /// Lives only inside one writer execution. The declaration binds the
    /// projection and logical types. Gaps and encoded fields supply no facts.
    pub(crate) struct ReplaySamples {
        dtype: DType,
        rows: usize,
        samples: ReservedVec<(usize, Option<Sample>)>,
    }

    pub(crate) struct ReplayProfile {
        columns: ReservedVec<(usize, Option<Facts>)>,
        rows: u64,
    }

    impl ReplaySamples {
        pub(crate) fn new(dtype: &DType, ctx: &NativeExecutionContext<'_>) -> Result<Option<Self>> {
            let Some(fields) = dtype.as_struct_fields_opt() else {
                return Ok(None);
            };
            let eligible = || {
                fields
                    .fields()
                    .enumerate()
                    .filter(|(_, t)| t.is_int() || t.is_decimal())
            };
            let count = eligible().count();
            if count == 0 {
                return Ok(None);
            }
            let bytes =
                crate::local_primitives::native_capacity::bytes::<(usize, Option<Sample>)>(count)?;
            if !crate::owned_buffers::has_headroom(ctx.memory(), bytes) {
                return Ok(None);
            }
            let Some(mut samples) = ReservedVec::try_with_capacity(ctx.memory(), count)? else {
                return Ok(None);
            };
            for (index, _) in eligible() {
                ctx.check_cancelled()?;
                samples.push((index, Some(Sample::new(MAX_PROFILE_SAMPLE_ROWS))))?;
            }
            Ok(Some(Self {
                dtype: dtype.clone(),
                rows: 0,
                samples,
            }))
        }

        pub(crate) fn capture(
            &mut self,
            batch: &ArrayRef,
            ctx: &NativeExecutionContext<'_>,
        ) -> Result<()> {
            if self.rows == MAX_PROFILE_SAMPLE_ROWS || batch.is_empty() {
                return Ok(());
            }
            let fields = batch
                .as_opt::<Struct>()
                .filter(|_| batch.dtype() == &self.dtype);
            for (index, sample) in &mut self.samples.values {
                ctx.check_cancelled()?;
                if let Some(sample) = sample.as_mut()
                    && let Some(values) = fields
                        .as_ref()
                        .and_then(|fields| fields.unmasked_field_opt(*index))
                    && values.len() == batch.len()
                    && super::super::visit(values, sample)
                        .map_err(crate::local_primitives::vortex_error)?
                {
                    continue;
                }
                *sample = None;
            }
            self.rows += batch.len().min(MAX_PROFILE_SAMPLE_ROWS - self.rows);
            Ok(())
        }

        pub(crate) fn finish(
            self,
            rows: u64,
            ctx: &NativeExecutionContext<'_>,
        ) -> Result<Option<std::sync::Arc<ReplayProfile>>> {
            if self.rows < 512
                || self.rows as u64 != rows.min(MAX_PROFILE_SAMPLE_ROWS as u64)
                || self
                    .samples
                    .values
                    .iter()
                    .all(|(_, sample)| sample.is_none())
            {
                return Ok(None);
            }
            let Some(mut columns) =
                ReservedVec::try_with_capacity(ctx.memory(), self.samples.values.len())?
            else {
                return Ok(None);
            };
            for (index, field) in &self.samples.values {
                ctx.check_cancelled()?;
                columns.push((*index, field.as_ref().map(Sample::facts)))?;
            }
            Ok(Some(std::sync::Arc::new(ReplayProfile { columns, rows })))
        }
    }

    impl ReplayProfile {
        pub(crate) fn field(&self, index: usize) -> Option<Facts> {
            let i = self
                .columns
                .values
                .binary_search_by_key(&index, |(i, _)| *i)
                .ok()?;
            self.columns.values[i].1
        }

        // Only an entire replay emitted as one chunk has the identical scope.
        pub(crate) fn complete(&self, index: usize) -> Option<(usize, super::Objective)> {
            let facts = self.field(index)?;
            (self.rows == facts.rows as u64 && facts.valid == facts.rows).then(|| {
                (
                    facts.rows,
                    super::super::dictionary_objective(facts.valid, facts.distinct_lower_bound),
                )
            })
        }
    }
}

#[cfg(all(test, feature = "vortex-write"))]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::{
        IntoArray as _,
        arrays::{DecimalArray, PrimitiveArray, StructArray},
        dtype::DecimalDType,
    };

    fn values() -> ArrayRef {
        let prices = DecimalArray::from_iter(-513..512_i64, DecimalDType::new(15, 2)).into_array();
        let low = PrimitiveArray::from_iter((0..1024).map(|i| i % 11)).into_array();
        StructArray::from_fields(&[("price", prices.slice(1..1025).unwrap()), ("rate", low)])
            .unwrap()
            .into_array()
    }

    #[test]
    fn shared_prefix_permissions_follow_exact_scope_and_release_credit() {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let before = session.snapshot().memory.reserved_bytes;
        let batch = values();
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let initial = ctx.memory().snapshot();
                let pressure = ctx
                    .memory()
                    .reserve(initial.limit_bytes - initial.reserved_bytes - 4096)?;
                assert!(ReplaySamples::new(batch.dtype(), ctx)?.is_none());
                drop(pressure);
                for rows in [1024, 1025] {
                    let mut profile = ReplaySamples::new(batch.dtype(), ctx)?.unwrap();
                    profile.capture(&batch, ctx)?;
                    if rows > 1024 {
                        profile.capture(&batch.slice(0..1).unwrap(), ctx)?;
                    }
                    let facts = profile.finish(rows, ctx)?.unwrap();
                    assert_eq!(
                        facts.field(0).unwrap().objective(),
                        Objective::SeparateBytes
                    );
                    assert_eq!(
                        facts.field(1).unwrap().objective(),
                        Objective::PreferDictionary
                    );
                    assert!(facts.field(2).is_none());
                    assert_eq!(
                        facts.complete(0),
                        (rows == 1024).then_some((1024, Objective::AvoidDictionary))
                    );
                    assert_eq!(
                        facts.complete(1),
                        (rows == 1024).then_some((1024, Objective::Existing))
                    );
                }
                assert_eq!(
                    initial.reserved_bytes,
                    ctx.memory().snapshot().reserved_bytes
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(session.snapshot().memory.reserved_bytes, before);
        let cancelled = CancellationToken::default();
        let aborted = session.with_native_execution_context(&cancelled, |ctx| {
            let mut profile = ReplaySamples::new(batch.dtype(), ctx)?.unwrap();
            cancelled.cancel();
            profile.capture(&batch, ctx)
        });
        assert!(aborted.is_err());
        assert_eq!(session.snapshot().memory.reserved_bytes, before);
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut profile = ReplaySamples::new(batch.dtype(), ctx)?.unwrap();
                profile.capture(&batch, ctx)?;
                assert!(profile.finish(17, ctx)?.is_none());
                Ok(())
            })
            .unwrap();
        assert_eq!(session.snapshot().memory.reserved_bytes, before);
    }
}
