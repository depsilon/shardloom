//! One bounded pass over the values the caller already holds. The origin
//! of a window is a logical row, independent of how replay fragments it.
use super::{Objective, Occupancy};
use crate::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;
use std::hash::Hash;
use vortex::array::{
    ArrayRef,
    arrays::{Bool, Struct, bool::BoolArrayExt as _, struct_::StructArrayExt as _},
    validity::Validity,
};
use vortex::error::VortexResult;

pub(super) struct Sample {
    rows: usize,
    // A fixed-width bucket per logical row. Invalid rows keep their sentinel
    // and still count towards the midpoint. The replay vector charges the
    // entire bounded array before the first fragment is observed.
    buckets: [u16; MAX_PROFILE_SAMPLE_ROWS],
    small: [i128; 16],
    distinct: usize,
    stable_bytes: bool,
}

impl Sample {
    pub(super) fn new() -> Self {
        Self {
            rows: 0,
            buckets: [u16::MAX; MAX_PROFILE_SAMPLE_ROWS],
            small: [0; 16],
            distinct: 0,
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
        // A compact copy can legitimately have a narrower decimal buffer
        // than its neighbour. Hash like coefficients in the same domain.
        let decimal = leaf.dtype().is_decimal();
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
            let coefficient = value.into();
            self.buckets[self.rows + i] = if decimal {
                Occupancy::bucket(coefficient)
            } else {
                Occupancy::bucket(value)
            };
            if self.distinct <= self.small.len()
                && !self.small[..self.distinct].contains(&coefficient)
            {
                if let Some(slot) = self.small.get_mut(self.distinct) {
                    *slot = coefficient;
                }
                self.distinct += 1;
            }
            self.stable_bytes &= coefficient.unsigned_abs() < 1_u128 << 48;
        }
        self.rows += take;
        Ok(true)
    }
}

impl Sample {
    fn capture(&mut self, batch: &ArrayRef, index: usize) -> VortexResult<bool> {
        if batch.dtype().is_nullable() {
            return Ok(false);
        }
        let Some((root, range)) = super::physical_range(batch, 0..batch.len()) else {
            return Ok(false);
        };
        let Some(fields) = root.as_opt::<Struct>() else {
            return Ok(false);
        };
        let Some(field) = fields
            .unmasked_field_opt(index)
            .filter(|v| v.len() == root.len())
        else {
            return Ok(false);
        };
        super::visit_range(field, range, self)
    }

    pub(super) fn facts(&self) -> Facts {
        let half = self.rows.div_ceil(2);
        let mut valid = [0; 2];
        let mut windows = [Occupancy::new(), Occupancy::new()];
        let mut total = Occupancy::new();
        for (row, &bucket) in self.buckets[..self.rows].iter().enumerate() {
            if bucket != u16::MAX {
                let side = usize::from(row >= half);
                windows[side].insert(bucket);
                valid[side] += 1;
                total.insert(bucket);
            }
        }
        Facts {
            rows: self.rows,
            valid: valid.iter().sum(),
            distinct_lower_bound: total.distinct,
            dense: valid.iter().all(|&count| count >= 128),
            small: self.distinct <= self.small.len(),
            stable_diverse_bytes: self.stable_bytes
                && windows
                    .iter()
                    .zip(valid)
                    .all(|(local, n)| local.distinct > n / 2),
        }
    }
}

pub(super) fn first_objective(batch: &ArrayRef, index: usize) -> VortexResult<Objective> {
    if batch.len() < 512 {
        return Ok(Objective::Existing);
    }
    prefix_objective(std::iter::once(batch), index)
}

pub(crate) fn prefix_objective<'a>(
    batches: impl Iterator<Item = &'a ArrayRef>,
    index: usize,
) -> VortexResult<Objective> {
    let mut sample = Sample::new();
    for batch in batches {
        if !sample.capture(batch, index)? {
            return Ok(Objective::Existing);
        }
        if sample.rows == MAX_PROFILE_SAMPLE_ROWS {
            break;
        }
    }
    Ok(sample.facts().objective())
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

/// Both consumers examine the same top-level numeric fields over the same
/// bounded interval. A complete-probe request cannot use a truncated prefix.
#[cfg(feature = "vortex-write")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Observation {
    None,
    CompleteProbe,
    Prefix,
}

#[cfg(feature = "vortex-write")]
pub(crate) use replay::{ReplayProfile, ReplaySamples};

#[cfg(feature = "vortex-write")]
mod replay {
    use super::{Facts, MAX_PROFILE_SAMPLE_ROWS, Observation, Sample};
    use crate::local_primitives::native_capacity::ReservedVec;
    use crate::resident_session::NativeExecutionContext;
    use shardloom_core::Result;
    use vortex::array::{ArrayRef, dtype::DType};

    /// Lives only inside one writer execution. The declaration binds the
    /// projection and logical types. Gaps and encoded fields supply no facts.
    pub(crate) struct ReplaySamples {
        dtype: DType,
        request: Observation,
        rows: usize,
        samples: ReservedVec<(usize, Option<Sample>)>,
    }

    pub(crate) struct ReplayProfile {
        columns: ReservedVec<(usize, Option<Facts>)>,
        rows: u64,
    }

    impl ReplaySamples {
        pub(crate) fn new(
            dtype: &DType,
            request: Observation,
            ctx: &NativeExecutionContext<'_>,
        ) -> Result<Option<Self>> {
            if request == Observation::None {
                return Ok(None);
            }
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
                samples.push((index, Some(Sample::new())))?;
            }
            Ok(Some(Self {
                dtype: dtype.clone(),
                request,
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
            for (index, sample) in &mut self.samples.values {
                ctx.check_cancelled()?;
                if let Some(sample) = sample.as_mut()
                    && batch.dtype() == &self.dtype
                    && sample
                        .capture(batch, *index)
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
            if self.rows < 64
                || (self.request == Observation::CompleteProbe && self.rows as u64 != rows)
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
    fn replay_and_direct_observe_identical_logical_halves() {
        use super::super::{Scope, numeric_objective};

        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let batch = values();
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let before = ctx.memory().snapshot().reserved_bytes;
                for rows in [
                    0, 1, 127, 128, 255, 256, 511, 512, 600, 639, 640, 1023, 1024, 1025, 16_385,
                ] {
                    let take = rows.min(MAX_PROFILE_SAMPLE_ROWS);
                    let direct = |field| {
                        numeric_objective(
                            &batch.slice(0..take).unwrap(),
                            Scope::FirstBatch { field },
                        )
                        .unwrap()
                    };
                    for widths in [&[1024][..], &[13, 7, 126, 1, 83, 291, 503][..]] {
                        let mut profile =
                            ReplaySamples::new(batch.dtype(), Observation::Prefix, ctx)?.unwrap();
                        let mut first = 0;
                        for width in widths {
                            let end = (first + width).min(take);
                            if first < end {
                                profile.capture(&batch.slice(first..end).unwrap(), ctx)?;
                                first = end;
                            }
                        }
                        assert_eq!(first, take);
                        let mut tail = rows - take;
                        while tail != 0 {
                            let part = tail.min(batch.len());
                            profile.capture(&batch.slice(0..part).unwrap(), ctx)?;
                            tail -= part;
                        }
                        let facts = profile.finish(rows as u64, ctx)?;
                        for index in [0, 1] {
                            let from_replay = facts
                                .as_ref()
                                .and_then(|f| f.field(index))
                                .map_or(Objective::Existing, Facts::objective);
                            assert_eq!(
                                from_replay,
                                direct(index),
                                "rows={rows} field={index} widths={widths:?}"
                            );
                        }
                    }
                    assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn prefix_validity_magnitude_and_distribution_changes_survive_fragmentation() {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let decimal = |values: fn(i128) -> Option<i128>| {
            DecimalArray::from_option_iter((-7..16_385_i128).map(values), DecimalDType::new(24, 2))
                .into_array()
                .slice(7..16_392)
                .unwrap()
        };
        let batch = StructArray::from_fields(&[
            ("nulls", decimal(|_| None)),
            ("sparse", decimal(|i| (i % 17 == 0).then_some(i))),
            ("wide", decimal(|i| Some((1_i128 << 78) - i))),
            ("low", decimal(|i| Some(i % 11))),
            ("shift", decimal(|i| Some(if i < 300 { -5 } else { i }))),
            ("negative", decimal(|i| (i % 19 != 0).then_some(-i))),
        ])
        .unwrap()
        .into_array();
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let before = ctx.memory().snapshot().reserved_bytes;
                for rows in [
                    0, 1, 127, 128, 255, 256, 511, 512, 600, 639, 640, 1023, 1024, 1025, 16_385,
                ] {
                    let interval = batch.slice(0..rows).unwrap();
                    let mut fragments = Vec::new();
                    let mut start = 0;
                    for width in [1, 11, 67, 113, 387, 10, 21, 412, 20_000] {
                        let end = (start + width).min(rows);
                        if start < end {
                            fragments.push(batch.slice(start..end).unwrap());
                            start = end;
                        }
                    }
                    assert_eq!(start, rows);
                    let mut replay =
                        ReplaySamples::new(batch.dtype(), Observation::Prefix, ctx)?.unwrap();
                    for fragment in &fragments {
                        replay.capture(fragment, ctx)?;
                    }
                    let profile = replay.finish(rows as u64, ctx)?;
                    for field in 0..6 {
                        let whole = first_objective(&interval, field).unwrap();
                        let direct = prefix_objective(fragments.iter(), field).unwrap();
                        let shared = profile
                            .as_ref()
                            .and_then(|p| p.field(field))
                            .map_or(Objective::Existing, Facts::objective);
                        let expected = if field == 3 && rows >= 512 {
                            Objective::PreferDictionary
                        } else {
                            Objective::Existing
                        };
                        assert_eq!(whole, expected, "rows={rows} field={field}");
                        assert_eq!(direct, whole, "rows={rows} field={field}");
                        assert_eq!(shared, whole, "rows={rows} field={field}");
                    }
                    drop(profile);
                    assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
                }
                Ok(())
            })
            .unwrap();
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
                assert!(ReplaySamples::new(batch.dtype(), Observation::Prefix, ctx)?.is_none());
                drop(pressure);
                for rows in [1024, 1025] {
                    let mut profile =
                        ReplaySamples::new(batch.dtype(), Observation::Prefix, ctx)?.unwrap();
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
            let mut profile = ReplaySamples::new(batch.dtype(), Observation::Prefix, ctx)?.unwrap();
            cancelled.cancel();
            profile.capture(&batch, ctx)
        });
        assert!(aborted.is_err());
        assert_eq!(session.snapshot().memory.reserved_bytes, before);
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut profile =
                    ReplaySamples::new(batch.dtype(), Observation::Prefix, ctx)?.unwrap();
                profile.capture(&batch, ctx)?;
                assert!(profile.finish(17, ctx)?.is_none());
                Ok(())
            })
            .unwrap();
        assert_eq!(session.snapshot().memory.reserved_bytes, before);
    }
}
