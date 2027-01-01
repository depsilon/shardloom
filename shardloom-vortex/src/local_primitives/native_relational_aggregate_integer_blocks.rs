//! Physical signed values belong to the current block. Only aggregate
//! state crosses blocks. Invalid or unreferenced slots are never gathered.

use super::{
    ArrayRef, Cell, DType, Function, IntegerTotal, Measure, NativeExecutionContext,
    NativeNumericOwner, PType, Result, State, add_count, extrema, failed, native_payload,
    ordinals::CountRun,
};
use vortex::array::{
    VortexSessionExecute as _,
    arrays::{Dict, Primitive, dict::DictArraySlotsExt as _},
    dtype::NativePType,
    match_each_integer_ptype,
};
use vortex::encodings::runend::{RunEnd, RunEndArrayExt as _, RunEndArraySlotsExt as _};

#[derive(Clone, Copy, Default)]
pub(crate) struct SignedReduction {
    pub(super) total: IntegerTotal,
    bounds: Option<(i64, i64)>,
}

#[path = "native_relational_aggregate_packed.rs"]
mod packed;

type BlockResult = std::result::Result<(), &'static str>;

impl SignedReduction {
    // Check the largest possible increase once per tile. The product of a
    // signed i64 and any u64 population (including each prefix) fits i128.
    fn admit(&self, n: usize) -> BlockResult {
        self.total
            .count
            .checked_add(n as u64)
            .map(|_| ())
            .ok_or("signed block population overflow")
    }

    #[inline]
    fn include(&mut self, value: i64) {
        self.bounds = Some(
            self.bounds
                .map_or((value, value), |(lo, hi)| (lo.min(value), hi.max(value))),
        );
    }

    pub(crate) fn repeat<const EXTREMA: bool>(&mut self, value: i64, n: usize) -> BlockResult {
        self.admit(n)?;
        if n != 0 {
            self.total.repeat(value, n as u64);
            if EXTREMA {
                self.include(value);
            }
        }
        Ok(())
    }

    /// A transient stream supplies only valid positions. A resident
    /// dictionary can independently invalidate either a code or a label.
    #[inline]
    pub(crate) fn codes<const EXTREMA: bool, C: Copy + TryInto<usize>, T: Copy>(
        &mut self,
        codes: &[C],
        dictionary: &[T],
        code_valid: impl Fn(usize) -> bool,
        value_valid: impl Fn(usize) -> bool,
        decode: impl Fn(T) -> i64,
    ) -> BlockResult {
        self.admit(codes.len())?;
        for (row, code) in codes.iter().copied().enumerate() {
            if !code_valid(row) {
                continue;
            }
            let index = code
                .try_into()
                .map_err(|_| "invalid integer dictionary index")?;
            let value = dictionary
                .get(index)
                .ok_or("dictionary code exceeds its value domain")?;
            if value_valid(index) {
                let value = decode(*value);
                self.total.push(value);
                if EXTREMA {
                    self.include(value);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn plain<const EXTREMA: bool, T: Copy>(
        &mut self,
        values: &[T],
        decode: impl Fn(T) -> i64,
    ) -> BlockResult {
        self.admit(values.len())?;
        for value in values {
            let value = decode(*value);
            self.total.push(value);
            if EXTREMA {
                self.include(value);
            }
        }
        Ok(())
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(crate) fn facts(self) -> crate::local_primitives::native_integer::IntegerFacts {
        crate::local_primitives::native_integer::IntegerFacts {
            count: self.total.count,
            bounds: self.bounds,
            sum: Some(self.total.sum),
        }
    }
}

fn resident_child(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<NativeNumericOwner>> {
    let Some(primitive) =
        native_payload::primitive_leaf(array).and_then(|child| child.as_opt::<Primitive>())
    else {
        return Ok(None);
    };
    if primitive.len() != array.len()
        || primitive.dtype() != array.dtype()
        || !primitive.ptype().is_int()
        || primitive.buffer_handle().as_host_opt().is_none_or(|data| {
            array.len().checked_mul(primitive.ptype().byte_width()) != Some(data.len())
        })
    {
        return Ok(None);
    }
    NativeNumericOwner::new(
        primitive.into_owned(),
        &mut context.native_session().create_execution_ctx(),
    )
    .map(Some)
}

/// A dictionary and the exact visible interval inside its original code
/// owner. Resolve an outer selection and the child's own slice separately.
/// Indexing the labels still requires a live, in-range code at each visit.
pub(super) struct ResidentDictionary {
    pub(super) labels: NativeNumericOwner,
    pub(super) codes: NativeNumericOwner,
    pub(super) rows: std::ops::Range<usize>,
}

impl ResidentDictionary {
    pub(super) fn bind(
        leaf: &ArrayRef,
        range: std::ops::Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let Some(dict) = leaf.as_opt::<Dict>() else {
            return Ok(None);
        };
        if range.start > range.end
            || range.end > leaf.len()
            || dict.codes().len() != leaf.len()
            || !dict.codes().dtype().is_int()
            || dict
                .values()
                .dtype()
                .union_nullability(dict.codes().dtype().nullability())
                != *leaf.dtype()
        {
            return Ok(None);
        }
        let Some((owner, span)) = native_payload::resident_leaf(dict.codes()) else {
            return Ok(None);
        };
        if owner.dtype() != dict.codes().dtype() || span.len() != leaf.len() {
            return Ok(None);
        }
        let offset = |row| {
            span.start
                .checked_add(row)
                .ok_or_else(|| failed("nested dictionary slice offset overflow"))
        };
        let rows = offset(range.start)?..offset(range.end)?;
        let Some(codes) = resident_child(&owner, context)? else {
            return Ok(None);
        };
        let Some(labels) = resident_child(dict.values(), context)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            labels,
            codes,
            rows,
        }))
    }
}

impl SignedReduction {
    fn runs<const EXTREMA: bool, T: NativePType + Into<i64>>(
        &mut self,
        ends: &NativeNumericOwner,
        labels: &NativeNumericOwner,
        offset: usize,
        len: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let values = labels.primitive().as_slice::<T>();
        super::super::encoded_numeric_reduction::checked_run_ranges(
            ends,
            values.len(),
            offset,
            len,
            || context.check_cancelled(),
            |row, count| {
                if labels.validity().value(row) {
                    self.repeat::<EXTREMA>(values[row].into(), count)
                        .map_err(failed)?;
                }
                Ok(())
            },
        )
    }

    /// Never execute an encoded child to discover this capability. The
    /// complete or sliced block must already expose its physical owners.
    fn resident<const EXTREMA: bool>(
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let Some((leaf, range)) = native_payload::resident_leaf(array) else {
            return Ok(None);
        };
        if leaf.dtype() != array.dtype() || range.len() != array.len() {
            return Ok(None);
        }
        let mut result = SignedReduction::default();
        if let Some(value) = leaf.as_constant() {
            context.check_cancelled()?;
            if !value.is_null() {
                let Some(Some(value)) = value.as_primitive_opt().and_then(|p| p.as_opt::<i64>())
                else {
                    return Ok(None);
                };
                result
                    .repeat::<EXTREMA>(value, range.len())
                    .map_err(failed)?;
            }
        } else if let Some(runs) = leaf.as_opt::<RunEnd>() {
            if runs.values().dtype() != array.dtype() {
                return Ok(None);
            }
            let Some(ends) = resident_child(runs.ends(), context)? else {
                return Ok(None);
            };
            let Some(labels) = resident_child(runs.values(), context)? else {
                return Ok(None);
            };
            let offset = runs
                .offset()
                .checked_add(range.start)
                .ok_or_else(|| failed("nested run slice offset overflow"))?;
            match labels.ptype() {
                PType::I32 => {
                    result.runs::<EXTREMA, i32>(&ends, &labels, offset, range.len(), context)?;
                }
                PType::I64 => {
                    result.runs::<EXTREMA, i64>(&ends, &labels, offset, range.len(), context)?;
                }
                _ => return Ok(None),
            }
        } else if leaf.is::<Dict>() {
            let Some(ResidentDictionary {
                labels,
                codes,
                rows,
            }) = ResidentDictionary::bind(&leaf, range.clone(), context)?
            else {
                return Ok(None);
            };
            match_each_integer_ptype!(codes.ptype(), |C| {
                let input = &codes.primitive().as_slice::<C>()[rows.clone()];
                for (block, part) in input.chunks(1024).enumerate() {
                    context.check_cancelled()?;
                    let origin = rows.start + block * 1024;
                    let live = |row| codes.validity().value(origin + row);
                    let valid = |index| labels.validity().value(index);
                    match labels.ptype() {
                        PType::I32 => result.codes::<EXTREMA, _, _>(
                            part,
                            labels.primitive().as_slice::<i32>(),
                            live,
                            valid,
                            i64::from,
                        ),
                        PType::I64 => result.codes::<EXTREMA, _, _>(
                            part,
                            labels.primitive().as_slice::<i64>(),
                            live,
                            valid,
                            std::convert::identity,
                        ),
                        _ => return Ok(None),
                    }
                    .map_err(failed)?;
                }
            });
        } else {
            let Some(total) = packed::reduce::<EXTREMA>(&leaf, range.clone(), context)? else {
                return Ok(None);
            };
            result = total;
        }
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.encoded_integer_rows += range.len() as u64;
            counts.encoded_integer_values += result.total.count;
        });
        Ok(Some(result))
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn apply_facts(
        facts: crate::local_primitives::native_integer::IntegerFacts,
        state: &mut State,
        function: Function,
    ) -> Result<()> {
        let sum = match function {
            Function::Sum | Function::Avg => facts
                .sum
                .ok_or_else(|| failed("absent exact integer sum"))?,
            Function::Min | Function::Max if facts.count != 0 && facts.bounds.is_none() => {
                return Err(failed("absent exact integer bounds"));
            }
            _ => 0,
        };
        Self {
            total: IntegerTotal {
                count: facts.count,
                sum,
            },
            bounds: facts.bounds,
        }
        .apply(state, function)
    }

    fn apply(self, state: &mut State, function: Function) -> Result<()> {
        match function {
            Function::Sum | Function::Avg => state.add_integer_total(self.total),
            Function::Count => CountRun::scalar(self.total.count).apply(&mut state.count)?,
            Function::Min | Function::Max => {
                if let Some((low, high)) = self.bounds {
                    let minimum = function == Function::Min;
                    let value = shardloom_core::StatValue::Int64(if minimum { low } else { high });
                    add_count(state, self.total.count)?;
                    extrema::update_extreme(state, &value, minimum)?;
                }
            }
            _ => return Err(failed("invalid encoded integer measure")),
        }
        Ok(())
    }
}

/// Only the current, already selected batch can lend a block. Do not
/// look up a future field or execute its predicate. A leading COUNT
/// keeps its validity-only path. A following COUNT can borrow a
/// completed population. Canonical aliases still use their leader.
pub(super) fn consume_encoded_integer(
    measures: &[Measure],
    slots: Option<&[usize]>,
    states: &mut [State],
    index: usize,
    source: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<usize>> {
    if !matches!(source.dtype(), DType::Primitive(PType::I32 | PType::I64, _))
        || source.is::<Primitive>()
    {
        return Ok(None);
    }
    let first = &measures[index];
    let mut end = index;
    let mut extrema = false;
    while let Some(measure) = measures.get(end) {
        if let Some(leader) = slots.map(|slots| slots[end]).filter(|&slot| slot != end) {
            // A preceding additive leader inside this same admitted interval
            // already owns the follower's state. Do not split the block at
            // its alias or advance across any other kind of expression.
            if (index..end).contains(&leader)
                && matches!(measure.function, Function::Avg | Function::Sum)
                && measure.column == first.column
                && measure.filter_column == first.filter_column
            {
                end += 1;
                continue;
            }
            break;
        }
        if measure.column != first.column
            || measure.filter_column != first.filter_column
            || measure.decimal_source.is_some()
            || measure.secondary_column.is_some()
            || measure.selection.is_some()
        {
            break;
        }
        let state = &states[end];
        match measure.function {
            Function::Sum | Function::Avg if state.admits_integer_total(source.len()) => {}
            Function::Min | Function::Max
                if measure.dtype == source.dtype().as_nullable()
                    && state.count.checked_add(source.len() as u64).is_some()
                    && matches!(
                        state.extreme,
                        None | Some(Cell::NegativeInteger(_) | Cell::NonnegativeInteger(_))
                    ) =>
            {
                extrema = true;
            }
            Function::Count if end > index => {}
            _ => break,
        }
        end += 1;
    }
    if end == index {
        return Ok(None);
    }
    let result = if extrema {
        SignedReduction::resident::<true>(source, context)?
    } else {
        SignedReduction::resident::<false>(source, context)?
    };
    let Some(result) = result else {
        return Ok(None);
    };
    for ordinal in index..end {
        context.check_cancelled()?;
        if slots.is_some_and(|slots| slots[ordinal] != ordinal) {
            super::numeric_reuse::record_copy(source.len(), context)?;
        } else {
            result.apply(&mut states[ordinal], measures[ordinal].function)?;
        }
    }
    #[cfg(feature = "native-plan-observation")]
    {
        let layout = crate::native_physical_observation::describe(source, context.memory());
        context.observe_physical(|work| work.reduced(layout))?;
    }
    Ok(Some(end))
}
