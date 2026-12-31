//! Physical signed values belong to the current block. Only aggregate
//! state crosses blocks. Invalid or unreferenced slots are never gathered.

use super::{
    ArrayRef, DType, IntegerTotal, NativeExecutionContext, NativeNumericOwner, PType, Result,
    State, failed, native_payload,
};
use vortex::array::{
    VortexSessionExecute as _,
    arrays::{Dict, Primitive, dict::DictArraySlotsExt as _},
    match_each_integer_ptype,
};

#[derive(Clone, Copy, Default)]
pub(crate) struct SignedReduction {
    pub(super) total: IntegerTotal,
    bounds: Option<(i64, i64)>,
}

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

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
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
    pub(crate) fn facts(self) -> crate::universal_format_io::demanded::IntegerFacts {
        crate::universal_format_io::demanded::IntegerFacts {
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

impl State {
    /// Share the same checked accumulator with a native Vortex dictionary
    /// without executing a child or expanding the parent into a value array.
    pub(super) fn consume_encoded_integer(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if !matches!(array.dtype(), DType::Primitive(PType::I32 | PType::I64, _))
            || array.is::<Primitive>()
            || !self.admits_integer_total(array.len())
        {
            return Ok(false);
        }
        let Some((leaf, range)) = native_payload::resident_leaf(array) else {
            return Ok(false);
        };
        if leaf.dtype() != array.dtype() || range.len() != array.len() {
            return Ok(false);
        }
        let mut result = SignedReduction::default();
        if let Some(value) = leaf.as_constant() {
            context.check_cancelled()?;
            if !value.is_null() {
                let Some(Some(value)) = value.as_primitive_opt().and_then(|p| p.as_opt::<i64>())
                else {
                    return Ok(false);
                };
                result.repeat::<false>(value, range.len()).map_err(failed)?;
            }
        } else if let Some(dict) = leaf.as_opt::<Dict>() {
            if dict.codes().len() != leaf.len()
                || !dict.codes().dtype().is_int()
                || dict
                    .values()
                    .dtype()
                    .union_nullability(dict.codes().dtype().nullability())
                    != *array.dtype()
            {
                return Ok(false);
            }
            let Some(codes) = resident_child(dict.codes(), context)? else {
                return Ok(false);
            };
            let Some(labels) = resident_child(dict.values(), context)? else {
                return Ok(false);
            };
            match_each_integer_ptype!(codes.ptype(), |C| {
                let input = &codes.primitive().as_slice::<C>()[range.clone()];
                for (block, part) in input.chunks(1024).enumerate() {
                    context.check_cancelled()?;
                    let origin = range.start + block * 1024;
                    let live = |row| codes.validity().value(origin + row);
                    let valid = |index| labels.validity().value(index);
                    match labels.ptype() {
                        PType::I32 => result.codes::<false, _, _>(
                            part,
                            labels.primitive().as_slice::<i32>(),
                            live,
                            valid,
                            i64::from,
                        ),
                        PType::I64 => result.codes::<false, _, _>(
                            part,
                            labels.primitive().as_slice::<i64>(),
                            live,
                            valid,
                            std::convert::identity,
                        ),
                        _ => return Ok(false),
                    }
                    .map_err(failed)?;
                }
            });
        } else {
            return Ok(false);
        }
        context.check_cancelled()?;
        self.add_integer_total(result.total);
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.encoded_integer_rows += range.len() as u64;
            counts.encoded_integer_values += result.total.count;
        });
        Ok(true)
    }
}
