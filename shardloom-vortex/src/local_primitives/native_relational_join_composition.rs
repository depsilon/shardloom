//! Compose sealed dimensions only through exact, cardinality-preserving
//! projections. All physical positions stay local to this execution.

use super::super::{
    native_capacity::{bytes, has_headroom},
    native_payload,
    native_relational_keys::KeyColumn,
    native_relational_matches::Source,
};
use super::{
    ArrayRef, Batch, DType, DimensionMap, IndexInput, Join, NativeExecutionContext, Pairs,
    ReservedVec, Result, Side, SourceRow, Spec, failed, logical_field_from_native_array,
    probe_column,
};
use vortex::array::dtype::PType;

#[derive(Clone, Copy)]
pub(in crate::local_primitives) struct DimensionLink {
    foreign: usize,
    bridge_key: Option<usize>,
}

impl DimensionLink {
    pub(in crate::local_primitives) fn following(self) -> usize {
        if self.bridge_key.is_some() { 2 } else { 1 }
    }
}

impl Spec {
    fn input(&self, output: &str) -> Option<usize> {
        let mut matches = self
            .fields
            .iter()
            .enumerate()
            .filter(|(i, (name, _))| name == output && self.retains(*i));
        let (index, _) = matches.next()?;
        matches.next().is_none().then_some(index)
    }
}

impl Join<'_> {
    fn composable(&self) -> bool {
        self.unique_inner_positions() && self.spec.domains.is_none() && self.right.rows() != 0
    }

    /// The optional intervening join uses an independent, original probe
    /// key. Its sole involvement with the foreign key is to forward it.
    pub(in crate::local_primitives) fn dimension_link(
        &self,
        bridge: Option<&Self>,
        last: &Self,
    ) -> Option<DimensionLink> {
        if !self.composable() || !last.composable() {
            return None;
        }
        let [key] = &last.spec.left_keys[..] else {
            return None;
        };
        let (foreign, bridge_key) = if let Some(middle) = bridge {
            if !middle.composable() || middle.integer.directory().is_none() {
                return None;
            }
            let [independent] = &middle.spec.left_keys[..] else {
                return None;
            };
            let slot = self.spec.input(independent)?;
            let forwarded = middle.spec.input(key)?;
            if self.spec.columns[slot].0 != Side::Left
                || !matches!(self.spec.fields[slot].1, DType::Primitive(PType::I64, _))
                || middle.spec.columns[forwarded].0 != Side::Left
            {
                return None;
            }
            for ((side, source), (_, dtype)) in middle.spec.columns.iter().zip(&middle.spec.fields)
            {
                if *side == Side::Left && self.spec.fields[self.spec.input(source)?].1 != *dtype {
                    return None;
                }
            }
            (
                self.spec.input(&middle.spec.columns[forwarded].1)?,
                Some(slot),
            )
        } else {
            (self.spec.input(key)?, None)
        };
        if self.spec.columns[foreign].0 != Side::Right
            || !matches!(
                self.spec.fields[foreign].1,
                DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _)
            )
            || self
                .spec
                .columns
                .iter()
                .enumerate()
                .any(|(i, (side, _))| *side == Side::Right && i != foreign)
        {
            return None;
        }
        // Even validation-only consumers must resolve to the same type
        // and owner. No downstream projection may still need the key.
        for ((side, name), (_, dtype)) in last.spec.columns.iter().zip(&last.spec.fields) {
            if *side == Side::Left {
                self.original(bridge, name, dtype)?;
            }
        }
        Some(DimensionLink {
            foreign,
            bridge_key,
        })
    }

    /// Left means the initial fact. Right means the independent bridge.
    fn original<'a>(
        &'a self,
        bridge: Option<&'a Self>,
        name: &str,
        dtype: &DType,
    ) -> Option<(Side, &'a str)> {
        let name = if let Some(middle) = bridge {
            let index = middle.spec.input(name)?;
            if middle.spec.fields[index].1 != *dtype {
                return None;
            }
            let (side, source) = &middle.spec.columns[index];
            if *side == Side::Right {
                return Some((Side::Right, source));
            }
            source.as_str()
        } else {
            name
        };
        let index = self.spec.input(name)?;
        let (side, source) = &self.spec.columns[index];
        (*side == Side::Left && self.spec.fields[index].1 == *dtype).then_some((Side::Left, source))
    }

    /// Bind the foreign key to this exact build. No shape inferred from
    /// field names, number of distinct values, or probe page cardinality.
    pub(in crate::local_primitives) fn compose_dimension(
        &self,
        link: DimensionLink,
        last: &Self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<DimensionMap>> {
        let rows = self.right.rows();
        if !has_headroom(context.memory(), bytes::<u32>(rows)?) {
            return Ok(None);
        }
        match self.try_compose_dimension(link, last, context, rows) {
            Err(shardloom_core::ShardLoomError::MemoryReservationDenied(_)) => Ok(None),
            other => other,
        }
    }

    fn try_compose_dimension(
        &self,
        link: DimensionLink,
        last: &Self,
        context: &NativeExecutionContext<'_>,
        rows: usize,
    ) -> Result<Option<DimensionMap>> {
        let name = &self.spec.columns[link.foreign].1;
        let dtype = &self.spec.fields[link.foreign].1;
        let Some(mut source) =
            Source::try_build(&[(name.clone(), dtype.clone())], self, context, |_| false)?
        else {
            return Ok(None);
        };
        if !source.carry_key(0, rows, context)? {
            return Ok(None);
        }
        let Some(parts) = source.validated(0, rows) else {
            return Ok(None);
        };
        match last.map_signed_domain(parts, rows, context)? {
            Some(map @ DimensionMap::Complete(_)) => Ok(Some(map)),
            _ => Ok(None),
        }
    }

    fn mapped_pairs(
        &self,
        mapping: &[u32],
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Pairs> {
        let mut pairs = Pairs::new(array.len(), context.memory())?;
        let left = Batch::new(array.clone(), &self.spec.left_keys, context)?;
        let integer = self.integer.probe(&left)?;
        self.consume_equijoin(
            &left,
            0..array.len(),
            context,
            integer.as_ref(),
            false,
            &mut |event| {
                event.pairs(|row, parent| {
                    let physical = parent
                        .and_then(|row| mapping.get(row))
                        .ok_or_else(|| failed("missing sealed dimension row"))?;
                    pairs.push(Some(row), Some(*physical as usize), context)
                })
            },
        )?;
        Ok(pairs)
    }

    fn bridge_rows(
        &self,
        middle: &Self,
        key: usize,
        array: &ArrayRef,
        pairs: &Pairs,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ReservedVec<SourceRow>>> {
        let Some(mut rows) = ReservedVec::try_with_capacity(context.memory(), pairs.len())? else {
            return Ok(None);
        };
        let input = logical_field_from_native_array(array, &self.spec.columns[key].1)?;
        if input.dtype() != &self.spec.fields[key].1 {
            return Ok(None);
        }
        let Some(KeyColumn::Numeric(column)) = KeyColumn::try_borrow(&input, context)? else {
            return Ok(None);
        };
        let Some((values, valid)) = column.i64_values_with_validity() else {
            return Ok(None);
        };
        let Some(directory) = middle.integer.directory() else {
            return Ok(None);
        };
        if values.len() != array.len() || valid.len() != values.len() {
            return Ok(None);
        }
        for (i, fact) in pairs.left.values.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let row = fact
                .get()
                .ok_or_else(|| failed("missing inner join position"))?;
            let Some(entry) = valid
                .value(row)
                .then(|| directory.entry(values[row]))
                .flatten()
            else {
                return Ok(None);
            };
            rows.values
                .push(SourceRow::new(Some(middle.index.unique_match(entry)?))?);
        }
        Ok(Some(rows))
    }

    /// A representation decline or an incomplete bridge returns to ordinary
    /// execution before any row is published or any deferred value is read.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::local_primitives) fn consume_composed(
        &self,
        link: DimensionLink,
        bridge: Option<&Self>,
        last: &Self,
        map: &DimensionMap,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<bool> {
        context.check_cancelled()?;
        let DimensionMap::Complete(mapping) = map else {
            return Ok(false);
        };
        if array.is_empty() || mapping.values.len() != self.right.rows() {
            return Ok(false);
        }
        let mut pairs = self.mapped_pairs(&mapping.values, array, context)?;
        if pairs.len() == 0 {
            return Ok(true);
        }
        let middle_rows = match (bridge, link.bridge_key) {
            (Some(middle), Some(key)) => {
                let Some(rows) = self.bridge_rows(middle, key, array, &pairs, context)? else {
                    return Ok(false);
                };
                Some(rows)
            }
            (None, None) => None,
            _ => return Ok(false),
        };
        let indices = pairs.left_indices(array.len(), false, context)?;
        // The mapped field is a validated signed domain. All other fields
        // retain the first join's selected-value validation in order.
        for ((side, name), (_, dtype)) in self.spec.columns.iter().zip(&self.spec.fields) {
            if *side == Side::Left {
                let column = logical_field_from_native_array(array, name)?;
                native_payload::validate_selection(
                    &column,
                    IndexInput::optional(indices.as_ref()),
                    dtype,
                    context,
                )?;
            }
        }
        let middle = if let (Some(middle), Some(rows)) = (bridge, middle_rows) {
            let gather = middle.right.gather(&rows.values, false, context)?;
            for ((side, name), (_, dtype)) in middle.spec.columns.iter().zip(&middle.spec.fields) {
                if *side == Side::Right {
                    gather.validate_column(name, dtype, context)?;
                }
            }
            Some((gather, &middle.spec.right_keys))
        } else {
            None
        };
        let right = last.right.gather(&pairs.right.values, false, context)?;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_mapped_probe_rows += pairs.len() as u64;
        });
        last.spec.flush_columns(
            &mut pairs,
            &mut 0,
            context,
            consume,
            |name, dtype, retained| {
                if !retained {
                    return Ok(None);
                }
                let (side, source) = self
                    .original(bridge, name, dtype)
                    .ok_or_else(|| failed("sealed dimension changed output origin"))?;
                let column = match side {
                    Side::Left => {
                        let fact = logical_field_from_native_array(array, source)?;
                        probe_column(
                            &fact,
                            IndexInput::optional(indices.as_ref()),
                            dtype,
                            context,
                        )?
                    }
                    Side::Right => {
                        let (gather, keys) = middle
                            .as_ref()
                            .ok_or_else(|| failed("missing sealed bridge"))?;
                        gather.build_column(source, dtype, keys, context)?
                    }
                };
                Ok(Some(column))
            },
            |name, dtype, _, retained| {
                if retained {
                    right
                        .build_column(name, dtype, &last.spec.right_keys, context)
                        .map(Some)
                } else {
                    right.validate_column(name, dtype, context)?;
                    Ok(None)
                }
            },
        )?;
        Ok(true)
    }
}
