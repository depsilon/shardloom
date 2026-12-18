//! Consume the same validated explode spans with a grouped integer measure.
//! The group field is gathered once per span. Only the child measure crosses
//! the bounded output domain, in the same order as ordinary expansion.

use super::{
    BATCH_ROWS, BoundUnary, Column, DType, Explode, FieldNames, ListColumn, NativeBatch,
    NativeExecutionContext, Plan, ReservedVec, Result, StructArray, Take, Validity, failed,
    take_column, take_indices, vortex_error,
};
use crate::local_primitives::native_relational_aggregate::{
    Aggregate, Function, ListSpan, Program,
};
use vortex::array::{ArrayRef, IntoArray};

struct Bound<'a> {
    plan: &'a Plan,
    key_index: usize,
    list_index: usize,
}

impl<'a> Bound<'a> {
    fn admit(operation: &'a BoundUnary, spec: &Program) -> Option<Self> {
        let plan = operation.explode.as_ref()?;
        let [key] = spec.group_names.as_ref() else {
            return None;
        };
        let [measure] = spec.measures.as_slice() else {
            return None;
        };
        if operation.request.source_order_limit.is_some()
            || operation.predicate.is_some()
            || plan
                .columns
                .iter()
                .filter(|c| matches!(c, Column::List { .. }))
                .count()
                != 1
            || !matches!(
                measure.function,
                Function::Sum | Function::Avg | Function::Count
            )
            || !spec.admits_matches()
            || !plan
                .fields
                .iter()
                .all(|(_, dtype)| matches!(dtype, DType::Primitive(ptype, _) if ptype.is_int()))
        {
            return None;
        }
        let key_index = plan.fields.iter().position(|(name, _)| name == key)?;
        let list_index = plan
            .columns
            .iter()
            .position(|c| matches!(c, Column::List { .. }))?;
        if key_index == list_index
            || !matches!(plan.columns[list_index], Column::List { field: None, .. })
            || measure.column.as_ref() != Some(&plan.fields[list_index].0)
        {
            return None;
        }
        Some(Self {
            plan,
            key_index,
            list_index,
        })
    }

    fn gather(
        &self,
        batch: &mut NativeBatch,
        list: &ListColumn,
        spans: &[ListSpan],
        context: &NativeExecutionContext<'_>,
    ) -> Result<(ArrayRef, ArrayRef)> {
        let mut parents = None;
        let mut keys = None;
        let mut values = None;
        // Held inputs can owe a check on otherwise unused pass-through
        // columns. Gather each scalar once per contributing span in
        // projection order and release it immediately unless it is the key.
        for (index, column) in self.plan.columns.iter().enumerate() {
            context.check_cancelled()?;
            match column {
                Column::Scalar(source) => {
                    if parents.is_none() {
                        parents = Some(Take::generated(
                            batch.source_rows,
                            spans.len(),
                            context,
                            |row| spans[row].parent,
                        )?);
                    }
                    let (name, dtype) = &self.plan.fields[index];
                    let (array, indices) = parents
                        .as_ref()
                        .expect("bound scalar extent")
                        .parts(&batch.column(*source)?, context)?;
                    let gathered = take_column(&array, indices, dtype, context)?;
                    if self.key_index == index {
                        keys = Some(one_field(name, gathered, dtype)?);
                    }
                }
                Column::List { .. } => values = Some(self.children(list, spans, context)?),
            }
        }
        Ok((
            keys.ok_or_else(|| failed("missing bound list group key"))?,
            values.ok_or_else(|| failed("missing bound list group values"))?,
        ))
    }

    fn children(
        &self,
        list: &ListColumn,
        spans: &[ListSpan],
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        let (name, dtype) = &self.plan.fields[self.list_index];
        let rows = spans
            .last()
            .ok_or_else(|| failed("missing list group span"))?
            .end;
        let mut current = 0;
        let mut first = 0;
        let indices = take_indices(
            list.elements.len(),
            rows,
            dtype.is_nullable(),
            context,
            |row| {
                // The native index builder visits the output in source order.
                if row == spans[current].end {
                    first = row;
                    current += 1;
                }
                Ok(spans[current].first.map(|start| start + (row - first)))
            },
        )?;
        one_field(
            name,
            take_column(&list.elements, &indices, dtype, context)?,
            dtype,
        )
    }
}

fn one_field(name: &str, array: ArrayRef, dtype: &DType) -> Result<ArrayRef> {
    if array.dtype() != dtype {
        return Err(failed("list span changed its bound field type"));
    }
    let rows = array.len();
    StructArray::try_new(
        FieldNames::from([name]),
        vec![array],
        rows,
        Validity::NonNullable,
    )
    .map(IntoArray::into_array)
    .map_err(vortex_error)
}

impl BoundUnary {
    pub(in crate::local_primitives) fn consume_list_groups(
        &self,
        spec: &Program,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        produce: impl FnOnce(&mut dyn FnMut(ArrayRef) -> Result<()>) -> Result<()>,
    ) -> Result<Option<(Aggregate<'static>, usize)>> {
        let Some(bound) = Bound::admit(self, spec) else {
            return Ok(None);
        };
        let limit = batch_rows.clamp(1, BATCH_ROWS);
        let mut aggregate = spec.start(context.memory())?;
        let mut state = Explode::default();
        let mut spans = ReservedVec::<ListSpan>::new(context.memory())?;
        produce(&mut |array| {
            context.check_cancelled()?;
            let mut input = self.bind_input(&array, context)?;
            let batch = &mut input.batch;
            let (_metadata, lists) = bound.plan.lists(batch, context)?;
            let list = lists[bound.list_index]
                .as_ref()
                .ok_or_else(|| failed("bound list disappeared"))?;
            let mut flush = |batch: &mut NativeBatch,
                             spans: &mut ReservedVec<ListSpan>|
             -> Result<()> {
                if !spans.values.is_empty() {
                    let (keys, values) = bound.gather(batch, list, &spans.values, context)?;
                    #[cfg(all(test, debug_assertions))]
                    crate::local_primitives::native_relational_observation::record(|counts| {
                        let reserved = spans.values.capacity() * std::mem::size_of::<ListSpan>();
                        counts.list_span_bytes = counts.list_span_bytes.max(reserved as u64);
                    });
                    aggregate.consume_list_spans(
                        keys,
                        &values,
                        &spans.values,
                        context,
                        batch_rows,
                    )?;
                    spans.values.clear();
                    context.check_cancelled()?;
                }
                Ok(())
            };
            state.parents(
                self,
                batch,
                &lists,
                context,
                |batch, parent, first, count| {
                    let mut consumed = 0;
                    while consumed < count {
                        let rows = spans.values.last().map_or(0, |span| span.end);
                        let take = (count - consumed).min(limit - rows);
                        let end = rows + take;
                        spans.push(ListSpan {
                            parent,
                            first: first.map(|i| i + consumed),
                            end,
                        })?;
                        consumed += take;
                        if end == limit {
                            flush(batch, &mut spans)?;
                        }
                    }
                    Ok(false)
                },
            )?;
            flush(batch, &mut spans)
        })?;
        Ok(Some((aggregate, state.produced)))
    }
}
