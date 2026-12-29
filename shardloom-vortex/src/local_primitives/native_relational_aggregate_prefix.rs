//! Apply a later order bound only to completely merged, infallible groups.
//! Output still goes through the ordinary aggregate buffers and sort.

use super::{
    Aggregate, DType, Function, NativeExecutionContext, Nullability, PType, Program, Result,
};
use crate::local_primitives::native_relational_order::{CompletedKey, CompletedPrefix, Ordinals};

impl Program {
    /// Even the columns absent from ORDER BY must be infallible on losers.
    pub(in crate::local_primitives) fn admits_group_prefix(&self) -> bool {
        !self.groups.is_empty()
            && self.fields.len() == self.groups.len() + self.measures.len()
            && self
                .groups
                .iter()
                .all(|(_, dtype)| matches!(dtype, DType::Primitive(ptype, _) if ptype.is_int()))
            && self.measures.iter().all(|measure| {
                matches!(measure.function, Function::Count | Function::CountDistinct)
                    && measure.dtype == DType::Primitive(PType::U64, Nullability::NonNullable)
            })
    }
}

impl Aggregate<'_> {
    pub(super) fn select_groups(
        &self,
        prefix: &CompletedPrefix,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Ordinals<'static>>> {
        let Some(groups) = &self.groups else {
            return Ok(None);
        };
        let width = self.spec.groups.len();
        if let Some(slot) = prefix
            .order
            .values
            .first()
            .and_then(|key| key.slot.checked_sub(width))
            && self
                .spec
                .measures
                .get(slot)
                .is_some_and(|measure| matches!(measure.function, Function::Sum | Function::Avg))
        {
            return self.select_by_total(prefix, groups.table(), slot, context);
        }
        if self.key_bound.is_some() && prefix.bounded(groups.rows()) {
            for (_, batch) in groups.table().batches() {
                context.check_cancelled()?;
                if super::key_bound::missing_placement(batch, &prefix.order.values) {
                    return Ok(None);
                }
            }
        }
        prefix.select(
            groups.table(),
            context,
            |slot| {
                if slot < width {
                    Ok(CompletedKey::Input(slot))
                } else {
                    let index = self.canonical_slot(slot - width);
                    self.completed_counts(index).map(CompletedKey::Value)
                }
            },
            |counts, column, left, right| {
                column.compare(Some(counts.at(left)), Some(counts.at(right)), |a, b| {
                    a.cmp(&b)
                })
            },
        )
    }
}
