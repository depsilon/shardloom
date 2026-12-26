//! Compare a text sort component without expanding dictionary codes to rows.
//! A referenced code is validated against its own batch before reuse. Two
//! dictionaries need not assign the same code to the same logical value.
use super::{NativeExecutionContext, OrderColumn, Ordering, ReservedVec, Result};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_relational_keys::{VariableColumn, dictionary_position},
};

pub(super) fn visit(
    values: &VariableColumn,
    limit: Option<&str>,
    order: &OrderColumn,
    rows: usize,
    context: &NativeExecutionContext<'_>,
    mut accept: impl FnMut(usize, Ordering) -> Result<()>,
) -> Result<()> {
    let compare = |value: Option<&str>| order.compare(value, limit, Ord::cmp);
    if let Some((domain, valid, codes, false)) = values.dict_epoch()
        && domain.len() <= rows
        && has_headroom(context.memory(), bytes::<Option<Ordering>>(domain.len())?)
        && let Some(mut seen) = ReservedVec::try_with_capacity(context.memory(), domain.len())?
    {
        seen.values.resize(domain.len(), None);
        // Check only referenced positions, including NULL codes and codes
        // pointing at a NULL value. Domain validation happened at binding.
        return codes.visit_integer(|row, code| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let result = if let Some(index) = dictionary_position(code, domain.len(), valid)? {
                if let Some(result) = seen.values[index] {
                    result
                } else {
                    let result = compare(values.utf8_at(row)?)?;
                    seen.values[index] = Some(result);
                    result
                }
            } else {
                compare(None)?
            };
            accept(row, result)
        });
    }
    for row in 0..rows {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        accept(row, compare(values.utf8_at(row)?)?)?;
    }
    Ok(())
}
