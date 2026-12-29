//! Compare a text sort component without expanding dictionary codes to rows.
//! A referenced code is validated against its own batch before reuse. Two
//! dictionaries need not assign the same code to the same logical value.
use super::{NativeExecutionContext, OrderColumn, Ordering, ReservedVec, Result};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_relational_keys::{VariableColumn, visit_dictionary_positions},
};

pub(super) fn visit(
    values: &VariableColumn,
    limit: Option<&str>,
    order: &OrderColumn,
    rows: usize,
    context: &NativeExecutionContext<'_>,
    mut accept: impl FnMut(usize, Ordering) -> Result<()>,
) -> Result<()> {
    // UTF-8 ordering is lexicographic in its encoded bytes. A checked code
    // already names its label, even if the dictionary is not sorted.
    let limit = limit.map(str::as_bytes);
    let compare = |value: Option<&[u8]>| order.compare(value, limit, Ord::cmp);
    if let Some((domain, valid, codes, false)) = values.dict_epoch()
        && codes.len() == rows
        && domain.len() <= rows
        && has_headroom(context.memory(), bytes::<Option<Ordering>>(domain.len())?)
        && let Some(mut seen) = ReservedVec::try_with_capacity(context.memory(), domain.len())?
    {
        seen.values.resize(domain.len(), None);
        // Check only referenced positions, including NULL codes and codes
        // pointing at a NULL value. Domain validation happened at binding.
        return visit_dictionary_positions(
            codes,
            domain.len(),
            valid,
            context.cancellation(),
            |row, code| {
                let result = if let Some(index) = code {
                    if let Some(result) = seen.values[index] {
                        result
                    } else {
                        let result = compare(Some(domain.text_bytes(index)?))?;
                        seen.values[index] = Some(result);
                        result
                    }
                } else {
                    compare(None)?
                };
                accept(row, result)
            },
        );
    }
    for row in 0..rows {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        accept(row, compare(values.utf8_bytes_at(row)?)?)?;
    }
    Ok(())
}
