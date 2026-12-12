//! Row coordinates for the existing nested payload visitor.

use super::{
    ArrayRef, DType, HostAllocatorRef, NativeExecutionContext, Nullability, PType, Result, Value,
    check, failed, result_batch, vortex_error,
};

/// All rows of a known source, or checked gather coordinates. Missing
/// coordinates include masked parents and do not authorize reading a child.
#[derive(Clone, Copy)]
pub(in crate::local_primitives) enum Rows<'a> {
    All(usize),
    Indexed(&'a [Option<usize>]),
}

impl Rows<'_> {
    pub(in crate::local_primitives) fn len(self) -> usize {
        match self {
            Self::All(n) => n,
            Self::Indexed(rows) => rows.len(),
        }
    }

    pub(in crate::local_primitives) fn at(self, row: usize) -> Option<usize> {
        match self {
            Self::All(_) => Some(row),
            Self::Indexed(rows) => rows[row],
        }
    }

    pub(super) fn iter(self) -> impl ExactSizeIterator<Item = Option<usize>> {
        (0..self.len()).map(move |row| self.at(row))
    }

    pub(in crate::local_primitives) fn any_present(self) -> bool {
        match self {
            Self::All(n) => n != 0,
            Self::Indexed(rows) => rows.iter().any(Option::is_some),
        }
    }

    pub(in crate::local_primitives) fn all_present(self) -> bool {
        match self {
            Self::All(_) => true,
            Self::Indexed(rows) => rows.iter().all(Option::is_some),
        }
    }

    pub(in crate::local_primitives) fn select(
        self,
        source: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        allocator: &HostAllocatorRef,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        if let Self::All(n) = self {
            if n != source.len() {
                return Err(failed("payload source extent changed during selection"));
            }
            return Ok(source.clone());
        }
        let indices = result_batch::build_column(
            &DType::Primitive(PType::U64, Nullability::from(!self.all_present())),
            self.len(),
            allocator,
            |row| {
                check(row, context)?;
                Ok(self.at(row).map_or(Value::Null, |i| Value::UInt(i as u64)))
            },
        )?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.take_index_bytes += (self.len() * std::mem::size_of::<u64>()) as u64;
        });
        source.take(indices).map_err(vortex_error)
    }
}
