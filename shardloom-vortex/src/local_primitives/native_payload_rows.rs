//! Ordered row coordinates shared by payload, numeric and dictionary gathers.

use super::{
    ArrayRef, DType, HostAllocatorRef, NativeExecutionContext, NativeNumericOwner, Nullability,
    PType, ReservedVec, Result, Value, check, failed, result_batch, vortex_error,
};
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{Bool, Chunked, Primitive, chunked::ChunkedArrayExt},
    validity::Validity,
};

// Inspect only physical storage whose value and validity access cannot execute
// another provider. Encoded leaves retain selected-input provider evaluation.
pub(in crate::local_primitives) fn primitive_leaf(mut array: &ArrayRef) -> Option<&ArrayRef> {
    for _ in 0..8 {
        let Some(chunked) = array.as_opt::<Chunked>() else {
            break;
        };
        if chunked.nchunks() != 1 {
            return None;
        }
        array = array
            .slots()
            .get(vortex::array::arrays::chunked::ChunkedSlots::CHUNKS_OFFSET)?
            .as_ref()?;
    }
    let primitive = array.as_opt::<Primitive>()?;
    if !array.is_host() {
        return None;
    }
    match vortex::array::arrays::primitive::PrimitiveArrayExt::validity(&primitive) {
        Validity::NonNullable | Validity::AllValid | Validity::AllInvalid => Some(array),
        Validity::Array(mask) if mask.is::<Bool>() && mask.is_host() => Some(array),
        Validity::Array(_) => None,
    }
}

/// Own any selection scratch for the duration of the visit. Check every
/// coordinate before the first source value can be observed.
pub(in crate::local_primitives) enum Positions {
    All(usize),
    Native(NativeNumericOwner),
    Expanded(ReservedVec<Option<usize>>),
}

impl Positions {
    pub(in crate::local_primitives) fn gather(
        indices: Option<&ArrayRef>,
        source_len: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        match indices {
            None => Ok(Self::All(source_len)),
            Some(array) => Self::host(
                array,
                source_len,
                true,
                "gather index exceeds native input",
                context,
            ),
        }
    }

    pub(super) fn payload(
        indices: Option<&ArrayRef>,
        source_len: usize,
        nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        const BOUNDS: &str = "payload index exceeds native input";
        let Some(indices) = indices else {
            return Ok(Self::All(source_len));
        };
        if matches!(indices.dtype(), DType::Primitive(PType::U64, _))
            && let Some(array) = primitive_leaf(indices)
        {
            return Self::host(array, source_len, nullable, BOUNDS, context);
        }
        // Preserve evaluation order for encoded, deferred and narrower indices.
        let mut execution = context.native_session().create_execution_ctx();
        let mut rows = ReservedVec::new(context.memory())?;
        rows.reserve(indices.len())?;
        for row in 0..indices.len() {
            check(row, context)?;
            let scalar = indices
                .execute_scalar(row, &mut execution)
                .map_err(vortex_error)?;
            rows.values.push(if scalar.is_null() {
                check_null(nullable)?;
                None
            } else {
                Some(
                    scalar
                        .as_primitive()
                        .as_::<usize>()
                        .filter(|index| *index < source_len)
                        .ok_or_else(|| failed(BOUNDS))?,
                )
            });
        }
        Ok(Self::Expanded(rows))
    }

    fn host(
        array: &ArrayRef,
        source_len: usize,
        nullable: bool,
        bounds: &str,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let owner = NativeNumericOwner::new(
            array
                .as_opt::<Primitive>()
                .expect("admitted host indices")
                .into_owned(),
            &mut context.native_session().create_execution_ctx(),
        )?;
        let mut identity = owner.len() == source_len;
        for (row, &position) in owner.primitive().as_slice::<u64>().iter().enumerate() {
            check(row, context)?;
            if owner.validity().value(row) {
                if usize::try_from(position).map_or(true, |position| position >= source_len) {
                    return Err(failed(bounds));
                }
                identity &= position == row as u64;
            } else {
                check_null(nullable)?;
                identity = false;
            }
        }
        Ok(if identity {
            Self::All(source_len)
        } else {
            Self::Native(owner)
        })
    }

    pub(in crate::local_primitives) fn rows(&self) -> Rows<'_> {
        match self {
            Self::All(n) => Rows::All(*n),
            Self::Native(owner) => Rows::Native(owner),
            Self::Expanded(rows) => Rows::Indexed(&rows.values),
        }
    }
}

fn check_null(nullable: bool) -> Result<()> {
    if !nullable {
        return Err(failed(
            "null gather index requires a nullable output payload",
        ));
    }
    Ok(())
}

/// All rows of a known source, or checked gather coordinates. Missing
/// coordinates include masked parents and do not authorize reading a child.
#[derive(Clone, Copy)]
pub(in crate::local_primitives) enum Rows<'a> {
    All(usize),
    Missing(usize),
    Native(&'a NativeNumericOwner),
    Indexed(&'a [Option<usize>]),
}

impl Rows<'_> {
    pub(in crate::local_primitives) fn len(self) -> usize {
        match self {
            Self::All(n) | Self::Missing(n) => n,
            Self::Native(owner) => owner.len(),
            Self::Indexed(rows) => rows.len(),
        }
    }

    pub(in crate::local_primitives) fn at(self, row: usize) -> Option<usize> {
        match self {
            Self::All(_) => Some(row),
            Self::Missing(_) => None,
            Self::Native(owner) => owner.validity().value(row).then(|| {
                usize::try_from(owner.primitive().as_slice::<u64>()[row])
                    .expect("checked coordinate")
            }),
            Self::Indexed(rows) => rows[row],
        }
    }

    pub(super) fn iter(self) -> impl ExactSizeIterator<Item = Option<usize>> {
        (0..self.len()).map(move |row| self.at(row))
    }

    pub(in crate::local_primitives) fn any_present(self) -> bool {
        match self {
            Self::All(n) => n != 0,
            Self::Missing(_) => false,
            Self::Native(owner) => owner.validity().true_count() != 0,
            Self::Indexed(rows) => rows.iter().any(Option::is_some),
        }
    }

    pub(in crate::local_primitives) fn all_present(self) -> bool {
        match self {
            Self::All(_) => true,
            Self::Missing(n) => n == 0,
            Self::Native(owner) => owner.all_valid(),
            Self::Indexed(rows) => rows.iter().all(Option::is_some),
        }
    }

    pub(super) fn indexed_identity(self, source_len: usize) -> bool {
        matches!(self, Self::Indexed(rows) if rows.len() == source_len
            && rows.iter().enumerate().all(|(row, index)| *index == Some(row)))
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
        if let Self::Native(owner) = self {
            return source
                .take(owner.primitive().clone().into_array())
                .map_err(vortex_error);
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
