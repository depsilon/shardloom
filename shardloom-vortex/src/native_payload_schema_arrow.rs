//! Arrow intake validation and memory accounting at the translation boundary.

use super::{
    Budget, LiveMemoryPool, MemoryLease, Result, Scope, arrow_field_metadata_admitted, failed,
    reserve_frame, unsupported,
};

/// Parsing/canonicalization workspace and retained copies of logical extension
/// metadata. Inspect lengths before allocation; import performs full validation.
pub(crate) fn arrow_extension_metadata_bytes(field: &arrow_schema::Field) -> Result<u64> {
    if !arrow_field_metadata_admitted(field) {
        return Err(unsupported());
    }
    field
        .metadata()
        .get("ARROW:extension:metadata")
        .map_or(Ok(0), |raw| {
            u64::try_from(raw.len())
                .ok()
                .and_then(|n| n.checked_mul(128))
                .ok_or_else(|| failed("Arrow extension metadata size overflow"))
        })
}

#[cfg(any(feature = "vortex-local-primitives", test))]
pub(crate) fn arrow_metadata_bytes<'a>(
    dtype: &arrow_schema::DataType,
    scope: impl Into<Scope<'a>>,
) -> Result<u64> {
    let mut budget = Budget::new(scope.into())?;
    visit_arrow_worklist(ArrowWork::Plain(dtype, 0), &mut budget)?;
    Ok(budget.credit.bytes())
}

/// Admit a complete field so a logical extension never loses its declaration
/// while its physical storage is inspected.
#[cfg(any(feature = "vortex-local-primitives", test))]
pub(crate) fn arrow_field_metadata_bytes<'a>(
    field: &arrow_schema::Field,
    scope: impl Into<Scope<'a>>,
) -> Result<u64> {
    let mut budget = Budget::new(scope.into())?;
    visit_arrow_worklist(ArrowWork::Field(field, 0), &mut budget)?;
    Ok(budget.credit.bytes())
}

/// Canonical extension metadata on a dictionary Field describes its values.
/// Only the explicitly admitted logical declaration selects its storage walk.
pub(crate) fn arrow_declared_storage_bytes<'a>(
    field: &arrow_schema::Field,
    scope: impl Into<Scope<'a>>,
) -> Result<u64> {
    let mut budget = Budget::new(scope.into())?;
    visit_arrow_worklist(ArrowWork::Storage(field, 0), &mut budget)?;
    Ok(budget.credit.bytes())
}

pub(crate) fn validate_arrow_declared_storage(field: &arrow_schema::Field) -> Result<()> {
    visit_arrow_worklist(
        ArrowWork::Storage(field, 0),
        &mut DeclarationBudget::default(),
    )
}

/// Classify inert caller-owned Arrow metadata when there is no execution grant.
/// This produces no size estimate or native owner. Memoization bounds shared
/// graph inspection by its actual nodes and the retained depth boundary, while
/// fallible scratch growth reports allocation failure. Execution uses the
/// resource-admitted expanded walk above, even for a previously classified type.
pub(crate) fn validate_arrow_declaration(dtype: &arrow_schema::DataType) -> Result<()> {
    visit_arrow_worklist(
        ArrowWork::Plain(dtype, 0),
        &mut DeclarationBudget::default(),
    )
}

trait ArrowWalkBudget {
    fn pool(&self) -> Option<&LiveMemoryPool>;
    fn node(&mut self, dtype: &arrow_schema::DataType, depth: usize) -> Result<bool>;
    fn add(&mut self, bytes: u64) -> Result<()>;
    fn names<'a>(&mut self, count: usize, name_at: impl Fn(usize) -> &'a str) -> Result<()>;
}

impl ArrowWalkBudget for Budget<'_> {
    fn pool(&self) -> Option<&LiveMemoryPool> {
        Some(self.credit.pool())
    }
    fn node(&mut self, _: &arrow_schema::DataType, depth: usize) -> Result<bool> {
        Budget::node(self, depth)?;
        Ok(true)
    }
    fn add(&mut self, bytes: u64) -> Result<()> {
        Budget::add(self, bytes)
    }
    fn names<'a>(&mut self, count: usize, name_at: impl Fn(usize) -> &'a str) -> Result<()> {
        Budget::names(self, count, name_at)
    }
}

#[derive(Default)]
struct DeclarationBudget {
    seen: std::collections::HashSet<(*const arrow_schema::DataType, usize)>,
}

impl ArrowWalkBudget for DeclarationBudget {
    fn pool(&self) -> Option<&LiveMemoryPool> {
        None
    }
    fn node(&mut self, dtype: &arrow_schema::DataType, depth: usize) -> Result<bool> {
        if depth > 24 {
            return Err(failed("nested payload schema exceeds depth 24"));
        }
        let key = (std::ptr::from_ref(dtype), depth);
        if self.seen.contains(&key) {
            return Ok(false);
        }
        self.seen
            .try_reserve(1)
            .map_err(|_| failed("schema inspection allocation failed"))?;
        Ok(self.seen.insert(key))
    }
    fn add(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn names<'a>(&mut self, count: usize, name_at: impl Fn(usize) -> &'a str) -> Result<()> {
        if count == 0 {
            return Err(failed("nested structs require at least one field"));
        }
        let mut names = std::collections::HashSet::new();
        names
            .try_reserve(count)
            .map_err(|_| failed("schema name allocation failed"))?;
        for index in 0..count {
            let name = name_at(index);
            if name.is_empty() || !names.insert(name) {
                return Err(failed(
                    "nested struct field names must be nonempty and distinct",
                ));
            }
        }
        Ok(())
    }
}

enum ArrowWork<'a> {
    Field(&'a arrow_schema::Field, usize),
    Storage(&'a arrow_schema::Field, usize),
    Uuid(&'a arrow_schema::DataType, usize),
    Variant(&'a arrow_schema::DataType, usize),
    Plain(&'a arrow_schema::DataType, usize),
    StructChildren {
        fields: &'a arrow_schema::Fields,
        next: usize,
        depth: usize,
    },
}

fn push_arrow_work<'a>(
    stack: &mut Vec<ArrowWork<'a>>,
    scratch: &mut Option<MemoryLease>,
    pool: Option<&LiveMemoryPool>,
    item: ArrowWork<'a>,
) -> Result<()> {
    // Scalar and single-child declarations never allocate a worklist.
    if scratch.is_none()
        && let Some(pool) = pool
    {
        *scratch = Some(pool.reserve(0)?);
    }
    reserve_frame(stack, scratch.as_mut())?;
    stack.push(item);
    Ok(())
}

fn step_arrow_plain<'a>(
    dtype: &'a arrow_schema::DataType,
    depth: usize,
    budget: &mut impl ArrowWalkBudget,
) -> Result<(Option<ArrowWork<'a>>, Option<ArrowWork<'a>>)> {
    use arrow_schema::DataType as A;

    if !budget.node(dtype, depth)? {
        return Ok((None, None));
    }
    match dtype {
        A::Boolean
        | A::Int8
        | A::Int16
        | A::Int32
        | A::Int64
        | A::UInt8
        | A::UInt16
        | A::UInt32
        | A::UInt64
        | A::Float16
        | A::Float32
        | A::Float64
        | A::Utf8
        | A::LargeUtf8
        | A::Utf8View
        | A::Binary
        | A::LargeBinary
        | A::BinaryView => Ok((None, None)),
        dtype if crate::native_temporal::from_arrow_dtype(dtype).is_some() => Ok((None, None)),
        A::Decimal128(precision, scale)
            if (1..=38).contains(precision)
                && *scale >= 0
                && i16::from(*scale) <= i16::from(*precision) =>
        {
            Ok((None, None))
        }
        #[cfg(feature = "native-encoded-exchange-experiment")]
        A::Dictionary(keys, values)
            if matches!(
                keys.as_ref(),
                A::Int8
                    | A::Int16
                    | A::Int32
                    | A::Int64
                    | A::UInt8
                    | A::UInt16
                    | A::UInt32
                    | A::UInt64
            ) && encoded_arrow_leaf(values) =>
        {
            Ok((
                Some(ArrowWork::Plain(keys, depth + 1)),
                Some(ArrowWork::Plain(values, depth + 1)),
            ))
        }
        #[cfg(feature = "native-encoded-exchange-experiment")]
        A::RunEndEncoded(ends, values)
            if !ends.is_nullable()
                && matches!(ends.data_type(), A::Int16 | A::Int32 | A::Int64)
                && encoded_arrow_leaf(values.data_type()) =>
        {
            Ok((
                Some(ArrowWork::Field(ends, depth + 1)),
                Some(ArrowWork::Field(values, depth + 1)),
            ))
        }
        A::List(child) | A::LargeList(child) => {
            Ok((Some(ArrowWork::Field(child, depth + 1)), None))
        }
        A::FixedSizeList(child, size) if *size >= 0 => {
            Ok((Some(ArrowWork::Field(child, depth + 1)), None))
        }
        A::Struct(fields) => {
            budget.names(fields.len(), |index| fields[index].name().as_str())?;
            Ok((
                Some(ArrowWork::StructChildren {
                    fields,
                    next: 0,
                    depth: depth + 1,
                }),
                None,
            ))
        }
        _ => Err(unsupported()),
    }
}

fn visit_arrow_worklist(initial: ArrowWork<'_>, budget: &mut impl ArrowWalkBudget) -> Result<()> {
    use arrow_schema::DataType as A;

    let mut scratch = None;
    let mut stack = Vec::new();
    let mut current = Some(initial);
    while let Some(item) = current.take().or_else(|| stack.pop()) {
        match item {
            ArrowWork::Field(child, depth) => {
                let extension = arrow_extension_metadata_bytes(child)?;
                if extension != 0 {
                    budget.add(extension)?;
                }
                current = Some(ArrowWork::Storage(child, depth));
            }
            ArrowWork::Storage(field, depth) => {
                if crate::native_variant::arrow::is_variant(field) {
                    current = Some(ArrowWork::Variant(field.data_type(), depth));
                } else if crate::native_uuid::arrow::is_uuid(field) {
                    if !crate::native_uuid::arrow::admitted(field) {
                        return Err(failed(
                            "UUID requires canonical arrow.uuid metadata and FixedSizeBinary(16) storage",
                        ));
                    }
                    current = Some(ArrowWork::Uuid(field.data_type(), depth));
                } else {
                    current = Some(ArrowWork::Plain(field.data_type(), depth));
                }
            }
            ArrowWork::Uuid(dtype, depth) => {
                if !budget.node(dtype, depth)? {
                    continue;
                }
                match dtype {
                    A::Dictionary(keys, values) => {
                        push_arrow_work(
                            &mut stack,
                            &mut scratch,
                            budget.pool(),
                            ArrowWork::Uuid(values, depth + 1),
                        )?;
                        current = Some(ArrowWork::Plain(keys, depth + 1));
                    }
                    A::FixedSizeBinary(16) => {}
                    _ => return Err(unsupported()),
                }
            }
            ArrowWork::Variant(dtype, depth) => {
                if let A::Dictionary(keys, values) = dtype {
                    if !budget.node(dtype, depth)? {
                        continue;
                    }
                    push_arrow_work(
                        &mut stack,
                        &mut scratch,
                        budget.pool(),
                        ArrowWork::Variant(values, depth + 1),
                    )?;
                    current = Some(ArrowWork::Plain(keys, depth + 1));
                } else {
                    let (next, deferred) = step_arrow_plain(dtype, depth, budget)?;
                    if let Some(deferred) = deferred {
                        push_arrow_work(&mut stack, &mut scratch, budget.pool(), deferred)?;
                    }
                    current = next;
                }
            }
            ArrowWork::StructChildren {
                fields,
                next,
                depth,
            } => {
                if next + 1 < fields.len() {
                    push_arrow_work(
                        &mut stack,
                        &mut scratch,
                        budget.pool(),
                        ArrowWork::StructChildren {
                            fields,
                            next: next + 1,
                            depth,
                        },
                    )?;
                }
                current = Some(ArrowWork::Field(&fields[next], depth));
            }
            ArrowWork::Plain(dtype, depth) => {
                let (next, deferred) = step_arrow_plain(dtype, depth, budget)?;
                if let Some(deferred) = deferred {
                    push_arrow_work(&mut stack, &mut scratch, budget.pool(), deferred)?;
                }
                current = next;
            }
        }
    }
    Ok(())
}

/// File readers retain the existing ingest dictionary admission, independently
/// of the experimental caller-owned encoded Arrow transport boundary.
#[cfg(all(
    feature = "vortex-write",
    any(feature = "vortex-local-primitives", test)
))]
pub(crate) fn arrow_file_metadata_bytes<'a>(
    field: &arrow_schema::Field,
    scope: impl Into<Scope<'a>>,
) -> Result<u64> {
    let scope = scope.into();
    if crate::native_uuid::arrow::is_uuid(field) || crate::native_variant::arrow::is_variant(field)
    {
        return arrow_field_metadata_bytes(field, scope);
    }
    let extension_bytes = arrow_extension_metadata_bytes(field)?;
    let dtype = field.data_type();
    if let arrow_schema::DataType::Dictionary(keys, values) = dtype {
        if crate::vortex_ingest::dictionary_column_family(dtype).is_none() {
            return Err(unsupported());
        }
        // The ingest contract permits scalar dictionaries only at the top
        // level. Nested layouts still use the ordinary bounded schema visitor.
        return arrow_metadata_bytes(keys, scope)?
            .checked_add(arrow_metadata_bytes(values, scope)?)
            .and_then(|bytes| bytes.checked_add(1024))
            .and_then(|bytes| bytes.checked_add(extension_bytes))
            .ok_or_else(|| failed("columnar schema metadata overflow"));
    }
    arrow_field_metadata_bytes(field, scope)
}

// The experimental transport control does not broaden the logical-value
// validator. These leaves have no finite-float or decimal-precision condition;
// Arrow's full validation checks their buffers before the owned copy/import.
#[cfg(feature = "native-encoded-exchange-experiment")]
fn encoded_arrow_leaf(dtype: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as A;
    matches!(
        dtype,
        A::Boolean
            | A::Int8
            | A::Int16
            | A::Int32
            | A::Int64
            | A::UInt8
            | A::UInt16
            | A::UInt32
            | A::UInt64
            | A::Utf8
            | A::LargeUtf8
            | A::Utf8View
            | A::Binary
            | A::LargeBinary
            | A::BinaryView
    )
}
