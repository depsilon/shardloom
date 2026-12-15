//! Native `DType` validation and retained schema credits for local execution.

use super::{
    Budget, DType, MemoryLease, Result, Scope, failed, provider_error, temporal_storage,
    unsupported, walk,
};
use shardloom_core::ShardLoomError;
#[cfg(feature = "vortex-local-primitives")]
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::array::dtype::DecimalDType;

pub(crate) fn admitted_decimal(dtype: DecimalDType) -> bool {
    (1..=38).contains(&dtype.precision())
        && dtype.scale() >= 0
        && i16::from(dtype.scale()) <= i16::from(dtype.precision())
}

/// Flat values admitted by native keys and compact retained scalar state.
pub(crate) fn admitted_scalar(dtype: &DType) -> bool {
    match dtype {
        DType::Bool(_) | DType::Utf8(_) | DType::Binary(_) | DType::Primitive(_, _) => true,
        DType::Decimal(decimal, _) => admitted_decimal(*decimal),
        DType::Extension(_) => {
            temporal_storage(dtype).is_some() || crate::native_uuid::storage(dtype).is_some()
        }
        _ => false,
    }
}

/// Admit flat schema containers, name copies and the temporary uniqueness index
/// before constructing them. Width consumes the caller's grant, not a fixed
/// column count. The allowance also covers native field/slot wrapper metadata.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn reserve_names<'a>(
    memory: &LiveMemoryPool,
    count: usize,
    name_at: impl Fn(usize) -> &'a str,
) -> Result<MemoryLease> {
    let bytes = names_bytes(count, &name_at)?;
    let credit = memory.reserve(bytes)?;
    unique_names(count, name_at)?;
    Ok(credit)
}

/// Size name/container workspace without changing the caller's uniqueness policy.
pub(crate) fn names_bytes<'a>(count: usize, name_at: impl Fn(usize) -> &'a str) -> Result<u64> {
    if count == 0 {
        return Err(failed("schemas require at least one field"));
    }
    (0..count).try_fold(4096_u64, |bytes, index| {
        let name = name_at(index);
        if name.is_empty() {
            return Err(failed("field names must be nonempty and distinct"));
        }
        u64::try_from(name.len())
            .ok()
            .and_then(|len| len.checked_mul(4))
            .and_then(|len| len.checked_add(4096))
            .and_then(|field| bytes.checked_add(field))
            .ok_or_else(|| failed("schema metadata overflow"))
    })
}

// Call only while the corresponding names_bytes reservation is held.
pub(crate) fn unique_names<'a>(count: usize, name_at: impl Fn(usize) -> &'a str) -> Result<()> {
    let mut names = std::collections::BTreeSet::new();
    for index in 0..count {
        if !names.insert(name_at(index)) {
            return Err(failed("field names must be nonempty and distinct"));
        }
    }
    Ok(())
}

/// Admit complete schema containers and inspection workspace before traversal.
/// Depth remains a separate provider boundary; width follows the caller's grant.
/// Returned credit must outlive every native schema/container it admits.
pub(crate) fn reserve_schema<'a>(
    dtype: &DType,
    scope: impl Into<Scope<'a>>,
) -> Result<MemoryLease> {
    reserve_schema_with_null(dtype, scope.into(), false)
}

/// Physical transfer preserves Null leaves without admitting Null execution keys.
#[cfg(any(
    test,
    all(feature = "vortex-local-primitives", feature = "vortex-write", unix)
))]
pub(crate) fn reserve_encoded_schema<'a>(
    dtype: &DType,
    scope: impl Into<Scope<'a>>,
) -> Result<MemoryLease> {
    reserve_schema_with_null(dtype, scope.into(), true)
}

fn reserve_schema_with_null(
    dtype: &DType,
    scope: Scope<'_>,
    allow_null: bool,
) -> Result<MemoryLease> {
    let mut budget = Budget::new(scope)?;
    if let DType::Struct(fields, _) = dtype {
        budget.add(names_bytes(fields.nfields(), |index| {
            fields.names()[index].as_ref()
        })?)?;
        unique_names(fields.nfields(), |index| fields.names()[index].as_ref())?;
        for child in fields.try_field_dtypes() {
            visit_dtype(
                child.map_err(|error| provider_error(&error))?,
                0,
                &mut budget,
                allow_null,
            )?;
        }
    } else {
        visit_dtype(dtype, 0, &mut budget, allow_null)?;
    }
    Ok(budget.credit)
}

/// An admitted inspection estimate. Its temporary workspace is released before
/// returning; consumers that retain schema storage use `reserve_schema` instead.
pub(crate) fn schema_bytes<'a>(dtype: &DType, scope: impl Into<Scope<'a>>) -> Result<u64> {
    Ok(reserve_schema(dtype, scope)?.bytes())
}

/// The generic result serializer also describes types outside the execution
/// payload domain. Keep its depth contract and exact wire bound separate from
/// resource-admitted traversal scratch. Force lazy fields through fallible
/// inspection before the provider's infallible serialization accessors run.
#[cfg(all(feature = "vortex-local-primitives", any(unix, test)))]
pub(crate) fn reserve_serialization<'a>(
    dtype: &DType,
    scope: impl Into<Scope<'a>>,
) -> Result<MemoryLease> {
    let mut budget = Budget::new(scope.into())?;
    let mut pending = walk::Pending::new(budget.credit.pool())?;
    let mut next = Some((dtype, 0));
    while let Some((dtype, depth)) = next.take() {
        if depth > 64 {
            return Err(failed("result schema exceeds 64 nested levels"));
        }
        budget.add(1024)?;
        next = pending.enter(dtype, depth + 1)?;
        if next.is_none() {
            next = pending.next()?;
        }
    }
    Ok(budget.credit)
}

/// Account every physical schema node, including Null fields and nested elements.
/// Names and depth are validated; expanded work and storage consume the grant.
#[cfg(any(
    test,
    all(feature = "vortex-local-primitives", feature = "vortex-write", unix)
))]
pub(crate) fn encoded_schema_bytes<'a>(dtype: &DType, scope: impl Into<Scope<'a>>) -> Result<u64> {
    Ok(reserve_encoded_schema(dtype, scope)?.bytes())
}

/// Reserve before cloning an already-bound field list into a native `DType`.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn reserve_fields<'a>(
    fields: &[(String, DType)],
    scope: impl Into<Scope<'a>>,
) -> Result<MemoryLease> {
    let mut budget = Budget::new(scope.into())?;
    budget.add(names_bytes(fields.len(), |index| fields[index].0.as_str())?)?;
    unique_names(fields.len(), |index| fields[index].0.as_str())?;
    for (_, dtype) in fields {
        visit_dtype(dtype, 0, &mut budget, false)?;
    }
    Ok(budget.credit)
}

pub(crate) fn metadata_bytes<'a>(dtype: &DType, scope: impl Into<Scope<'a>>) -> Result<u64> {
    Ok(reserve_metadata(dtype, scope)?.bytes())
}

pub(crate) fn reserve_metadata<'a>(
    dtype: &DType,
    scope: impl Into<Scope<'a>>,
) -> Result<MemoryLease> {
    let mut budget = Budget::new(scope.into())?;
    visit_dtype(dtype, 0, &mut budget, false)?;
    Ok(budget.credit)
}

/// Route only unsupported domains elsewhere. Admission, cancellation, malformed
/// metadata and provider failures remain errors at the selected boundary.
pub(crate) fn supported<'a>(dtype: &DType, scope: impl Into<Scope<'a>>) -> Result<bool> {
    match reserve_metadata(dtype, scope) {
        Ok(_) => Ok(true),
        Err(ShardLoomError::NotImplemented(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

fn visit_dtype(
    dtype: &DType,
    depth: usize,
    budget: &mut Budget<'_>,
    allow_null: bool,
) -> Result<()> {
    let mut pending = walk::Pending::new(budget.credit.pool())?;
    let mut next = Some((dtype, depth));
    while let Some((dtype, depth)) = next.take() {
        next = visit_dtype_node(dtype, depth, budget, allow_null, &mut pending)?;
        if next.is_none() {
            next = pending.next()?;
        }
    }
    Ok(())
}

fn visit_dtype_node<'a>(
    dtype: &'a DType,
    depth: usize,
    budget: &mut Budget<'_>,
    allow_null: bool,
    pending: &mut walk::Pending<'a>,
) -> Result<Option<(&'a DType, usize)>> {
    budget.node(depth)?;
    if crate::native_uuid::is_uuid(dtype) && crate::native_uuid::storage(dtype).is_none() {
        return Err(failed(
            "UUID requires unrestricted version metadata and sixteen nonnull UInt8 bytes",
        ));
    }
    match dtype {
        DType::Null if allow_null => {}
        DType::Bool(_) | DType::Utf8(_) | DType::Binary(_) | DType::Variant(_) => {}
        DType::Primitive(_, _) => {}
        DType::Decimal(decimal, _) if admitted_decimal(*decimal) => {}
        DType::Extension(extension) if crate::native_uuid::storage(dtype).is_some() => {
            budget.add(128)?;
            return Ok(Some((extension.storage_dtype(), depth + 1)));
        }
        #[cfg(feature = "native-binary-objects")]
        DType::Extension(extension) if crate::native_binary_type::storage(dtype).is_some() => {
            budget.add(128)?;
            return Ok(Some((extension.storage_dtype(), depth + 1)));
        }
        DType::Extension(extension) if crate::native_embedding::storage(dtype).is_some() => {
            let metadata = extension
                .metadata_opt::<crate::native_embedding::Embedding>()
                .expect("admitted embedding metadata");
            budget.add(
                (metadata.as_str().len() as u64)
                    .checked_mul(8)
                    .ok_or_else(|| failed("embedding metadata size overflow"))?,
            )?;
            return Ok(Some((extension.storage_dtype(), depth + 1)));
        }
        DType::Extension(extension) if crate::native_tensor::storage(dtype).is_some() => {
            let metadata = extension
                .metadata_opt::<crate::native_tensor::FixedShapeTensor>()
                .expect("admitted tensor metadata");
            budget.add(
                (metadata.as_str().len() as u64)
                    .checked_mul(128)
                    .ok_or_else(|| failed("tensor metadata size overflow"))?,
            )?;
            return Ok(Some((extension.storage_dtype(), depth + 1)));
        }
        DType::Extension(extension) if crate::native_variable_tensor::storage(dtype).is_some() => {
            let metadata = extension
                .metadata_opt::<crate::native_variable_tensor::VariableShapeTensor>()
                .expect("admitted variable tensor metadata");
            budget.add(
                (metadata.as_str().len() as u64)
                    .checked_mul(128)
                    .ok_or_else(|| failed("tensor metadata size overflow"))?,
            )?;
            return Ok(Some((extension.storage_dtype(), depth + 1)));
        }
        DType::Extension(extension) if crate::native_vector::metadata(dtype).is_some() => {
            let metadata = crate::native_vector::metadata(dtype).expect("admitted vector metadata");
            budget.add(
                (metadata.as_str().len() as u64)
                    .checked_mul(128)
                    .ok_or_else(|| failed("vector metadata size overflow"))?,
            )?;
            return Ok(Some((extension.storage_dtype(), depth + 1)));
        }
        DType::Extension(extension) if temporal_storage(dtype).is_some() => {
            if let Some(metadata) =
                extension.metadata_opt::<vortex::array::extension::datetime::Timestamp>()
                && let Some(zone) = &metadata.tz
            {
                budget.add((zone.len() as u64).saturating_mul(2))?;
            }
        }
        DType::Extension(extension) if crate::native_spatial::metadata(dtype).is_some() => {
            let metadata =
                crate::native_spatial::metadata(dtype).expect("admitted spatial metadata");
            budget.add(
                (metadata.as_str().len() as u64)
                    .checked_mul(128)
                    .ok_or_else(|| failed("spatial metadata size overflow"))?,
            )?;
            return Ok(Some((extension.storage_dtype(), depth + 1)));
        }
        DType::List(child, _) | DType::FixedSizeList(child, _, _) => {
            return Ok(Some((child, depth + 1)));
        }
        DType::Struct(fields, _) => {
            budget.names(fields.nfields(), |index| fields.names()[index].as_ref())?;
            return pending.enter(dtype, depth + 1);
        }
        _ => return Err(unsupported()),
    }
    Ok(None)
}
