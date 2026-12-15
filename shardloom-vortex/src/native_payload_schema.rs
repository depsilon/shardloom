//! Bounded schema accounting for execution payloads and physical native transfer.

use shardloom_core::{Result, ShardLoomError};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
#[cfg(any(feature = "vortex-local-primitives", test))]
use vortex::array::dtype::DType;

#[cfg(any(feature = "vortex-local-primitives", test))]
#[path = "native_payload_schema_dtype.rs"]
mod dtype;
#[cfg(any(feature = "vortex-local-primitives", test))]
#[path = "native_payload_schema_walk.rs"]
mod walk;
#[cfg(any(feature = "vortex-local-primitives", test))]
pub(crate) use dtype::schema_bytes;
#[cfg(all(
    feature = "vortex-local-primitives",
    feature = "universal-format-io",
    feature = "vortex-write",
    unix
))]
pub(crate) use dtype::unique_names;
#[cfg(feature = "vortex-local-primitives")]
pub(crate) use dtype::{admitted_decimal, reserve_fields, reserve_names};
#[cfg(any(all(feature = "vortex-local-primitives", unix), test))]
pub(crate) use dtype::{
    admitted_scalar, metadata_bytes, reserve_metadata, reserve_schema, supported,
};
#[cfg(any(
    test,
    all(feature = "vortex-local-primitives", feature = "vortex-write", unix)
))]
pub(crate) use dtype::{encoded_schema_bytes, reserve_encoded_schema};
#[cfg(all(feature = "vortex-local-primitives", any(unix, test)))]
pub(crate) use dtype::{names_bytes, reserve_serialization};

#[cfg(all(feature = "universal-format-io", any(feature = "vortex-write", test)))]
#[path = "native_payload_schema_arrow.rs"]
mod arrow;
#[cfg(all(feature = "universal-format-io", feature = "vortex-write"))]
pub(crate) use arrow::arrow_extension_metadata_bytes;
#[cfg(all(
    feature = "universal-format-io",
    any(
        test,
        all(feature = "vortex-write", feature = "vortex-local-primitives", unix)
    )
))]
pub(crate) use arrow::arrow_field_metadata_bytes;
#[cfg(all(
    feature = "universal-format-io",
    feature = "vortex-write",
    any(all(feature = "vortex-local-primitives", unix), test)
))]
pub(crate) use arrow::arrow_file_metadata_bytes;
#[cfg(all(feature = "universal-format-io", test))]
pub(crate) use arrow::arrow_metadata_bytes;
#[cfg(all(feature = "universal-format-io", any(feature = "vortex-write", test)))]
pub(crate) use arrow::{
    arrow_declared_storage_bytes, validate_arrow_declaration, validate_arrow_declared_storage,
};

#[cfg(feature = "vortex-local-primitives")]
#[path = "native_payload_schema_classification.rs"]
mod classification;
#[cfg(feature = "vortex-local-primitives")]
pub(crate) use classification::contains_type;
#[cfg(feature = "native-binary-objects")]
pub(crate) use classification::{contains_mapped, host::contains_on_host};

#[cfg(feature = "vortex-local-primitives")]
#[path = "native_dtype_json.rs"]
pub(crate) mod json;

#[cfg(any(feature = "vortex-local-primitives", test))]
pub(crate) use crate::native_temporal::temporal_storage;

/// Borrow the existing owner for schema inspection. This creates no new pool or
/// global policy. Every visited node consumes credit before visiting children,
/// bounding repeated shared subtrees by the operation's actual allocation.
#[derive(Clone, Copy)]
pub(crate) struct Scope<'a> {
    memory: &'a LiveMemoryPool,
    cancellation: Option<&'a CancellationToken>,
}

#[cfg(feature = "vortex-local-primitives")]
impl<'a> Scope<'a> {
    pub(crate) fn memory(self) -> &'a LiveMemoryPool {
        self.memory
    }

    pub(crate) fn check_cancelled(self) -> Result<()> {
        self.cancellation.map_or(Ok(()), CancellationToken::check)
    }
}

impl<'a> From<&'a LiveMemoryPool> for Scope<'a> {
    fn from(memory: &'a LiveMemoryPool) -> Self {
        Self {
            memory,
            cancellation: None,
        }
    }
}

impl<'a> From<(&'a LiveMemoryPool, &'a CancellationToken)> for Scope<'a> {
    fn from((memory, cancellation): (&'a LiveMemoryPool, &'a CancellationToken)) -> Self {
        Self {
            memory,
            cancellation: Some(cancellation),
        }
    }
}

#[cfg(feature = "vortex-local-primitives")]
impl<'a> From<&'a crate::resident_session::NativeExecutionContext<'_>> for Scope<'a> {
    fn from(context: &'a crate::resident_session::NativeExecutionContext<'_>) -> Self {
        (context.memory(), context.cancellation()).into()
    }
}

struct Budget<'a> {
    credit: MemoryLease,
    cancellation: Option<&'a CancellationToken>,
}

impl<'a> Budget<'a> {
    fn new(scope: Scope<'a>) -> Result<Self> {
        if let Some(cancellation) = scope.cancellation {
            cancellation.check()?;
        }
        Ok(Self {
            credit: scope.memory.reserve(0)?,
            cancellation: scope.cancellation,
        })
    }

    fn node(&mut self, depth: usize) -> Result<()> {
        if depth > 24 {
            return Err(failed("nested payload schema exceeds depth 24"));
        }
        self.add(1024)
    }

    fn add(&mut self, bytes: u64) -> Result<()> {
        if let Some(cancellation) = self.cancellation {
            cancellation.check()?;
        }
        let bytes = self
            .credit
            .bytes()
            .checked_add(bytes)
            .ok_or_else(|| failed("payload metadata overflow"))?;
        self.credit.resize(bytes)
    }

    fn names<'name>(&mut self, count: usize, name_at: impl Fn(usize) -> &'name str) -> Result<()> {
        if count == 0 {
            return Err(failed("nested structs require at least one field"));
        }
        // Admit the uniqueness table before it allocates. Keep a linear lookup
        // even for wide structs; hashing references does not copy field names.
        self.add(
            u64::try_from(count)
                .ok()
                .and_then(|n| n.checked_mul(256))
                .ok_or_else(|| failed("schema name workspace overflow"))?,
        )?;
        let mut names = std::collections::HashSet::new();
        names
            .try_reserve(count)
            .map_err(|_| failed("schema name allocation failed"))?;
        for index in 0..count {
            let name = name_at(index);
            self.add(
                u64::try_from(name.len())
                    .ok()
                    .and_then(|n| n.checked_mul(2))
                    .ok_or_else(|| failed("schema name size overflow"))?,
            )?;
            if name.is_empty() || !names.insert(name) {
                return Err(failed(
                    "nested struct field names must be nonempty and distinct",
                ));
            }
        }
        Ok(())
    }
}

/// Admit replacement overlap before growing traversal storage. Native callers
/// supply their live credit. Arrow also supports bounded inspection without a pool.
pub(crate) fn reserve_frame<T>(
    frames: &mut Vec<T>,
    mut credit: Option<&mut MemoryLease>,
) -> Result<()> {
    if frames.len() < frames.capacity() {
        return Ok(());
    }
    let capacity = frames
        .capacity()
        .max(4)
        .checked_mul(2)
        .ok_or_else(|| failed("schema traversal capacity overflow"))?;
    let bytes = capacity
        .checked_mul(std::mem::size_of::<T>())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| failed("schema traversal capacity overflow"))?;
    if let Some(owner) = credit.as_deref_mut() {
        owner.resize(
            owner
                .bytes()
                .checked_add(bytes)
                .ok_or_else(|| failed("schema traversal capacity overflow"))?,
        )?;
    }
    frames
        .try_reserve_exact(capacity - frames.len())
        .map_err(|_| failed("schema traversal allocation failed"))?;
    if frames.capacity() > capacity {
        return Err(failed("schema traversal exceeded admitted capacity"));
    }
    credit.map_or(Ok(()), |owner| owner.resize(bytes))
}

#[cfg(any(feature = "vortex-local-primitives", test))]
fn provider_error(error: &vortex::error::VortexError) -> ShardLoomError {
    failed(&format!("provider metadata inspection failed: {error}"))
}

#[cfg(feature = "universal-format-io")]
pub(crate) fn arrow_field_metadata_admitted(field: &arrow_schema::Field) -> bool {
    match (
        field.metadata().get("ARROW:extension:name"),
        field.metadata().get("ARROW:extension:metadata"),
    ) {
        (None, None) => true,
        (Some(name), _) if name == crate::native_variant::arrow::ID => {
            crate::native_variant::arrow::admitted(field)
        }
        (Some(name), _) if name == crate::native_uuid::arrow::ID => {
            crate::native_uuid::arrow::admitted(field)
        }
        #[cfg(feature = "native-binary-objects")]
        (Some(name), _) if name == crate::native_binary_type::ID => {
            crate::native_binary_type::arrow::admitted(field)
        }
        (Some(name), _) if name == crate::native_embedding::ID => {
            crate::native_embedding::arrow::admitted(field)
        }
        (Some(name), _) if name == crate::native_tensor::ARROW_ID => {
            crate::native_tensor::arrow::admitted(field)
        }
        (Some(name), _) if name == crate::native_variable_tensor::ARROW_ID => {
            crate::native_variable_tensor::arrow::admitted(field)
        }
        (Some(name), _) if crate::native_vector::Kind::from_id(name).is_some() => {
            crate::native_vector::arrow::admitted(field)
        }
        (Some(name), _) if crate::native_spatial::Kind::from_id(name).is_some() => {
            crate::native_spatial::arrow::admitted(field)
        }
        (Some(name), metadata)
            if name == "shardloom.duration.v1"
                && matches!(field.data_type(), arrow_schema::DataType::Duration(_))
                && metadata.is_none_or(String::is_empty) =>
        {
            true
        }
        _ => false,
    }
}

fn unsupported() -> ShardLoomError {
    ShardLoomError::NotImplemented(
        "native payload schema: payload requires bool, integer, F16/F32/F64, UTF8, binary, decimal128(precision 1..38, scale 0..precision), admitted date/time/timestamp/duration metadata or static list/struct fields; no fallback execution was attempted".into(),
    )
}

fn failed(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native payload schema: {reason}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::array::dtype::{Nullability, StructFields};

    #[test]
    fn encoded_null_schemas_do_not_admit_execution_payloads() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        for dtype in [
            DType::Null,
            DType::List(DType::Null.into(), Nullability::NonNullable),
            DType::FixedSizeList(DType::Null.into(), 2, Nullability::Nullable),
            DType::Struct(
                StructFields::from_iter([("null", DType::Null)]),
                Nullability::NonNullable,
            ),
        ] {
            assert!(metadata_bytes(&dtype, &memory).is_err());
            assert!(schema_bytes(&dtype, &memory).is_err());
            assert!(reserve_schema(&dtype, &memory).is_err());
            let credit = reserve_encoded_schema(&dtype, &memory).unwrap();
            assert!(credit.bytes() >= 1024);
            assert_eq!(
                credit.bytes(),
                encoded_schema_bytes(&dtype, &memory).unwrap()
            );
            drop(credit);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
        assert!(!admitted_scalar(&DType::Null));
    }

    #[test]
    fn encoded_null_schemas_keep_depth_and_name_boundaries_with_admitted_width() {
        let memory = LiveMemoryPool::new(16 << 20).unwrap();
        let mut dtype = DType::Null;
        for _ in 0..24 {
            dtype = DType::List(dtype.into(), Nullability::NonNullable);
        }
        assert!(encoded_schema_bytes(&dtype, &memory).is_ok());
        dtype = DType::List(dtype.into(), Nullability::NonNullable);
        assert!(encoded_schema_bytes(&dtype, &memory).is_err());
        let duplicate = DType::Struct(
            StructFields::from_iter([("same", DType::Null), ("same", DType::Null)]),
            Nullability::NonNullable,
        );
        assert!(reserve_encoded_schema(&duplicate, &memory).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        let nested = DType::List(duplicate.into(), Nullability::NonNullable);
        assert!(encoded_schema_bytes(&nested, &memory).is_err());
        let wide = DType::Struct(
            StructFields::from_iter((0..1025).map(|index| (format!("n{index}"), DType::Null))),
            Nullability::NonNullable,
        );
        assert!(encoded_schema_bytes(&wide, &memory).is_ok());
        assert!(
            encoded_schema_bytes(&DType::List(wide.into(), Nullability::NonNullable), &memory)
                .is_ok()
        );
    }
}

#[cfg(test)]
#[path = "native_payload_schema_tests.rs"]
mod resource_tests;
