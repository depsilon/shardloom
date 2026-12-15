//! Native scalar access only for keys, predicates and selected final values.
//! Strings remain borrowed native buffers until retained state needs a copy.

use super::super::{
    native_capacity::ReservedVec,
    native_local_selection::Take,
    native_payload, native_relational_batch,
    native_relational_keys::{BatchIdentities, KeyColumn, KeyLookupCache},
    result_batch,
};
use super::{Result, StatValue, Value, failed, vortex_error};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::{FloatPolicy, ScalarValue};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_exec::live_memory::{Budgeted, LiveMemoryPool, MemoryLease};
use std::sync::Arc;
use vortex::array::{
    ArrayRef, ExecutionCtx, VortexSessionExecute as _,
    arrays::{
        Chunked, ChunkedArray, Dict, DictArray, ScalarFn, chunked::ChunkedArrayExt as _,
        dict::DictArraySlotsExt as _,
    },
    dtype::DType,
    matcher::Matcher,
};

pub(super) use super::super::result_batch::scalar_value;

#[path = "local_primitive_unary_keys.rs"]
mod keys;
pub(super) use keys::{ByteCount, ExactKey, KeyBuffer, scalar_key};

pub(super) type SharedKeyColumn = Arc<Budgeted<KeyColumn>>;

pub(super) fn shared_key(
    array: &ArrayRef,
    execution: &mut ExecutionCtx,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    float_policy: FloatPolicy,
) -> Result<SharedKeyColumn> {
    let header = memory.reserve((std::mem::size_of::<KeyColumn>() + 64) as u64)?;
    let key =
        KeyColumn::new_with_float_policy(array, execution, memory, cancellation, float_policy)?;
    Ok(Arc::new(Budgeted::new(key, header)))
}

struct NativeField;

impl Matcher for NativeField {
    type Match<'a> = ();

    fn try_match(array: &ArrayRef) -> Option<()> {
        (!array.is::<ScalarFn>()).then_some(())
    }
}

enum ResolveFrame {
    DictCodes {
        values: ArrayRef,
        values_depth: usize,
    },
    DictValues {
        codes: ArrayRef,
    },
    Chunked {
        dtype: DType,
        remaining: std::vec::IntoIter<ArrayRef>,
        built: Vec<ArrayRef>,
        child_depth: usize,
    },
}

fn pop_resolve_frames(
    stack: &mut Vec<ResolveFrame>,
    mut completed: ArrayRef,
) -> Result<std::ops::ControlFlow<ArrayRef, (ArrayRef, usize)>> {
    loop {
        let Some(frame) = stack.pop() else {
            return Ok(std::ops::ControlFlow::Break(completed));
        };
        match frame {
            ResolveFrame::DictCodes {
                values,
                values_depth,
            } => {
                stack.push(ResolveFrame::DictValues { codes: completed });
                return Ok(std::ops::ControlFlow::Continue((values, values_depth)));
            }
            ResolveFrame::DictValues { codes } => {
                completed = DictArray::try_new(codes, completed)
                    .map(vortex::array::IntoArray::into_array)
                    .map_err(vortex_error)?;
            }
            ResolveFrame::Chunked {
                dtype,
                mut remaining,
                mut built,
                child_depth,
            } => {
                built.push(completed);
                if let Some(next) = remaining.next() {
                    stack.push(ResolveFrame::Chunked {
                        dtype,
                        remaining,
                        built,
                        child_depth,
                    });
                    return Ok(std::ops::ControlFlow::Continue((next, child_depth)));
                }
                completed = ChunkedArray::try_new(built, dtype)
                    .map(vortex::array::IntoArray::into_array)
                    .map_err(vortex_error)?;
            }
        }
    }
}

fn resolve_field(
    root: ArrayRef,
    context: &mut ExecutionCtx,
    metadata: &mut MemoryLease,
    initial_depth: usize,
) -> Result<ArrayRef> {
    let mut stack = Vec::<ResolveFrame>::new();
    let mut current = (root, initial_depth);
    loop {
        let (array, depth) = current;
        if depth > 24 {
            return Err(failed("native field wrapper nesting exceeds 24 levels"));
        }
        let array = array
            .execute_until::<NativeField>(context)
            .map_err(vortex_error)?;
        let completed = if let Some(dictionary) = array.as_opt::<Dict>() {
            metadata.resize(
                metadata
                    .bytes()
                    .checked_add(2048)
                    .ok_or_else(|| failed("native dictionary metadata overflow"))?,
            )?;
            let codes = dictionary.codes().clone();
            let values = dictionary.values().clone();
            stack.push(ResolveFrame::DictCodes {
                values,
                values_depth: depth + 1,
            });
            current = (codes, depth + 1);
            continue;
        } else if let Some(chunked) = array.as_opt::<Chunked>() {
            // Projected scan chunks can contain lazy field wrappers in each child.
            // Resolve those children without canonicalizing their encoded value domain.
            let count = chunked.nchunks();
            let bytes = u64::try_from(count)
                .map_err(vortex_error)?
                .checked_mul(512)
                .and_then(|bytes| bytes.checked_add(1024))
                .ok_or_else(|| failed("native chunk metadata overflow"))?;
            metadata.resize(
                metadata
                    .bytes()
                    .checked_add(bytes)
                    .ok_or_else(|| failed("native chunk metadata overflow"))?,
            )?;
            let mut remaining_src = Vec::new();
            remaining_src
                .try_reserve_exact(count)
                .map_err(vortex_error)?;
            for child in chunked.iter_chunks() {
                remaining_src.push(child.clone());
            }
            let mut remaining = remaining_src.into_iter();
            let mut built = Vec::new();
            built.try_reserve_exact(count).map_err(vortex_error)?;
            if built.capacity() > count {
                return Err(failed("native chunk list exceeded reserved capacity"));
            }
            let dtype = array.dtype().clone();
            if let Some(first) = remaining.next() {
                stack.push(ResolveFrame::Chunked {
                    dtype,
                    remaining,
                    built,
                    child_depth: depth + 1,
                });
                current = (first, depth + 1);
                continue;
            }
            ChunkedArray::try_new(built, dtype)
                .map(vortex::array::IntoArray::into_array)
                .map_err(vortex_error)?
        } else {
            array
        };
        match pop_resolve_frames(&mut stack, completed)? {
            std::ops::ControlFlow::Break(done) => return Ok(done),
            std::ops::ControlFlow::Continue(next) => current = next,
        }
    }
}

pub(in crate::local_primitives) struct NativeBatch {
    pub(super) source_rows: usize,
    columns: Vec<ArrayRef>,
    context: ExecutionCtx,
    memory: LiveMemoryPool,
    cancellation: CancellationToken,
    float_policy: FloatPolicy,
    nested_keys: Option<ReservedVec<Option<SharedKeyColumn>>>,
    _metadata: MemoryLease,
}

/// One bound input for the ordered unary consumer. Identities borrow the
/// same immutable columns as the values and expire with this batch. Workers
/// may bind them, but only the owning selector can publish a hit.
pub(in crate::local_primitives) struct UnaryInput {
    pub(super) batch: NativeBatch,
    identities: Option<BatchIdentities>,
}

impl UnaryInput {
    pub(in crate::local_primitives) fn bind(
        batch: NativeBatch,
        projection: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let identities = match projection {
            Some(indices) => {
                BatchIdentities::bind(&batch.columns, indices, batch.source_rows, context)?
            }
            None => None,
        };
        Ok(Self { batch, identities })
    }

    /// A declined sample returns all its optional credits before the exact
    /// index or a selected payload grows.
    pub(in crate::local_primitives) fn with_key_cache<T>(
        &mut self,
        context: &NativeExecutionContext<'_>,
        consume: impl FnOnce(&mut NativeBatch, Option<KeyLookupCache<'_>>) -> Result<T>,
    ) -> Result<T> {
        if let Some(keys) = self.identities.take()
            && let Some(cache) = keys.cache(context)?
        {
            return consume(&mut self.batch, Some(cache));
        }
        consume(&mut self.batch, None)
    }
}

impl NativeBatch {
    pub(in crate::local_primitives) fn new(
        array: &ArrayRef,
        columns: &[String],
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let memory = context.memory();
        let cancellation = context.cancellation();
        let float_policy = context.float_policy();
        let mut metadata = memory
            .reserve(u64::try_from(columns.len().saturating_mul(512)).map_err(vortex_error)?)?;
        let mut execution = context.native_session().create_execution_ctx();
        let values = columns
            .iter()
            .map(|name| {
                let column = if array.dtype().is_struct() {
                    super::super::logical_field_from_native_array(array, name)
                } else if columns.len() == 1 {
                    Ok(array.clone())
                } else {
                    Err(failed("a non-struct source must expose one column"))
                }?;
                // Resolve native field wrappers before scalar access. Otherwise
                // the provider evaluates the whole struct scalar, including
                // unrelated temporal fields with a narrower calendar range.
                resolve_field(column, &mut execution, &mut metadata, 0)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            source_rows: array.len(),
            columns: values,
            context: execution,
            memory: memory.clone(),
            cancellation: cancellation.clone(),
            float_policy,
            nested_keys: None,
            _metadata: metadata,
        })
    }

    pub(super) fn value(&mut self, column: usize, row: usize) -> Result<Value<'static>> {
        let array = self
            .columns
            .get(column)
            .ok_or_else(|| failed("column index is absent"))?;
        scalar_value(array, row, &mut self.context)
    }

    pub(super) fn column(&self, column: usize) -> Result<ArrayRef> {
        self.columns
            .get(column)
            .cloned()
            .ok_or_else(|| failed("column index is absent"))
    }

    /// All ticks of an already readable integer are valid. Deferred
    /// encodings, extension types and other values keep row-order checks.
    pub(super) fn resident_integers(&self, columns: &[usize]) -> bool {
        columns.iter().all(|&column| {
            self.columns.get(column).is_some_and(|array| {
                array.len() == self.source_rows
                    && array.dtype().is_int()
                    && native_payload::primitive_leaf(array).is_some()
            })
        })
    }

    pub(super) fn row(
        &mut self,
        columns: &[usize],
        row: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<OwnedRow> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| counts.unary_row_copies += 1);
        self.row_with_padding(columns, row, 0, context)
    }

    pub(super) fn row_with_padding(
        &mut self,
        columns: &[usize],
        row: usize,
        padding: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<OwnedRow> {
        let width = columns
            .len()
            .checked_add(padding)
            .ok_or_else(|| failed("row width overflow"))?;
        let mut lease = self.memory.reserve(
            u64::try_from(width.saturating_mul(std::mem::size_of::<ScalarValue>()))
                .map_err(vortex_error)?,
        )?;
        let mut values = Vec::new();
        values.try_reserve_exact(width).map_err(vortex_error)?;
        if values.capacity() > width {
            return Err(failed("retained row exceeded reserved capacity"));
        }
        let mut native = if columns.iter().any(|&column| {
            self.columns
                .get(column)
                .is_some_and(|array| native_payload::is_nested(array.dtype()))
        }) {
            let mut native = ReservedVec::new(&self.memory)?;
            native.reserve(width)?;
            native.values.resize_with(width, || None);
            Some(native)
        } else {
            None
        };
        for (position, &column) in columns.iter().enumerate() {
            if native_payload::is_nested(self.column(column)?.dtype()) {
                let array = &self.columns[column];
                let selected =
                    native_payload::take_range(array, row..row + 1, array.dtype(), context)?;
                native
                    .as_mut()
                    .ok_or_else(|| failed("nested row storage absent"))?
                    .values[position] = Some(selected);
                values.push(ScalarValue::Null);
                continue;
            }
            let value = self.value(column, row)?;
            values.push(owned_scalar(
                value,
                self.columns[column].dtype(),
                &mut lease,
            )?);
        }
        values.resize(width, ScalarValue::Null);
        Ok(OwnedRow {
            values,
            native,
            lease,
        })
    }

    pub(in crate::local_primitives) fn stat(
        &mut self,
        column: usize,
        row: usize,
    ) -> Result<OwnedStat> {
        let mut lease = self
            .memory
            .reserve(std::mem::size_of::<StatValue>() as u64)?;
        let value = owned_stat(self.value(column, row)?, &mut lease)?;
        Ok(OwnedStat(Budgeted::new(value, lease)))
    }

    pub(super) fn retained(&mut self, column: usize, row: usize) -> Result<OwnedScalar> {
        let mut lease = self
            .memory
            .reserve(std::mem::size_of::<ScalarValue>() as u64)?;
        let value = self.value(column, row)?;
        let value = owned_scalar(value, self.columns[column].dtype(), &mut lease)?;
        Ok(OwnedScalar(Budgeted::new(value, lease)))
    }

    pub(super) fn nested_key(&mut self, column: usize) -> Result<SharedKeyColumn> {
        if self.nested_keys.is_none() {
            let mut keys = ReservedVec::new(&self.memory)?;
            keys.reserve(self.columns.len())?;
            keys.values.resize_with(self.columns.len(), || None);
            self.nested_keys = Some(keys);
        }
        let values = self
            .nested_keys
            .as_mut()
            .ok_or_else(|| failed("nested key storage absent"))?;
        let key = values
            .values
            .get_mut(column)
            .ok_or_else(|| failed("key column absent"))?;
        if key.is_none() {
            *key = Some(shared_key(
                &self.columns[column],
                &mut self.context,
                &self.memory,
                &self.cancellation,
                self.float_policy,
            )?);
        }
        key.clone().ok_or_else(|| failed("nested key owner absent"))
    }

    pub(super) fn is_null(&mut self, column: usize, row: usize) -> Result<bool> {
        let array = self.column(column)?;
        if row >= array.len() {
            return Err(failed("null-check row exceeds native input"));
        }
        array
            .validity()
            .map_err(vortex_error)?
            .execute_is_valid(row, &mut self.context)
            .map(|valid| !valid)
            .map_err(vortex_error)
    }

    pub(super) fn selected(
        &self,
        fields: &[(String, DType)],
        columns: &[usize],
        rows: usize,
        context: &NativeExecutionContext<'_>,
        row: impl Fn(usize) -> usize,
    ) -> Result<ArrayRef> {
        if fields.len() != columns.len() {
            return Err(failed("native projection width changed"));
        }
        let selection = Take::generated(self.source_rows, rows, context, row)?;
        let mut arrays = ReservedVec::new(context.memory())?;
        arrays.reserve(columns.len())?;
        for ((_, dtype), &column) in fields.iter().zip(columns) {
            let (array, indices) = selection.parts(&self.column(column)?, context)?;
            arrays.values.push(native_relational_batch::take_column(
                &array, indices, dtype, context,
            )?);
        }
        native_struct(fields, rows, arrays)
    }
}

pub(super) struct OwnedRow {
    values: Vec<ScalarValue>,
    native: Option<ReservedVec<Option<ArrayRef>>>,
    lease: MemoryLease,
}

pub(in crate::local_primitives) struct OwnedStat(Budgeted<StatValue>);
pub(super) struct OwnedScalar(Budgeted<ScalarValue>);

impl std::borrow::Borrow<StatValue> for OwnedStat {
    fn borrow(&self) -> &StatValue {
        self.0.value()
    }
}

impl OwnedRow {
    /// Batching weight only; the scalar lease and native owners already hold
    /// their actual reservations in the shared pool.
    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn retained_bytes(&self) -> Result<u64> {
        let mut bytes = self.lease.bytes();
        if let Some(native) = &self.native {
            bytes = bytes
                .checked_add(
                    (native.values.capacity() * std::mem::size_of::<Option<ArrayRef>>()) as u64,
                )
                .ok_or_else(|| failed("retained row capacity overflow"))?;
            for array in native.values.iter().flatten() {
                bytes = bytes
                    .checked_add(array.nbytes())
                    .ok_or_else(|| failed("retained row payload overflow"))?;
            }
        }
        Ok(bytes)
    }

    pub(super) fn scalar(&self, column: usize) -> Result<&ScalarValue> {
        if self.native(column).is_some() {
            return Err(failed("nested retained value requires native selection"));
        }
        self.values
            .get(column)
            .ok_or_else(|| failed("retained column absent"))
    }

    pub(super) fn native(&self, column: usize) -> Option<&ArrayRef> {
        self.native
            .as_ref()
            .and_then(|native| native.values.get(column))
            .and_then(Option::as_ref)
    }

    pub(super) fn replace_native(&mut self, column: usize, value: ArrayRef) -> Result<()> {
        let current = self
            .native
            .as_mut()
            .and_then(|native| native.values.get_mut(column))
            .and_then(Option::as_mut)
            .ok_or_else(|| failed("nested rewrite column absent"))?;
        if value.dtype() != current.dtype() || value.len() != 1 {
            return Err(failed(
                "nested rewrite changed its declared type or row count",
            ));
        }
        *current = value;
        Ok(())
    }

    pub(super) fn replace(&mut self, column: usize, value: OwnedScalar) -> Result<()> {
        if self.native(column).is_some() {
            return Err(failed(
                "nested retained state cannot be replaced by a scalar",
            ));
        }
        let current = self
            .values
            .get_mut(column)
            .ok_or_else(|| failed("rewrite column is absent"))?;
        let old_bytes = payload_capacity(current)? as u64;
        let (value, mut credit) = value.0.into_parts();
        self.lease.absorb(&mut credit)?;
        *current = value;
        self.lease
            .resize(self.lease.bytes() - old_bytes - std::mem::size_of::<ScalarValue>() as u64)
    }
}

pub(super) fn retained_batch<'a>(
    fields: &[(String, DType)],
    rows: usize,
    context: &NativeExecutionContext<'_>,
    row: impl Fn(usize) -> Result<&'a OwnedRow>,
    column: impl Fn(usize) -> usize,
) -> Result<ArrayRef> {
    use vortex::array::memory::HostMemorySessionExt as _;
    let mut arrays = ReservedVec::new(context.memory())?;
    arrays.reserve(fields.len())?;
    for (index, (_, dtype)) in fields.iter().enumerate() {
        context.check_cancelled()?;
        let column = column(index);
        let array = if native_payload::is_nested(dtype) {
            native_payload::retained_column(dtype, rows, context, |index| {
                row(index)?
                    .native(column)
                    .cloned()
                    .map(Some)
                    .ok_or_else(|| failed("nested retained column absent"))
            })?
        } else {
            result_batch::build_column_with_float_policy(
                dtype,
                rows,
                &context.native_session().host_allocator(),
                context.float_policy(),
                |index| {
                    if index.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    borrowed(row(index)?.scalar(column)?)
                },
            )?
        };
        arrays.values.push(array);
    }
    native_struct(fields, rows, arrays)
}

pub(super) fn native_struct(
    fields: &[(String, DType)],
    rows: usize,
    arrays: ReservedVec<ArrayRef>,
) -> Result<ArrayRef> {
    use vortex::array::{arrays::StructArray, dtype::FieldNames, validity::Validity};
    let (arrays, _ownership) = arrays.into_parts();
    StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        arrays,
        rows,
        Validity::NonNullable,
    )
    .map(vortex::array::IntoArray::into_array)
    .map_err(vortex_error)
}

fn payload_capacity(value: &ScalarValue) -> Result<usize> {
    Ok(match value {
        ScalarValue::Utf8(value) => value.capacity(),
        ScalarValue::Binary(value) => value.capacity(),
        ScalarValue::Temporal(value) => value.dtype().heap_bytes(),
        ScalarValue::List(_) | ScalarValue::Struct(_) => {
            return Err(failed("nested retained scalar state is not admitted"));
        }
        _ => 0,
    })
}

impl OwnedScalar {
    pub(super) fn value(&self) -> &ScalarValue {
        self.0.value()
    }

    pub(super) fn into_shared(self) -> Result<Arc<Self>> {
        let (value, mut lease) = self.0.into_parts();
        lease.resize(
            lease
                .bytes()
                .checked_add(64)
                .ok_or_else(|| failed("shared scalar reservation overflow"))?,
        )?;
        Ok(Arc::new(Self(Budgeted::new(value, lease))))
    }

    pub(super) fn from_native(
        value: Value<'_>,
        dtype: &DType,
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        let mut credit = memory.reserve(std::mem::size_of::<ScalarValue>() as u64)?;
        let value = owned_scalar(value, dtype, &mut credit)?;
        Ok(Self(Budgeted::new(value, credit)))
    }

    pub(super) fn copy(value: &ScalarValue, memory: &LiveMemoryPool) -> Result<Self> {
        let bytes = match value {
            ScalarValue::Utf8(value) => value.len(),
            ScalarValue::Binary(value) => value.len(),
            ScalarValue::Temporal(value) => value.dtype().heap_bytes(),
            _ => 0,
        };
        Self::produce(memory, bytes, || {
            Ok(match value {
                ScalarValue::Utf8(value) => {
                    let mut copy = String::new();
                    copy.try_reserve_exact(value.len()).map_err(vortex_error)?;
                    copy.push_str(value);
                    ScalarValue::Utf8(copy)
                }
                ScalarValue::Binary(value) => {
                    let mut copy = Vec::new();
                    copy.try_reserve_exact(value.len()).map_err(vortex_error)?;
                    copy.extend_from_slice(value);
                    ScalarValue::Binary(copy)
                }
                ScalarValue::List(_) | ScalarValue::Struct(_) => {
                    return Err(failed("nested retained scalar state is not admitted"));
                }
                value => value.clone(),
            })
        })
    }

    pub(super) fn produce(
        memory: &LiveMemoryPool,
        max_payload: usize,
        build: impl FnOnce() -> Result<ScalarValue>,
    ) -> Result<Self> {
        let total = max_payload
            .checked_add(std::mem::size_of::<ScalarValue>())
            .ok_or_else(|| failed("retained scalar reservation overflow"))?;
        let mut lease = memory.reserve(u64::try_from(total).map_err(vortex_error)?)?;
        let value = build()?;
        let capacity = payload_capacity(&value)?;
        if capacity > max_payload {
            return Err(failed(
                "retained scalar exceeded its reserved payload capacity",
            ));
        }
        lease.resize((capacity + std::mem::size_of::<ScalarValue>()) as u64)?;
        Ok(Self(Budgeted::new(value, lease)))
    }
}

pub(super) fn borrowed(value: &ScalarValue) -> Result<Value<'_>> {
    Ok(match value {
        ScalarValue::Null => Value::Null,
        ScalarValue::Boolean(value) => Value::Bool(*value),
        ScalarValue::Int64(value) | ScalarValue::TimestampMicros(value) => Value::Int(*value),
        ScalarValue::Temporal(value) => Value::Int(value.value()),
        ScalarValue::UInt64(value) => Value::UInt(*value),
        ScalarValue::Float64(value) => Value::Float(*value),
        ScalarValue::Utf8(value) => Value::Text(std::borrow::Cow::Borrowed(value)),
        ScalarValue::Binary(value) => Value::Binary(std::borrow::Cow::Borrowed(value)),
        ScalarValue::Date32(value) => Value::Int(i64::from(*value)),
        ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        } => {
            shardloom_core::expression::Decimal128Operand::decimal(*value, *precision, *scale)?;
            Value::Decimal(
                *value,
                vortex::array::dtype::DecimalDType::new(
                    *precision,
                    i8::try_from(*scale).map_err(vortex_error)?,
                ),
            )
        }
        _ => return Err(failed("nested retained scalar state is not admitted")),
    })
}

pub(super) fn from_stat(value: StatValue) -> ScalarValue {
    match value {
        StatValue::Null => ScalarValue::Null,
        StatValue::Boolean(value) => ScalarValue::Boolean(value),
        StatValue::Int64(value) => ScalarValue::Int64(value),
        StatValue::UInt64(value) => ScalarValue::UInt64(value),
        StatValue::Float64(value) => ScalarValue::Float64(value),
        StatValue::Utf8(value) => ScalarValue::Utf8(value),
    }
}

/// Selected conversion for an already bound lossless common type.
pub(super) fn common_value<'a>(value: Value<'a>, target: &DType) -> Result<Value<'a>> {
    use shardloom_core::expression::Decimal128Operand;
    if let DType::Decimal(target, _) = target {
        let operand = match &value {
            Value::Null => return Ok(value),
            Value::Decimal(value, source) => Decimal128Operand::decimal(
                *value,
                source.precision(),
                u8::try_from(source.scale()).map_err(vortex_error)?,
            )?,
            Value::Int(value) => Decimal128Operand::integer(i128::from(*value), 19)?,
            Value::UInt(value) => Decimal128Operand::integer(i128::from(*value), 20)?,
            _ => {
                return Err(failed(
                    "decimal common type requires an exact decimal or integer value",
                ));
            }
        };
        let converted = operand.rescale(
            target.precision(),
            u8::try_from(target.scale()).map_err(vortex_error)?,
        )?;
        return Ok(Value::Decimal(converted.value(), *target));
    }
    Ok(value)
}

fn owned_scalar(value: Value<'_>, dtype: &DType, lease: &mut MemoryLease) -> Result<ScalarValue> {
    Ok(match value {
        Value::Uuid(_) => {
            return Err(failed(
                "UUID retained values require their native array owner",
            ));
        }
        Value::Null => ScalarValue::Null,
        Value::Bool(value) => ScalarValue::Boolean(value),
        Value::Int(value) if matches!(dtype, DType::Extension(_)) => {
            use shardloom_core::temporal::{TemporalKind, TemporalUnit, TemporalValue};
            // Admit owned names and zone metadata before constructing them.
            let initial = lease.bytes();
            let allowance = crate::native_payload_schema::metadata_bytes(dtype, lease.pool())?;
            lease.resize(
                initial
                    .checked_add(allowance)
                    .ok_or_else(|| failed("temporal metadata size overflow"))?,
            )?;
            let temporal = crate::native_temporal::temporal_dtype(dtype)
                .ok_or_else(|| failed("retained temporal requires admitted logical metadata"))?;
            temporal.validate_value(value)?;
            let result = match temporal.kind() {
                TemporalKind::Date32 => {
                    ScalarValue::Date32(i32::try_from(value).map_err(vortex_error)?)
                }
                TemporalKind::Timestamp {
                    unit: TemporalUnit::Microseconds,
                    timezone: None,
                } => ScalarValue::TimestampMicros(value),
                _ => ScalarValue::Temporal(TemporalValue::new(value, temporal)?),
            };
            let bytes = u64::try_from(payload_capacity(&result)?).map_err(vortex_error)?;
            if bytes > allowance {
                return Err(failed(
                    "retained temporal exceeded its metadata reservation",
                ));
            }
            lease.resize(
                initial
                    .checked_add(bytes)
                    .ok_or_else(|| failed("temporal metadata size overflow"))?,
            )?;
            result
        }
        Value::Int(value) => ScalarValue::Int64(value),
        Value::UInt(value) => ScalarValue::UInt64(value),
        Value::Float(value) => ScalarValue::Float64(value),
        Value::Text(value) => ScalarValue::Utf8(copy_text(&value, lease)?),
        Value::SharedText(value) => ScalarValue::Utf8(copy_text(value.as_str(), lease)?),
        Value::Binary(value) => ScalarValue::Binary(copy_bytes(&value, lease)?),
        Value::SharedBinary(value) => ScalarValue::Binary(copy_bytes(&value, lease)?),
        Value::Decimal(value, dtype) => ScalarValue::Decimal128 {
            value,
            precision: dtype.precision(),
            scale: u8::try_from(dtype.scale()).map_err(vortex_error)?,
        },
    })
}

fn copy_bytes(value: &[u8], lease: &mut MemoryLease) -> Result<Vec<u8>> {
    lease.resize(
        lease
            .bytes()
            .checked_add(u64::try_from(value.len()).map_err(vortex_error)?)
            .ok_or_else(|| failed("binary size overflow"))?,
    )?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(value.len()).map_err(vortex_error)?;
    if bytes.capacity() > value.len() {
        return Err(failed("retained binary exceeded reserved capacity"));
    }
    bytes.extend_from_slice(value);
    Ok(bytes)
}

impl OwnedStat {
    pub(super) fn value(&self) -> &StatValue {
        self.0.value()
    }

    pub(super) fn from_scalar(value: &ScalarValue, memory: &LiveMemoryPool) -> Result<Self> {
        if matches!(
            value,
            ScalarValue::Date32(_) | ScalarValue::TimestampMicros(_) | ScalarValue::Temporal(_)
        ) {
            return Err(failed(
                "legacy predicate requires primitive statistics scalar values",
            ));
        }
        let mut credit = memory.reserve(std::mem::size_of::<StatValue>() as u64)?;
        let value = owned_stat(borrowed(value)?, &mut credit)?;
        Ok(Self(Budgeted::new(value, credit)))
    }
}

pub(super) fn owned_stat(value: Value<'_>, lease: &mut MemoryLease) -> Result<StatValue> {
    Ok(match value {
        Value::Uuid(_) => return Err(failed("UUID values are outside primitive statistics")),
        Value::Null => StatValue::Null,
        Value::Bool(value) => StatValue::Boolean(value),
        Value::Int(value) => StatValue::Int64(value),
        Value::UInt(value) => StatValue::UInt64(value),
        Value::Float(value) => StatValue::Float64(value),
        Value::Text(value) => StatValue::Utf8(copy_text(value.as_ref(), lease)?),
        Value::SharedText(value) => StatValue::Utf8(copy_text(value.as_str(), lease)?),
        Value::Binary(_) | Value::SharedBinary(_) | Value::Decimal(..) => {
            return Err(failed(
                "legacy predicates and primitive literals do not admit binary or decimal values",
            ));
        }
    })
}

fn copy_text(value: &str, lease: &mut MemoryLease) -> Result<String> {
    let bytes = u64::try_from(value.len()).map_err(vortex_error)?;
    lease.resize(
        lease
            .bytes()
            .checked_add(bytes)
            .ok_or_else(|| failed("string size overflow"))?,
    )?;
    let mut text = String::new();
    text.try_reserve_exact(value.len()).map_err(vortex_error)?;
    if text.capacity() > value.len() {
        return Err(failed("retained string exceeded reserved capacity"));
    }
    text.push_str(value);
    Ok(text)
}
