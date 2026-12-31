//! Explicit union-by-name schema alignment. No value casts or schema guessing.

use super::{Result, failed};
use crate::universal_format_io::owned_batch::OwnedBatch;
use arrow_array::{ArrayRef, RecordBatch, StringArray, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use std::sync::Arc;

#[cfg(test)]
#[path = "generic_schema_tests.rs"]
mod tests;

/// One logical schema per open reader, including across physical files and
/// decoder windows. A partial coverage read must use its own narrower target.
#[derive(Default)]
pub(in crate::universal_format_io::demanded) struct Binding(Option<Projected>);

#[derive(Clone)]
pub(in crate::universal_format_io::demanded) struct Projected {
    pub(in crate::universal_format_io::demanded) schema: SchemaRef,
    credit: Option<Arc<MemoryLease>>,
}

impl Binding {
    pub(in crate::universal_format_io::demanded) fn target(
        &mut self,
        prepared: &super::PreparedColumnarSource,
        projection: &[usize],
        memory: &LiveMemoryPool,
    ) -> Result<Projected> {
        let complete = projection == prepared.projection;
        if complete && let Some(held) = &self.0 {
            return Ok(held.clone());
        }
        let (schema, credit) = project(&prepared.source.schema(), projection, memory)?;
        let projected = Projected { schema, credit };
        if complete {
            self.0 = Some(projected.clone());
        }
        Ok(projected)
    }

    pub(super) fn active(&self) -> Result<&Projected> {
        self.0
            .as_ref()
            .ok_or_else(|| failed("active reader has no bound schema"))
    }
}

impl Projected {
    pub(super) fn retain(&self, batch: OwnedBatch) -> OwnedBatch {
        match &self.credit {
            Some(credit) => batch.retain(credit.clone()),
            None => batch,
        }
    }
}

/// A projected or retained schema can own arbitrary user metadata in
/// addition to the individual fields. Count both strings and map storage.
pub(in crate::universal_format_io::demanded) fn metadata_bytes(source: &SchemaRef) -> Result<u64> {
    let capacity = mul(source.metadata().len() as u64, 128)?;
    source
        .metadata()
        .iter()
        .try_fold(capacity, |sum, (key, value)| {
            add(sum, mul(add(key.len() as u64, value.len() as u64)?, 2)?)
        })
}

/// Projection shares fields and immutable metadata. Charge the reference
/// table and the retained map for as long as the projection may own them.
/// Complete projections can reuse the already admitted source schema.
pub(super) fn project(
    source: &SchemaRef,
    indices: &[usize],
    memory: &LiveMemoryPool,
) -> Result<(SchemaRef, Option<Arc<MemoryLease>>)> {
    if indices.len() == source.fields().len() && indices.iter().copied().eq(0..indices.len()) {
        return Ok((Arc::clone(source), None));
    }
    let capacity = add(
        add(8192, mul(indices.len() as u64, 32)?)?,
        metadata_bytes(source)?,
    )?;
    let credit = memory.reserve(capacity)?;
    let projected = Arc::new(source.project(indices).map_err(failed)?);
    Ok((projected, Some(Arc::new(credit))))
}

pub(super) fn with_partitions(
    schema: &SchemaRef,
    partitions: &[(String, Option<String>)],
) -> Result<SchemaRef> {
    let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
    let mut names = std::collections::BTreeSet::new();
    if fields
        .iter()
        .any(|field| field.name().is_empty() || !names.insert(field.name()))
    {
        return Err(failed("source fields must be nonempty and unique"));
    }
    for (name, _) in partitions {
        if fields.iter().any(|field| field.name() == name) {
            return Err(failed(
                "Hive partition key collides with a stored source column",
            ));
        }
        fields.push(Arc::new(Field::new(name, DataType::Utf8, true)));
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

pub(super) fn merge(held: Option<&SchemaRef>, next: &SchemaRef, union: bool) -> Result<SchemaRef> {
    let Some(held) = held else {
        return Ok(Arc::clone(next));
    };
    if held.metadata() != next.metadata() {
        return Err(failed("dataset files have incompatible schema metadata"));
    }
    if !union {
        if held.fields() != next.fields() {
            return Err(failed(
                "source directory files have incompatible schemas; an explicit union_by_name manifest is required for additive evolution",
            ));
        }
        return Ok(Arc::clone(held));
    }
    let mut fields = Vec::new();
    fields
        .try_reserve_exact(
            held.fields()
                .len()
                .checked_add(next.fields().len())
                .ok_or_else(|| failed("schema width overflow"))?,
        )
        .map_err(failed)?;
    for field in held.fields() {
        let right = next
            .fields()
            .iter()
            .find(|right| right.name() == field.name());
        if let Some(right) = right
            && (field.data_type() != right.data_type() || field.metadata() != right.metadata())
        {
            return Err(failed(format!(
                "union_by_name cannot change the type or metadata of '{}'",
                field.name()
            )));
        }
        let nullable = field.is_nullable() || right.is_none_or(|right| right.is_nullable());
        fields.push(Arc::new(field.as_ref().clone().with_nullable(nullable)));
    }
    for field in next.fields() {
        if !held.fields().iter().any(|left| left.name() == field.name()) {
            fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
        }
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        held.metadata().clone(),
    )))
}

pub(in crate::universal_format_io::demanded) fn local_projection(
    local: &SchemaRef,
    complete: &SchemaRef,
    requested: &[usize],
) -> Vec<usize> {
    // Bound source demand is in logical order. A matching physical prefix
    // needs no repeated name search, even with appended partition fields.
    if requested.windows(2).all(|w| w[0] < w[1])
        && requested.iter().all(|&i| {
            local
                .fields()
                .get(i)
                .is_some_and(|f| f.name() == complete.field(i).name())
        })
        && !requested.is_empty()
    {
        return requested.to_vec();
    }
    // Union-by-name can reorder fields or omit them entirely. Preserve local
    // decoder order and emit each physical root once.
    let names = requested
        .iter()
        .map(|&i| complete.field(i).name().as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let mut columns = local
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, field)| names.contains(field.name().as_str()).then_some(i))
        .collect::<Vec<_>>();
    // A missing-only/partition-only request still consumes real row cardinality.
    // Keep one physical column as a carrier; it is discarded by alignment.
    if columns.is_empty() && !local.fields().is_empty() {
        columns.push(0);
    }
    columns
}

/// An ordinary Arrow child can outlive the batch. Private inputs instead keep
/// the batch envelope through validated native intake. Only the Parquet reader
/// has permission to supply encoded text for a plain schema field.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::universal_format_io::demanded) enum Handoff {
    Arrow,
    CreditedArrow,
    /// The reader owns both Arrow buffers and array wrappers.
    OwnedArrow,
    PrivateParquet,
    PrivateRanges,
    /// Decoder payload leases already follow every individual buffer.
    PrivateLeased(super::decoder::ExactPayload),
}

fn accepts_encoded_utf8_representation(
    handoff: Handoff,
    actual: &DataType,
    expected: &DataType,
) -> bool {
    if handoff != Handoff::PrivateParquet {
        return false;
    }
    match (actual, expected) {
        (DataType::Dictionary(key, val), DataType::Utf8 | DataType::Utf8View) => {
            matches!(key.as_ref(), DataType::Int32) && matches!(val.as_ref(), DataType::Utf8)
        }
        (DataType::Dictionary(key, val), DataType::LargeUtf8) => {
            matches!(key.as_ref(), DataType::Int32) && matches!(val.as_ref(), DataType::LargeUtf8)
        }
        _ => false,
    }
}

impl Handoff {
    fn credits_buffers(self) -> bool {
        matches!(
            self,
            Self::CreditedArrow | Self::PrivateRanges | Self::OwnedArrow | Self::PrivateLeased(_)
        )
    }
}

fn deliver_aligned(
    input: OwnedBatch,
    target: SchemaRef,
    memory: &LiveMemoryPool,
    handoff: Handoff,
) -> Result<OwnedBatch> {
    let (batch, owner) = input.into_parts();
    let batch = if Arc::ptr_eq(batch.schema_ref(), &target) {
        batch
    } else {
        batch.with_schema(target).map_err(failed)?
    };
    if handoff == Handoff::OwnedArrow {
        return Ok(OwnedBatch::with_owner(
            batch,
            owner.ok_or_else(|| failed("owned Arrow batch has no allocation owner"))?,
        ));
    }
    let credited = if handoff.credits_buffers() {
        batch
            .columns()
            .iter()
            .try_fold(0, |total, c| add(total, c.get_buffer_memory_size() as u64))?
    } else {
        0
    };
    let retained = retained_bytes(&batch, credited)?;
    deliver(batch, owner, memory.reserve(retained)?, handoff)
}

pub(in crate::universal_format_io::demanded) fn align(
    input: OwnedBatch,
    target: SchemaRef,
    partitions: &[(String, Option<String>)],
    memory: &LiveMemoryPool,
    handoff: Handoff,
) -> Result<OwnedBatch> {
    // The reader has already checked row counts, nullability and physical
    // types. Partition values take precedence over same-named physical fields.
    if partitions.is_empty() && input.schema_ref() == &target {
        return deliver_aligned(input, target, memory, handoff);
    }
    let credited_input = handoff.credits_buffers();
    let batch = &*input;
    let rows = batch.num_rows();
    let source_schema = batch.schema();
    let mut capacity = if credited_input {
        0
    } else {
        batch.get_array_memory_size() as u64
    };
    let mut credited_buffers = 0_u64;
    for field in target.fields() {
        capacity = add(capacity, 4096)?;
        if let Some((_, value)) = partitions.iter().find(|(name, _)| name == field.name()) {
            let width = add(value.as_ref().map_or(0, |v| v.len() as u64), 16)?;
            capacity = add(capacity, mul(width, rows as u64)?)?;
        } else if source_schema.index_of(field.name()).is_err() {
            capacity = add(capacity, null_capacity(field.data_type(), rows as u64)?)?;
        }
    }
    let mut credit = memory.reserve(add(capacity, 8192)?)?;
    let mut columns: Vec<ArrayRef> = Vec::new();
    columns
        .try_reserve_exact(target.fields().len())
        .map_err(failed)?;
    let mut aligned_fields: Option<Vec<arrow_schema::FieldRef>> = None;
    for (field_idx, field) in target.fields().iter().enumerate() {
        let column = if let Some((_, value)) =
            partitions.iter().find(|(name, _)| name == field.name())
        {
            Arc::new(StringArray::from_iter(std::iter::repeat_n(
                value.as_deref(),
                rows,
            ))) as ArrayRef
        } else if let Ok(index) = source_schema.index_of(field.name()) {
            let column = batch.column(index);
            if column.data_type() != field.data_type() {
                if !accepts_encoded_utf8_representation(
                    handoff,
                    column.data_type(),
                    field.data_type(),
                ) {
                    return Err(failed(
                        "decoded field type changed after source schema admission",
                    ));
                }
                let fields_vec =
                    aligned_fields.get_or_insert_with(|| target.fields().iter().cloned().collect());
                fields_vec[field_idx] = Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(column.data_type().clone()),
                );
            }
            if credited_input {
                credited_buffers = add(credited_buffers, column.get_buffer_memory_size() as u64)?;
            }
            Arc::clone(column)
        } else {
            if !field.is_nullable() {
                return Err(failed("missing source field was not admitted as nullable"));
            }
            new_null_array(field.data_type(), rows)
        };
        columns.push(column);
    }
    let output_schema = match aligned_fields {
        Some(fields_vec) => Arc::new(Schema::new_with_metadata(
            fields_vec,
            target.metadata().clone(),
        )),
        None => target,
    };
    let output = RecordBatch::try_new_with_options(
        output_schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(failed)?;
    credit.resize(retained_bytes(&output, credited_buffers)?)?;
    let (batch, owner) = input.into_parts();
    drop(batch);
    deliver(output, owner, credit, handoff)
}

fn retained_bytes(output: &RecordBatch, credited_buffers: u64) -> Result<u64> {
    (output.get_array_memory_size() as u64)
        .checked_sub(credited_buffers)
        .ok_or_else(|| failed("credited source buffers exceed aligned output ownership"))
}

// Private native intake keeps a lease in its batch envelope. A detached Arrow
// child must retain a buffer owner even after that envelope has been dropped.
fn deliver(
    output: RecordBatch,
    input_owner: crate::universal_format_io::owned_batch::Owner,
    credit: MemoryLease,
    handoff: Handoff,
) -> Result<OwnedBatch> {
    let output = if matches!(
        handoff,
        Handoff::PrivateParquet | Handoff::PrivateRanges | Handoff::PrivateLeased(_)
    ) {
        OwnedBatch::with_owner(output, Arc::new(credit))
    } else {
        crate::universal_format_io::text_stream::credited_batch(output, credit)?
    };
    Ok(if let Some(owner) = input_owner {
        output.retain(owner)
    } else {
        output
    })
}

fn null_capacity(root: &DataType, initial_rows: u64) -> Result<u64> {
    let mut total = 0_u64;
    let mut stack = vec![(root, initial_rows)];
    while let Some((dtype, rows)) = stack.pop() {
        let base = add(
            mul(
                rows.checked_add(1)
                    .ok_or_else(|| failed("null row count overflow"))?,
                16,
            )?,
            1024,
        )?;
        let extra = match dtype {
            DataType::Struct(fields) => {
                stack.extend(fields.iter().map(|field| (field.data_type(), rows)));
                0
            }
            DataType::FixedSizeList(field, width) => {
                stack.push((
                    field.data_type(),
                    mul(rows, u64::try_from(*width).map_err(failed)?)?,
                ));
                0
            }
            DataType::FixedSizeBinary(width) => mul(rows, u64::try_from(*width).map_err(failed)?)?,
            DataType::Dictionary(key, _) => {
                stack.push((key, rows));
                0
            }
            _ => mul(rows, dtype.primitive_width().unwrap_or(16) as u64)?,
        };
        total = add(total, add(base, extra)?)?;
    }
    Ok(total)
}

pub(super) fn physical_leaves(root: &DataType) -> usize {
    let mut count = 0_usize;
    let mut stack = vec![root];
    while let Some(dtype) = stack.pop() {
        match dtype {
            DataType::Struct(fields) => {
                stack.extend(fields.iter().map(|field| field.data_type()));
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _) => stack.push(field.data_type()),
            _ => count += 1,
        }
    }
    count
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| failed("dataset batch capacity overflow"))
}
fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| failed("dataset batch capacity overflow"))
}
