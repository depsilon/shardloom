//! Resolve logical key and payload names against the admitted physical
//! schema, including keys hidden from the result and synthesized values.
//! Physical fields and their decoded representation must both be safe.

use super::{ColumnSlot, EarlyFilterPlan, InputColumns};
use arrow_schema::DataType;
use shardloom_core::FloatPolicy;
use std::collections::BTreeSet;
use vortex::array::dtype::{DType, Nullability, PType};

fn is_infallible_arrow_key(field: &arrow_schema::Field) -> bool {
    field.metadata().is_empty()
        && matches!(
            field.data_type(),
            DataType::Boolean
                | DataType::Date32
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        )
        || (field.metadata().is_empty()
            && matches!(
                field.data_type(),
                DataType::Dictionary(key, val)
                    if matches!(key.as_ref(), DataType::Int32)
                        && matches!(val.as_ref(), DataType::Utf8 | DataType::LargeUtf8)
            ))
}

fn is_infallible_payload_field(field: &arrow_schema::Field, float_policy: FloatPolicy) -> bool {
    if !field.metadata().is_empty()
        || !crate::native_payload_schema::arrow_field_metadata_admitted(field)
    {
        return false;
    }
    match field.data_type() {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => true,
        DataType::Dictionary(key, val)
            if matches!(key.as_ref(), DataType::Int32)
                && matches!(val.as_ref(), DataType::Utf8 | DataType::LargeUtf8) =>
        {
            true
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            float_policy == FloatPolicy::Extended
        }
        _ => false,
    }
}

fn missing_null_vortex_dtype(dtype: &DataType) -> Option<DType> {
    let n = Nullability::Nullable;
    Some(match dtype {
        DataType::Boolean => DType::Bool(n),
        DataType::Int8 => DType::Primitive(PType::I8, n),
        DataType::Int16 => DType::Primitive(PType::I16, n),
        DataType::Int32 => DType::Primitive(PType::I32, n),
        DataType::Int64 => DType::Primitive(PType::I64, n),
        DataType::UInt8 => DType::Primitive(PType::U8, n),
        DataType::UInt16 => DType::Primitive(PType::U16, n),
        DataType::UInt32 => DType::Primitive(PType::U32, n),
        DataType::UInt64 => DType::Primitive(PType::U64, n),
        DataType::Float16 => DType::Primitive(PType::F16, n),
        DataType::Float32 => DType::Primitive(PType::F32, n),
        DataType::Float64 => DType::Primitive(PType::F64, n),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DType::Utf8(n),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => DType::Binary(n),
        _ => return None,
    })
}

impl InputColumns<'_> {
    fn fields(
        &self,
        index: usize,
        logical: &arrow_schema::Field,
    ) -> Option<(&arrow_schema::Field, &arrow_schema::Field)> {
        let physical = self.physical.fields().get(index)?;
        let decoded = self.decoded.fields().get(index)?;
        (decoded.name() == physical.name()
            && decoded.is_nullable() == physical.is_nullable()
            && physical.data_type() == logical.data_type()
            && physical.is_nullable() == logical.is_nullable())
        .then_some((physical, decoded))
    }

    pub(super) fn bind(
        &self,
        names: &BTreeSet<&str>,
        mandatory_predicate_evaluated: bool,
        float_policy: FloatPolicy,
    ) -> Option<EarlyFilterPlan> {
        enum RawSlot {
            KeyPhys(usize),
            PayloadPhys(usize),
            PartitionValue(Option<String>),
            MissingNull(DType),
        }

        if self.decoded.fields().len() != self.physical.fields().len() {
            return None;
        }
        let logical_schema = self.logical;
        let physical_schema = self.physical;
        // Wrapped collections can evaluate predicates over virtual/missing columns;
        // require every active Stage-1 key column to exist physically with matching
        // logical type/nullability on this file.
        let mut key_phys_set = BTreeSet::new();
        for name in names {
            let Ok(logical_field) = logical_schema.field_with_name(name) else {
                return None;
            };
            let Ok(phys_idx) = physical_schema.index_of(name) else {
                return None;
            };
            let (physical_field, decode_field) = self.fields(phys_idx, logical_field)?;
            if !is_infallible_arrow_key(physical_field) || !is_infallible_arrow_key(decode_field) {
                return None;
            }
            key_phys_set.insert(phys_idx);
        }

        let mut payload_phys_set = BTreeSet::new();
        let mut raw_slots = Vec::with_capacity(self.projection.len());
        let mut projected_names = Vec::with_capacity(self.projection.len());
        let mut retained_count = 0;

        for &col_idx in self.projection {
            let logical_field = logical_schema.field(col_idx);
            let name = logical_field.name();
            if names.contains(name.as_str()) {
                let phys_idx = physical_schema.index_of(name).ok()?;
                raw_slots.push(RawSlot::KeyPhys(phys_idx));
                retained_count += 1;
            } else if let Ok(phys_idx) = physical_schema.index_of(name) {
                let (physical_field, decode_field) = self.fields(phys_idx, logical_field)?;
                if !is_infallible_payload_field(physical_field, float_policy)
                    || !is_infallible_payload_field(decode_field, float_policy)
                {
                    return None;
                }
                payload_phys_set.insert(phys_idx);
                raw_slots.push(RawSlot::PayloadPhys(phys_idx));
            } else if let Some((_, value)) = self.partitions.iter().find(|(part, _)| part == name) {
                raw_slots.push(RawSlot::PartitionValue(value.clone()));
            } else {
                if !logical_field.is_nullable() {
                    return None;
                }
                let null_dtype = missing_null_vortex_dtype(logical_field.data_type())?;
                raw_slots.push(RawSlot::MissingNull(null_dtype));
            }
            projected_names.push(name.clone());
        }

        let key_indices: Vec<usize> = key_phys_set.into_iter().collect();
        let payload_indices: Vec<usize> = payload_phys_set.into_iter().collect();
        if key_indices.is_empty() || payload_indices.is_empty() {
            return None;
        }
        // Runtime predicates can use a key which no consumer returns.
        let mut retained_keys = Vec::with_capacity(retained_count);
        let slots = raw_slots
            .into_iter()
            .map(|slot| match slot {
                RawSlot::KeyPhys(phys_idx) => {
                    let position = retained_keys.len();
                    retained_keys.push(
                        key_indices
                            .binary_search(&phys_idx)
                            .expect("key phys_idx must exist"),
                    );
                    ColumnSlot::Key(position)
                }
                RawSlot::PayloadPhys(phys_idx) => ColumnSlot::Payload(
                    payload_indices
                        .binary_search(&phys_idx)
                        .expect("payload phys_idx must exist"),
                ),
                RawSlot::PartitionValue(value) => ColumnSlot::PartitionValue(value),
                RawSlot::MissingNull(dtype) => ColumnSlot::MissingNull(dtype),
            })
            .collect();

        Some(EarlyFilterPlan {
            key_indices,
            payload_indices,
            retained_keys,
            slots,
            projected_names,
            mandatory_predicate_evaluated,
        })
    }
}
