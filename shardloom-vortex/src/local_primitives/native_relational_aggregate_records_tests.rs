//! Record and public schema metadata stay with surviving native buffer owners.

use super::*;
use crate::{
    local_primitives::logical_field_from_native_array, resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::{
    VortexSessionDefault as _,
    array::{arrays::Primitive, optimizer::ArrayOptimizer as _},
};

fn columns(context: &NativeExecutionContext<'_>) -> Result<ReservedVec<ArrayRef>> {
    let mut columns = ReservedVec::new(context.memory())?;
    for _ in 0..2 {
        columns.push(unsigned(2, context, |row| Ok(row as u64))?)?;
    }
    Ok(columns)
}

#[test]
fn filter_domain_carries_source_ordinals_through_spilled_measure_records() {
    use vortex::array::{
        IntoArray as _,
        arrays::{BoolArray, PrimitiveArray, StructArray},
        dtype::PType,
    };
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let dtype = DType::Primitive(PType::F64, Nullability::Nullable);
    let spec = aggregate::Spec {
        fields: vec![("p50".to_owned(), dtype.clone())],
        groups: std::sync::Arc::default(),
        group_names: std::sync::Arc::default(),
        measures: vec![aggregate::Measure {
            function: Function::Median,
            column: Some("value".into()),
            secondary_column: None,
            quantile_level: None,
            separator: None,
            filter_column: Some("keep".into()),
            selection: None,
            dtype,
            input_ptype: Some(PType::U64),
            decimal_source: None,
            decimal_output: None,
            distinct_fields: std::sync::Arc::default(),
        }],
    };
    for (flags, expected) in [
        ([None, None, None, None, None], vec![]),
        (
            [None, Some(true), Some(true), Some(true), None],
            vec![1_u64, 2],
        ),
        (
            [Some(true), Some(false), Some(true), Some(true), Some(true)],
            vec![0, 2, 4],
        ),
    ] {
        let keep = BoolArray::from_iter(flags).into_array();
        let values =
            PrimitiveArray::from_option_iter([Some(10_u64), Some(11), Some(12), None, Some(14)])
                .into_array();
        let fields = vec![
            ("value".to_owned(), values.dtype().clone()),
            ("keep".to_owned(), keep.dtype().clone()),
        ];
        let source = StructArray::from_fields(&[("value", values), ("keep", keep)])
            .unwrap()
            .into_array();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let layout = Layout::new(&spec, &fields, context)?;
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                let record = layout.ordered_value_record(&source, 0, 37, context)?;
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    if expected.len() < 3 {
                        assert_eq!(work.take_index_bytes, 0);
                        assert_eq!(work.local_selection_capacity_bytes, 0);
                    }
                }
                if expected.is_empty() {
                    assert!(record.is_none());
                    return Ok(());
                }
                let record = record.unwrap();
                for (name, offset) in [(ORDINAL, 37), (layout.values[0].name.as_str(), 10)] {
                    let column = logical_field_from_native_array(&record, name)?;
                    let numbers = column.as_opt::<Primitive>().unwrap();
                    let wanted = expected.iter().map(|row| row + offset).collect::<Vec<_>>();
                    assert_eq!(numbers.as_slice::<u64>(), wanted);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

fn filtered_strings() -> aggregate::Spec {
    use crate::relational_query::{VortexRelationalNullOrder, VortexRelationalOrderKey};
    use std::sync::Arc;
    let text = DType::Utf8(Nullability::Nullable);
    let measure = aggregate::Measure {
        function: Function::StringAgg,
        column: Some("text".into()),
        secondary_column: None,
        quantile_level: None,
        separator: Some(",".into()),
        filter_column: Some("keep".into()),
        selection: Some(aggregate::SelectionSpec {
            fields: vec![("text".into(), text.clone()), ("key".into(), u64_type())],
            names: vec!["key".into()],
            order: vec![VortexRelationalOrderKey {
                column: shardloom_core::ColumnRef::new("key").unwrap(),
                descending: false,
                nulls: Some(VortexRelationalNullOrder::Last),
            }],
        }),
        dtype: text.clone(),
        input_ptype: None,
        decimal_source: None,
        decimal_output: None,
        distinct_fields: Arc::default(),
    };
    aggregate::Spec {
        fields: vec![("result".into(), text)],
        groups: Arc::default(),
        group_names: Arc::default(),
        measures: vec![measure],
    }
}

#[test]
fn filter_domain_keeps_nullable_collection_keys_aligned_in_memory_and_in_spill_records() {
    use crate::local_primitives::native_relational_keys::Cell;
    use vortex::{
        array::{
            IntoArray as _,
            arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray},
        },
        buffer::ByteBuffer,
    };
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = filtered_strings();
    for (keep, words, expected, positions) in [
        (
            [None, Some(true), Some(true), Some(true), Some(false)],
            [Some("x"), Some("b"), Some("a"), None, Some("z")],
            "a,b",
            vec![1_u64, 2],
        ),
        (
            [Some(true), None, Some(true), Some(true), Some(true)],
            [Some("c"), Some("x"), Some("a"), None, Some("b")],
            "a,b,c",
            vec![0, 2, 4],
        ),
    ] {
        let input = StructArray::from_fields(&[
            (
                "text",
                VarBinViewArray::from_iter_nullable_str(words).into_array(),
            ),
            (
                "key",
                PrimitiveArray::from_iter([7_u64, 3, 2, 0, 3]).into_array(),
            ),
            ("keep", BoolArray::from_iter(keep).into_array()),
        ])
        .unwrap()
        .into_array();
        let fields = ["text", "key", "keep"]
            .into_iter()
            .map(|field| {
                (
                    field.to_owned(),
                    logical_field_from_native_array(&input, field)
                        .unwrap()
                        .dtype()
                        .clone(),
                )
            })
            .collect::<Vec<_>>();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut aggregate = aggregate::Aggregate::new(&spec, context.memory())?;
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                aggregate.consume(&input, context, 5)?;
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    if positions.len() == 2 {
                        assert_eq!(work.take_index_bytes, 0);
                        assert_eq!(work.local_selection_capacity_bytes, 0);
                    }
                }
                let mut seen = 0;
                aggregate.finish(context, 1, &mut |batch| {
                    let column =
                        keys(&logical_field_from_native_array(&batch, "result")?, context)?;
                    assert_eq!(
                        column.raw_cell(0)?,
                        Cell::Utf8(ByteBuffer::from(expected.as_bytes().to_vec()))
                    );
                    seen += batch.len();
                    Ok(())
                })?;
                assert_eq!(seen, 1);
                let layout = Layout::new(&spec, &fields, context)?;
                let stored = layout.collection_record(&input, 0, 41, context)?.unwrap();
                let ordinal = keys(&logical_field_from_native_array(&stored, ORDINAL)?, context)?;
                assert_eq!(stored.len(), positions.len());
                for (offset, position) in positions.iter().copied().enumerate() {
                    assert_eq!(
                        ordinal.raw_cell(offset)?,
                        Cell::NonnegativeInteger(position + 41)
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn aggregate_base_copies_keys_and_original_ordinals_without_indices() {
    use vortex::array::{
        IntoArray as _,
        arrays::{PrimitiveArray, StructArray},
        dtype::FieldNames,
        validity::Validity,
    };
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let fields = vec![("key".to_owned(), u64_type())];
            let spec = aggregate::Spec {
                fields: fields.clone(),
                groups: fields.clone().into(),
                group_names: vec!["key".into()].into(),
                measures: Vec::new(),
            };
            let layout = Layout::new(&spec, &fields, context)?;
            let keys = [9_u64, 2, 9, 3];
            let input = StructArray::new(
                FieldNames::from(["key"]),
                vec![PrimitiveArray::from_iter(keys).into_array()],
                keys.len(),
                Validity::NonNullable,
            )
            .into_array();
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            let base = layout.base(&input, 17, context)?;
            #[cfg(debug_assertions)]
            assert_eq!(observation.finish().take_index_bytes, 0);
            drop(input);
            for (field, expected) in [
                (layout.group_names[0].as_str(), keys),
                (ORDINAL, [17, 18, 19, 20]),
            ] {
                let column = logical_field_from_native_array(&base, field)?;
                assert_eq!(
                    column.as_opt::<Primitive>().unwrap().as_slice::<u64>(),
                    expected
                );
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_aggregate_record_metadata_follows_required_ordinal_without_copying_payload() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let name = "x".repeat(4096);
    let fields = vec![(name, u64_type()), (ORDINAL.into(), u64_type())];
    let schema_memory = LiveMemoryPool::new(32 << 20).unwrap();
    let metadata = native_payload::metadata_bytes(
        &DType::struct_(fields.clone(), Nullability::NonNullable),
        &schema_memory,
    )
    .unwrap();
    let array = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let columns = columns(context)?;
            let original = columns.values[1]
                .as_opt::<Primitive>()
                .unwrap()
                .to_buffer::<u64>()
                .as_ptr();
            let before = memory.snapshot().reserved_bytes;
            let array = structure(&fields, columns, 2, context)?;
            let ordinal = logical_field_from_native_array(&array, ORDINAL)?;
            assert_eq!(
                ordinal
                    .as_opt::<Primitive>()
                    .unwrap()
                    .to_buffer::<u64>()
                    .as_ptr(),
                original
            );
            assert_eq!(memory.snapshot().reserved_bytes - before, metadata);
            Ok(array)
        })
        .unwrap();
    drop(session);
    let ordinal = logical_field_from_native_array(&array, ORDINAL).unwrap();
    let slice = ordinal
        .slice(1..2)
        .unwrap()
        .optimize_ctx(&vortex::session::VortexSession::default())
        .unwrap();
    drop((array, ordinal));
    assert!(memory.snapshot().reserved_bytes >= metadata);
    assert_eq!(slice.as_opt::<Primitive>().unwrap().as_slice::<u64>(), &[1]);
    drop(slice);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_aggregate_public_metadata_follows_selected_child_and_denies_before_parent_allocation() {
    let fields = vec![("x".repeat(4096), u64_type()), ("y".into(), u64_type())];
    let schema_memory = LiveMemoryPool::new(32 << 20).unwrap();
    let metadata = native_payload::metadata_bytes(
        &DType::struct_(fields.clone(), Nullability::NonNullable),
        &schema_memory,
    )
    .unwrap();
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let array = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            delivered(&fields, columns(context)?, 2, context)
        })
        .unwrap();
    drop(session);
    let child = logical_field_from_native_array(&array, "y").unwrap();
    let clone = child
        .slice(0..1)
        .unwrap()
        .optimize_ctx(&vortex::session::VortexSession::default())
        .unwrap();
    drop((array, child));
    assert!(memory.snapshot().reserved_bytes >= metadata);
    assert_eq!(clone.as_opt::<Primitive>().unwrap().as_slice::<u64>(), &[0]);
    drop(clone);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let denied = ResidentVortexSession::new(4096, 1).unwrap();
    let error = denied
        .with_native_execution_context(&CancellationToken::default(), |context| {
            delivered(&fields, columns(context)?, 2, context)
        })
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("reservation denied"), "{error}");
    assert_eq!(denied.memory().snapshot().reserved_bytes, 0);
}
