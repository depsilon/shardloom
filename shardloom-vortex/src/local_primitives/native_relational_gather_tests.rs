//! Exercise ownership and validation at the shared retained-table boundary.

use super::*;
use crate::{
    local_primitives::native_relational_batch::Batch, resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    arrays::{
        DictArray, Primitive, StructArray, VarBinViewArray, primitive::PrimitiveArrayExt as _,
    },
    dtype::{FieldNames, Nullability, PType},
    validity::Validity,
};

fn push(table: &mut Table, column: ArrayRef, context: &NativeExecutionContext<'_>) -> Result<()> {
    let len = column.len();
    let record = StructArray::new(
        FieldNames::from(["value"]),
        vec![column],
        len,
        Validity::NonNullable,
    )
    .into_array();
    table.push(Batch::new(record, &[], context)?)?;
    Ok(())
}

fn address(column: &ArrayRef) -> *const u8 {
    column
        .as_opt::<Primitive>()
        .unwrap()
        .buffer_handle()
        .as_host()
        .as_ptr()
}

#[test]
fn complete_source_range_reuses_only_a_whole_credited_integer_allocation() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let (capacity, output) = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
            let before = memory.snapshot().reserved_bytes;
            let source = result_batch::build_column(
                &dtype,
                1024,
                &context.native_session().host_allocator(),
                |row| Ok(result_batch::Value::UInt(row as u64)),
            )?;
            let capacity = memory.snapshot().reserved_bytes - before;
            let original = address(&source);
            push(&mut table, source, context)?;
            push(
                &mut table,
                PrimitiveArray::from_iter(1024u64..1028).into_array(),
                context,
            )?;
            let output = table
                .source_range(0..1024)?
                .column("value", &dtype, context)?;
            assert_eq!(address(&output), original);

            let partial = table.source_range(0..2)?.column("value", &dtype, context)?;
            assert_ne!(address(&partial), original);
            let crossing = table
                .source_range(1023..1027)?
                .column("value", &dtype, context)?;
            assert_eq!(
                crossing.as_opt::<Primitive>().unwrap().as_slice::<u64>(),
                &[1023, 1024, 1025, 1026]
            );
            let from_second = table
                .source_range(1025..1028)?
                .column("value", &dtype, context)?;
            assert_eq!(
                from_second.as_opt::<Primitive>().unwrap().as_slice::<u64>(),
                &[1025, 1026, 1027]
            );

            assert!(table.source_range(0..0).is_err());
            assert!(table.source_range(1024..usize::MAX).is_err());
            assert!(table.source_range(1028..1029).is_err());
            Ok((capacity, output))
        })
        .unwrap();
    drop(session);
    assert!(capacity >= 8192);
    assert_eq!(memory.snapshot().reserved_bytes, capacity);
    let alias = output.slice(5..7).unwrap();
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, capacity);
    drop(alias);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn all_contiguous_ranges_match_original_dictionary_and_nested_values() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut text = Table::new(context.memory())?;
            let mut nested = Table::new(context.memory())?;
            let mut execution = context.native_session().create_execution_ctx();
            let mut expected = Vec::new();
            // Different dictionaries and offsets in each batch; the short
            // interior batches rule out any constant-stride assumption.
            for (part, codes) in [&[1_u8, 0, 2][..], &[], &[0], &[1, 0, 1, 2], &[2, 1]]
                .into_iter()
                .enumerate()
            {
                let mut domain = [
                    Some("東京\0"),
                    Some("long text beyond an inline view"),
                    None,
                ];
                if part % 2 != 0 {
                    domain.swap(0, 1);
                }
                let dictionary = DictArray::try_new(
                    PrimitiveArray::from_iter(codes.iter().copied()).into_array(),
                    VarBinViewArray::from_iter_nullable_str(domain).into_array(),
                )
                .unwrap()
                .into_array();
                let record = StructArray::new(
                    FieldNames::from(["name"]),
                    vec![dictionary.clone()],
                    codes.len(),
                    Validity::from_iter((0..codes.len()).map(|row| (part + row) % 3 != 1)),
                )
                .into_array();
                for row in 0..codes.len() {
                    expected.push([
                        dictionary.execute_scalar(row, &mut execution).unwrap(),
                        record.execute_scalar(row, &mut execution).unwrap(),
                    ]);
                }
                push(&mut text, dictionary, context)?;
                push(&mut nested, record, context)?;
            }
            for (field, table) in [&text, &nested].into_iter().enumerate() {
                let dtype = expected[0][field].dtype();
                for start in 0..expected.len() {
                    for end in start + 1..=expected.len() {
                        let column = table
                            .source_range(start..end)?
                            .column("value", dtype, context)?;
                        assert_eq!(column.len(), end - start);
                        assert_eq!(column.dtype(), dtype);
                        for (row, values) in expected[start..end].iter().enumerate() {
                            assert_eq!(
                                column.execute_scalar(row, &mut execution).unwrap(),
                                values[field],
                                "field {field} in {start}..{end} at {row}"
                            );
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_range_validates_only_selected_floats_and_never_reorders_explicit_indices() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            let dtype = DType::Primitive(PType::F64, Nullability::NonNullable);
            for part in [&[f64::NAN, 2.0, 3.0][..], &[4.0], &[5.0, f64::INFINITY]] {
                push(
                    &mut table,
                    PrimitiveArray::from_iter(part.iter().copied()).into_array(),
                    context,
                )?;
            }
            let before = memory.snapshot().reserved_bytes;
            let selected = table.source_range(1..5)?.column("value", &dtype, context)?;
            assert_eq!(
                selected.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                &[2.0, 3.0, 4.0, 5.0]
            );
            drop(selected);
            for range in [0..3, 1..6, 4..6] {
                let error = table
                    .source_range(range)?
                    .column("value", &dtype, context)
                    .unwrap_err();
                assert!(
                    error.to_string().contains("finite declared dtype"),
                    "{error}"
                );
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            // These batches come from a larger, disordered permutation.
            // The exact consecutive middle can use a range across segments.
            for positions in [Rows::Positions(&[1, 2, 3, 4]), Rows::Compact(&[1, 2, 3, 4])] {
                let ordered = table.gather_ordered(positions, context)?;
                assert!(ordered.indices().is_none());
                let selected = ordered.column("value", &dtype, context)?;
                assert_eq!(
                    selected.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                    &[2.0, 3.0, 4.0, 5.0]
                );
            }
            for (positions, expected) in [
                ([1, 3, 2, 4], [2.0, 4.0, 3.0, 5.0]),
                ([1, 2, 2, 4], [2.0, 3.0, 3.0, 5.0]),
            ] {
                let ordered = table.gather_ordered(Rows::Positions(&positions), context)?;
                assert!(ordered.indices().is_some());
                let selected = ordered.column("value", &dtype, context)?;
                assert_eq!(
                    selected.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                    &expected
                );
            }
            assert!(
                table
                    .gather(&[Some(1), None, Some(3)], true, context)?
                    .indices()
                    .is_some()
            );
            assert!(
                table
                    .gather(&[Some(1), Some(2)], false, context)?
                    .indices()
                    .is_none()
            );
            let explicit = table
                .gather(&[Some(3), Some(1), Some(3), Some(4)], false, context)?
                .column("value", &dtype, context)?;
            assert_eq!(
                explicit.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                &[4.0, 2.0, 4.0, 5.0]
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
