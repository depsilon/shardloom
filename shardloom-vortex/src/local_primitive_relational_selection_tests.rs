use super::*;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_batch::index_array;
use crate::local_primitives::{
    native_local_selection::project_selected_batch, native_relational_order::Rows,
};

fn select_batch(
    input: &ArrayRef,
    fields: &[(String, DType)],
    rows: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    project_selected_batch(input, fields, Rows::Positions(rows), context)
}

#[test]
#[cfg(debug_assertions)]
fn compact_local_selection_typed_filter_uses_no_ordinal_storage_for_uniform_masks() {
    use crate::local_primitives::{
        logical_field_from_native_array,
        native_relational_expression::{Expression, Kind, keys},
        native_relational_keys::Cell,
        native_relational_observation,
    };
    use vortex::array::arrays::BoolArray;

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let extent = 8192;
    let flag = || {
        Expression::new(
            DType::Bool(Nullability::NonNullable),
            Kind::Column("keep".into()),
        )
    };
    let negated = Expression::new(
        DType::Bool(Nullability::NonNullable),
        Kind::Unary(shardloom_core::UnaryOp::Not, Box::new(flag())),
    );
    assert!(negated.filter_recipe().is_some());
    assert!(flag().filter_recipe().is_none());
    let column = PrimitiveArray::from_option_iter(
        (0..extent)
            .map(|row: usize| (!row.is_multiple_of(11)).then(|| u64::try_from(row).unwrap())),
    )
    .into_array();
    let schema = [("n".to_owned(), column.dtype().clone())];
    let values = StructArray::from_fields(&[("n", column)])
        .unwrap()
        .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (predicate, invert) in [(flag(), false), (negated, true)] {
                for step in [0, 1, 2] {
                    let keep = BoolArray::from_iter(
                        (0..extent).map(|i| (step > 0 && i.is_multiple_of(step)) != invert),
                    )
                    .into_array();
                    let input = StructArray::from_fields(&[
                        ("keep", keep),
                        ("n", logical_field_from_native_array(&values, "n")?),
                    ])
                    .unwrap()
                    .into_array();
                    let observation = native_relational_observation::Session::start();
                    let mut rows = 0;
                    super::super::transform::apply_filter(
                        &predicate,
                        &schema,
                        &input,
                        context,
                        &mut |batch| {
                            assert_eq!(batch.dtype(), values.dtype());
                            let selected =
                                keys(&logical_field_from_native_array(&batch, "n")?, context)?;
                            for offset in 0..batch.len() {
                                let source = (rows + offset) * step;
                                let value = if source.is_multiple_of(11) {
                                    Cell::Null
                                } else {
                                    Cell::NonnegativeInteger(source as u64)
                                };
                                assert_eq!(selected.raw_cell(offset)?, value);
                            }
                            rows += batch.len();
                            Ok(())
                        },
                    )?;
                    let counts = observation.finish();
                    let expected = extent.checked_div(step).unwrap_or(0);
                    assert_eq!(rows, expected);
                    // The alternating control needs both the local owner and a U16 take.
                    let bytes = if step == 2 { (2 * expected) as u64 } else { 0 };
                    // Both the stored Boolean and the compiled NOT now know
                    // the exact number of true bits before the first gap.
                    assert_eq!(counts.local_selection_capacity_bytes, bytes);
                    assert_eq!(counts.take_index_bytes, bytes);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn set_alignment_owns_cast_values_without_an_identity_index() {
    use crate::local_primitives::{logical_field_from_native_array, native_relational_observation};

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let source = [
        (
            "entity".to_owned(),
            DType::Primitive(PType::U64, Nullability::Nullable),
        ),
        (
            "amount".to_owned(),
            DType::Primitive(PType::U32, Nullability::NonNullable),
        ),
    ];
    let target = [
        ("id".to_owned(), source[0].1.clone()),
        (
            "value".to_owned(),
            DType::Primitive(PType::U64, Nullability::Nullable),
        ),
    ];
    let out = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let input = keyed(&[Some(42), None, Some(1)], &[u32::MAX, 0, 14]);
            let obs = native_relational_observation::Session::start();
            let output = cast_batch(&input, &source, &target, context)?;
            assert_eq!(obs.finish().take_index_bytes, 0);
            assert_eq!(output.len(), input.len());
            assert_eq!(
                cast_batch(&input.slice(0..0).unwrap(), &source, &target, context)?.len(),
                0
            );
            let explicit = native_relational_observation::Session::start();
            let indices = index_array(3, false, context, |i| Ok(Some([1, 1, 0][i])))?;
            let gathered = crate::local_primitives::native_relational_batch::take_column(
                &logical_field_from_native_array(&input, "entity")?,
                &indices,
                &source[0].1,
                context,
            )?;
            assert_eq!(explicit.finish().take_index_bytes, 3 * 8);
            let mut exec = context.native_session().create_execution_ctx();
            assert!(gathered.execute_scalar(0, &mut exec).unwrap().is_null());
            assert!(gathered.execute_scalar(1, &mut exec).unwrap().is_null());
            assert_eq!(
                gathered
                    .execute_scalar(2, &mut exec)
                    .unwrap()
                    .as_primitive()
                    .as_::<u64>(),
                Some(42)
            );
            Ok(output)
        })
        .unwrap();
    drop(session);
    let native = VortexSession::default();
    let mut exec = native.create_execution_ctx();
    for ((name, dtype), expected) in target.iter().zip([
        [Some(42u64), None, Some(1)],
        [Some(u64::from(u32::MAX)), Some(0), Some(14)],
    ]) {
        let column = logical_field_from_native_array(&out, name).unwrap();
        assert_eq!(column.dtype(), dtype);
        for (row, value) in expected.into_iter().enumerate() {
            assert_eq!(
                column
                    .execute_scalar(row, &mut exec)
                    .unwrap()
                    .as_primitive()
                    .as_::<u64>(),
                value
            );
        }
    }
    let retained = logical_field_from_native_array(&out, "id").unwrap();
    drop((out, exec, native));
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn set_alignment_keeps_nested_identity_until_a_parent_masks_a_child() {
    use crate::local_primitives::{native_payload, native_relational_observation};
    use vortex::array::arrays::BoolArray;

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut exec = context.native_session().create_execution_ctx();
            for hidden in [false, true] {
                let child = PrimitiveArray::from_iter([
                    5.0f64,
                    if hidden { f64::INFINITY } else { -7.0 },
                    11.0,
                ])
                .into_array();
                let record = StructArray::try_new(
                    FieldNames::from(["x"]),
                    vec![child],
                    3,
                    if hidden {
                        Validity::Array(BoolArray::from_iter([true, false, true]).into_array())
                    } else {
                        Validity::NonNullable
                    },
                )
                .unwrap()
                .into_array();
                let fields = [("record".to_owned(), record.dtype().clone())];
                let input = StructArray::from_fields(&[("record", record)])
                    .unwrap()
                    .into_array();
                for detach in [false, true] {
                    let obs = native_relational_observation::Session::start();
                    let output = if detach {
                        native_payload::detach(&input, context)?
                    } else {
                        cast_batch(&input, &fields, &fields, context)?
                    };
                    assert_eq!(obs.finish().take_index_bytes, if hidden { 6 } else { 0 });
                    assert_eq!(input.dtype(), output.dtype());
                    for row in 0..input.len() {
                        assert_eq!(
                            input.execute_scalar(row, &mut exec).unwrap(),
                            output.execute_scalar(row, &mut exec).unwrap()
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn set_alignment_has_no_row_scratch_with_an_exact_output_grant() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let rows = 8192;
    let input =
        StructArray::from_fields(&[("id", PrimitiveArray::from_iter(0..rows as u64).into_array())])
            .unwrap()
            .into_array();
    let fields = [(
        "id".to_owned(),
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )];
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = context.memory().snapshot();
            // Allow bounded column metadata alongside a single payload. There
            // is no space to keep an extra index or uncredited parent copy.
            let available = rows as u64 * 8 + 4096;
            let _occupied = context
                .memory()
                .reserve(before.limit_bytes - before.reserved_bytes - available)?;
            let out = cast_batch(&input, &fields, &fields, context)?;
            assert_eq!(out.len(), rows);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn native_selection_preserves_values_nulls_and_row_order() {
    let input = keyed(&[Some(11), None, Some(29), Some(41)], &[5, 6, 7, 8]);
    let fields = vec![
        (
            "entity".to_owned(),
            DType::Primitive(PType::U64, Nullability::Nullable),
        ),
        (
            "amount".to_owned(),
            DType::Primitive(PType::U32, Nullability::NonNullable),
        ),
    ];
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    for rows in [
        vec![],
        vec![0, 1, 2, 3],
        vec![1, 2],
        vec![3],
        vec![0, 2],
        vec![2, 2, 1],
        vec![3, 2, 1, 0],
    ] {
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let selected = select_batch(&input, &fields, &rows, context)?;
                assert_eq!(selected.dtype(), input.dtype());
                assert_eq!(selected.len(), rows.len());
                let mut execution = context.native_session().create_execution_ctx();
                for (output, input_row) in rows.iter().enumerate() {
                    assert_eq!(
                        selected.execute_scalar(output, &mut execution).unwrap(),
                        input.execute_scalar(*input_row, &mut execution).unwrap()
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}

#[test]
fn native_selection_exposes_integer_ranges_and_holds_explicit_owners() {
    use std::sync::Arc;

    let input = keyed(&[Some(11), None, Some(29), Some(41)], &[5, 6, 7, 8]);
    let fields = [(
        "amount".to_owned(),
        DType::Primitive(PType::U32, Nullability::NonNullable),
    )];
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let selected = select_batch(&input, &fields, &[1, 2], context)?;
            let field =
                crate::local_primitives::logical_field_from_native_array(&selected, "amount")?;
            assert!(field.is::<vortex::array::arrays::Primitive>());
            let mut execution = context.native_session().create_execution_ctx();
            for (index, expected) in [6u32, 7].into_iter().enumerate() {
                assert_eq!(
                    field.execute_scalar(index, &mut execution).unwrap(),
                    expected.into()
                );
            }

            let owner = Arc::new(());
            let array = PrimitiveArray::from_iter([5u32, 6, 7, 8])
                .into_array()
                .with_retained_owner(owner.clone())
                .unwrap();
            let slice = crate::local_primitives::native_local_selection::selected_range(
                &array,
                1..3,
                context,
            )?;
            drop(array);
            assert!(Arc::strong_count(&owner) > 1);
            drop(slice);
            assert_eq!(Arc::strong_count(&owner), 1);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn consecutive_native_selection_needs_no_row_index_buffer() {
    let column = vortex::array::arrays::ConstantArray::new(37i64, 4096).into_array();
    let input = StructArray::from_fields(&[("value", column)])
        .unwrap()
        .into_array();
    let fields = vec![(
        "value".to_owned(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
    )];
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let rows = (17..2065).collect::<Vec<_>>();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let selected = select_batch(&input, &fields, &rows, context)?;
            assert_eq!(selected.len(), rows.len());
            let value =
                crate::local_primitives::logical_field_from_native_array(&selected, "value")?;
            assert_eq!(value.encoding_id().as_ref(), "vortex.constant");
            assert_eq!(value.nchildren(), 0);
            Ok(())
        })
        .unwrap();
    assert!(session.snapshot().memory.peak_reserved_bytes < (rows.len() * 8) as u64);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn native_selection_rejects_cancelled_and_out_of_bounds_slices() {
    let input = keyed(&[Some(1), None], &[5, 6]);
    let fields = vec![(
        "entity".to_owned(),
        DType::Primitive(PType::U64, Nullability::Nullable),
    )];
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let cancelled =
        session.with_native_execution_context(&CancellationToken::default(), |context| {
            assert!(select_batch(&input, &fields, &[2], context).is_err());
            assert!(select_batch(&input, &fields, &[1, 2], context).is_err());
            context.cancellation().cancel();
            assert!(select_batch(&input, &fields, &[0, 1], context).is_err());
            assert!(select_batch(&input, &fields, &[], context).is_err());
            Ok(())
        });
    assert!(cancelled.unwrap_err().to_string().contains("cancelled"));
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}
