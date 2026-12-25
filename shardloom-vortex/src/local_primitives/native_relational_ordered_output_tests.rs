//! Metadata admission must stay linear when sources and outputs use tiny batches.

use super::*;
use crate::{
    relational_query::{VortexRelationalNullOrder, VortexRelationalOrderKey},
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{
        arrays::{PrimitiveArray, VarBinViewArray},
        dtype::Nullability,
    },
    buffer::ByteBuffer,
};

fn collection(descending: bool) -> Measure {
    let mut measure = super::compact_tests::measure(Function::StringAgg, Some("text"));
    measure.dtype = DType::Utf8(Nullability::Nullable);
    measure.separator = Some(",".into());
    measure.selection = Some(SelectionSpec {
        fields: vec![
            ("text".into(), DType::Utf8(Nullability::NonNullable)),
            (
                "key".into(),
                DType::Primitive(PType::U64, Nullability::NonNullable),
            ),
        ],
        names: vec!["key".into()],
        order: vec![VortexRelationalOrderKey {
            column: shardloom_core::ColumnRef::new("key").unwrap(),
            descending,
            nulls: Some(VortexRelationalNullOrder::Last),
        }],
    });
    measure
}

#[test]
fn collect_set_keeps_one_directory_and_releases_it_after_denial_or_cancellation() {
    let key = DType::Primitive(PType::U64, Nullability::NonNullable);
    let mut measure = collection(false);
    measure.function = Function::CollectSet;
    measure.separator = None;
    let text = DType::Utf8(Nullability::NonNullable);
    measure.dtype = DType::List(text.clone().into(), Nullability::Nullable);
    measure.selection = Some(SelectionSpec {
        fields: vec![("text".into(), text.clone())],
        names: vec![],
        order: vec![],
    });
    measure.distinct_fields = vec![("group".into(), key.clone()), ("value".into(), text)].into();
    let spec = Spec {
        fields: vec![
            ("group".into(), key.clone()),
            ("values".into(), measure.dtype.clone()),
        ],
        groups: vec![("group".into(), key)].into(),
        group_names: vec!["group".into()].into(),
        measures: vec![measure],
    };
    for cancel in [false, true] {
        let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let cancellation = CancellationToken::default();
        let completed = session.with_native_execution_context(&cancellation, |context| {
            let mut aggregate = Aggregate::new(&spec, context.memory())?;
            for labels in [["z", "a", "z", "z"], ["b", "a", "z", "a"]] {
                let array = StructArray::new(
                    FieldNames::from(["group", "text"]),
                    vec![
                        PrimitiveArray::from_iter([0u64, 1, 0, 1]).into_array(),
                        VarBinViewArray::from_iter_str(labels).into_array(),
                    ],
                    4,
                    Validity::NonNullable,
                )
                .into_array();
                aggregate.consume(&array, context, 1)?;
            }
            let Some(Distinct::Rows(rows)) = &aggregate.distinct.values[0] else {
                panic!("set output needs original typed values");
            };
            assert_eq!(rows.rows(), 4);
            let mut outputs = 0;
            aggregate.finish(context, 1, &mut |batch| {
                assert_eq!(batch.len(), 1);
                outputs += 1;
                Ok(())
            })?;
            assert_eq!(outputs, 2);
            let held = if cancel {
                cancellation.cancel();
                None
            } else {
                let current = memory.snapshot();
                Some(memory.reserve(current.limit_bytes - current.reserved_bytes)?)
            };
            let error = aggregate
                .finish(context, 1, &mut |_| panic!("published a partial result"))
                .unwrap_err();
            if !cancel {
                assert!(error.to_string().contains("reservation denied"), "{error}");
            }
            drop(held);
            Ok(())
        });
        if cancel {
            assert!(completed.is_err());
        } else {
            completed.unwrap();
        }
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn ordered_collection_uses_the_checked_range_and_keeps_late_replacements() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for (last, expected) in [(4, "a,b,c,d"), (0, "d,a,b,c")] {
        let spec = Spec {
            fields: vec![("values".into(), DType::Utf8(Nullability::Nullable))],
            groups: vec![].into(),
            group_names: vec![].into(),
            measures: vec![collection(false)],
        };
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut state = collections::Table::new(&spec, context.memory(), false)?.unwrap();
                let array = StructArray::new(
                    FieldNames::from(["key", "text"]),
                    vec![
                        PrimitiveArray::from_iter([1u64, 2, 2, last]).into_array(),
                        VarBinViewArray::from_iter_str(["a", "b", "c", "d"]).into_array(),
                    ],
                    4,
                    Validity::NonNullable,
                )
                .into_array();
                for range in [0..1, 1..3, 3..4] {
                    state.consume(
                        0,
                        &spec.measures[0],
                        &GroupOrdinals::Scalar(range.len()),
                        &array.slice(range).unwrap(),
                        context,
                    )?;
                }
                let proven = state.order_domains_prevalidated(&spec, &[], context)?;
                assert!(proven);
                #[cfg(debug_assertions)]
                let observation = super::super::native_relational_observation::Session::start();
                let column = state.finish(0, &spec.measures[0], 0..1, None, proven, context)?;
                #[cfg(debug_assertions)]
                {
                    let work = observation.finish();
                    assert_eq!(work.ordered_input_sorts, u64::from(last == 4));
                    assert_eq!(work.order_heap_sorts, u64::from(last == 0));
                    if last == 4 {
                        // At most one retained result position. No input take.
                        assert!(work.take_index_bytes <= 8, "{work:?}");
                    }
                }
                assert_eq!(
                    keys(&column, context)?.raw_cell(0)?,
                    Cell::Utf8(ByteBuffer::from(expected.as_bytes().to_vec()))
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn ordered_input_collection_domain_proof_is_once_per_state_across_output_chunks() {
    for output_rows in [1, 7, 33] {
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let group_dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
        let spec = Spec {
            fields: vec![
                ("group".into(), group_dtype.clone()),
                ("forward".into(), DType::Utf8(Nullability::Nullable)),
                ("backward".into(), DType::Utf8(Nullability::Nullable)),
            ],
            groups: vec![("group".into(), group_dtype)].into(),
            group_names: vec!["group".into()].into(),
            measures: vec![collection(false), collection(true)],
        };
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut aggregate = Aggregate::new(&spec, context.memory())?;
                for row in 0_u64..66 {
                    let array = StructArray::new(
                        FieldNames::from(["group", "key", "text"]),
                        vec![
                            PrimitiveArray::from_iter([row % 33]).into_array(),
                            PrimitiveArray::from_iter([row]).into_array(),
                            VarBinViewArray::from_iter_str([format!("v{row}")]).into_array(),
                        ],
                        1,
                        Validity::NonNullable,
                    )
                    .into_array();
                    aggregate.consume(&array, context, 1)?;
                }
                #[cfg(debug_assertions)]
                let observation = super::super::native_relational_observation::Session::start();
                let (mut checked, mut batches) = (0_u64, 0_usize);
                aggregate.finish(context, output_rows, &mut |batch| {
                    batches += 1;
                    assert!(batch.len() <= output_rows);
                    let columns = spec
                        .fields
                        .iter()
                        .map(|(name, _)| {
                            keys(&logical_field_from_native_array(&batch, name)?, context)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    for row in 0..batch.len() {
                        assert_eq!(columns[0].raw_cell(row)?, Cell::NonnegativeInteger(checked));
                        for (index, text) in [
                            format!("v{checked},v{}", checked + 33),
                            format!("v{},v{checked}", checked + 33),
                        ]
                        .into_iter()
                        .enumerate()
                        {
                            assert_eq!(
                                columns[index + 1].raw_cell(row)?,
                                Cell::Utf8(ByteBuffer::from(text.into_bytes()))
                            );
                        }
                        checked += 1;
                    }
                    Ok(())
                })?;
                assert_eq!(checked, 33);
                assert_eq!(batches, 33_usize.div_ceil(output_rows));
                #[cfg(debug_assertions)]
                {
                    let counts = observation.finish();
                    assert_eq!(counts.order_domain_checks, 2, "{counts:?}");
                    assert_eq!(counts.order_checks, 66, "{counts:?}");
                    assert_eq!(counts.ordered_input_sorts, 33, "{counts:?}");
                    assert_eq!(counts.strict_reverse_orders, 33);
                    assert_eq!(counts.strict_reverse_rows, 66);
                    assert_eq!(counts.order_heap_sorts, 0, "{counts:?}");
                }
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn ordered_input_window_domain_proof_is_shared_across_order_groups() {
    use super::super::native_relational_window as window;
    use crate::relational_query::VortexRelationalWindowFunction;
    for output_rows in [1, 7, 33] {
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let rank = DType::Primitive(PType::I64, Nullability::NonNullable);
        let spec = window::Spec {
            fields: vec![
                (
                    "id".into(),
                    DType::Primitive(PType::U64, Nullability::NonNullable),
                ),
                ("forward".into(), rank.clone()),
                ("backward".into(), rank),
            ],
            columns: vec!["id".into()],
            keys: vec!["id".into()],
            parent_validity_keys: vec![],
            functions: vec![VortexRelationalWindowFunction::RowNumber; 2],
            groups: [false, true]
                .into_iter()
                .enumerate()
                .map(|(index, descending)| window::Group {
                    partition: vec![],
                    order: vec![window::OrderKey {
                        key: 0,
                        descending,
                        nulls: None,
                    }],
                    functions: vec![index],
                })
                .collect(),
            frames: vec![None, None],
            fills: vec![None, None],
            ordering_keys: 1,
            prefix: None,
        };
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut window = window::Window::new(&spec, context.memory())?;
                for row in 0_u64..33 {
                    window.build(
                        StructArray::new(
                            FieldNames::from(["id"]),
                            vec![PrimitiveArray::from_iter([row]).into_array()],
                            1,
                            Validity::NonNullable,
                        )
                        .into_array(),
                        context,
                    )?;
                }
                #[cfg(debug_assertions)]
                let observation = super::super::native_relational_observation::Session::start();
                let (mut checked, mut batches) = (0_u64, 0_usize);
                window.finish(context, output_rows, &mut |batch| {
                    batches += 1;
                    assert!(batch.len() <= output_rows);
                    let columns = spec
                        .fields
                        .iter()
                        .map(|(name, _)| {
                            keys(&logical_field_from_native_array(&batch, name)?, context)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    for row in 0..batch.len() {
                        for (index, value) in
                            [checked, checked + 1, 33 - checked].into_iter().enumerate()
                        {
                            assert_eq!(
                                columns[index].raw_cell(row)?,
                                Cell::NonnegativeInteger(value)
                            );
                        }
                        checked += 1;
                    }
                    Ok(())
                })?;
                assert_eq!(checked, 33);
                assert_eq!(batches, 33_usize.div_ceil(output_rows));
                #[cfg(debug_assertions)]
                {
                    let counts = observation.finish();
                    assert_eq!(counts.order_domain_checks, 1, "{counts:?}");
                    assert_eq!(counts.order_checks, 2, "{counts:?}");
                    assert_eq!(counts.ordered_input_sorts, 1, "{counts:?}");
                    assert_eq!(counts.strict_reverse_orders, 1);
                    assert_eq!(counts.strict_reverse_rows, 33);
                    assert_eq!(counts.order_heap_sorts, 0, "{counts:?}");
                }
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
