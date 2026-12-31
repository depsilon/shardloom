//! A physical directory entry need not be its payload position. Compare a
//! composed chain with literal probes, including misses in the bridge.

use super::*;

fn page(names: &[&str], columns: Vec<ArrayRef>) -> ArrayRef {
    let rows = columns[0].len();
    StructArray::new(
        names.iter().copied().collect(),
        columns,
        rows,
        Validity::NonNullable,
    )
    .into_array()
}

fn signed() -> DType {
    DType::Primitive(PType::I64, Nullability::NonNullable)
}
fn small() -> DType {
    DType::Primitive(PType::I32, Nullability::Nullable)
}
fn binding(key: &str, output: &[(&str, Side, &str, DType)]) -> Spec {
    let mut binding = spec(Kind::Inner);
    binding.left_keys = vec![key.into()];
    binding.right_key_fields.clear();
    binding.fields = output
        .iter()
        .map(|(alias, _, _, dtype)| (alias.to_string(), dtype.clone()))
        .collect();
    binding.columns = output
        .iter()
        .map(|(_, side, source, _)| (*side, source.to_string()))
        .collect();
    binding
}

fn sealed(
    spec: &Spec,
    data: ArrayRef,
    dtype: DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Join<'static>> {
    let mut join = Join::new(spec, context.memory())?;
    join.build(data, context, 512)?;
    join.into_shared(&[(spec.left_keys[0].clone(), dtype)], context)
}

fn i64s(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    PrimitiveArray::from_iter(values).into_array()
}

fn host(page: &ArrayRef, name: &str, context: &NativeExecutionContext<'_>) -> Result<Vec<i64>> {
    let column = logical_field_from_native_array(page, name)?;
    let mut execution = context.native_session().create_execution_ctx();
    (0..page.len())
        .map(
            |row| match result_batch::scalar_value(&column, row, &mut execution)? {
                result_batch::Value::Int(v) => Ok(v),
                _ => panic!("invalid payload"),
            },
        )
        .collect()
}

fn parent(
    context: &NativeExecutionContext<'_>,
    keys: [i64; 3],
    zones: [Option<i32>; 3],
) -> Result<Join<'static>> {
    let binding = binding(
        "unit",
        &[
            ("foreign", Side::Right, "zone", small()),
            ("batch", Side::Left, "request", signed()),
            ("amount", Side::Left, "charge", signed()),
        ],
    );
    sealed(
        &binding,
        page(
            &["key", "zone"],
            vec![
                i64s(keys),
                PrimitiveArray::from_option_iter(zones).into_array(),
            ],
        ),
        signed(),
        context,
    )
}

fn last(
    context: &NativeExecutionContext<'_>,
    bridge: bool,
    keys: [Option<i32>; 3],
) -> Result<Join<'static>> {
    let mut binding = binding(
        if bridge { "next" } else { "foreign" },
        &[
            (
                "original",
                Side::Left,
                if bridge { "renamed" } else { "amount" },
                signed(),
            ),
            ("display", Side::Right, "label", signed()),
        ],
    );
    if bridge {
        binding.fields.push(("independent".into(), signed()));
        binding.columns.push((Side::Left, "period".into()));
    }
    sealed(
        &binding,
        page(
            &["key", "label"],
            vec![
                PrimitiveArray::from_option_iter(keys).into_array(),
                i64s([71, 42, -12]),
            ],
        ),
        small(),
        context,
    )
}

fn bridge(context: &NativeExecutionContext<'_>) -> Result<Join<'static>> {
    let binding = binding(
        "batch",
        &[
            ("period", Side::Right, "code", signed()),
            ("renamed", Side::Left, "amount", signed()),
            ("next", Side::Left, "foreign", small()),
        ],
    );
    sealed(
        &binding,
        page(
            &["key", "code"],
            vec![i64s((0..160).rev()), i64s((40..200).rev())],
        ),
        signed(),
        context,
    )
}

fn input_page(last: i64) -> ArrayRef {
    page(
        &["unit", "request", "charge"],
        vec![
            i64s([13, 12, 13, 77, 11]),
            i64s([31, 0, 159, 808, last]),
            i64s([-1, 18, 0, 100, 16]),
        ],
    )
}

#[test]
fn composed_dimensions_preserve_aliases_repeats_physical_positions_and_credits() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let start = parent(context, [12, 11, 13], [Some(3), Some(-13), Some(3)])?;
            let middle = bridge(context)?;
            for across in [false, true] {
                let mid = across.then_some(&middle);
                let end = last(context, across, [None, Some(-13), Some(3)])?;
                let link = start.dimension_link(mid, &end).expect("sealed typed chain");
                assert_eq!(link.following(), 1 + usize::from(across));
                let before = context.memory().snapshot().reserved_bytes;
                let map = start
                    .compose_dimension(link, &end, context)?
                    .expect("complete dimension");
                assert!(context.memory().snapshot().reserved_bytes >= before + 12);
                let mut calls = 0;
                let page = input_page(21);
                let mut collect = |output: ArrayRef| {
                    calls += 1;
                    assert_eq!(host(&output, "original", context)?, [-1, 18, 0, 16]);
                    assert_eq!(host(&output, "display", context)?, [-12, -12, -12, 42]);
                    if across {
                        assert_eq!(host(&output, "independent", context)?, [71, 40, 199, 61]);
                    }
                    Ok(())
                };
                assert!(start.consume_composed(
                    link,
                    mid,
                    &end,
                    &map,
                    &page,
                    context,
                    &mut collect
                )?);
                if across {
                    assert!(!start.consume_composed(
                        link,
                        mid,
                        &end,
                        &map,
                        &input_page(-3),
                        context,
                        &mut |_| panic!("incomplete bridge published")
                    )?);
                }
                assert_eq!(calls, 1);
                drop(map);
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn composed_dimensions_keep_earlier_hidden_checks_memory_declines_and_cancellation() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let cancellation = CancellationToken::default();
    let stopped = session.with_native_execution_context(&cancellation, |context| {
        let mut first = binding(
            "unit",
            &[
                ("foreign", Side::Right, "zone", small()),
                (
                    "check",
                    Side::Left,
                    "reading",
                    DType::Primitive(PType::F64, Nullability::NonNullable),
                ),
                ("amount", Side::Left, "charge", signed()),
            ],
        );
        first.retained = Some(vec![true, false, true]);
        let start = sealed(
            &first,
            page(
                &["key", "zone"],
                vec![
                    i64s([11, 12, 13]),
                    PrimitiveArray::from_option_iter([Some(-13i32), Some(3), Some(3)]).into_array(),
                ],
            ),
            signed(),
            context,
        )?;
        let end = last(context, false, [None, Some(-13), Some(3)])?;
        let link = start.dimension_link(None, &end).unwrap();
        let before = context.memory().snapshot();
        {
            let _held = context
                .memory()
                .reserve(before.limit_bytes - before.reserved_bytes - 128)?;
            assert!(start.compose_dimension(link, &end, context)?.is_none());
        }
        assert_eq!(
            context.memory().snapshot().reserved_bytes,
            before.reserved_bytes
        );
        let map = start.compose_dimension(link, &end, context)?.unwrap();
        let probe = |key| {
            page(
                &["unit", "reading", "charge"],
                vec![
                    i64s([11, key]),
                    PrimitiveArray::from_iter([7.0, f64::NAN]).into_array(),
                    i64s([9, 21]),
                ],
            )
        };
        let mut delivered = 0;
        let mut emit = |out: ArrayRef| {
            delivered += out.len();
            Ok(())
        };
        assert!(start.consume_composed(link, None, &end, &map, &probe(77), context, &mut emit)?);
        let bad = probe(13);
        let original = start
            .consume_shared(bad.clone(), context, 2, &mut emit)
            .unwrap_err();
        let composed = start
            .consume_composed(link, None, &end, &map, &bad, context, &mut emit)
            .unwrap_err();
        assert_eq!(original.to_string(), composed.to_string());
        assert!(composed.to_string().contains("finite declared dtype"));
        cancellation.cancel();
        let cancelled =
            start.consume_composed(link, None, &end, &map, &probe(77), context, &mut emit);
        assert_eq!(delivered, 1);
        cancelled.map(drop)
    });
    assert!(matches!(
        stopped,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn composed_dimensions_refuse_partial_domains_duplicates_and_unsealed_owners() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let end = last(context, false, [None, Some(-13), Some(3)])?;
            for missing in [None, Some(23)] {
                let start = parent(context, [12, 11, 13], [Some(3), missing, Some(3)])?;
                let link = start.dimension_link(None, &end).unwrap();
                let before = context.memory().snapshot().reserved_bytes;
                assert!(start.compose_dimension(link, &end, context)?.is_none());
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
            let zones = [Some(3), Some(-13), Some(3)];
            assert!(
                parent(context, [12, 11, 12], zones)?
                    .dimension_link(None, &end)
                    .is_none()
            );
            let start = parent(context, [12, 11, 13], zones)?;
            let duplicates = last(context, false, [Some(3), Some(-13), Some(3)])?;
            assert!(start.dimension_link(None, &duplicates).is_none());
            let binding = binding("foreign", &[("display", Side::Right, "label", signed())]);
            let unfinished = Join::new(&binding, context.memory())?;
            assert!(start.dimension_link(None, &unfinished).is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
