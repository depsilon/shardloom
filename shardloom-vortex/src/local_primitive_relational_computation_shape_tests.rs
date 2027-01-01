//! Isolate the ordinary inputs to a grouped decimal reduction, a joined
//! conditional reduction and a scalar reduction. The original execution
//! proves which consumer ran. Captured values start after the projection.
use super::super::expression_tests::{binary, col, compare, function, lit, project};
use super::*;
use shardloom_core::{BinaryOp, ScalarValue};
use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};

#[path = "local_primitive_relational_computation_expression_tests.rs"]
mod expressions;

fn policy() -> VortexLocalPrimitiveExecutionPolicy {
    let mut grant = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
    grant.resource_envelope.memory_budget_bytes = 64 << 20;
    grant
}

fn prices() -> Fixture {
    let decimal = |f: fn(i64) -> Option<i64>| {
        DecimalArray::from_option_iter((0..ROWS).map(f), DecimalDType::new(12, 2)).into_array()
    };
    Fixture::new(
        StructArray::from_fields(&[
            (
                "g",
                PrimitiveArray::from_iter((0..ROWS).map(|i| i % 4)).into_array(),
            ),
            ("price", decimal(value)),
            ("discount", decimal(|i| Some(i % 13))),
            (
                "keep",
                PrimitiveArray::from_iter((0..ROWS).map(|i| i % 11)).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        3073,
    )
}

fn charges(source: &Fixture) -> VortexRelationalPlan {
    let VortexRelationalPlan::Scan(mut scan) = source.scan() else {
        unreachable!()
    };
    scan.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("keep").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::Int64(2),
    });
    project(
        VortexRelationalPlan::Scan(scan),
        vec![
            ("g", col("g")),
            ("base", col("price")),
            (
                "net",
                binary(
                    col("price"),
                    BinaryOp::Multiply,
                    binary(
                        lit(ScalarValue::Int64(1)),
                        BinaryOp::Subtract,
                        col("discount"),
                    ),
                ),
            ),
        ],
    )
}

fn check_prices<const GROUPED: bool>(output: &ArrayRef, ctx: &NativeExecutionContext<'_>) {
    let mut execution = ctx.native_session().create_execution_ctx();
    let batch = output.as_opt::<Struct>().unwrap();
    let groups = if GROUPED { 4 } else { 1 };
    assert_eq!(output.len(), groups);
    for position in 0..groups {
        let id = i64::try_from((position + 3) % groups).unwrap();
        let (mut count, mut base, mut net) = (0_u64, 0_i128, 0_i128);
        for row in (0..ROWS).filter(|r| r % 11 > 2 && (!GROUPED || r % 4 == id)) {
            count += 1;
            if let Some(v) = value(row) {
                base += i128::from(v);
                net += i128::from(v * (100 - row % 13));
            }
        }
        let mut at = |column| {
            batch
                .unmasked_field(column)
                .execute_scalar(position, &mut execution)
                .unwrap()
        };
        if GROUPED {
            assert_eq!(at(0).as_primitive().as_::<i64>(), Some(id));
        }
        let first = usize::from(GROUPED);
        assert_eq!(at(first).as_primitive().as_::<u64>(), Some(count));
        for (index, expected) in [(first + 1, base), (first + 2, net)] {
            assert_eq!(
                at(index)
                    .as_decimal()
                    .decimal_value()
                    .unwrap()
                    .cast::<i128>(),
                Some(expected)
            );
        }
    }
}

fn compare_controls(
    prepared: &PreparedVortexRelational,
    check: Verify,
    shape: &str,
) -> serde_json::Value {
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let original = collect_original(prepared, &token, check).unwrap();
    let held = prepared.snapshot().reserved_without_source_segment_cache();
    let mut common = None;
    let rows = original.work["counts"]["aggregate_value_rows"]
        .as_u64()
        .unwrap();
    assert!(rows >= ranges::MIN_PARALLEL_ROWS);
    eprintln!(
        "isolation {shape} A held={} {}",
        held - before,
        original.work["computation"]
    );
    for (id, width, flat, multi) in CONTROLS {
        let tiles = prepared
            .session
            .with_native_execution_context(&token, |ctx| {
                Tiles::new(&original.batches.values, width, flat, ctx).map(Arc::new)
            })
            .unwrap();
        let retained = prepared.snapshot().reserved_without_source_segment_cache() - held;
        let work = run_held(prepared, &original, &tiles, multi, &token).unwrap();
        assert_eq!(work.counts.aggregate_value_rows, rows);
        assert_eq!(
            work.computation.aggregate_batches,
            width.map_or_else(
                || original.batches.values.len() as u64,
                |size| rows.div_ceil(size as u64)
            )
        );
        assert_eq!(
            work.computation.expression_results, 0,
            "repeated upstream projection"
        );
        assert_eq!(work.counts.ordinary_join_rows, 0, "repeated upstream join");
        if original.work["computation"]["decimal_block_rows"] != 0 {
            let observed = &work.computation;
            assert_eq!(observed.decimal_block_rows, rows * 2);
            assert_eq!(
                original.work["computation"]["decimal_block_values"],
                observed.decimal_block_values
            );
            assert_eq!(observed.decimal_sequential_adds, 0);
            assert_eq!(observed.raw_cell_requests, 0);
        }
        let phases = (
            work.computation.aggregate_value_preparations,
            work.computation.group_key_preparations,
        );
        if width.is_some() {
            assert_eq!(*common.get_or_insert(phases), phases);
        }
        eprintln!(
            "isolation {shape} {id} held={retained} {}",
            serde_json::to_string(&work.computation).unwrap()
        );
        drop(tiles);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            held
        );
    }
    let work = original.work;
    drop((original.batches, original.output));
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    work
}

#[test]
fn computation_isolation_decimal_values_start_after_filter_and_arithmetic() {
    let source = prices();
    let rows = (0..ROWS).filter(|r| r % 11 > 2).count() as u64;
    for (keys, check, name) in [
        (&["g"][..], check_prices::<true> as Verify, "grouped"),
        (&[][..], check_prices::<false> as Verify, "scalar"),
    ] {
        let plan = aggregate(
            charges(&source),
            keys,
            vec![
                measure("count", None, "n"),
                measure("sum", Some("base"), "total"),
                measure("sum", Some("net"), "discounted"),
            ],
        );
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let pool = prepared.session.shared_memory_pool();
        let a = compare_controls(&prepared, check, name);
        assert_eq!(a["counts"]["aggregate_value_rows"], rows);
        assert_eq!(a["computation"]["expression_decimal_rows"], rows * 2);
        // Each measure must reach the same checked typed reduction, including
        // the short final delivery after filtering the original input.
        let valid = (0..ROWS)
            .filter(|r| r % 11 > 2 && value(*r).is_some())
            .count() as u64;
        let work = &a["computation"];
        assert_eq!(work["decimal_block_rows"], rows * 2);
        assert_eq!(work["decimal_block_values"], valid * 2);
        assert_eq!(work["decimal_sequential_adds"], 0);
        assert_eq!(work["raw_cell_requests"], 0);
        drop(prepared);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

fn check_join(output: &ArrayRef, ctx: &NativeExecutionContext<'_>) {
    let batch = output.as_opt::<Struct>().unwrap();
    let mut execution = ctx.native_session().create_execution_ctx();
    assert_eq!(output.len(), 2);
    for key in [0_i64, 1] {
        let mut counts = [0_u32; 2];
        for row in (0..ROWS).filter(|row| row % 2 == key && row % 9 < 8) {
            counts[usize::from(row % 9 >= 3)] += 1;
        }
        let mut at = |column| {
            batch
                .unmasked_field(column)
                .execute_scalar(usize::try_from(key).unwrap(), &mut execution)
                .unwrap()
        };
        assert_eq!(at(0).as_primitive().as_::<i64>(), Some(key));
        assert_eq!(
            at(1).as_primitive().as_::<f64>(),
            Some(f64::from(counts[0]))
        );
        assert_eq!(
            at(2).as_primitive().as_::<f64>(),
            Some(f64::from(counts[1]))
        );
    }
}

#[test]
fn computation_isolation_conditional_grouping_begins_after_matching() {
    let fact = Fixture::new(
        StructArray::from_fields(&[
            (
                "entity",
                PrimitiveArray::from_iter((0..ROWS).map(|r| r % 9)).into_array(),
            ),
            (
                "amount",
                PrimitiveArray::from_iter((0..ROWS).map(|r| r % 2)).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        513,
    );
    let dim = Fixture::new(
        StructArray::from_fields(&[
            ("entity", PrimitiveArray::from_iter(0..8_i64).into_array()),
            ("amount", PrimitiveArray::from_iter(0..8_i64).into_array()),
        ])
        .unwrap()
        .into_array(),
        3,
    );
    let column = |yes, no| {
        function(
            "case_when",
            vec![
                compare(col("credit"), ComparisonOp::Lt, lit(ScalarValue::Int64(3))),
                lit(ScalarValue::Int64(yes)),
                lit(ScalarValue::Int64(no)),
            ],
        )
    };
    let input = project(
        join(&fact, &dim, JoinKind::Inner),
        vec![
            ("g", col("debit")),
            ("high", column(1, 0)),
            ("low", column(0, 1)),
        ],
    );
    let plan = aggregate(
        input,
        &["g"],
        vec![
            measure("sum", Some("high"), "urgent"),
            measure("sum", Some("low"), "regular"),
        ],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let a = compare_controls(&prepared, check_join, "joined");
    assert_eq!(
        a["counts"]["ordinary_join_rows"],
        (0..ROWS).filter(|row| row % 9 < 8).count()
    );
    assert_eq!(
        a["counts"]["ordinary_join_batches"],
        a["computation"]["aggregate_batches"]
    );
    let pool = prepared.session.shared_memory_pool();
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn computation_bound_projection_reuses_only_the_completed_column() {
    fn verify(output: &ArrayRef, ctx: &NativeExecutionContext<'_>) {
        let batch = output.as_opt::<Struct>().unwrap();
        let mut execution = ctx.native_session().create_execution_ctx();
        assert_eq!(output.len(), 1);
        let base = (0..ROWS).filter_map(value).map(i128::from).sum::<i128>();
        let other = (0..ROWS).map(|r| i128::from(r % 13)).sum::<i128>();
        for (i, total) in [base, other, base].into_iter().enumerate() {
            let v = batch
                .unmasked_field(i)
                .execute_scalar(0, &mut execution)
                .unwrap();
            assert_eq!(
                v.as_decimal()
                    .decimal_value()
                    .and_then(|v| v.cast::<i128>()),
                Some(total)
            );
        }
    }
    let source = prices();
    let plan = aggregate(
        project(
            source.scan(),
            vec![
                ("first", col("price")),
                ("other", col("discount")),
                ("again", col("price")),
            ],
        ),
        &[],
        vec![
            measure("sum", Some("first"), "a"),
            measure("sum", Some("other"), "b"),
            measure("sum", Some("again"), "c"),
        ],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let pool = prepared.session.shared_memory_pool();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let result = collect_original(&prepared, &CancellationToken::default(), verify).unwrap();
    let c = &result.work["computation"];
    let batches = c["aggregate_batches"].as_u64().unwrap();
    assert!(batches > 1);
    assert_eq!(c["aggregate_inputs_retained"], batches);
    assert_eq!(c["aggregate_column_reuses"], batches);
    assert_eq!(c["aggregate_value_preparations"], batches * 2);
    assert_eq!(c["aggregate_numeric_state_reuses"], 0);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}
