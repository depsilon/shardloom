//! Incremental grouped-expression stages over one unchanged native source.

use super::*;

use std::collections::HashMap;
use vortex::array::dtype::DType;

#[derive(Default)]
struct GroupTotals {
    rows: u32,
    sum_q: u32,
    sum_p: u32,
    sum_qp: u32,
    sum_price: i128,
    sum_discount: i128,
    sum_net: i128,
    sum_gross: i128,
}

fn decimal_column(coefficient: impl Fn(i64) -> i64, precision: u8) -> ArrayRef {
    DecimalArray::from_option_iter(
        (0..ROWS).map(|row| Some(i128::from(coefficient(row)))),
        DecimalDType::new(precision, 2),
    )
    .into_array()
}

fn net_expression() -> shardloom_core::Expression {
    binary(
        col("price"),
        BinaryOp::Multiply,
        binary(
            lit(ScalarValue::Int64(1)),
            BinaryOp::Subtract,
            col("discount"),
        ),
    )
}

fn order_lines() -> Fixture {
    Fixture::new(
        StructArray::from_fields(&[
            (
                "g",
                PrimitiveArray::from_iter((0..ROWS).map(|row| row % 4)).into_array(),
            ),
            (
                "h",
                PrimitiveArray::from_iter((0..ROWS).map(|row| row % 3)).into_array(),
            ),
            (
                "keep",
                PrimitiveArray::from_iter((0..ROWS).map(|row| row % 11)).into_array(),
            ),
            (
                "q",
                PrimitiveArray::from_iter((0..ROWS).map(|row| row % 37)).into_array(),
            ),
            (
                "p",
                PrimitiveArray::from_iter((0..ROWS).map(|row| row % 97)).into_array(),
            ),
            ("price", decimal_column(|row| row % 97, 12)),
            ("discount", decimal_column(|row| row % 13, 4)),
            ("tax", decimal_column(|row| row % 7, 4)),
        ])
        .unwrap()
        .into_array(),
        3073,
    )
}

fn expected_groups() -> Vec<((i64, i64), GroupTotals)> {
    let mut groups = Vec::new();
    let mut indexes = HashMap::new();
    for row in 0..ROWS {
        if row % 11 <= 2 {
            continue;
        }
        let key = (row % 4, row % 3);
        let index = *indexes.entry(key).or_insert_with(|| {
            let index = groups.len();
            groups.push((key, GroupTotals::default()));
            index
        });
        let totals = &mut groups[index].1;
        let q = u32::try_from(row % 37).unwrap();
        let p = u32::try_from(row % 97).unwrap();
        let discount = i128::from(row % 13);
        let tax = i128::from(row % 7);
        let net = i128::from(p) * (100 - discount);
        totals.rows += 1;
        totals.sum_q += q;
        totals.sum_p += p;
        totals.sum_qp += q * p;
        totals.sum_price += i128::from(p);
        totals.sum_discount += discount;
        totals.sum_net += net;
        totals.sum_gross += net * (100 + tax);
    }
    groups
}

fn selected(fixture: &Fixture) -> VortexRelationalPlan {
    let VortexRelationalPlan::Scan(mut scan) = fixture.scan() else {
        unreachable!()
    };
    scan.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("keep").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::Int64(2),
    });
    VortexRelationalPlan::Scan(scan)
}

fn stage_plan(fixture: &Fixture, stage: usize) -> VortexRelationalPlan {
    let mut expressions = vec![("g", col("g")), ("h", col("h"))];
    if stage >= 3 {
        expressions.push(("q", col("q")));
    }
    if stage >= 4 {
        expressions.push(("p", col("p")));
    }
    if stage >= 5 {
        expressions.push(("qp", binary(col("q"), BinaryOp::Multiply, col("p"))));
    }
    if stage >= 6 {
        expressions.push(("price", col("price")));
        expressions.push(("discount", col("discount")));
        expressions.push(("net", net_expression()));
    }
    if stage >= 7 {
        expressions.push((
            "gross",
            binary(
                net_expression(),
                BinaryOp::Multiply,
                binary(lit(ScalarValue::Int64(1)), BinaryOp::Add, col("tax")),
            ),
        ));
    }
    let projected = project(selected(fixture), expressions);
    let mut measures = Vec::new();
    if stage >= 2 {
        measures.push(measure("count", None, "rows"));
    }
    if stage >= 3 {
        measures.push(measure("sum", Some("q"), "sum_q"));
    }
    if stage >= 4 {
        measures.push(measure("sum", Some("p"), "sum_p"));
    }
    if stage >= 5 {
        measures.push(measure("sum", Some("qp"), "sum_qp"));
    }
    if stage >= 6 {
        measures.push(measure("sum", Some("price"), "sum_price"));
        measures.push(measure("sum", Some("net"), "sum_net"));
    }
    if stage >= 7 {
        measures.push(measure("sum", Some("gross"), "sum_gross"));
        measures.push(measure("avg", Some("q"), "avg_q"));
        measures.push(measure("avg", Some("p"), "avg_p"));
        measures.push(measure("sum", Some("discount"), "sum_discount"));
    }
    aggregate(projected, &["g", "h"], measures)
}

fn decimal_coefficient(
    array: &ArrayRef,
    row: usize,
    column: usize,
    scale: i8,
    ctx: &NativeExecutionContext<'_>,
) -> i128 {
    let batch = array.as_opt::<Struct>().unwrap();
    let field = batch.unmasked_field(column);
    let DType::Decimal(dtype, _) = field.dtype() else {
        panic!("expected decimal output in column {column}");
    };
    assert_eq!(dtype.scale(), scale);
    let mut execution = ctx.native_session().create_execution_ctx();
    field
        .execute_scalar(row, &mut execution)
        .unwrap()
        .as_decimal()
        .decimal_value()
        .unwrap()
        .cast::<i128>()
        .unwrap()
}

fn check_batch(
    output: &ArrayRef,
    stage: usize,
    groups: &[((i64, i64), GroupTotals)],
    ctx: &NativeExecutionContext<'_>,
) {
    let batch = output.as_opt::<Struct>().unwrap();
    assert_eq!(output.len(), groups.len());
    let mut execution = ctx.native_session().create_execution_ctx();
    for (row, (key, sums)) in groups.iter().enumerate() {
        let mut at = |column| {
            batch
                .unmasked_field(column)
                .execute_scalar(row, &mut execution)
                .unwrap()
        };
        assert_eq!(at(0).as_primitive().as_::<i64>(), Some(key.0));
        assert_eq!(at(1).as_primitive().as_::<i64>(), Some(key.1));
        if stage >= 2 {
            assert_eq!(
                at(2).as_primitive().as_::<u64>(),
                Some(u64::from(sums.rows))
            );
        }
        for (i, amount) in [sums.sum_q, sums.sum_p, sums.sum_qp]
            .into_iter()
            .enumerate()
        {
            if stage >= i + 3 {
                assert_eq!(
                    at(3 + i).as_primitive().as_::<f64>(),
                    Some(f64::from(amount))
                );
            }
        }
        if stage >= 6 {
            assert_eq!(decimal_coefficient(output, row, 6, 2, ctx), sums.sum_price);
            assert_eq!(decimal_coefficient(output, row, 7, 4, ctx), sums.sum_net);
        }
        if stage == 7 {
            assert_eq!(decimal_coefficient(output, row, 8, 6, ctx), sums.sum_gross);
            for (i, amount) in [sums.sum_q, sums.sum_p].into_iter().enumerate() {
                assert_eq!(
                    at(9 + i).as_primitive().as_::<f64>(),
                    Some(f64::from(amount) / f64::from(sums.rows))
                );
            }
            assert_eq!(
                decimal_coefficient(output, row, 11, 2, ctx),
                sums.sum_discount
            );
        }
    }
}

fn verify_execution(
    prepared: &PreparedVortexRelational,
    single: bool,
    mut verify: impl FnMut(&ArrayRef, &NativeExecutionContext<'_>),
) -> serde_json::Value {
    let token = CancellationToken::default();
    let mut publications = 0;
    let execution = prepared
        .session
        .with_sources_execution(&prepared.sources, &token, |ctx| {
            let _single = single
                .then(|| ctx.lease_background(ctx.compute_lanes() - 1))
                .transpose()?;
            prepared
                .consume_in_context(
                    ctx,
                    BATCH_ROWS,
                    FileScanBatching::Output,
                    None,
                    |_, _| Ok(()),
                    &mut |batch| {
                        verify(&batch, ctx);
                        publications += 1;
                        Ok(())
                    },
                )?
                .finish_file_evidence(ctx)
        })
        .unwrap();
    assert_eq!(publications, 1);
    let certificate = &execution.native_io_certificate;
    assert!(certificate.is_certified());
    assert!(!certificate.fallback_attempted);
    assert!(!certificate.side_effects.fallback_execution_allowed);
    let work: serde_json::Value = serde_json::from_str(
        certificate
            .source_pushdown_report
            .proof_basis
            .split_ascii_whitespace()
            .find_map(|token| token.strip_prefix("native_completed_v1="))
            .unwrap(),
    )
    .unwrap();

    work
}

#[test]
fn computation_expression_stages_keep_source_order_and_match_independent_values() {
    let fixture = order_lines();
    let groups = expected_groups();
    let filtered_rows = groups
        .iter()
        .map(|(_, totals)| u64::from(totals.rows))
        .sum::<u64>();

    let mut grouping_storage = None;
    for stage in 1..=7 {
        let prepared = prepare_relational(&stage_plan(&fixture, stage), policy()).unwrap();
        let pool = prepared.session.shared_memory_pool();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let work = verify_execution(&prepared, true, |batch, ctx| {
            check_batch(batch, stage, &groups, ctx);
        });
        assert_eq!(
            work["computation"]["aggregate_output_rows"].as_u64(),
            Some(u64::try_from(groups.len()).unwrap())
        );
        let c = &work["computation"];
        if stage == 1 {
            grouping_storage = Some((
                c["numeric_arrays_built"].as_u64().unwrap(),
                c["numeric_value_bytes_built"].as_u64().unwrap(),
            ));
        }
        if stage >= 6 {
            let products = (stage - 5) as u64;
            assert_eq!(
                c["expression_decimal_passes"],
                products * c["aggregate_batches"].as_u64().unwrap()
            );
            assert_eq!(c["expression_decimal_tile_rows"], products * filtered_rows);
            assert_eq!(c["expression_decimal_rows"], 2 * products * filtered_rows);
            let deliveries = c["aggregate_batches"].as_u64().unwrap();
            // The integral product and each projected decimal product own
            // one array per delivery on top of the group-only control.
            let (arrays, bytes) = grouping_storage.unwrap();
            assert_eq!(
                c["numeric_arrays_built"],
                (1 + products) * deliveries + arrays
            );
            assert_eq!(
                c["numeric_value_bytes_built"],
                (8 + 16 * products) * filtered_rows + bytes
            );
            assert_eq!(
                c["expression_output_reuses"],
                (1 + 2 * products) * deliveries
            );
        }
        if stage >= 2 {
            assert_eq!(work["counts"]["aggregate_value_rows"], filtered_rows);
        }
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
        drop(prepared);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

fn verify_price_total<const CONDITIONAL: bool>(
    output: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) {
    assert_eq!(output.len(), 1);
    let mut expected = [0_i128; 2];
    for row in (0..ROWS).filter(|r| r % 11 > 2) {
        if let Some(price) = value(row) {
            let rate = if CONDITIONAL {
                100 - row % 13
            } else {
                row % 13
            };
            let amount = i128::from(price * rate);
            expected[0] += amount;
            if row % 11 < 6 {
                expected[1] += amount;
            }
        }
    }
    assert_eq!(decimal_coefficient(output, 0, 0, 4, context), expected[0]);
    if CONDITIONAL {
        assert_eq!(decimal_coefficient(output, 0, 1, 4, context), expected[1]);
    }
}

#[test]
fn computation_scalar_and_conditional_totals_keep_separate_selection_domains() {
    let fixture = prices();
    let net = net_expression();
    let zero = lit(ScalarValue::Int64(0));
    let qualified = function(
        "case_when",
        vec![
            compare(col("keep"), ComparisonOp::Lt, lit(ScalarValue::Int64(6))),
            net.clone(),
            zero,
        ],
    );
    let plain = binary(col("price"), BinaryOp::Multiply, col("discount"));
    for (name, columns, measures, verify) in [
        (
            "product",
            vec![("product", plain)],
            vec![measure("sum", Some("product"), "revenue")],
            verify_price_total::<false> as Verify,
        ),
        (
            "conditional",
            vec![("qualified", qualified), ("net", net)],
            vec![
                measure("sum", Some("net"), "revenue"),
                measure("sum", Some("qualified"), "subset"),
            ],
            verify_price_total::<true> as Verify,
        ),
    ] {
        let input = project(selected(&fixture), columns);
        let plan = aggregate(input, &[], measures);
        for workers in [1, 4] {
            let mut policy =
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(workers, 1).unwrap();
            policy.resource_envelope.memory_budget_bytes = 64 << 20;
            let prepared = prepare_relational(&plan, policy).unwrap();
            let pool = prepared.session.shared_memory_pool();
            let initial = prepared.snapshot().reserved_without_source_segment_cache();
            let work = verify_execution(&prepared, false, verify);
            let c = &work["computation"];
            let rows = (0..ROWS).filter(|r| r % 11 > 2).count() as u64;
            assert_eq!(work["counts"]["aggregate_value_rows"], rows);
            if name == "product" {
                assert_eq!(c["expression_decimal_rows"], rows);
                assert_eq!(c["expression_decimal_direct_rows"], rows);
                assert_eq!(c["expression_decimal_tile_rows"], 0);
                assert_eq!(c["aggregate_value_preparations"], 0);
                assert_eq!(c["numeric_arrays_built"], 0);
                assert_eq!(c["numeric_value_bytes_built"], 0);
                assert_eq!(c["decimal_block_rows"], rows);
                if workers == 1 {
                    assert_eq!(c["aggregate_range_rows"], 0);
                }
            } else {
                let small = (0..ROWS).filter(|r| (3..6).contains(&(r % 11))).count() as u64;
                assert_eq!(c["expression_decimal_direct_rows"], 0);
                assert_eq!(c["expression_decimal_tile_rows"], rows + small);
                assert_eq!(c["expression_decimal_rows"], 2 * (rows + small));
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                initial
            );
            drop(prepared);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}
