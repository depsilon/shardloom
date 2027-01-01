//! Untimed, same-program comparisons at a completed consumer boundary.
//! Only a frozen, synchronous aggregate over held native input can be
//! captured here. Workers, one-shot producers and other plans never replay.
use super::aggregate_tests::{aggregate, measure};
use super::*;
use crate::{
    local_primitives::{
        collect::JsonRows,
        native_relational_aggregate::{Program, capture},
    },
    native_physical_observation::{Scope, Work},
};
use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};
use std::sync::Arc;
use vortex::array::arrays::{
    ChunkedArray, DictArray, Primitive, Struct, struct_::StructArrayExt as _,
};

#[path = "local_primitive_relational_computation_shape_tests.rs"]
mod shapes;

#[path = "local_primitive_relational_computation_day_tests.rs"]
mod day;

const ROWS: i64 = 32_789;
const TILE: usize = 1024;
const CONTROLS: [(&str, Option<usize>, bool, bool); 5] = [
    ("B", None, false, false),
    ("C", None, true, false),
    ("D", Some(TILE), true, false),
    ("E", Some(TILE), true, true),
    ("F", Some(TILE), false, true),
];

fn value(row: i64) -> Option<i64> {
    (row % 7 != 0).then_some(row % 97 - 48)
}

fn fixture(encoded: bool) -> Fixture {
    let groups = if encoded {
        let codes = PrimitiveArray::from_iter((0..ROWS).map(|i| u8::try_from(i % 5).unwrap()));
        DictArray::try_new(
            codes.into_array(),
            PrimitiveArray::from_iter(0..5_i64).into_array(),
        )
        .unwrap()
        .into_array()
    } else {
        PrimitiveArray::from_iter((0..ROWS).map(|i| i % 5)).into_array()
    };
    Fixture::new(
        StructArray::from_fields(&[
            ("g", groups),
            (
                "amount",
                PrimitiveArray::from_option_iter((0..ROWS).map(value)).into_array(),
            ),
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

fn prepare(source: &Fixture) -> PreparedVortexRelational {
    let VortexRelationalPlan::Scan(mut scan) = source.scan() else {
        unreachable!()
    };
    scan.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("keep").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::Int64(2),
    });
    scan.projection = shardloom_plan::ProjectionRequest::Columns(
        ["g", "amount"]
            .map(|name| ColumnRef::new(name).unwrap())
            .into(),
    );
    let plan = aggregate(
        VortexRelationalPlan::Scan(scan),
        &["g"],
        vec![
            measure("count", None, "n"),
            measure("sum", Some("amount"), "total"),
            measure("avg", Some("amount"), "mean"),
        ],
    );
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
    policy.resource_envelope.memory_budget_bytes = 64 << 20;
    prepare_relational(&plan, policy).unwrap()
}

fn program(prepared: &PreparedVortexRelational) -> &Program {
    assert!(prepared.batch_sources.is_empty());
    assert!(!prepared.sources.is_empty());
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("expected static plan")
    };
    let NodeKind::Aggregate {
        spec,
        expansion: None,
        count_partial: false,
        ..
    } = &root.kind
    else {
        panic!("capture requires the original aggregate consumer")
    };
    assert!(spec.merges_exact_ranges() && spec.prefix.is_none());
    spec
}

fn check_answer(output: &ArrayRef, ctx: &NativeExecutionContext<'_>) {
    let mut execution = ctx.native_session().create_execution_ctx();
    let batch = output.as_opt::<Struct>().unwrap();
    assert_eq!(output.len(), 5);
    // The first surviving row has key 3. Compare the original encounter order.
    for (position, key) in [3, 4, 0, 1, 2].into_iter().enumerate() {
        let mut rows = 0;
        let mut valid = 0;
        let mut sum = 0;
        for row in (0..ROWS).filter(|row| row % 11 > 2 && row % 5 == key) {
            rows += 1;
            if let Some(v) = value(row) {
                valid += 1;
                sum += i32::try_from(v).unwrap();
            }
        }
        let mut at = |column| {
            batch
                .unmasked_field(column)
                .execute_scalar(position, &mut execution)
                .unwrap()
        };
        assert_eq!(at(0).as_primitive().as_::<i64>(), Some(key));
        assert_eq!(at(1).as_primitive().as_::<u64>(), Some(rows));
        assert_eq!(at(2).as_primitive().as_::<f64>(), Some(f64::from(sum)));
        assert_eq!(
            at(3).as_primitive().as_::<f64>(),
            Some(f64::from(sum) / f64::from(valid))
        );
    }
}

type Verify = fn(&ArrayRef, &NativeExecutionContext<'_>);

struct Original {
    verify: Verify,
    batches: ReservedVec<ArrayRef>,
    output: Budgeted<String>,
    work: serde_json::Value,
}

fn original(prepared: &PreparedVortexRelational, token: &CancellationToken) -> Result<Original> {
    collect_original(prepared, token, check_answer)
}

fn collect_original(
    prepared: &PreparedVortexRelational,
    token: &CancellationToken,
    verify: Verify,
) -> Result<Original> {
    let spec = program(prepared);
    prepared
        .session
        .with_sources_execution(&prepared.sources, token, |ctx| {
            // A and B have identical single-lane grants. No workers are hidden
            // from capture, and validation still runs before and after the call.
            let _single = ctx.lease_background(ctx.compute_lanes() - 1)?;
            let mut output = JsonRows::new(ctx.memory(), 1 << 20, true)?;
            let (execution, batches) = capture::during(spec, ctx, || {
                prepared
                    .consume_in_context(
                        ctx,
                        BATCH_ROWS,
                        FileScanBatching::Output,
                        None,
                        |_, _| Ok(()),
                        &mut |batch| {
                            verify(&batch, ctx);
                            output.append_native(&batch, ctx)
                        },
                    )?
                    .finish_file_evidence(ctx)
            })?;
            let cert = &execution.native_io_certificate;
            assert!(cert.is_certified() && !cert.fallback_attempted);
            let work: serde_json::Value = serde_json::from_str(
                cert.source_pushdown_report
                    .proof_basis
                    .split_ascii_whitespace()
                    .find_map(|t| t.strip_prefix("native_completed_v1="))
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(work["counts"]["workers_completed"], 0);
            assert_eq!(
                work["computation"]["aggregate_batches"],
                batches.values.len()
            );
            assert_eq!(
                work["computation"]["publication_rows"],
                work["computation"]["aggregate_output_rows"]
            );
            if spec.groups.is_empty() {
                assert_eq!(work["computation"]["aggregate_output_rows"], 1);
                assert_eq!(work["counts"]["finalized_groups"], 0);
            } else {
                assert_eq!(
                    work["computation"]["aggregate_output_rows"],
                    work["counts"]["finalized_groups"]
                );
            }
            assert_eq!(work["computation"]["publication_batches"], 1);
            assert_eq!(
                work["counts"]["aggregate_value_rows"],
                batches.values.iter().map(ArrayRef::len).sum::<usize>()
            );
            assert!(batches.values.len() > 1);
            let output = output.finish()?;
            Ok(Original {
                verify,
                batches,
                output,
                work,
            })
        })
}

// The original record slots retain their credited buffers throughout F.
// ChunkedArray's offsets and the wrapper descriptors need separate credit.
struct Tiles {
    batches: ReservedVec<ArrayRef>,
    _structure: Option<MemoryLease>,
}

impl Tiles {
    fn new(
        source: &[ArrayRef],
        width: Option<usize>,
        flatten: bool,
        ctx: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let total = source.iter().map(ArrayRef::len).sum::<usize>();
        let count = width.map_or(source.len(), |size| total.div_ceil(size));
        let structure = if width.is_some() {
            Some(Self::structure_credit(source, count, ctx)?)
        } else {
            None
        };
        let mut batches = ReservedVec::new(ctx.memory())?;
        let dtype = source[0].dtype();
        let mut push = |array: ArrayRef| {
            ctx.check_cancelled()?;
            let batch = if flatten {
                let flat = detach_batch(&array, ctx)?;
                let record = flat.as_opt::<Struct>().expect("flat typed record");
                for column in 0..dtype.as_struct_fields_opt().unwrap().nfields() {
                    let value = record.unmasked_field(column);
                    assert!(
                        value.is::<Primitive>()
                            || crate::native_provider_memory::decimal::Leaf::bind(value)
                                .is_some_and(|leaf| leaf.buffer_handle().as_host_opt().is_some())
                    );
                }
                flat
            } else {
                array
            };
            assert_eq!(batch.dtype(), dtype);
            batches.push(batch)
        };
        if let Some(width) = width {
            let all = ChunkedArray::try_new(source.iter().cloned(), dtype.clone())
                .map_err(vortex_error)?
                .into_array();
            for start in (0..total).step_by(width) {
                push(
                    all.slice(start..total.min(start + width))
                        .map_err(vortex_error)?,
                )?;
            }
        } else {
            for array in source {
                push(array.clone())?;
            }
        }
        assert_eq!(batches.values.len(), count);
        Ok(Self {
            batches,
            _structure: structure,
        })
    }

    fn structure_credit(
        source: &[ArrayRef],
        count: usize,
        ctx: &NativeExecutionContext<'_>,
    ) -> Result<MemoryLease> {
        // Follow the native output buffer's schema and offset allowance.
        // Original chunks, the composite and all its cuts may coexist.
        let schema = crate::native_payload_schema::schema_bytes(source[0].dtype(), ctx)?;
        let slots = source
            .len()
            .checked_add(count)
            .and_then(|n| n.checked_add(1))
            .expect("bounded fixture");
        let bytes = u64::try_from(slots)
            .unwrap()
            .checked_mul(2 * 128)
            .and_then(|n| n.checked_add(schema.checked_mul(2 * (count as u64 + 1))?))
            .expect("bounded fixture");
        ctx.memory().reserve(bytes)
    }
}

fn run_held(
    prepared: &PreparedVortexRelational,
    source: &Original,
    tiles: &Arc<Tiles>,
    multi: bool,
    token: &CancellationToken,
) -> Result<Work> {
    let program = program(prepared);
    prepared
        .session
        .with_native_execution_context(token, |ctx| {
            prepared
                .session
                .with_admitted_sources_execution(&prepared.sources, ctx, |ctx| {
                    let scope = Scope::enter();
                    let mut merged = None;
                    let deliveries = &tiles.batches.values;
                    let rows = deliveries.iter().map(|a| a.len() as u64).sum::<u64>();
                    let mut lanes = 1;
                    if multi {
                        let admission = ranges::admit(
                            &prepared.session,
                            rows,
                            deliveries.len(),
                            1 << 20,
                            1,
                            ctx,
                        )?
                        .expect("control requires a multi-lane grant");
                        lanes = admission.workers;
                        let bound = program.clone();
                        let owners = tiles.clone();
                        admission.run::<(), _, _>(
                            &prepared.session,
                            ctx,
                            move |range, worker, _| {
                                let mut partial = bound.start(worker.memory())?;
                                for array in &owners.batches.values[range] {
                                    partial.consume_batch(array, worker, BATCH_ROWS, false)?;
                                }
                                Ok(partial)
                            },
                            None,
                            |partial| {
                                if let Some(ref mut state) = merged {
                                    native_relational_aggregate::Aggregate::merge_from(
                                        state, partial, ctx, BATCH_ROWS,
                                    )?;
                                } else {
                                    // As in scan_parallel, adopt the first contribution.
                                    merged = Some(partial);
                                }
                                Ok(())
                            },
                        )?;
                    } else {
                        let _single = ctx.lease_background(ctx.compute_lanes() - 1)?;
                        let mut state = program.start(ctx.memory())?;
                        for batch in deliveries {
                            state.consume_batch(batch, ctx, BATCH_ROWS, false)?;
                        }
                        merged = Some(state);
                    }
                    let state = merged.expect("completed reduction");
                    let mut output = JsonRows::new(ctx.memory(), 1 << 20, true)?;
                    state.finish(ctx, BATCH_ROWS, &mut |batch| {
                        (source.verify)(&batch, ctx);
                        output.append_native(&batch, ctx)
                    })?;
                    assert_eq!(output.finish()?.value(), source.output.value());
                    let mut work = Work::default();
                    ctx.observe_physical(|w| work = *w)?;
                    scope.complete(&mut work);
                    check_work(
                        &work,
                        source,
                        program,
                        deliveries.len(),
                        rows,
                        if multi { lanes as u64 } else { 0 },
                    );
                    Ok(work)
                })
        })
}

fn check_work(
    work: &Work,
    source: &Original,
    program: &Program,
    delivery_count: usize,
    rows: u64,
    workers: u64,
) {
    assert_eq!(work.file_scan.executions, 0);
    assert_eq!(work.counts.workers_completed, workers);
    assert_eq!(
        work.counts.partial_merges,
        work.counts.workers_completed.saturating_sub(1)
    );
    assert_eq!(work.counts.aggregate_value_rows, rows);
    assert_eq!(
        source.work["counts"]["finalized_groups"],
        work.counts.finalized_groups
    );
    let counts = &work.computation;
    assert_eq!(counts.aggregate_batches, delivery_count as u64);
    assert_eq!(
        counts.aggregate_states_created,
        work.counts.partial_merges + 1
    );
    if !program.groups.is_empty() {
        assert_eq!(counts.group_ordinal_rows, rows);
        assert_eq!(
            counts.group_key_preparations,
            counts.aggregate_batches * program.groups.len() as u64
        );
    }
    assert_eq!(
        counts.aggregate_output_rows,
        source.work["computation"]["aggregate_output_rows"]
            .as_u64()
            .unwrap()
    );
}

#[test]
fn computation_isolation_same_bound_program_survives_changed_representation_and_lanes() {
    for encoded in [false, true] {
        let source = fixture(encoded);
        let prepared = prepare(&source);
        let grant = prepared.session.shared_memory_pool();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let token = CancellationToken::default();
        let original = original(&prepared, &token).unwrap();
        let saved = &original.batches.values;
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        assert!(baseline > before);
        eprintln!(
            "computation {encoded} A held={} {}",
            baseline - before,
            original.work["computation"]
        );
        let dictionary = |batch: &ArrayRef| {
            batch
                .depth_first_traversal()
                .any(|node| node.is::<vortex::array::arrays::Dict>())
        };
        assert_eq!(saved.iter().any(dictionary), encoded);
        let rows = (0..ROWS).filter(|r| r % 11 > 2).count() as u64;
        assert_eq!(original.work["counts"]["aggregate_value_rows"], rows);
        let mut standard = None;
        for (id, width, flat, multi) in CONTROLS {
            let tiles = prepared
                .session
                .with_native_execution_context(&token, |ctx| {
                    Tiles::new(saved, width, flat, ctx).map(Arc::new)
                })
                .unwrap();
            let held = prepared.snapshot().reserved_without_source_segment_cache();
            assert!(held > baseline);
            assert_eq!(
                tiles.batches.values.iter().any(dictionary),
                encoded && !flat
            );
            if id == "B" {
                for (left, right) in saved.iter().zip(&tiles.batches.values) {
                    assert!(ArrayRef::ptr_eq(left, right));
                }
            }
            let work = run_held(&prepared, &original, &tiles, multi, &token).unwrap();
            drop(tiles);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
            let counts = &work.computation;
            assert!(counts.aggregate_numeric_bound_rows >= rows);
            assert!(counts.aggregate_numeric_reused_rows >= rows);
            if multi {
                assert!(work.counts.partial_groups >= 5);
                assert!(counts.partial_measure_capacity_bytes > 0);
                assert!(counts.existing_group_matches > 0);
                assert!(counts.merge_mapping_entries > 0);
            }
            if width.is_none() {
                assert_eq!(
                    original.work["computation"]["group_ordinal_rows"],
                    work.computation.group_ordinal_rows
                );
                assert_eq!(
                    original.work["computation"]["aggregate_batches"],
                    work.computation.aggregate_batches
                );
            } else {
                assert_eq!(
                    *standard.get_or_insert(work.computation.aggregate_batches),
                    work.computation.aggregate_batches
                );
            }
            eprintln!(
                "computation {encoded} {id} held={} {}",
                held - baseline,
                serde_json::to_string(&work.computation).unwrap()
            );
        }
        drop(original);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
        drop(prepared);
        assert_eq!(grant.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn computation_isolation_releases_credit_on_denial_cancellation_and_replacement() {
    let source = fixture(true);
    let prepared = prepare(&source);
    let pool = prepared.session.shared_memory_pool();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let original = original(&prepared, &token).unwrap();
    let saved = &original.batches.values;
    let held = prepared.snapshot().reserved_without_source_segment_cache();
    let tiles = prepared
        .session
        .with_native_execution_context(&token, |ctx| {
            let entered = prepared.snapshot().reserved_without_source_segment_cache();
            let snapshot = ctx.memory().snapshot();
            let pressure = ctx
                .memory()
                .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 1024)?;
            assert!(Tiles::new(saved, Some(TILE), true, ctx).is_err());
            drop(pressure);
            // Pressure can evict the session's independent segment cache.
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                entered
            );
            Tiles::new(saved, None, false, ctx).map(Arc::new)
        })
        .unwrap();
    let retained = prepared.snapshot().reserved_without_source_segment_cache();
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    assert!(run_held(&prepared, &original, &tiles, false, &cancelled).is_err());
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        retained
    );
    run_held(&prepared, &original, &tiles, false, &token).unwrap();
    source.replace();
    assert!(run_held(&prepared, &original, &tiles, false, &token).is_err());
    drop(tiles);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        held
    );
    drop(original);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn computation_isolation_uneven_deliveries_keep_one_open_state() {
    let source = fixture(true);
    let prepared = prepare(&source);
    let pool = prepared.session.shared_memory_pool();
    let token = CancellationToken::default();
    let original = original(&prepared, &token).unwrap();
    let held = prepared.snapshot().reserved_without_source_segment_cache();
    let saved = &original.batches.values;
    // Empty endpoints, isolated keys, uneven boundaries, many short
    // deliveries, a single delivery larger than the kernel tile, short tail.
    let tiles = prepared
        .session
        .with_native_execution_context(&token, |ctx| {
            let mut batches = ReservedVec::new(ctx.memory())?;
            let credit = Tiles::structure_credit(saved, 36, ctx)?;
            let all = ChunkedArray::try_new(saved.iter().cloned(), saved[0].dtype().clone())
                .map_err(vortex_error)?
                .into_array();
            let mut start = 0;
            for end in (0..32).chain([517, all.len() - 1, all.len(), all.len()]) {
                batches.push(all.slice(start..end).map_err(vortex_error)?)?;
                start = end;
            }
            Ok(Arc::new(Tiles {
                batches,
                _structure: Some(credit),
            }))
        })
        .unwrap();
    for multi in [false, true] {
        let work = run_held(&prepared, &original, &tiles, multi, &token).unwrap();
        assert_eq!(work.computation.aggregate_batches, 36);
        assert_eq!(work.counts.finalized_groups, 5);
        assert_eq!(work.computation.aggregate_states_created > 1, multi);
    }
    drop(tiles);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        held
    );
    drop((original, prepared));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn computation_isolation_late_failure_never_publishes_or_keeps_the_capture() {
    let source = fixture(false);
    let prepared = prepare(&source);
    let pool = prepared.session.shared_memory_pool();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    for cancel in [true, false] {
        let token = CancellationToken::default();
        let mut deliveries = 0;
        let result = prepared
            .session
            .with_sources_execution(&prepared.sources, &token, |ctx| {
                let _single = ctx.lease_background(ctx.compute_lanes() - 1)?;
                capture::during(program(&prepared), ctx, || {
                    prepared
                        .consume_in_context(
                            ctx,
                            BATCH_ROWS,
                            FileScanBatching::Output,
                            None,
                            |_, _| Ok(()),
                            &mut |batch| {
                                check_answer(&batch, ctx);
                                deliveries += 1;
                                if cancel {
                                    token.cancel();
                                    Ok(())
                                } else {
                                    Err(failed("aggregate control consumer stopped"))
                                }
                            },
                        )?
                        .finish_file_evidence(ctx)
                })
            });
        let error = result.err().expect("failed completion").to_string();
        assert_eq!(
            error.contains("aggregate control consumer stopped"),
            !cancel
        );
        assert_eq!(deliveries, 1);
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
    drop(original(&prepared, &CancellationToken::default()).unwrap());
    assert_eq!(prepared.snapshot().completed_executions, 1);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}
