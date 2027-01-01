//! Real source values, exact coverage, operation completion and final ownership.

use super::*;
use arrow_array::{Float64Array, Int64Array, StringArray};
use arrow_schema::{Field, Schema};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use shardloom_core::ColumnRef;
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
use vortex::array::{ArrayRef, VortexSessionExecute as _};

mod boundaries;
mod integer_mixed;

struct Fixture {
    directory: PathBuf,
    rows: usize,
}

impl Fixture {
    fn new(rows: usize, group_rows: usize) -> Self {
        let fixture = Self::empty(rows);
        fixture.write(group_rows, 0);
        fixture
    }
    fn empty(rows: usize) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "shardloom-column-coverage-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&directory).unwrap();
        Self { directory, rows }
    }
    fn path(&self) -> PathBuf {
        self.directory.join("input.parquet")
    }
    fn write(&self, group_rows: usize, delta: i64) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, true),
            Field::new("c", DataType::Float64, true),
            Field::new("text", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..self.rows).map(|row| i64::try_from(row).unwrap() + delta),
                )),
                Arc::new(Int64Array::from_iter((0..self.rows).map(|row| {
                    (!row.is_multiple_of(7)).then_some(-(i64::try_from(row).unwrap()))
                }))),
                Arc::new(Float64Array::from_iter((0..self.rows).map(|row| {
                    (!row.is_multiple_of(5)).then_some(f64::from(u32::try_from(row).unwrap()) + 0.5)
                }))),
                Arc::new(StringArray::from_iter((0..self.rows).map(|row| {
                    (!row.is_multiple_of(3)).then(|| format!("row-{row}-λ"))
                }))),
            ],
        )
        .unwrap();
        self.write_batch(&batch, group_rows);
    }
    fn write_batch(&self, batch: &RecordBatch, group_rows: usize) {
        let mut writer = ArrowWriter::try_new(
            fs::File::create(self.path()).unwrap(),
            batch.schema(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(group_rows))
                    .build(),
            ),
        )
        .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.directory).unwrap();
    }
}

fn demand(names: &[&str], prefix: Option<u64>) -> SourceDemand {
    SourceDemand {
        projection: ProjectionRequest::Columns(
            names
                .iter()
                .map(|name| ColumnRef::new(*name).unwrap())
                .collect(),
        ),
        max_rows: prefix,
        ..SourceDemand::default()
    }
}

fn validate(
    array: &ArrayRef,
    first: u64,
    names: &[&str],
    delta: i64,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let mut execution = context.native_session().create_execution_ctx();
    for &name in names {
        let field = crate::local_primitives::logical_field_from_native_array(array, name)?;
        for offset in 0..array.len() {
            let row = usize::try_from(first).unwrap() + offset;
            let value = field
                .execute_scalar(offset, &mut execution)
                .map_err(failed)?;
            match name {
                "a" => assert_eq!(
                    value.as_primitive().as_::<i64>(),
                    Some(i64::try_from(row).unwrap() + delta)
                ),
                "b" => assert_eq!(
                    value.as_primitive().as_::<i64>(),
                    (!row.is_multiple_of(7)).then_some(-(i64::try_from(row).unwrap()))
                ),
                "c" => assert_eq!(
                    value.as_primitive().as_::<f64>(),
                    (!row.is_multiple_of(5))
                        .then_some(f64::from(u32::try_from(row).unwrap()) + 0.5)
                ),
                "text" => assert_eq!(
                    value.as_utf8().value().map(|text| text.as_str().to_owned()),
                    (!row.is_multiple_of(3)).then(|| format!("row-{row}-λ"))
                ),
                _ => panic!("unknown fixture field"),
            }
        }
    }
    Ok(())
}

fn read_in(
    session: &ResidentVortexSession,
    fixture: &Fixture,
    names: &[&str],
    prefix: Option<u64>,
    delta: i64,
    context: &NativeExecutionContext<'_>,
    mut after_batch: impl FnMut(usize) -> Result<()>,
) -> Result<ColumnarReadReport> {
    // New metadata admission every time: pointer identity cannot provide a hit.
    let source = LocalColumnarSource::admit(
        &fixture.path(),
        "parquet",
        context.memory(),
        context.cancellation(),
    )?;
    let prepared = source.prepare(&demand(names, prefix), session, context.cancellation())?;
    let mut reader = prepared.open(context)?;
    let mut rows = 0;
    let mut batches = 0;
    while let Some((native, first)) = reader.next_native_located(session, context)? {
        assert_eq!(first, rows);
        let witness = native.batch_release_witness()?;
        validate(native.batch_array(context)?, first, names, delta, context)?;
        rows += native.row_count() as u64;
        drop(native);
        assert_eq!(
            witness.strong_count(),
            0,
            "delivery metadata must not become cache metadata"
        );
        batches += 1;
        after_batch(batches)?;
    }
    assert_eq!(rows, (fixture.rows as u64).min(prefix.unwrap_or(u64::MAX)));
    source.validate_generation_controlled(context.cancellation())?;
    reader.report()
}

fn read(
    session: &ResidentVortexSession,
    fixture: &Fixture,
    names: &[&str],
    prefix: Option<u64>,
) -> ColumnarReadReport {
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            read_in(session, fixture, names, prefix, 0, context, |_| Ok(()))
        })
        .unwrap()
}

#[test]
fn wide_coverage_charges_each_fragment_schema_once_across_misses_and_hits() {
    let fixture = Fixture::new(3, 3);
    let names = (0..257).map(|i| format!("x{i}")).collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter(names.iter().enumerate().map(|(index, name)| {
        let n = i64::try_from(index).unwrap();
        (
            name,
            Arc::new(Int64Array::from(vec![Some(n), None, Some(-n)])) as arrow_array::ArrayRef,
        )
    }))
    .unwrap();
    fixture.write_batch(&batch, 3);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let fields = names.iter().map(String::as_str).collect::<Vec<_>>();
    // Preserve the original 64/128 checks. The final partial request adds
    // another 129 columns in a single completed record. All three records
    // must supply their original fields to the last read.
    for (width, hits) in [(64, 0), (128, 64), (128, 128), (257, 128), (257, 257)] {
        let names = &fields[..width];
        let report = session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let source = LocalColumnarSource::admit(
                    &fixture.path(),
                    "parquet",
                    ctx.memory(),
                    ctx.cancellation(),
                )?;
                let prepared =
                    source.prepare(&demand(names, None), &session, ctx.cancellation())?;
                let mut reader = prepared.open(ctx)?;
                let (native, first) = reader.next_native_located(&session, ctx)?.unwrap();
                assert_eq!((first, native.row_count()), (0, 3));
                let witness = native.batch_release_witness()?;
                let mut execution = ctx.native_session().create_execution_ctx();
                for (index, name) in names.iter().enumerate() {
                    let field = crate::local_primitives::logical_field_from_native_array(
                        native.batch_array(ctx)?,
                        name,
                    )?;
                    let n = i64::try_from(index).unwrap();
                    for (row, expected) in [Some(n), None, Some(-n)].into_iter().enumerate() {
                        let value = field.execute_scalar(row, &mut execution).map_err(failed)?;
                        assert_eq!(value.as_primitive().as_::<i64>(), expected);
                    }
                }
                drop(native);
                assert_eq!(witness.strong_count(), 0);
                assert!(reader.next_native_located(&session, ctx)?.is_none());
                source.validate_generation_controlled(ctx.cancellation())?;
                reader.report()
            })
            .unwrap();
        assert_eq!(report.native_coverage_field_rows, hits * 3);
        assert!(report.native_coverage_retained_bytes <= (64 << 20) / 16);
        if hits == width as u64 {
            assert_eq!(
                (
                    report.rows_decoded,
                    report.row_groups_read,
                    report.data_read_bytes
                ),
                (0, 0, 0)
            );
        } else {
            assert_eq!(report.rows_decoded, 3);
            assert!(report.data_read_bytes > 0);
        }
    }
}

#[test]
fn optional_coverage_cannot_deny_a_wide_cold_or_warm_delivery() {
    let fixture = Fixture::new(3, 3);
    let batch = RecordBatch::try_from_iter((0..257).map(|index| {
        (
            format!("x{index}"),
            Arc::new(Int64Array::from(vec![index, 0, -index])) as arrow_array::ArrayRef,
        )
    }))
    .unwrap();
    fixture.write_batch(&batch, 3);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    for (pressure, expected_decoded) in [(true, 3), (false, 3), (false, 0), (true, 3), (false, 0)] {
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let source = LocalColumnarSource::admit(
                    &fixture.path(),
                    "parquet",
                    ctx.memory(),
                    ctx.cancellation(),
                )?;
                let prepared =
                    source.prepare(&SourceDemand::default(), &session, ctx.cancellation())?;
                let mut reader = prepared.open(ctx)?;
                // Leave space for one ordinary intake, but not a second wide set
                // of wrappers for optional retention and independent delivery.
                let snapshot = pool.snapshot();
                let _held = pressure
                    .then(|| {
                        pool.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - (6 << 20))
                    })
                    .transpose()?;
                let (native, first) = reader.next_native_located(&session, ctx)?.unwrap();
                assert_eq!((first, native.row_count()), (0, 3));
                let witness = native.batch_release_witness()?;
                let mut execution = ctx.native_session().create_execution_ctx();
                for index in [0, 128, 256] {
                    let field = crate::local_primitives::logical_field_from_native_array(
                        native.batch_array(ctx)?,
                        &format!("x{index}"),
                    )?;
                    let value = field.execute_scalar(2, &mut execution).map_err(failed)?;
                    assert_eq!(value.as_primitive().as_::<i64>(), Some(-index));
                }
                drop(native);
                assert_eq!(witness.strong_count(), 0);
                assert!(reader.next_native_located(&session, ctx)?.is_none());
                source.validate_generation_controlled(ctx.cancellation())?;
                let report = reader.report()?;
                assert_eq!(report.rows_decoded, expected_decoded);
                assert_eq!(
                    report.native_coverage_field_rows,
                    (3 - expected_decoded) * 257
                );
                Ok(())
            })
            .unwrap();
    }
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn coverage_matches_requested_positions_and_refuses_uncredited_metadata() {
    use crate::resident_session::columnar_coverage::Region;
    let fixture = Fixture::new(17, 17);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    assert_eq!(read(&session, &fixture, &["c", "a"], None).rows_decoded, 17);
    assert_eq!(read(&session, &fixture, &["b"], None).rows_decoded, 17);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let source = LocalColumnarSource::admit(
                &fixture.path(),
                "parquet",
                ctx.memory(),
                ctx.cancellation(),
            )?;
            let identity = &source.files[0].identity;
            let (store, operation) = ctx.columnar_coverage().unwrap();
            let region = Region {
                index: 0,
                first_row: 0,
                rows: 17,
            };
            let baseline = pool.snapshot().reserved_bytes;
            // Only physical-order, unique columns can be published. Acquisitions
            // may repeat positions and mix hits and misses in caller order.
            for fields in [[2, 0], [2, 2]] {
                assert!(store.begin(identity, region, &fields, operation).is_none());
            }
            let lookup = || store.acquire(identity, region, &[2, 3, 1, 0, 2, 3], operation);
            let acquired = lookup().unwrap();
            assert_eq!(acquired.missing, [3, 3]);
            let positions: Vec<_> = acquired
                .hits
                .iter()
                .map(|hit| hit.as_ref().map(|hit| (hit.field, hit.charged_fields)))
                .collect();
            assert_eq!(
                positions,
                [
                    Some((1, 3)),
                    None,
                    Some((0, 1)),
                    Some((0, 0)),
                    Some((1, 0)),
                    None
                ]
            );
            drop(acquired);
            assert_eq!(pool.snapshot().reserved_bytes, baseline);
            let pressure = pool.reserve(pool.snapshot().limit_bytes - baseline - 32 * 1024)?;
            assert!(lookup().is_none());
            assert!(store.begin(identity, region, &[3], operation).is_none());
            drop(pressure);
            assert_eq!(lookup().unwrap().missing, [3, 3]);
            assert_eq!(pool.snapshot().reserved_bytes, baseline);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn source_projection_keeps_physical_order_and_validates_hidden_predicates() {
    use shardloom_core::{ComparisonOp, StatValue};
    let fixture = Fixture::new(17, 17);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let pool = session.shared_memory_pool();
    let source = LocalColumnarSource::admit(&fixture.path(), "parquet", &pool, &token).unwrap();
    let baseline = pool.snapshot().reserved_bytes;
    let predicate = |name| PredicateExpr::Compare {
        column: ColumnRef::new(name).unwrap(),
        op: ComparisonOp::Eq,
        value: StatValue::Int64(3),
    };
    let mut request = demand(&["text", "b", "b"], None);
    request.predicates = vec![Some(PredicateExpr::And(vec![
        predicate("b"),
        predicate("a"),
    ]))];
    let prepare = |request: &SourceDemand| source.prepare(request, &session, &token);
    assert_eq!(prepare(&request).unwrap().projection, [0, 1, 3]);
    request.projection = ProjectionRequest::All;
    assert_eq!(prepare(&request).unwrap().projection, [0, 1, 2, 3]);
    request.predicates = vec![Some(PredicateExpr::And(vec![
        predicate("a"),
        predicate("unknown"),
    ]))];
    for invalid in [request, demand(&["b", "unknown"], None)] {
        let error = prepare(&invalid).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("demand references an unknown source column")
        );
    }
    let error = prepare(&demand(&[], None)).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("requires a row-bearing source column")
    );
    assert_eq!(pool.snapshot().reserved_bytes, baseline);
}

#[test]
fn columnar_coverage_fresh_bindings_align_nullable_native_fragments() {
    let fixture = Fixture::new(17_003, 9_001);
    let session = ResidentVortexSession::new(512 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let cold = read(&session, &fixture, &["a", "b"], None);
    assert_eq!(
        (cold.rows_decoded, cold.native_coverage_field_rows),
        (17_003, 0)
    );
    let partial = read(&session, &fixture, &["b", "text"], None);
    assert_eq!(partial.rows_decoded, 17_003);
    assert_eq!(
        (
            partial.native_coverage_regions,
            partial.native_coverage_field_rows
        ),
        (2, 17_003)
    );
    let hit = read(&session, &fixture, &["text", "a", "b"], None);
    assert_eq!(
        (hit.rows_decoded, hit.row_groups_read, hit.data_read_bytes),
        (0, 0, 0)
    );
    assert_eq!(hit.native_coverage_field_rows, 17_003 * 3);
    assert!(hit.native_coverage_retained_bytes <= 32 << 20);
    drop(session);
    assert_eq!(
        pool.snapshot().reserved_bytes,
        0,
        "optional arrays must not retain the session"
    );
}

fn read_integer_input(
    session: &ResidentVortexSession,
    fixture: &Fixture,
    names: &[&str],
    context: &NativeExecutionContext<'_>,
) -> Result<ColumnarReadReport> {
    use vortex::array::dtype::PType;
    let source = LocalColumnarSource::admit(
        &fixture.path(),
        "parquet",
        context.memory(),
        context.cancellation(),
    )?;
    let prepared = source.prepare(&demand(names, None), session, context.cancellation())?;
    let columns = names
        .iter()
        .map(|name| IntegerColumn {
            name,
            ptype: PType::I64,
            needs_sum: true,
            needs_bounds: true,
            facts: IntegerFacts::default(),
        })
        .collect::<Vec<_>>();
    let plan = prepared
        .bind_integers(&columns, context)?
        .expect("complete integer projection");
    let partial = plan.read(0..prepared.row_group_count(), context)?;
    for (slot, out) in plan.slots.values.iter().zip(&partial.totals.values) {
        let name = names[slot.column];
        let values = (0..fixture.rows).filter_map(|i| match name {
            "a" => Some(i64::try_from(i).unwrap()),
            "b" if i.is_multiple_of(7) => None,
            "b" => Some(-i64::try_from(i).unwrap()),
            _ => panic!("unknown input"),
        });
        let facts = out.reduction.facts();
        assert_eq!(facts.count, values.clone().count() as u64);
        assert_eq!(facts.sum, Some(values.clone().map(i128::from).sum()));
        assert_eq!(facts.bounds, values.clone().min().zip(values.max()));
    }
    let valid = partial
        .totals
        .values
        .iter()
        .map(|d| d.reduction.facts().count)
        .sum::<u64>();
    assert_eq!((partial.work.codes + partial.work.plain) as u64, valid);
    assert!(partial.work.dictionary_entries > 0 && partial.work.repeated <= partial.work.codes);
    assert_eq!(partial.work.to_plain, 0);
    assert_eq!(partial.work.plain, 0);
    assert_eq!(partial.report.rows_decoded, fixture.rows as u64);
    assert_eq!(
        partial.report.selected_chunk_bytes_read,
        partial.report.data_read_bytes
    );
    assert_eq!(partial.report.native_coverage_field_rows, 0);
    prepared.complete_region_selection(context)?;
    Ok(partial.report)
}

#[test]
fn integer_pages_widen_using_only_new_blocks_then_lend_input_to_ordinary_decode() {
    let fixture = Fixture::new(32_773, 8193);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let read_blocks = |names: &[&str]| {
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                read_integer_input(&session, &fixture, names, ctx)
            })
            .unwrap()
    };
    let a = read_blocks(&["a"]);
    let ab = read_blocks(&["b", "a"]);
    assert_eq!(a.data_read_requests, 5);
    assert_eq!(ab.data_read_requests, 5);
    assert!(a.data_read_bytes > 0 && ab.data_read_bytes > 0);
    assert_eq!(read_blocks(&["a", "b"]).data_read_requests, 0);
    assert!(pool.snapshot().reserved_bytes <= (64 << 20) / 16);
    let native = read(&session, &fixture, &["a", "b"], None);
    assert_eq!((native.data_read_bytes, native.rows_decoded), (0, 32_773));
    assert_eq!(native.native_coverage_field_rows, 0);
    let warm = read(&session, &fixture, &["b"], None);
    assert_eq!(
        (warm.rows_decoded, warm.native_coverage_field_rows),
        (0, 32_773)
    );
    pool.reclaim_optional_memory();
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    let cold = read_blocks(&["a", "b"]);
    assert_eq!(a.data_read_bytes + ab.data_read_bytes, cold.data_read_bytes);
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn integer_pages_only_publish_after_success_and_retire_changed_generations() {
    let fixture = Fixture::new(8_213, 8192);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let token = CancellationToken::default();
    let error = session.with_native_execution_context(&token, |ctx| {
        let first = read_integer_input(&session, &fixture, &["a"], ctx)?;
        let second = read_integer_input(&session, &fixture, &["a"], ctx)?;
        assert_eq!(first.data_read_requests, 2);
        assert_eq!(second.data_read_bytes, first.data_read_bytes);
        token.cancel();
        ctx.check_cancelled()
    });
    assert!(error.is_err());
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let third = read_integer_input(&session, &fixture, &["a"], ctx)?;
            assert_eq!(third.data_read_requests, 2);
            Ok(())
        })
        .unwrap();
    fs::rename(fixture.path(), fixture.directory.join("old")).unwrap();
    fixture.write(8192, 1000);
    let other = session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            read_in(&session, &fixture, &["a"], None, 1000, ctx, |_| Ok(()))
        })
        .unwrap();
    assert_eq!(other.data_read_requests, 2);
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn integer_pages_pressure_drops_siblings_and_revokes_unpublished_input() {
    use parquet::file::reader::ChunkReader as _;
    let fixture = Fixture::new(8192, 8192);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let run = |names: &[&str]| {
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                read_integer_input(&session, &fixture, names, ctx)
            })
            .unwrap()
    };
    let cold = run(&["a", "b"]);
    assert_eq!(cold.data_read_requests, 2);
    let alias = session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let source = LocalColumnarSource::admit(
                &fixture.path(),
                "parquet",
                ctx.memory(),
                ctx.cancellation(),
            )?;
            let file = source.parquet_file(0);
            let input = ctx.local_source_reader(
                Arc::clone(file.identity),
                Arc::new(LocalReadMetrics::default()),
            )?;
            let group = file.metadata.metadata().row_group(0);
            let geometry = SourceGroup {
                file: 0,
                index: 0,
                first_row: 0,
                rows: 8192,
            };
            let mask = ProjectionMask::leaves(file.metadata.parquet_schema(), [0, 2]);
            let chunks = chunks::SelectedChunks::read(&input, group, &mask, geometry, ctx, true)?;
            let (start, size) = group.column(0).byte_range();
            assert_eq!(chunks.total_bytes(), group.column(2).byte_range().1);
            let slice = chunks.get_bytes(start, 1).unwrap();
            pool.reclaim_optional_memory();
            assert!(chunks.stage_verified(ctx).is_none());
            Ok((slice, size))
        })
        .unwrap();
    // Only one compressed allocation remains, including the bytes outside
    // the survivor's one-byte window. Its sibling is no longer pinned.
    assert_eq!(alias.0.len(), 1);
    assert!(alias.1 < cold.data_read_bytes);
    assert_eq!(pool.snapshot().reserved_bytes, alias.1);
    drop(alias);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    assert_eq!(run(&["a", "b"]).data_read_requests, 2);
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn integer_pages_yield_to_partial_coverage_and_tight_grants() {
    use vortex::array::dtype::PType;
    let fixture = Fixture::new(32_773, 8193);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let check = |prefix, tight| {
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let source = LocalColumnarSource::admit(
                    &fixture.path(),
                    "parquet",
                    ctx.memory(),
                    ctx.cancellation(),
                )?;
                let prepared =
                    source.prepare(&demand(&["a", "b"], prefix), &session, ctx.cancellation())?;
                let columns = ["b", "a"].map(|name| IntegerColumn {
                    name,
                    ptype: PType::I64,
                    needs_sum: true,
                    needs_bounds: false,
                    facts: IntegerFacts::default(),
                });
                let before = pool.snapshot().reserved_bytes;
                let grant = if tight {
                    Some(pool.reserve(pool.snapshot().limit_bytes - before - 32 * 1024)?)
                } else {
                    None
                };
                let admitted = prepared.bind_integers(&columns, ctx)?.is_some();
                drop(grant);
                assert_eq!(pool.snapshot().reserved_bytes, before);
                Ok(admitted)
            })
            .unwrap()
    };
    assert!(check(None, false));
    assert!(!check(Some(111), false));
    assert!(!check(None, true));
    assert_eq!(read(&session, &fixture, &["b"], None).rows_decoded, 32_773);
    assert!(!check(None, false));
    let combined = read(&session, &fixture, &["a", "b"], None);
    assert_eq!(combined.native_coverage_field_rows, 32_773);
    assert!(!check(None, false));
    pool.reclaim_optional_memory();
    assert!(check(None, false));
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn columnar_coverage_prefix_does_not_publish_incomplete_regions() {
    let fixture = Fixture::new(37, 17);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let prefix = read(&session, &fixture, &["a"], Some(5));
    assert_eq!(
        (prefix.rows_decoded, prefix.native_coverage_field_rows),
        (5, 0)
    );
    let full = read(&session, &fixture, &["a"], None);
    assert_eq!(
        (full.rows_decoded, full.native_coverage_field_rows),
        (37, 0)
    );
    let reused = read(&session, &fixture, &["a"], Some(22));
    assert_eq!(
        (reused.rows_decoded, reused.native_coverage_field_rows),
        (0, 22)
    );
    let empty = read(&session, &fixture, &["a"], Some(0));
    assert_eq!(
        (
            empty.rows_decoded,
            empty.native_coverage_field_rows,
            empty.data_read_bytes
        ),
        (0, 0, 0)
    );
}

#[test]
fn columnar_coverage_failed_and_cancelled_operations_publish_nothing() {
    let fixture = Fixture::new(37, 17);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let cancellation = CancellationToken::default();
    let cancelled = session.with_native_execution_context(&cancellation, |context| {
        read_in(&session, &fixture, &["a"], None, 0, context, |batch| {
            if batch == 2 {
                cancellation.cancel();
            }
            Ok(())
        })
    });
    assert!(cancelled.is_err());
    assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
    let failed: Result<()> =
        session.with_native_execution_context(&CancellationToken::default(), |context| {
            let report = read_in(&session, &fixture, &["a"], None, 0, context, |_| Ok(()))?;
            assert_eq!(report.native_coverage_field_rows, 0);
            Err(failed("deliberate final-consumer failure"))
        });
    assert!(failed.is_err());
    assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
    assert_eq!(
        read(&session, &fixture, &["a"], None).native_coverage_field_rows,
        0
    );
    assert_eq!(
        read(&session, &fixture, &["a"], None).native_coverage_field_rows,
        37
    );
}

#[test]
fn columnar_coverage_pressure_revokes_pending_publication() {
    let fixture = Fixture::new(17_003, 17_003);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            read_in(&session, &fixture, &["a", "c"], None, 0, context, |batch| {
                if batch == 1 {
                    pool.reclaim_optional_memory();
                }
                Ok(())
            })
        })
        .unwrap();
    let after = read(&session, &fixture, &["a", "c"], None);
    assert_eq!(
        (after.rows_decoded, after.native_coverage_field_rows),
        (17_003, 0)
    );
    assert_eq!(read(&session, &fixture, &["a", "c"], None).rows_decoded, 0);
}

#[test]
fn columnar_coverage_held_native_slice_survives_eviction_and_session_drop() {
    let fixture = Fixture::new(37, 17);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    read(&session, &fixture, &["a", "text"], None);
    let retained = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let source = LocalColumnarSource::admit(
                &fixture.path(),
                "parquet",
                context.memory(),
                context.cancellation(),
            )?;
            let prepared = source.prepare(
                &demand(&["a", "text"], None),
                &session,
                context.cancellation(),
            )?;
            let mut reader = prepared.open(context)?;
            let (native, first) = reader.next_native_located(&session, context)?.unwrap();
            assert_eq!(first, 0);
            let array = native.batch_array(context)?.slice(3..9).map_err(failed)?;
            pool.reclaim_optional_memory();
            validate(&array, 3, &["a", "text"], 0, context)?;
            Ok(array)
        })
        .unwrap();
    drop(session);
    assert!(
        pool.snapshot().reserved_bytes > 0,
        "retained result still owns backing and metadata"
    );
    drop(retained);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn columnar_coverage_source_replacement_and_new_session_miss() {
    let fixture = Fixture::new(37, 17);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    read(&session, &fixture, &["a"], None);
    fs::rename(fixture.path(), fixture.directory.join("old.parquet")).unwrap();
    fixture.write(17, 1_000);
    let changed = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            read_in(&session, &fixture, &["a"], None, 1_000, context, |_| Ok(()))
        })
        .unwrap();
    assert_eq!(
        (changed.rows_decoded, changed.native_coverage_field_rows),
        (37, 0)
    );
    let fresh = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let reopened = fresh
        .with_native_execution_context(&CancellationToken::default(), |context| {
            read_in(&fresh, &fixture, &["a"], None, 1_000, context, |_| Ok(()))
        })
        .unwrap();
    assert_eq!(reopened.native_coverage_field_rows, 0);
}

#[test]
fn columnar_coverage_serving_sessions_keep_independent_readers() {
    let fixture = Fixture::new(37, 17);
    let session = ResidentVortexSession::with_serving_policy(
        64 << 20,
        2,
        crate::resident_session::ResidentServingPolicy::default(),
    )
    .unwrap();
    for _ in 0..2 {
        let report = read(&session, &fixture, &["a"], None);
        assert_eq!(
            (
                report.rows_decoded,
                report.native_coverage_field_rows,
                report.native_coverage_retained_bytes
            ),
            (37, 0, 0)
        );
    }
}
