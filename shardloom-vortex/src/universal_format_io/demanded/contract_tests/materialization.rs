//! A request over the same two columns gets the same whole-region plan
//! from independently addressed messages and from held column chunks.

use super::*;
use arrow_ipc::writer::{FileWriter, StreamWriter};

fn ranked_inputs() -> (ParquetFixture, PathBuf, PathBuf) {
    let fixture = ParquetFixture::new("rank-evidence", 2, 2);
    let path = fixture.dir.join("indexed.arrow");
    let stream = fixture.dir.join("sequential.arrow");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]));
    let mut indexed = FileWriter::try_new(fs::File::create(&path).unwrap(), &schema).unwrap();
    let mut sequential =
        StreamWriter::try_new(fs::File::create(&stream).unwrap(), &schema).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(256))
        .build();
    let mut chunks = ArrowWriter::try_new(
        fs::File::create(&fixture.path).unwrap(),
        Arc::clone(&schema),
        Some(props),
    )
    .unwrap();
    for group in 0..12 {
        let values = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    group * 256_i64..(group + 1) * 256,
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..256).map(|i| format!("{group}-{i}-{}", "x".repeat(96))),
                )),
            ],
        )
        .unwrap();
        chunks.write(&values).unwrap();
        indexed.write(&values).unwrap();
        sequential.write(&values).unwrap();
    }
    chunks.close().unwrap();
    indexed.finish().unwrap();
    sequential.finish().unwrap();
    (fixture, path, stream)
}

#[test]
fn ranked_projection_binds_the_same_regions_and_refuses_unpriced_frames() {
    let (fixture, path, stream) = ranked_inputs();
    let token = CancellationToken::default();
    for (file, format, priced) in [
        (&fixture.path, "parquet", true),
        (&path, "arrow-ipc", true),
        (&stream, "arrow-ipc", false),
    ] {
        let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let source = LocalColumnarSource::admit(file, format, &memory, &token).unwrap();
        let prepared = source
            .prepare(&SourceDemand::default(), &session, &token)
            .unwrap();
        let initial = session.snapshot().reserved_without_source_segment_cache();
        session
            .with_native_execution_context(&token, |ctx| {
                assert_eq!(prepared.can_rank_columns(|name| name == "id"), priced);
                let mut charged = 0;
                let keys = ["id".to_owned()];
                assert!(
                    prepared
                        .prepare_ranking(&keys, 12, true, ctx, &mut charged)?
                        .is_none()
                );
                assert_eq!(charged, 0);
                let plan = prepared.prepare_ranking(&keys, 1, true, ctx, &mut charged)?;
                assert_eq!(plan.is_some(), priced);
                if let Some(mut rank) = plan {
                    assert!(!rank.reuses_keys());
                    assert_eq!(rank.phase.row_group_count(), 12);
                    assert_eq!(rank.phase.projection, [0]);
                    let mut reader = rank.open(ctx)?;
                    let mut rows = 0;
                    while let Some(batch) = reader.next_native_batch(&session, ctx)? {
                        rows += batch.source.row_count();
                        rank.observe(&reader)?;
                    }
                    assert_eq!(rows, 3072);
                    let keys = reader.report()?;
                    drop(reader);
                    rank.select(&[1538], ctx)?;
                    assert_eq!(rank.phase.row_group_count(), 1);
                    assert_eq!(rank.phase.projection, [0, 1]);
                    let mut payload = rank.open(ctx)?;
                    let batch = payload.next_native_batch(&session, ctx)?.unwrap();
                    assert_eq!(batch.source.row_count(), 256);
                    assert_eq!(batch.selection.first_row(), 1536);
                    rank.observe(&payload)?;
                    assert!(payload.next_native_batch(&session, ctx)?.is_none());
                    let report = rank.finish(&keys, payload.report()?)?;
                    assert_eq!(report.row_groups_read, 12);
                    assert_eq!(report.rows_decoded, 3072 + 256);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            initial,
            "{file:?}"
        );
        drop((prepared, source, session));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

const N: usize = 4097;
fn key_input() -> (ParquetFixture, PathBuf, Arc<Schema>) {
    let fixture = ParquetFixture::new("key-windows", N, N);
    let path = fixture.dir.join("keys.arrow");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]));
    let mut writer = FileWriter::try_new(fs::File::create(&path).unwrap(), &schema).unwrap();
    for (start, end) in [(0, 67), (67, 2048), (2048, 4095), (4095, N)] {
        writer
            .write(
                &RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from_iter_values(
                            (start..end).map(|i| i64::try_from(i).unwrap()),
                        )),
                        Arc::new(StringArray::from_iter_values(
                            (start..end).map(|i| format!("v-{i}")),
                        )),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
    }
    writer.finish().unwrap();
    (fixture, path, schema)
}

/// Independent projection fixture. Only this adapter owns matching key
/// readers and a paid directory for the same generation. A production IPC
/// file by itself still has no key-first operation.
struct Messages<'a> {
    keys: &'a Arc<PreparedColumnarSource>,
    schema: &'a Schema,
    stop_early: bool,
    windows: &'a std::cell::Cell<usize>,
    session: &'a ResidentVortexSession,
}

impl projected_selection::ProjectedRead for Messages<'_> {
    type Keys = ColumnarReader;
    type Payload = ResidentMemorySource;

    fn columns<'a>(
        &'a self,
        source: &'a PreparedColumnarSource,
        group: SourceGroup,
    ) -> Option<early_filter::InputColumns<'a>> {
        let directory = source.evidence().exact_groups()?;
        if !Arc::ptr_eq(&self.keys.source, &source.source)
            || directory.len() != 4
            || group.first_row != 0
            || source.bound_extent()? != group.rows
        {
            return None;
        }
        Some(early_filter::InputColumns {
            logical: &source.source.schema,
            physical: &source.source.schema,
            decoded: self.schema,
            projection: &source.projection,
            partitions: &[],
        })
    }

    fn cost(
        &self,
        source: &PreparedColumnarSource,
        group: SourceGroup,
        roots: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<early_filter::ProjectionCost>> {
        if roots != self.keys.projection && roots != source.projection {
            return Ok(None);
        }
        context.check_cancelled()?;
        // Fixture-owned bound for the exact file generated above. Its
        // largest field is seven ASCII bytes plus a four-byte offset.
        let count = source.row_groups.len() as u64;
        let max_rows = source.selected_group_rows().max().unwrap();
        Ok(Some(early_filter::ProjectionCost {
            cursor: group.rows * 32 + 65536,
            window: max_rows * 48 + 8192,
            metadata: 16384,
            windows: count,
            max_rows,
        }))
    }

    fn keys(
        &self,
        _: &mut ColumnarReader,
        _: SourceGroup,
        roots: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self::Keys> {
        assert_eq!(roots, self.keys.projection);
        assert_eq!(self.windows.get(), 0);
        self.keys.open(context)
    }

    fn next(
        &self,
        keys: &mut Self::Keys,
        _: &mut batch_work::Sizing,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(ResidentMemorySource, u64)>> {
        if self.stop_early && self.windows.get() == 1 {
            return Ok(None);
        }
        let item = keys.next_native_located(session, context)?;
        if item.is_some() {
            self.windows.set(self.windows.get() + 1);
        }
        Ok(item)
    }

    fn payload(
        &self,
        reader: &mut ColumnarReader,
        group: SourceGroup,
        mut result: early_filter::Stage1Result,
        ctx: &NativeExecutionContext<'_>,
    ) -> Result<Self::Payload> {
        let output = &reader.prepared;
        assert_eq!(result.payload_indices, output.projection);
        assert_eq!(result.positions.count(), 1);
        let session = self.session;
        let mut selected = result.positions.into_cursor(group.first_row, group.rows)?;
        let first = selected.take(1)?.contiguous_first()?;
        assert_eq!(first, 4096);
        // The adapter can address a complete message. Apply the selected
        // coordinate to its real payload, retaining the owner while converting.
        let index = output
            .row_groups
            .iter()
            .position(|g| (g.first_row..g.first_row + g.rows).contains(&first))
            .unwrap();
        let mut payload = output.open_row_group_range(index..index + 1, None, false, false, ctx)?;
        let decoded = payload.next_import(ctx)?.unwrap();
        let offset = usize::try_from(first - decoded.first).unwrap();
        assert_eq!(offset, 1);
        let data = ResidentMemorySource::from_arrow_in_context(
            session,
            decoded.batch.slice(offset, 1),
            ctx,
            true,
        )?;
        drop(decoded);
        assert!(payload.next_import(ctx)?.is_none());
        assert_eq!(payload.report()?.rows_decoded, 2);
        let composed = result.staged.compose_batch(&data, 1, session, ctx)?;
        result.staged.check_complete()?;
        output
            .source
            .validate_generation_controlled(ctx.cancellation())?;
        Ok(composed)
    }
}

fn check_selected(composed: &ResidentMemorySource, ctx: &NativeExecutionContext<'_>) -> Result<()> {
    let field =
        crate::local_primitives::logical_field_from_native_array(composed.batch_array(ctx)?, "v")?;
    let mut exec = ctx.native_session().create_execution_ctx();
    assert_eq!(
        field
            .execute_scalar(0, &mut exec)
            .unwrap()
            .as_utf8()
            .value()
            .unwrap()
            .as_str(),
        "v-4096"
    );
    Ok(())
}

#[test]
fn independent_key_windows_inherit_hidden_filter_and_selection_completion() -> Result<()> {
    use shardloom_core::{ComparisonOp, StatValue};
    let (_fixture, path, schema) = key_input();
    let session = ResidentVortexSession::new(32 << 20, 1)?;
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    let projection = |name| -> Result<_> {
        Ok(SourceDemand {
            projection: ProjectionRequest::Columns(vec![ColumnRef::new(name)?]),
            ..SourceDemand::default()
        })
    };
    let source = LocalColumnarSource::admit(&path, "arrow-ipc", &memory, &token)?;
    let mut output = source.prepare(&projection("v")?, &session, &token)?;
    let keys = source.prepare(&projection("k")?, &session, &token)?;
    assert!(!output.can_stage_payload());
    assert_eq!(
        output.hold_complete_extent(&session, &token)?,
        Some(N as u64)
    );
    let group = SourceGroup {
        file: 0,
        index: 0,
        first_row: 0,
        rows: N as u64,
    };
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    for stop_early in [true, false] {
        session.with_native_execution_context(&token, |ctx| {
            let matches = PredicateExpr::Compare {
                column: ColumnRef::new("k")?,
                op: ComparisonOp::Eq,
                value: StatValue::Int64(4096),
            };
            let mut demand =
                output.open_with_filters(None, Some(matches), false, Arc::from([]), false, ctx)?;
            let windows = std::cell::Cell::new(0);
            let provider = |schema| Messages {
                keys: &keys,
                schema,
                windows: &windows,
                stop_early,
                session: &session,
            };
            let invalid = Schema::empty();
            assert!(
                demand
                    .admit_selection(provider(&invalid), group, ctx)?
                    .is_none()
            );
            assert!(
                demand
                    .admit_selection(
                        provider(&schema),
                        SourceGroup {
                            rows: 4095,
                            ..group
                        },
                        ctx
                    )?
                    .is_none()
            );
            assert!(
                demand
                    .admit_selection(parquet_decoder::ProjectedChunks, group, ctx)?
                    .is_none()
            );
            let snapshot = memory.snapshot();
            let pressure =
                memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 32768)?;
            assert!(
                demand
                    .admit_selection(provider(&schema), group, ctx)?
                    .is_none()
            );
            assert_eq!(windows.get(), 0);
            drop(pressure);
            let selection = demand
                .admit_selection(provider(&schema), group, ctx)?
                .unwrap();
            let stage = selection.start(&mut demand, &session, ctx);
            if stop_early {
                assert!(
                    stage
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("incomplete key window coverage")
                );
                assert_eq!(windows.get(), 1);
                assert_eq!(demand.key_filter_rows_decoded, 0);
                return Ok(());
            }
            let result = stage?.unwrap();
            assert_eq!(windows.get(), 4);
            assert_eq!(demand.key_filter_rows_decoded, N as u64);
            assert_eq!(demand.key_filter_rows_selected, 1);
            assert_eq!(demand.cursor.row_groups_read, 1);
            check_selected(&result, ctx)
        })?;
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
    drop((keys, output, source, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    Ok(())
}
