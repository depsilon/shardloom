//! A request over the same two columns gets the same whole-region plan
//! from independently addressed messages and from held column chunks.

use super::*;

#[path = "message_projection.rs"]
mod message_projection;
use arrow_ipc::writer::{FileWriter, StreamWriter};
pub(in crate::universal_format_io::demanded) use message_projection::MessageProjection;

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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MessageCase {
    ShortKeyRead,
    CancelAfterSecondKeyWindow,
    FailAfterPayloadImport,
    Success,
}

struct Messages<'a> {
    keys: &'a Arc<PreparedColumnarSource>,
    payload: &'a Arc<PreparedColumnarSource>,
    schema: &'a Schema,
    case: MessageCase,
    windows: &'a std::cell::Cell<usize>,
    payload_import_rows: &'a std::cell::Cell<usize>,
    session: &'a ResidentVortexSession,
}

impl projected_selection::ProjectedRead for Messages<'_> {
    type Keys = ColumnarReader;
    type Payload = OwnedSourceBatch;

    fn columns<'a>(
        &'a self,
        source: &'a PreparedColumnarSource,
        group: SourceGroup,
    ) -> Option<early_filter::InputColumns<'a>> {
        let directory = source.evidence().exact_groups()?;
        if !Arc::ptr_eq(&self.keys.source, &source.source)
            || !Arc::ptr_eq(&self.payload.source, &source.source)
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
        if roots != self.keys.projection && roots != self.payload.projection {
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
        reader: &mut ColumnarReader,
        _: SourceGroup,
        roots: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self::Keys> {
        assert_eq!(roots, self.keys.projection);
        assert_eq!(self.windows.get(), 0);
        let mut keys = self.keys.open(context)?;
        keys.metrics = Arc::clone(&reader.metrics);
        Ok(keys)
    }

    fn next(
        &self,
        keys: &mut Self::Keys,
        _: &mut batch_work::Sizing,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(ResidentMemorySource, u64)>> {
        if self.case == MessageCase::ShortKeyRead && self.windows.get() == 1 {
            return Ok(None);
        }
        let item = keys.next_native_located(session, context)?;
        if item.is_some() {
            let committed = self.windows.get() + 1;
            self.windows.set(committed);
            if self.case == MessageCase::CancelAfterSecondKeyWindow && committed == 2 {
                context.cancellation().cancel();
            }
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
        let output = self.payload;
        assert_eq!(result.payload_indices, output.projection);
        assert_eq!(result.positions.count(), 1);
        let session = self.session;
        let mut selected = result.positions.into_cursor(group.first_row, group.rows)?;
        let selection = selected.take(1)?;
        let first = selection.contiguous_first()?;
        assert_eq!(first, 4096);
        // The adapter can address a complete message. Apply the selected
        // coordinate to its real payload, retaining the owner while converting.
        let index = output
            .row_groups
            .iter()
            .position(|g| (g.first_row..g.first_row + g.rows).contains(&first))
            .unwrap();
        let mut payload = output.open_row_group_range(index..index + 1, None, false, false, ctx)?;
        payload.metrics = Arc::clone(&reader.metrics);
        let decoded = payload.next_import(ctx)?.unwrap();
        self.payload_import_rows.set(
            self.payload_import_rows
                .get()
                .checked_add(decoded.batch.num_rows())
                .ok_or_else(|| failed("controlled payload import row count overflow"))?,
        );
        if self.case == MessageCase::FailAfterPayloadImport {
            return Err(failed(
                "controlled late payload failure after actual payload import",
            ));
        }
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
        let rows = payload.report()?.rows_decoded;
        assert_eq!(rows, 2);
        // This fixture has exactly one addressed two-row payload window.
        assert_eq!(reader.payload_rows_decoded, 0);
        reader.payload_rows_decoded = rows;
        reader.cursor.decoded_rows = rows;
        reader.cursor.rows = 1;
        let composed = result.staged.compose_batch(&data, 1, session, ctx)?;
        result.staged.check_complete()?;
        output
            .source
            .validate_generation_controlled(ctx.cancellation())?;
        Ok(OwnedSourceBatch {
            source: composed,
            selection,
            filter_status: result.staged.filter_satisfaction,
        })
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

fn projection(name: &str) -> Result<SourceDemand> {
    Ok(SourceDemand {
        projection: ProjectionRequest::Columns(vec![ColumnRef::new(name)?]),
        ..SourceDemand::default()
    })
}

fn verify_stage(
    case: MessageCase,
    stage: Result<Option<OwnedSourceBatch>>,
    token: &CancellationToken,
    demand: &ColumnarReader,
    ctx: &NativeExecutionContext<'_>,
) -> Result<()> {
    assert_eq!(
        demand.cursor.row_groups_read,
        usize::from(case == MessageCase::Success),
        "{case:?}"
    );
    match case {
        MessageCase::ShortKeyRead => {
            let error = stage.err().unwrap();
            assert!(
                error.to_string().contains("incomplete key window coverage"),
                "{error}"
            );
            assert_eq!(demand.key_filter_rows_decoded, 0);
        }
        MessageCase::CancelAfterSecondKeyWindow => {
            let error = stage.err().unwrap();
            assert_eq!(error.to_string(), token.check().unwrap_err().to_string());
            assert!(token.is_cancelled());
            assert_eq!(demand.key_filter_rows_decoded, 0);
        }
        MessageCase::FailAfterPayloadImport => {
            let error = stage.err().unwrap();
            assert!(
                error
                    .to_string()
                    .contains("controlled late payload failure after actual payload import"),
                "{error}"
            );
            assert_eq!(demand.key_filter_rows_decoded, N as u64);
        }
        MessageCase::Success => {
            let result = stage?.unwrap();
            assert_eq!(demand.key_filter_rows_decoded, N as u64);
            assert_eq!(demand.key_filter_rows_selected, 1);
            check_selected(&result.source, ctx)?;
        }
    }
    Ok(())
}

#[test]
fn independent_key_windows_inherit_hidden_filter_and_selection_completion() -> Result<()> {
    use shardloom_core::{ComparisonOp, StatValue};
    let (_fixture, path, schema) = key_input();
    let session = ResidentVortexSession::new(32 << 20, 1)?;
    let memory = session.shared_memory_pool();
    let setup_token = CancellationToken::default();

    let source = LocalColumnarSource::admit(&path, "arrow-ipc", &memory, &setup_token)?;
    let mut output = source.prepare(&projection("v")?, &session, &setup_token)?;
    let keys = source.prepare(&projection("k")?, &session, &setup_token)?;
    assert!(!output.can_stage_payload());
    assert_eq!(
        output.hold_complete_extent(&session, &setup_token)?,
        Some(N as u64)
    );
    let group = SourceGroup {
        file: 0,
        index: 0,
        first_row: 0,
        rows: N as u64,
    };
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    for (case, expected_windows, expected_payload_rows) in [
        (MessageCase::ShortKeyRead, 1, 0),
        (MessageCase::CancelAfterSecondKeyWindow, 2, 0),
        (MessageCase::FailAfterPayloadImport, 4, 2),
        (MessageCase::Success, 4, 2),
    ] {
        let token = CancellationToken::default();
        let completed = session.with_native_execution_context(&token, |ctx| {
            let matches = PredicateExpr::Compare {
                column: ColumnRef::new("k")?,
                op: ComparisonOp::Eq,
                value: StatValue::Int64(4096),
            };
            let mut demand =
                output.open_with_filters(None, Some(matches), false, Arc::from([]), false, ctx)?;
            let windows = std::cell::Cell::new(0);
            let payload_import_rows = std::cell::Cell::new(0);
            let provider = |schema| Messages {
                keys: &keys,
                payload: &output,
                schema,
                windows: &windows,
                case,
                payload_import_rows: &payload_import_rows,
                session: &session,
            };
            let invalid = Schema::empty();
            assert!(
                demand
                    .admit_selection(provider(&invalid), group, ctx)?
                    .is_none()
            );
            let too_small = SourceGroup {
                rows: 4095,
                ..group
            };
            assert!(
                demand
                    .admit_selection(provider(&schema), too_small, ctx)?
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
            verify_stage(case, stage, &token, &demand, ctx)?;
            assert_eq!(windows.get(), expected_windows, "{case:?}");
            assert_eq!(payload_import_rows.get(), expected_payload_rows, "{case:?}");
            Ok(())
        });
        if case == MessageCase::CancelAfterSecondKeyWindow {
            assert_eq!(completed.unwrap_err(), token.check().unwrap_err());
        } else {
            completed?;
        }
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            baseline,
            "{case:?}"
        );
    }
    drop((keys, output, source, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    Ok(())
}
