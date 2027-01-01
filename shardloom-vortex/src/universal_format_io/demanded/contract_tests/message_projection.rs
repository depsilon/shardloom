//! Route an independently priced, generation-bound message projection
//! through ordinary preparation, source demand and execution certification.
//! Only the test adapter promises independent key and payload readers.
use super::*;
use crate::{
    local_primitives::{
        VortexLocalPrimitiveExecutionPolicy, prepared_relational::prepare_relational_with_schema,
    },
    relational_query::{VortexRelationalPlan, VortexRelationalScan},
};
use shardloom_core::{ComparisonOp, DatasetUri, StatValue};
use std::ops::ControlFlow;
use std::{
    cell::Cell,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

pub(in crate::universal_format_io::demanded) struct MessageProjection {
    first: MessageCase,
    starts: AtomicUsize,
    windows: AtomicUsize,
    payload_rows: AtomicUsize,
}

impl PreparedColumnarSource {
    pub(in crate::universal_format_io::demanded) fn message_projection(
        &self,
    ) -> Option<Arc<MessageProjection>> {
        let operation = self.source.message_projection.as_ref()?;
        (self.max_rows.is_none()
            && self.scope == evidence::Scope::Predicates
            && self.projection == [0, 1]
            && self.evidence().exact_groups()?.len() == 4
            && self.bound_extent()? == N as u64)
            .then(|| Arc::clone(operation))
    }

    fn message_field(&self, index: usize, ctx: &NativeExecutionContext<'_>) -> Result<Arc<Self>> {
        let metadata = ctx.memory().reserve(self.metadata.bytes())?;
        Ok(Arc::new(Self {
            source: Arc::clone(&self.source),
            projection: vec![index],
            row_groups: self.row_groups.clone(),
            indexed_file_batches: self.indexed_file_batches,
            scope: self.scope,
            max_rows: None,
            metadata,
            region_selection: None,
            prefer_dictionary_on_miss: false,
        }))
    }
}

impl MessageProjection {
    pub(in crate::universal_format_io::demanded) fn read(
        &self,
        reader: &mut ColumnarReader,
        session: &ResidentVortexSession,
        ctx: &NativeExecutionContext<'_>,
    ) -> Result<ControlFlow<Option<OwnedSourceBatch>>> {
        let source = Arc::clone(&reader.prepared);
        let groups = &source.row_groups;
        if reader.cursor.next_group == groups.len() {
            source
                .source
                .validate_generation_controlled(ctx.cancellation())?;
            return Ok(ControlFlow::Break(None));
        }
        if reader.cursor.next_group != 0 || reader.cursor.group_end != groups.len() {
            return Ok(ControlFlow::Continue(()));
        }
        let windows = Cell::new(0);
        let payload_rows = Cell::new(0);
        let group = SourceGroup {
            rows: source.bound_extent().unwrap(),
            ..groups[0]
        };
        let operation = Messages {
            keys: &source.message_field(0, ctx)?,
            payload: &source.message_field(1, ctx)?,
            schema: &source.source.schema,
            case: if self.starts.load(Relaxed) == 0 {
                self.first
            } else {
                MessageCase::Success
            },
            windows: &windows,
            payload_import_rows: &payload_rows,
            session,
        };
        let Some(selection) = reader.admit_selection(operation, group, ctx)? else {
            return Ok(ControlFlow::Continue(()));
        };
        self.starts.fetch_add(1, Relaxed);
        let result = selection.start(reader, session, ctx);
        self.windows.fetch_add(windows.get(), Relaxed);
        self.payload_rows.fetch_add(payload_rows.get(), Relaxed);
        let batch = result?;
        assert_eq!(windows.get(), groups.len());
        reader.cursor.row_groups_read = windows.get();
        reader.cursor.next_group = groups.len();
        Ok(ControlFlow::Break(batch))
    }
}

#[test]
fn independent_key_windows_reach_native_certification_and_recover_without_restarting() -> Result<()>
{
    let (fixture, path, _) = key_input();
    for (file, format, adapter) in [
        (&fixture.path, "parquet", None),
        (&path, "arrow-ipc", None),
        (&path, "arrow-ipc", Some(MessageCase::Success)),
        (
            &path,
            "arrow-ipc",
            Some(MessageCase::FailAfterPayloadImport),
        ),
        (
            &path,
            "arrow-ipc",
            Some(MessageCase::CancelAfterSecondKeyWindow),
        ),
    ] {
        check_recovery(file, format, adapter)?;
    }
    Ok(())
}

fn check_recovery(
    file: &std::path::Path,
    format: &'static str,
    adapter: Option<MessageCase>,
) -> Result<()> {
    let probe = adapter.map(|first| {
        Arc::new(MessageProjection {
            first,
            starts: AtomicUsize::new(0),
            windows: AtomicUsize::new(0),
            payload_rows: AtomicUsize::new(0),
        })
    });
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1)?;
    policy.resource_envelope.memory_budget_bytes = 32 << 20;
    let prepared = prepare_relational_with_schema(policy, |binding| {
        let mut source = LocalColumnarSource::admit(
            file,
            format,
            &binding.shared_memory_pool(),
            &binding.cancellation_token(),
        )?;
        Arc::get_mut(&mut source)
            .unwrap()
            .message_projection
            .clone_from(&probe);
        let uri = DatasetUri::new(file.display().to_string())?;
        binding.register_local_source(uri.clone(), source)?;
        Ok(VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: uri,
            projection: ProjectionRequest::All,
            predicate: Some(PredicateExpr::Compare {
                column: ColumnRef::new("k")?,
                op: ComparisonOp::Eq,
                value: StatValue::Int64(4096),
            }),
        }))
    })?;
    let before = prepared.snapshot().memory.reserved_bytes;
    for attempt in 1..=2 {
        let token = CancellationToken::default();
        let result = prepared.collect_jsonl(&token);
        let first = attempt == 1;
        if first && adapter == Some(MessageCase::FailAfterPayloadImport) {
            assert!(
                result
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("controlled late payload failure")
            );
        } else if first && adapter == Some(MessageCase::CancelAfterSecondKeyWindow) {
            assert_eq!(
                result.err().unwrap().to_string(),
                token.check().unwrap_err().to_string()
            );
        } else {
            let collected = result?;
            let execution = &collected.execution;
            let cert = &execution.native_io_certificate;
            assert!(cert.is_certified() && !cert.fallback_attempted);
            assert!(cert.side_effects.data_read);
            let work = execution.input.as_ref().unwrap();
            let staged = format == "parquet" || probe.is_some();
            assert_eq!(
                work.columnar_key_filter_rows_decoded,
                if staged { N as u64 } else { 0 },
                "{format} {adapter:?}"
            );
            assert_eq!(
                work.columnar_payload_rows_decoded,
                if probe.is_some() {
                    2
                } else {
                    u64::from(staged)
                }
            );
            let value: serde_json::Value =
                serde_json::from_str(collected.result_jsonl.value()).unwrap();
            assert_eq!(value["k"], 4096);
            assert_eq!(
                value["v"],
                if format == "arrow-ipc" {
                    "v-4096".to_owned()
                } else {
                    format!("row-004096-{}", "x".repeat(32))
                }
            );
        }
        if let Some(probe) = &probe {
            let cancelled = usize::from(probe.first == MessageCase::CancelAfterSecondKeyWindow);
            assert_eq!(probe.starts.load(Relaxed), attempt);
            assert_eq!(probe.windows.load(Relaxed), 4 * attempt - 2 * cancelled);
            assert_eq!(probe.payload_rows.load(Relaxed), 2 * (attempt - cancelled));
        }
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
    Ok(())
}
