//! Reusing physical inputs must preserve every logical occurrence, through
//! failed consumers, fresh execution and real native output publication.

use super::super::super as runtime;
use super::*;
use crate::{
    VortexLocalPrimitiveRowExportFormat as Format, VortexSortRowsRequest,
    resident_session::{OwnedVortexResultBatch, ResidentVortexSession},
};
use runtime::partitioned_native::PartitionedNativeOperation;
use serde_json::{Value, json};
use shardloom_core::ShardLoomError;
use shardloom_exec::compute_pool::CancellationToken;

fn uri(path: &Path) -> DatasetUri {
    DatasetUri::new(path.display().to_string()).unwrap()
}

fn rows(result: &OwnedVortexResultBatch, columns: &[&str]) -> Value {
    let columns = columns
        .iter()
        .map(|column| (*column).to_owned())
        .collect::<Vec<_>>();
    let payload = result.to_bounded_json(&columns, 64 << 10).unwrap();
    serde_json::from_str(payload.value()).unwrap()
}

fn requests(path: &Path) -> [(VortexQueryPrimitiveRequest, [&'static str; 2], Value); 2] {
    let aggregate = VortexQueryPrimitiveRequest::simple_aggregate(
        uri(path),
        VortexSimpleAggregateRequest::new(vec![
            VortexSimpleAggregateMeasure::new(
                "min",
                Some(ColumnRef::new(KEY).unwrap()),
                "low".into(),
            ),
            VortexSimpleAggregateMeasure::new("count", None, "n".into()),
        ]),
    );
    let sort = VortexQueryPrimitiveRequest::sort_rows(
        uri(path),
        shardloom_plan::ProjectionRequest::All,
        None,
        VortexSortRowsRequest::new(vec![
            VortexAggregateOrderExpr::new(KEY, false),
            VortexAggregateOrderExpr::new(VALUE, false),
        ])
        .with_offset(2),
        4,
    );
    [
        (aggregate, ["low", "n"], json!([{"low":-2, "n":15}])),
        (
            sort,
            [KEY, VALUE],
            json!([
                {KEY:-2, VALUE:13},
                {KEY:1, VALUE:11}, {KEY:1, VALUE:11}, {KEY:1, VALUE:11},
            ]),
        ),
    ]
}

fn consumer_failures(op: &PartitionedNativeOperation<'_>, session: &ResidentVortexSession) {
    let before = session.snapshot().completed_executions;
    let err = op
        .for_each_batch(&CancellationToken::default(), |_, _| {
            Err(ShardLoomError::InvalidOperation(
                "deliberate consumer refusal".into(),
            ))
        })
        .err()
        .expect("downstream error");
    assert!(
        err.to_string().contains("deliberate consumer refusal"),
        "{err}"
    );
    let cancel = CancellationToken::default();
    let mut delivered = false;
    assert!(
        op.for_each_batch(&cancel, |_, _| {
            delivered = true;
            cancel.cancel();
            Ok(())
        })
        .is_err()
    );
    assert!(delivered);
    assert_eq!(session.snapshot().completed_executions, before);
}

#[test]
fn held_partitions_decline_missing_statistics_recover_and_reopen_every_output() {
    let dir = Fixture::new();
    // This fixture writes no file statistics. MIN cannot use the footer.
    let path = dir.physical_pair_batches(&[(3, 10), (1, 11), (1, 12), (-2, 13), (3, 14)]);
    let alias = dir.0.join("alias.vortex");
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    let uris = [uri(&path), uri(&alias), uri(&path)];
    let session = ResidentVortexSession::for_external_cpu_pool(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    let token = CancellationToken::default();
    let first = session.prepare_file(&path).unwrap();
    // Two names on the same handle, plus an independently opened handle.
    let sources = [first.clone(), first, session.prepare_file(&path).unwrap()];
    for (index, (request, columns, expected)) in requests(&path).into_iter().enumerate() {
        let op =
            PartitionedNativeOperation::new(&request, policy, &uris, &sources, &token).unwrap();
        consumer_failures(&op, &session);
        let output = dir.0.join(format!("write-{index}.vortex"));
        assert!(
            op.write_controlled(&alias, Format::Vortex, true, &token)
                .is_err()
        );
        assert!(alias.is_symlink());
        #[cfg(debug_assertions)]
        let seen = runtime::native_relational_observation::Session::start();
        let completed = op.execute_native_result(&token).unwrap();
        assert!(completed.execution.native_io_certificate.is_certified());
        assert!(completed.execution.report.arrays_read_count > 0);
        assert_eq!(rows(&completed.result, &columns), expected);
        if request.kind == crate::VortexQueryPrimitiveKind::SortRows {
            // The third occurrence was separately opened. Only winners
            // from the first two can share physical coordinates.
            let payload = completed
                .execution
                .native_io_certificate
                .file_scans
                .contracts
                .iter()
                .filter(|scan| {
                    scan.route == shardloom_core::native_file_scan::NativeFileScanRoute::SortPayload
                })
                .fold((0, 0), |(calls, rows), scan| {
                    (calls + scan.invocations, rows + scan.delivered_rows)
                });
            assert_eq!(payload, (2, 3));
        }
        let report = op
            .write_controlled(&output, Format::Vortex, false, &token)
            .unwrap();
        #[cfg(debug_assertions)]
        {
            let work = seen.finish();
            assert_eq!((work.local_file_opens, work.file_view_checkouts), (0, 4));
        }
        assert_eq!(report.rows_written, completed.result.row_count());
        assert!(!report.evidence.side_effects.fallback_attempted);
        assert!(report.evidence.native_array_sink.is_some());
        let reader = ResidentVortexSession::new(32 << 20, 1).unwrap();
        let reopened = reader
            .prepare_file(&output)
            .unwrap()
            .prepare_projection(&columns, 16, 64 << 10)
            .unwrap()
            .execute()
            .unwrap();
        assert_eq!(rows(&reopened, &columns), expected);
    }
    assert_eq!(session.snapshot().prepared_source_opens, 2);
    drop(sources);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn held_partitions_can_decline_optional_binding_without_losing_the_source() {
    use runtime::partitioned_native::BoundInputs;
    let dir = Fixture::new();
    let path = dir.physical_pair_batches(&[(3, 10), (1, 11)]);
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let first = session.prepare_file(&path).unwrap();
    let name = uri(&path);
    for (request, _, _) in requests(&path) {
        let bind = |token: &CancellationToken| {
            BoundInputs::try_bind(
                &request,
                &[&name, &name],
                first.dtype(),
                (&memory, token).into(),
            )
        };
        let baseline = memory.snapshot();
        let token = CancellationToken::default();
        let inputs = bind(&token).unwrap().unwrap();
        let credit = memory.snapshot().reserved_bytes - baseline.reserved_bytes;
        drop(inputs);
        let pressure = memory
            .reserve(baseline.limit_bytes - baseline.reserved_bytes - credit + 1)
            .unwrap();
        assert!(bind(&token).unwrap().is_none());
        drop(pressure);
        assert!(bind(&token).unwrap().is_some());
        token.cancel();
        assert!(bind(&token).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, baseline.reserved_bytes);
    }
    assert_eq!(session.snapshot().prepared_source_opens, 1);
}

#[test]
fn held_partitions_validate_the_request_alias_through_the_last_consumer() {
    use std::os::unix::fs::symlink;
    let dir = Fixture::new();
    let path = dir.physical_pair_batches(&[(3, 10), (1, 11), (1, 12), (-2, 13), (3, 14)]);
    let other = dir.0.join("different.vortex");
    fs::copy(&path, &other).unwrap();
    let alias = dir.0.join("request.vortex");
    symlink(&path, &alias).unwrap();
    let uris = [uri(&path), uri(&path), uri(&path)];
    let session = ResidentVortexSession::for_external_cpu_pool(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    let token = CancellationToken::default();
    let sources = vec![session.prepare_file(&path).unwrap(); 3];
    for (request, columns, expected) in requests(&alias) {
        let op =
            PartitionedNativeOperation::new(&request, policy, &uris, &sources, &token).unwrap();
        let before = session.snapshot().completed_executions;
        let mut changed = false;
        let error = op
            .for_each_batch(&token, |_, _| {
                fs::remove_file(&alias).unwrap();
                symlink(&other, &alias).unwrap();
                changed = true;
                Ok(())
            })
            .err()
            .expect("retargeted request name");
        assert!(changed && error.to_string().contains("changed"), "{error}");
        assert!(op.execute_native_result(&token).is_err());
        assert_eq!(session.snapshot().completed_executions, before);
        fs::remove_file(&alias).unwrap();
        symlink(&path, &alias).unwrap();
        // A restored name cannot revive a rejected declaration. Rebinding
        // that name is enough, since the original descriptor never changed.
        let stale = op
            .execute_native_result(&token)
            .err()
            .expect("invalidated binding");
        assert!(stale.to_string().contains("invalidated"), "{stale}");
        let rebound =
            PartitionedNativeOperation::new(&request, policy, &uris, &sources, &token).unwrap();
        let recovered = rebound.execute_native_result(&token).unwrap();
        assert_eq!(rows(&recovered.result, &columns), expected);
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert_eq!(session.snapshot().completed_executions, before + 1);
    }
    drop(sources);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
