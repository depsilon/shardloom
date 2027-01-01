//! Whole-stripe pricing and selected values share the existing ranking owner.
use super::*;
use crate::local_primitives::prepared_relational::batch_input::{Execution, Input, RankedConsumer};

/// Optional Int64 fields have no hidden required-value validation. Build
/// different stripe and batch boundaries and place ties across the boundary.
fn ranked_fixture() -> Fixture {
    use arrow_schema::{DataType, Field, Schema};
    let rows = 7 * STRIPE + 19;
    let mut fields = vec![Field::new("n", DataType::Int64, true)];
    let mut arrays = vec![Arc::new(Int64Array::from_iter_values((0..rows).map(
        |row| match row {
            0 | 1 => i64::MAX,
            n if n == STRIPE - 1 => i64::MAX - 1,
            n if n == STRIPE => i64::MAX - 2,
            n if n == rows - 1 => i64::MAX - 3,
            _ => i64::try_from(row).unwrap(),
        },
    ))) as arrow_array::ArrayRef];
    for col in 0_usize..6 {
        fields.push(Field::new(format!("v{col}"), DataType::Int64, true));
        arrays.push(Arc::new(Int64Array::from_iter((0..rows).map(|row| {
            (!(row + col).is_multiple_of(17)).then(|| ranked_value(row, col))
        }))));
    }
    Fixture::striped(
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap(),
        false,
        STRIPE,
    )
}

fn ranked_value(row: usize, col: usize) -> i64 {
    let row = i64::try_from(row).unwrap();
    (row ^ (row << 13) ^ i64::try_from(col).unwrap()).wrapping_mul(0x1a39_1481_f4ce)
}

fn ranked_plan(path: &Path, offset: usize, count: usize) -> VortexRelationalPlan {
    use crate::relational_query::{VortexRelationalOrderKey, VortexRelationalSort};
    let ordered = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input: VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
            projection: ProjectionRequest::All,
            predicate: None,
        }),
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new("n").unwrap(),
            descending: true,
            nulls: None,
        }],
    }));
    VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: ordered,
        offset,
        count,
    }))
}

#[test]
fn ranked_stripes_price_complete_streams_and_deliver_only_proved_winners() {
    let fixture = ranked_fixture();
    let rows = 7 * STRIPE + 19;
    let path = &fixture.path;
    for lanes in [1, 4] {
        let prepared = prepare_lanes(path, ranked_plan(path, 1, 4), lanes, 128 << 20);
        let before = prepared.snapshot().memory.reserved_bytes;
        let token = CancellationToken::default();
        token.cancel();
        assert!(prepared.collect_jsonl(&token).is_err());
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let report = output.execution.input.as_ref().unwrap();
        assert_eq!(report.ranked_sources, 1);
        assert_eq!(report.ranked_rank_rows, rows as u64);
        assert_eq!(report.ranked_rank_groups, 8);
        assert_eq!(report.ranked_payload_groups, 3);
        assert_eq!(report.ranked_selected_rows, 5);
        assert_eq!(report.ranked_payload_rows, 5);
        assert!(report.ranked_payload_read_bytes > 5 * 6 * 8);
        let got = json_rows(&output);
        assert_eq!(got.len(), 4);
        for (entry, row) in got.iter().zip([1, STRIPE - 1, STRIPE, rows - 1]) {
            for col in 0..6 {
                let expected = (!(row + col).is_multiple_of(17)).then(|| ranked_value(row, col));
                assert_eq!(entry[format!("v{col}")], serde_json::json!(expected));
            }
        }
        drop(output);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

#[test]
fn ranked_stripes_can_reuse_keys_without_skipping_rows_inside_a_winning_region() {
    let fixture = ranked_fixture();
    let path = &fixture.path;
    // A key plus one payload field cannot halve delivered cells. Opening
    // one complete payload stripe still saves physical reads.
    let VortexRelationalPlan::Limit(mut limit) = ranked_plan(path, 0, 1) else {
        unreachable!()
    };
    let VortexRelationalPlan::Sort(sort) = &mut limit.input else {
        unreachable!()
    };
    let VortexRelationalPlan::Scan(scan) = &mut sort.input else {
        unreachable!()
    };
    scan.projection = ProjectionRequest::Columns(vec![
        ColumnRef::new("n").unwrap(),
        ColumnRef::new("v1").unwrap(),
    ]);
    let prepared = prepare_lanes(path, VortexRelationalPlan::Limit(limit), 2, 128 << 20);
    let before = prepared.snapshot().memory.reserved_bytes;
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let report = result.execution.input.as_ref().unwrap();
    assert_eq!(report.ranked_sources, 1);
    assert_eq!(report.ranked_payload_groups, 1);
    assert_eq!(report.ranked_payload_rows, STRIPE as u64);
    assert_eq!(report.ranked_selected_rows, 1);
    assert_eq!(
        json_rows(&result),
        [json!({"n": i64::MAX,"v1": ranked_value(0, 1)})]
    );
    drop(result);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
}

#[test]
fn ranked_stripes_decline_before_open_when_the_projection_or_price_is_unfunded() {
    let fixture = ranked_fixture();
    let path = &fixture.path;
    let prepared = prepare_lanes(path, ranked_plan(path, 0, 1), 1, 128 << 20);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let source = prepared.batch_sources[0].local.as_ref().unwrap();
    let columns = ["n".to_owned()];
    let token = CancellationToken::default();
    prepared
        .session
        .with_native_execution_context(&token, |context| {
            let mut bytes = u64::MAX;
            assert!(
                source
                    .prepare_ranking(&columns, 1, false, context, &mut bytes)?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            assert!(
                source
                    .prepare_ranking(&columns, 8, true, context, &mut bytes)?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            let ranking_bytes = {
                let ranking = source
                    .prepare_ranking(&columns, 1, true, context, &mut bytes)?
                    .unwrap();
                assert!(ranking.reuses_keys());
                let total: u64 = fixture
                    .metadata
                    .stripe_metadatas()
                    .iter()
                    .map(orc_rust::stripe::StripeMetadata::footer_length)
                    .sum();
                assert_eq!(bytes, total);
                context.memory().snapshot().reserved_bytes
            };
            // One completed admission already holds the source generation.
            // Leave enough room to open the reader and fetch one footer,
            // then deny the provider's larger parsed-footer reservation.
            let memory = context.memory().snapshot();
            let available = memory.limit_bytes - memory.reserved_bytes;
            let demand = ranking_bytes - memory.reserved_bytes;
            let footer = fixture.metadata.stripe_metadatas()[0].footer_length();
            for (remaining, read) in [(0, 0), (demand + footer + 8192, footer)] {
                let pressure = context.memory().reserve(available - remaining)?;
                assert!(
                    source
                        .prepare_ranking(&columns, 1, true, context, &mut bytes)?
                        .is_none()
                );
                assert_eq!(bytes, read);
                drop(pressure);
                assert_eq!(
                    context.memory().snapshot().reserved_bytes,
                    memory.reserved_bytes
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let result = prepared.collect_jsonl(&token).unwrap();
    assert!(result.execution.native_io_certificate.is_certified());
    assert_eq!(
        result.execution.input.as_ref().unwrap().ranked_payload_rows,
        1
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Keys,
    Payload,
    Replace,
}

struct RankedHook<'a> {
    path: &'a Path,
    at: Stop,
    rank_rows: usize,
    payload_calls: usize,
}

impl RankedConsumer for RankedHook<'_> {
    fn can_reuse_keys(&self) -> bool {
        true
    }

    fn rank(&mut self, array: &ArrayRef, _: u64, ctx: &NativeExecutionContext<'_>) -> Result<()> {
        self.rank_rows += array.len();
        if self.at == Stop::Keys {
            ctx.cancellation().cancel();
        }
        Ok(())
    }

    fn select(&mut self, _: &NativeExecutionContext<'_>, reuse: bool) -> Result<&[u64]> {
        assert!(reuse);
        assert_eq!(self.rank_rows, 7 * STRIPE + 19);
        if self.at == Stop::Replace {
            let new = self.path.with_extension("replacement");
            fs::copy(self.path, &new).unwrap();
            fs::rename(new, self.path).unwrap();
        }
        Ok(&[8192, 8193])
    }

    fn payload(
        &mut self,
        array: &ArrayRef,
        first: u64,
        selected: bool,
        ctx: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.payload_calls += 1;
        assert!(selected);
        assert_eq!(first, (STRIPE - 1) as u64);
        assert_eq!(array.len(), 1);
        ctx.cancellation().cancel();
        Ok(())
    }

    fn complete(&self) -> Result<()> {
        panic!("interrupted ranking cannot complete")
    }
}

#[test]
fn ranked_stripes_reject_incomplete_phases_and_changed_generations_without_reopening() {
    for at in [Stop::Keys, Stop::Payload, Stop::Replace] {
        let fixture = ranked_fixture();
        let path = &fixture.path;
        let make = || prepare_lanes(path, ranked_plan(path, 0, 2), 1, 128 << 20);
        let prepared = make();
        let initial = prepared.snapshot().memory.reserved_bytes;
        let token = CancellationToken::default();
        let mut hook = RankedHook {
            path,
            at,
            rank_rows: 0,
            payload_calls: 0,
        };
        let error = prepared
            .session
            .with_native_execution_context(&token, |ctx| {
                let input = Execution::new(&prepared, None)?;
                let started = input.run_ranked(0, &["n".into()], 2, ctx, &mut hook);
                assert!(started.is_err(), "{at:?} {started:?}");
                let before = (hook.rank_rows, hook.payload_calls);
                assert!(
                    input
                        .run_ranked(0, &["n".into()], 2, ctx, &mut hook)
                        .is_err()
                );
                assert_eq!(before, (hook.rank_rows, hook.payload_calls));
                started
            })
            .unwrap_err();
        assert!(hook.rank_rows > 0);
        assert_eq!(hook.payload_calls, usize::from(at == Stop::Payload));
        if at == Stop::Replace {
            assert!(
                error.to_string().contains("generation")
                    || error.to_string().contains("prepared source changed"),
                "{error}"
            );
        } else {
            assert!(token.is_cancelled());
        }
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        let fresh = make().collect_jsonl(&CancellationToken::default()).unwrap();
        assert!(fresh.execution.native_io_certificate.is_certified());
        assert_eq!(
            fresh.execution.input.as_ref().unwrap().ranked_selected_rows,
            2
        );
    }
}

// Get the projected stream location from the same physical stripe inventory
// used by the reader. The fixture writer emits DATA before optional PRESENT.
fn break_first_run(fixture: &Fixture, stripe: usize) {
    use orc_rust::{projection::ProjectionMask, reader::ChunkReader, stripe::Stripe};
    use std::cell::OnceCell;
    struct DataStream {
        file: fs::File,
        footer: u64,
        start: OnceCell<u64>,
    }
    impl ChunkReader for DataStream {
        type T = <fs::File as ChunkReader>::T;
        fn len(&self) -> u64 {
            ChunkReader::len(&self.file)
        }
        fn get_read(&self, offset: u64) -> std::io::Result<Self::T> {
            if offset < self.footer {
                self.start.get_or_init(|| offset);
            }
            self.file.get_read(offset)
        }
    }

    let root = fixture.metadata.root_data_type();
    let payload = root.project(&ProjectionMask::named_roots(root, &["v1"]));
    let stripe = &fixture.metadata.stripe_metadatas()[stripe];
    let mut stream = DataStream {
        file: fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&fixture.path)
            .unwrap(),
        footer: stripe.footer_offset(),
        start: OnceCell::new(),
    };
    assert!(fixture.metadata.compression().is_none());
    Stripe::new(&mut stream, &fixture.metadata, &payload, stripe).unwrap();
    let start = stream.start.into_inner().unwrap();
    assert!(start >= stripe.offset() && start + 6 <= stripe.footer_offset());
    stream.file.seek(SeekFrom::Start(start)).unwrap();
    // A PATCHED_BASE run whose patch directory is empty.
    stream.file.write_all(&[0x80, 0, 0, 0, 0, 0]).unwrap();
    stream.file.sync_all().unwrap();
}

#[test]
fn ranked_stripes_validate_skipped_runs_in_winning_payloads_and_release_all_owners() {
    let fixture = ranked_fixture();
    let path = &fixture.path;
    // Top four occupy stripes zero and one. The fifth is the final row
    // of stripe seven, so its payload reader first advances over 18 rows.
    break_first_run(&fixture, 7);
    for lanes in [1, 4] {
        for plan in [
            VortexRelationalPlan::Scan(VortexRelationalScan {
                source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
                projection: ProjectionRequest::Columns(vec![ColumnRef::new("v1").unwrap()]),
                predicate: None,
            }),
            ranked_plan(path, 0, 5),
        ] {
            let prepared = prepare_lanes(path, plan, lanes, 128 << 20);
            let initial = prepared.snapshot().memory.reserved_bytes;
            let error = prepared
                .collect_jsonl(&CancellationToken::default())
                .err()
                .unwrap();
            assert!(
                error.to_string().contains("incomplete patched base gap"),
                "{error}"
            );
            assert_eq!(prepared.snapshot().completed_executions, 0);
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
        let prepared = prepare_lanes(path, ranked_plan(path, 0, 4), lanes, 128 << 20);
        let initial = prepared.snapshot().memory.reserved_bytes;
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert!(output.execution.native_io_certificate.is_certified());
        let report = output.execution.input.as_ref().unwrap();
        assert_eq!(report.ranked_payload_groups, 2);
        assert_eq!(report.ranked_payload_rows, 4);
        let got = json_rows(&output);
        assert_eq!(got.len(), 4);
        for (item, row) in got.iter().zip([0, 1, STRIPE - 1, STRIPE]) {
            let expected = (!(row + 1).is_multiple_of(17)).then(|| ranked_value(row, 1));
            assert_eq!(item["v1"], serde_json::json!(expected));
        }
        drop(output);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}
