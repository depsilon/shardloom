//! IPC supplies checked batch coordinates to the same stable native prefix.
use super::super::indexed::Indexed;
use super::*;
use arrow_ipc::CompressionType;

impl Indexed {
    fn first(&self, count: usize) -> PreparedVortexRelational {
        self.prepare(|scan| {
            limit(
                sorted(scan, vec![key("id", false, NullOrder::Last)]),
                0,
                count,
            )
        })
    }
}

#[test]
fn ranked_ipc_keeps_absolute_coordinates_and_checks_the_full_physical_bound() {
    for compression in [
        None,
        Some(CompressionType::LZ4_FRAME),
        Some(CompressionType::ZSTD),
    ] {
        let files = Indexed::new();
        let mut headers = 0;
        for (name, start) in [("a.arrow", 0), ("b.arrow", 2048)] {
            let mut batches: Vec<_> = (0..16).map(|i| batch(start + 128 * i, 128)).collect();
            batches.insert(3, batch(start, 0));
            headers += files.write(name, &batches, compression);
        }
        let token = CancellationToken::default();
        let full = files.prepare(|scan| scan).collect_jsonl(&token).unwrap();
        let full = full.execution.input.as_ref().unwrap();
        assert_eq!(full.ranked_sources, 0);
        for (descending, nulls, offset, count) in [
            (false, NullOrder::Last, 2, 5),
            (true, NullOrder::First, 0, 3),
            (true, NullOrder::Last, 7, 0),
        ] {
            let prepared = files.prepare(|scan| {
                limit(
                    sorted(
                        scan,
                        vec![
                            key("key", descending, nulls),
                            key("tie", true, NullOrder::Last),
                        ],
                    ),
                    offset,
                    count,
                )
            });
            let initial = prepared.snapshot().memory.reserved_bytes;
            let result = prepared.collect_jsonl(&token).unwrap();
            let input = result.execution.input.as_ref().unwrap();
            assert_eq!(
                json_rows(&result),
                reference((0..4096).collect(), descending, nulls, offset, count)
            );
            assert_eq!(input.ranked_sources, 1, "{input:?}");
            assert_eq!((input.columnar_files, input.ranked_rank_columns), (2, 2));
            assert_eq!(
                (
                    input.columnar_row_groups_total,
                    input.columnar_row_groups_read
                ),
                (34, 34)
            );
            assert_eq!(
                (input.ranked_rank_groups, input.ranked_rank_rows),
                (34, 4096)
            );
            assert_eq!(input.ranked_payload_rows, input.ranked_payload_groups * 128);
            assert!(input.ranked_payload_groups <= input.ranked_selected_rows);
            assert_eq!(
                input.ranked_selected_rows,
                if count == 0 {
                    0
                } else {
                    (offset + count) as u64
                }
            );
            assert_eq!(
                input.columnar_rows_decoded,
                4096 + input.ranked_payload_rows
            );
            assert_eq!(
                input.columnar_metadata_read_bytes,
                full.columnar_metadata_read_bytes + headers
            );
            assert_eq!(
                input.columnar_data_read_bytes,
                input.ranked_rank_read_bytes + input.ranked_payload_read_bytes
            );
            assert!(input.columnar_data_read_bytes + headers < full.columnar_data_read_bytes);
            assert_eq!(input.columnar_selected_chunk_bytes_read, 0);
            assert!(input.end_of_input_observed && input.output_ownership_detached);
            if count == 0 {
                assert_eq!(input.ranked_payload_read_bytes, 0);
            }
            drop(result);
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
        // A unique descending key forces winners in the later file.
        let later =
            files.prepare(|scan| limit(sorted(scan, vec![key("id", true, NullOrder::Last)]), 3, 2));
        let result = later.collect_jsonl(&token).unwrap();
        assert_eq!(json_rows(&result), vec![expected(4092), expected(4091)]);
        assert_eq!(
            result
                .execution
                .input
                .as_ref()
                .unwrap()
                .ranked_payload_groups,
            1
        );
    }
}

#[test]
fn ranked_ipc_counts_unsuccessful_directory_work_but_skips_impossible_probes() {
    let files = Indexed::new();
    let tiny: Vec<_> = (0..2)
        .map(|id| batch(id, 1).project(&[0, 1]).unwrap())
        .collect();
    files.write("rows.arrow", &tiny, None);
    let token = CancellationToken::default();
    let full = files.prepare(|scan| scan).collect_jsonl(&token).unwrap();
    let result = files.first(1).collect_jsonl(&token).unwrap();
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(input.ranked_sources, 0);
    assert_eq!(
        input.columnar_metadata_read_bytes,
        full.execution
            .input
            .as_ref()
            .unwrap()
            .columnar_metadata_read_bytes
    );
    assert_eq!(json_rows(&result), vec![json!({"id":0,"key":null})]);

    // Two equally wide integer columns. The footer alone permits the
    // probe, but half the columns plus half the batches cannot save bytes.
    let files = Indexed::new();
    let narrow: Vec<_> = (0..2)
        .map(|id| batch(128 * id, 128).project(&[0, 1]).unwrap())
        .collect();
    let headers = files.write("rows.arrow", &narrow, None);
    let full = files.prepare(|scan| scan).collect_jsonl(&token).unwrap();
    let full = full.execution.input.as_ref().unwrap();
    for (count, extra) in [(1, headers), (2, 0)] {
        let result = files.first(count).collect_jsonl(&token).unwrap();
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.ranked_sources, 0);
        assert_eq!(
            input.columnar_metadata_read_bytes,
            full.columnar_metadata_read_bytes + extra
        );
        assert_eq!(
            input.columnar_data_read_bytes,
            full.columnar_data_read_bytes
        );
        assert_eq!(
            json_rows(&result),
            (0..count)
                .map(|i| json!({"id":i,"key":key_value(i64::try_from(i).unwrap())}))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn declined_rank_probe_does_not_read_the_same_ipc_directory_for_ranges() {
    use super::super::indexed::plain;

    let files = Indexed::new();
    let equal_columns = [8192, 0].map(|start| plain(start, 8192).project(&[0, 1]).unwrap());
    let headers = files.write("rows.arrow", &equal_columns, None);
    let token = CancellationToken::default();
    let serial = files.prepare(|scan| scan).collect_jsonl(&token).unwrap();
    let full = serial.execution.input.as_ref().unwrap();
    let parallel = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    let prepared = files.with_policy(parallel, |scan| {
        limit(sorted(scan, vec![key("id", false, NullOrder::Last)]), 0, 1)
    });
    let baseline = prepared.snapshot().memory.reserved_bytes;
    let result = prepared.collect_jsonl(&token).unwrap();
    assert_eq!(json_rows(&result), vec![json!({"id":0, "g":0})]);
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(input.ranked_sources, 0);
    assert_eq!(input.parallel_range_tasks, 0);
    assert_eq!(
        input.columnar_metadata_read_bytes,
        full.columnar_metadata_read_bytes + headers
    );
    assert_eq!(
        input.columnar_data_read_bytes,
        full.columnar_data_read_bytes
    );
    drop(result);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, baseline);
}

#[test]
fn ranked_ipc_validates_every_value_in_winning_batches_and_omits_losing_payload() {
    for bad in [255, 1023] {
        let files = Indexed::new();
        let rows = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(0..4096)),
                Arc::new(arrow_array::Float64Array::from_iter_values(
                    (0..4096).map(|row| if row == bad { f64::NAN } else { f64::from(row) }),
                )),
            ],
        )
        .unwrap();
        let batches: Vec<_> = (0..16).map(|i| rows.slice(256 * i, 256)).collect();
        files.write("values.arrow", &batches, None);
        let prepared = files.first(1);
        let initial = prepared.snapshot().memory.reserved_bytes;
        let result = prepared.collect_jsonl(&CancellationToken::default());
        if bad == 255 {
            assert!(result.is_err());
        } else {
            let result = result.unwrap();
            assert_eq!(json_rows(&result), vec![json!({"id":0,"value":0.0})]);
            assert_eq!(
                result.execution.input.as_ref().unwrap().ranked_payload_rows,
                256
            );
        }
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn ranked_ipc_refuses_unfunded_directories_and_revalidates_the_held_generation() {
    let files = Indexed::new();
    let batches: Vec<_> = (0..8).map(|i| batch(64 * i, 64)).collect();
    let headers = files.write("held.arrow", &batches, None);
    let prepared = files.first(1);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let source = prepared.batch_sources[0].local.as_ref().unwrap();
    let token = CancellationToken::default();
    let failure = prepared
        .session
        .with_native_execution_context(&token, |context| {
            let memory = context.memory().snapshot();
            let pressure = context
                .memory()
                .reserve(memory.limit_bytes - memory.reserved_bytes)?;
            let mut bytes = u64::MAX;
            assert!(
                source
                    .prepare_ranking(&["id".into()], 1, false, context, &mut bytes)?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            drop(pressure);
            let mut ranking = source
                .prepare_ranking(&["id".into()], 1, false, context, &mut bytes)?
                .unwrap();
            assert_eq!(bytes, headers);
            fs::rename(files.0.join("held.arrow"), files.0.join("previous.arrow")).unwrap();
            files.write("held.arrow", &batches, None);
            let stale = ranking.select(&[0], context).unwrap_err();
            assert!(
                stale.to_string().contains("prepared source changed"),
                "{stale}"
            );
            Ok(())
        })
        .expect_err("the enclosing session must also reject this generation");
    assert!(
        failure.to_string().contains("generation invalidated"),
        "{failure}"
    );
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}
