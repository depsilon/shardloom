//! Inspect actual persisted leaf encodings, not only the proposed properties.

use super::*;
use crate::local_primitives::native_payload;
use crate::resident_session::ResidentVortexSession;
use crate::writer_physical::{Objective, Scope, numeric_objective};
use arrow_array::Decimal128Array;
use parquet::{
    arrow::arrow_reader::ParquetRecordBatchReaderBuilder,
    basic::{Compression, Encoding, Type},
};
use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};

fn first_objective(column: ArrayRef) -> Objective {
    let batch = StructArray::from_fields(&[("value", column)])
        .unwrap()
        .into_array();
    numeric_objective(&batch, Scope::FirstBatch { field: 0 }).unwrap()
}

fn prepare_output(batch: &ArrayRef, rows: u64, limit: u64) -> PreparedCompatibilityExport {
    let session = ResidentVortexSession::new(limit, 1).unwrap();
    let plan =
        native_sink::NativeSinkPlan::produced(session, batch.dtype().clone(), rows, None, None)
            .unwrap();
    let request = VortexQueryPrimitiveRequest::project(
        DatasetUri::new("memory://column-design").unwrap(),
        ProjectionRequest::All,
    );
    let mut configured = policy();
    configured.resource_envelope.memory_budget_bytes = limit;
    prepare_plan(
        &request,
        plan,
        VortexLocalPrimitiveRowExportFormat::Parquet,
        configured,
        CompatibilityLimits::streaming(rows, &CancellationToken::default()),
    )
    .unwrap()
    .unwrap()
}

fn write_batches(
    prepared: &PreparedCompatibilityExport,
    path: &Path,
    batches: &[ArrayRef],
) -> CompatibilityWork {
    let pool = prepared.plan.session.memory().clone();
    let before = pool.snapshot().reserved_bytes;
    let mut invoked = 0;
    let mut emitted = 0;
    let staged = prepared
        .stage_observed(
            path,
            false,
            Some(&mut |context, _, consume| {
                invoked += 1;
                for batch in batches {
                    assert!(consume(native_payload::detach(batch, context)?)?);
                    emitted += 1;
                }
                Ok(())
            }),
            &CancellationToken::default(),
            None,
            |_| Ok(()),
        )
        .unwrap_or_else(|err| panic!("{} after {emitted} batches: {err}", path.display()));
    assert!(!path.exists());
    let completed = staged.publish().unwrap();
    assert_eq!(invoked, 1);
    assert_eq!(emitted, batches.len());
    assert_eq!(completed.work.native_batches, batches.len() as u64);
    assert_eq!(pool.snapshot().reserved_bytes, before);
    assert!(completed.work.parquet_encoder_reserved_bytes <= completed.work.writer_reserved_bytes);
    let sink = completed.report.evidence.native_array_sink.unwrap();
    let file = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let groups = file.metadata().num_row_groups();
    let leaves = file.metadata().file_metadata().schema_descr().num_columns();
    assert_eq!(completed.work.output_file_units, groups as u64);
    assert_eq!(completed.work.parquet_physical_columns, leaves as u64);
    assert_eq!(
        sink.metadata_reserved_bytes,
        CompatibilityLimits::metadata_for_batches(leaves, groups).unwrap(),
        "each group adds physical column chunks, with one shared schema"
    );
    completed.work
}

fn prices(row: i64, distinct: bool) -> Option<i64> {
    (row % 13 != 0).then_some(if distinct {
        (row - 593) * 107
    } else {
        row % 11
    })
}

fn batch(rows: usize, distinct: bool) -> ArrayRef {
    let range = 0..i64::try_from(rows).unwrap();
    let column = |p, diverse| {
        DecimalArray::from_option_iter(
            range.clone().map(|r| prices(r, diverse)),
            DecimalDType::new(p, 2),
        )
        .into_array()
    };
    let nested = StructArray::try_new_with_dtype(
        vec![column(15, true)],
        vortex::array::dtype::StructFields::new(
            FieldNames::from(["inner"]),
            vec![column(15, true).dtype().clone()],
        ),
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    StructArray::try_new(
        FieldNames::from(["unit.price", "rate", "small", "large", "flag", "nested"]),
        vec![
            column(15, distinct),
            column(15, false),
            column(9, true),
            column(20, true),
            BoolArray::from_iter(range.map(|r| r % 2 == 0)).into_array(),
            nested,
        ],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

#[test]
fn parquet_design_binds_one_plan_to_the_first_validated_batch_and_preserves_every_leaf() {
    let fixture = Fixture::new();
    let path = fixture.0.join("split.parquet");
    let input = [batch(1024, true), batch(683, false)];
    let prepared = prepare_output(&input[0], 1707, 32 << 20);
    let memory = prepared.plan.session.memory().clone();
    let work = write_batches(&prepared, &path, &input);
    assert_eq!(work.parquet_physical_columns, 6);
    assert_eq!(
        work.parquet_page_bytes,
        ((32_u64 << 20) / 64 / work.parquet_physical_columns).clamp(1024, 64 * 1024)
    );
    assert_eq!(work.parquet_byte_stream_split_columns, 1);
    assert_eq!(work.parquet_dictionary_columns, 4);
    assert_eq!(
        work.parquet_encoder_reserved_bytes,
        65536
            + prepared.schema_metadata.bytes()
            + 6 * (8192 + 2 * work.parquet_page_bytes)
            + 4 * 96 * 1024
    );
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
    assert_eq!(builder.schema(), &prepared.schema);
    assert_eq!(builder.metadata().num_row_groups(), 1);
    let group = builder.metadata().row_group(0);
    assert_eq!(group.num_columns(), 6);
    assert_eq!(group.column(0).column_type(), Type::INT64);
    assert_eq!(group.column(2).column_type(), Type::INT32);
    assert_eq!(group.column(3).column_type(), Type::FIXED_LEN_BYTE_ARRAY);
    for (i, column) in group.columns().iter().enumerate() {
        assert_eq!(column.compression(), Compression::SNAPPY);
        assert_eq!(
            column.encodings().any(|e| e == Encoding::BYTE_STREAM_SPLIT),
            i == 0
        );
        assert_eq!(
            column.encodings().any(|e| e == Encoding::RLE_DICTIONARY),
            i != 0 && i != 4
        );
    }
    let mut position = 0_i64;
    for output in builder.with_batch_size(53).build().unwrap() {
        let output = output.unwrap();
        let nested = output
            .column(5)
            .as_any()
            .downcast_ref::<ArrowStructArray>()
            .unwrap();
        let flag = output
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        for row in 0..output.num_rows() {
            let local = if position < 1024 {
                position
            } else {
                position - 1024
            };
            for index in [0, 1, 2, 3, 5] {
                let values = if index == 5 {
                    nested.column(0)
                } else {
                    output.column(index)
                };
                let values = values.as_any().downcast_ref::<Decimal128Array>().unwrap();
                let distinct = index > 1 || (index == 0 && position < 1024);
                assert_eq!(
                    (!values.is_null(row)).then(|| values.value(row)),
                    prices(local, distinct).map(i128::from)
                );
            }
            assert_eq!(flag.value(row), local % 2 == 0);
            position += 1;
        }
    }
    assert_eq!(position, 1707);
    drop(prepared);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn parquet_design_many_groups_share_one_bound_schema() {
    let fixture = Fixture::new();
    let path = fixture.0.join("groups.parquet");
    let input = vec![batch(1024, true); 9];
    let prepared = prepare_output(&input[0], 9 * 1024, 8 << 20);
    let work = write_batches(&prepared, &path, &input);
    assert!(work.output_file_units > 1);
    let file = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let rows = file
        .build()
        .unwrap()
        .map(|batch| batch.unwrap().num_rows())
        .sum::<usize>();
    assert_eq!(rows, 9 * 1024);
}

#[test]
fn parquet_design_declines_empty_short_low_and_late_diverse_inputs_and_limits_interners() {
    let fixture = Fixture::new();
    for (name, first_rows, distinct, budget) in [
        ("empty", 0, false, 32 << 20),
        ("short", 131, true, 32 << 20),
        ("repeated", 1024, false, 32 << 20),
        ("tight", 1024, false, 3 << 20),
    ] {
        let path = fixture.0.join(format!("{name}.parquet"));
        let input = [batch(first_rows, distinct), batch(1055, true)];
        let input = match first_rows {
            0 => &input[..0],
            131 => &input[..1],
            _ => &input[..],
        };
        let prepared = prepare_output(
            &batch(1, false),
            input.iter().map(|b| b.len() as u64).sum(),
            budget,
        );
        let work = write_batches(&prepared, &path, input);
        assert_eq!(work.parquet_physical_columns, 6, "{name}");
        assert_eq!(
            work.parquet_page_bytes,
            (budget / 64 / work.parquet_physical_columns).clamp(1024, 64 * 1024),
            "{name}"
        );
        assert_eq!(work.parquet_byte_stream_split_columns, 0, "{name}");
        assert_eq!(
            work.parquet_dictionary_columns,
            if name == "tight" { 2 } else { 5 }
        );
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
        assert_eq!(builder.schema(), &prepared.schema);
        assert_eq!(
            builder.metadata().file_metadata().num_rows(),
            input
                .iter()
                .map(|b| i64::try_from(b.len()).unwrap())
                .sum::<i64>()
        );
        for group in builder.metadata().row_groups() {
            assert!(
                !group
                    .column(0)
                    .encodings()
                    .any(|e| e == Encoding::BYTE_STREAM_SPLIT)
            );
            for (leaf, chunk) in group.columns().iter().enumerate() {
                assert_eq!(
                    chunk.dictionary_page_offset().is_some(),
                    leaf != 4 && (name != "tight" || leaf < 2),
                    "{name}, leaf {leaf}"
                );
            }
        }
    }
}

#[test]
fn parquet_design_qualifies_slices_and_declines_sparse_or_irregular_decimal_samples() {
    let dtype = DecimalDType::new(18, 3);
    let objective = |values: Vec<Option<i64>>| {
        let len = values.len();
        let sample = DecimalArray::from_option_iter(
            [Some(1_i64 << 55); 17].into_iter().chain(values),
            dtype,
        )
        .into_array()
        .slice(17..len + 17)
        .unwrap();
        first_objective(sample)
    };
    let high = (0..1024).map(|n| prices(n, true)).collect::<Vec<_>>();
    assert_eq!(objective(high.clone()), Objective::SeparateBytes);
    assert_eq!(objective(vec![Some(1); 1024]), Objective::PreferDictionary);
    for values in [
        vec![None; 1024],
        (0..1024).map(|n| (n % 8 == 0).then_some(n)).collect(),
        (0..1024).map(|n| Some((1_i64 << 54) + n)).collect(),
        (0..1024)
            .map(|n| Some(if n < 512 { n } else { 1 }))
            .collect(),
        (0..1024).map(|n| Some(n % 512)).collect(),
        high[..511].to_vec(),
    ] {
        assert_eq!(objective(values), Objective::Existing);
    }
}

#[test]
fn parquet_design_selects_repeated_numeric_leaves_under_pressure_without_replaying() {
    let fixture = Fixture::new();
    let rows = 1024;
    let expected_value = |index: usize, row: usize| {
        let n = i64::try_from(row).unwrap();
        match index {
            0 => Some(n << 16),
            1 => (!row.is_multiple_of(3)).then_some(n % 11 - 5),
            2 => row.is_multiple_of(13).then_some(9),
            3 => Some(n),
            4 => Some(i64::MIN + n % 2),
            _ => None,
        }
    };
    let source = |index| {
        PrimitiveArray::from_option_iter((0..rows).map(|row| expected_value(index, row)))
            .into_array()
    };
    let input = StructArray::try_new(
        FieldNames::from(["collision", "narrow", "sparse", "wide", "signed", "absent"]),
        (0..6).map(source),
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    for (mib, expected) in [(3, &[1, 4][..]), (32, &[0, 1, 2, 3, 4, 5][..])] {
        let path = fixture.0.join(format!("integers-{mib}.parquet"));
        let prepared = prepare_output(&input, rows as u64, mib << 20);
        let pool = prepared.plan.session.memory().clone();
        let work = write_batches(&prepared, &path, std::slice::from_ref(&input));
        assert_eq!(work.parquet_dictionary_columns, expected.len() as u64);
        assert_eq!(work.parquet_byte_stream_split_columns, 0);
        assert_eq!(
            work.parquet_encoder_reserved_bytes,
            65536
                + prepared.schema_metadata.bytes()
                + 6 * (8192 + 2 * work.parquet_page_bytes)
                + expected.len() as u64 * 96 * 1024
        );
        let file = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
        assert_eq!(file.schema(), &prepared.schema);
        for group in file.metadata().row_groups() {
            for (i, column) in group.columns().iter().enumerate() {
                assert_eq!(
                    column.dictionary_page_offset().is_some(),
                    expected.contains(&i)
                );
            }
        }
        let mut seen = 0;
        for part in file.with_batch_size(127).build().unwrap() {
            let part = part.unwrap();
            for i in 0..part.num_columns() {
                let out = part
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for (offset, value) in out.iter().enumerate() {
                    assert_eq!(value, expected_value(i, seen + offset));
                }
            }
            seen += part.num_rows();
        }
        assert_eq!(seen, rows);
        drop(prepared);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

// Deny only the optional interner inventory. The real encoder, conversion
// and footer still need their mandatory grants to complete and reopen.
#[cfg(feature = "vortex-write")]
fn write_without_interner(
    prepared: &PreparedCompatibilityExport,
    path: &Path,
    batches: &[ArrayRef],
) -> CompatibilityWork {
    let memory = prepared.plan.session.memory();
    prepared
        .plan
        .session
        .with_native_execution_context(&CancellationToken::default(), |execution| {
            let mut file = File::create(path).map_err(vortex_error)?;
            let mut metadata = prepared
                .limits
                .metadata_reservation(prepared.schema_fields)?;
            let overhead = prepared.writer_overhead()?;
            let mut owner = memory.reserve(overhead + metadata)?;
            let mut writer = Writer::new(prepared, &mut file, 64 << 10, &mut owner, overhead)?;
            let mut work = CompatibilityWork::default();
            let mut ctx = execution.native_session().create_execution_ctx();
            let mut rows = 0;
            let mut emit = |batch: &ArrayRef,
                            writer: &mut Writer<'_>,
                            owner: &mut shardloom_exec::live_memory::MemoryLease,
                            work: &mut CompatibilityWork| {
                prepared.write_native_batch(
                    Some(batch),
                    execution,
                    &mut ctx,
                    writer,
                    work,
                    owner,
                    &mut metadata,
                    &mut rows,
                    &mut |_| Ok(()),
                )
            };
            if batches.is_empty() {
                let snapshot = memory.snapshot();
                let pressure =
                    memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 8192)?;
                assert!(
                    writer
                        .bind(prepared, None, &mut owner, &mut work)?
                        .is_none()
                );
                drop(pressure);
                writer.finish()?;
                // Empty output still needs a positive sizing bound.
                assert_eq!(rows, 0);
                assert_eq!(work.native_batches, 0);
                return Ok(work);
            }
            let last = if prepared.plan.replay_profile.is_some() || prepared.plan.row_count < 512 {
                0
            } else {
                let target = prepared.plan.row_count.min(1024);
                let mut seen = 0;
                batches
                    .iter()
                    .position(|batch| {
                        seen += batch.len() as u64;
                        seen >= target
                    })
                    .unwrap()
            };
            for fragment in &batches[..last] {
                emit(fragment, &mut writer, &mut owner, &mut work)?;
            }
            let (first, bytes) = admitted_canonical(
                &batches[last],
                &prepared.plan.dtype,
                &mut execution.native_session().create_execution_ctx(),
                &prepared.limits,
                memory,
            )?;
            let snapshot = memory.snapshot();
            let pressure = memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 8192)?;
            let prior = writer.bind(prepared, Some((&first, bytes)), &mut owner, &mut work)?;
            drop((pressure, first));
            if let Some(mut prior) = prior {
                assert_eq!(prior.values.len(), last);
                for held in prior.values.drain(..) {
                    emit(&held.array, &mut writer, &mut owner, &mut work)?;
                }
            }
            for batch in &batches[last..] {
                emit(batch, &mut writer, &mut owner, &mut work)?;
            }
            writer.finish()?;
            assert_eq!(rows, prepared.plan.row_count);
            Ok(work)
        })
        .unwrap()
}

#[cfg(feature = "vortex-write")]
fn inspect_design(
    path: &Path,
    prepared: &PreparedCompatibilityExport,
    rows: usize,
) -> (Vec<(bool, bool)>, Vec<RecordBatch>) {
    let file = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    assert_eq!(file.schema(), &prepared.schema);
    let groups = file.metadata().row_groups();
    let encodings = |column: &parquet::file::metadata::ColumnChunkMetaData| {
        (
            column.dictionary_page_offset().is_some(),
            column.encodings().any(|e| e == Encoding::BYTE_STREAM_SPLIT),
        )
    };
    assert_eq!(groups.is_empty(), rows == 0);
    let first = groups.first().map_or_else(Vec::new, |group| {
        group.columns().iter().map(encodings).collect::<Vec<_>>()
    });
    for group in groups {
        assert_eq!(
            group.columns().iter().map(encodings).collect::<Vec<_>>(),
            first
        );
    }
    let parts = file
        .with_batch_size(101)
        .build()
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    let mut position = 0_i64;
    for part in &parts {
        let nested = part
            .column(5)
            .as_any()
            .downcast_ref::<ArrowStructArray>()
            .unwrap();
        for (index, column) in part.columns()[..4]
            .iter()
            .chain([nested.column(0)])
            .enumerate()
        {
            let values = column.as_any().downcast_ref::<Decimal128Array>().unwrap();
            for (i, value) in values.iter().enumerate() {
                let row = position + i64::try_from(i).unwrap();
                assert_eq!(value, prices(row, index != 1).map(i128::from));
            }
        }
        let flags = part
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        for value in flags {
            assert_eq!(value, Some(position % 2 == 0));
            position += 1;
        }
    }
    assert_eq!(usize::try_from(position).unwrap(), rows);
    (first, parts)
}

#[cfg(feature = "vortex-write")]
#[test]
fn parquet_design_uses_identical_encodings_for_whole_and_fragmented_intervals() {
    use crate::writer_physical::{Observation, ReplaySamples};
    let fixture = Fixture::new();
    for rows in [
        0, 1, 127, 128, 255, 256, 511, 512, 600, 639, 640, 1023, 1024, 1025, 16_385,
    ] {
        let input = batch(rows.max(1), true);
        // The prefix fits in one legal delivery, independently of how
        // many bounded batches the rest of the result needs.
        let windows = |edges: &[usize]| {
            let mut start = 0;
            let mut batches = Vec::new();
            for end in edges.iter().copied().chain(
                (1025..rows)
                    .step_by(STREAMING_COMPAT_BATCH_ROWS)
                    .map(|at| at + STREAMING_COMPAT_BATCH_ROWS),
            ) {
                if start >= rows {
                    break;
                }
                let end = end.min(rows);
                batches.push(input.slice(start..end).unwrap());
                start = end;
            }
            assert_eq!(start, rows);
            batches
        };
        let whole = windows(&[1025]);
        let fragments = windows(&[31, 115, 254, 478, 501, 743, 1025]);
        for (name, budget) in [("full", 32 << 20), ("partial", 5 << 19), ("none", 3 << 20)] {
            let mut prepared = prepare_output(&input, rows as u64, budget);
            let session = prepared.plan.session.clone();
            let baseline = session.snapshot().memory.reserved_bytes;
            assert_eq!(prepared.observations(), Observation::Prefix);
            let direct_path = fixture.0.join(format!("direct-{rows}-{name}.parquet"));
            let replay_path = fixture.0.join(format!("replay-{rows}-{name}.parquet"));
            let write = if name == "none" {
                write_without_interner
            } else {
                write_batches
            };
            let direct = write(&prepared, &direct_path, &whole);
            let fragmented_path = fixture.0.join(format!("fragmented-{rows}-{name}.parquet"));
            {
                let fragmented = write(&prepared, &fragmented_path, &fragments);
                assert_eq!(
                    direct.parquet_byte_stream_split_columns,
                    fragmented.parquet_byte_stream_split_columns,
                    "direct fragments {name} rows={rows}"
                );
                assert_eq!(
                    direct.parquet_dictionary_columns, fragmented.parquet_dictionary_columns,
                    "direct fragments {name} rows={rows}"
                );
            }
            let profile = session
                .with_native_execution_context(&CancellationToken::default(), |ctx| {
                    let mut sample =
                        ReplaySamples::new(input.dtype(), prepared.observations(), ctx)?.unwrap();
                    for fragment in &fragments {
                        sample.capture(fragment, ctx)?;
                    }
                    sample.finish(rows as u64, ctx)
                })
                .unwrap();
            assert_eq!(profile.is_some(), rows >= 64);
            prepared.plan.replay_profile = profile;
            let replay = write(&prepared, &replay_path, &fragments);
            assert_eq!(
                direct.parquet_byte_stream_split_columns,
                u64::from(rows >= 512)
            );
            assert_eq!(
                direct.parquet_byte_stream_split_columns,
                replay.parquet_byte_stream_split_columns
            );
            assert_eq!(
                direct.parquet_dictionary_columns, replay.parquet_dictionary_columns,
                "{name} rows={rows}"
            );
            match name {
                "full" => assert_eq!(
                    direct.parquet_dictionary_columns,
                    5 - u64::from(rows >= 512)
                ),
                "partial" if rows >= 512 => assert_eq!(direct.parquet_dictionary_columns, 1),
                _ => assert_eq!(direct.parquet_dictionary_columns, 0),
            }
            let inspect = |path: &Path| inspect_design(path, &prepared, rows);
            assert_eq!(inspect(&direct_path), inspect(&replay_path));
            assert_eq!(inspect(&direct_path), inspect(&fragmented_path));
            prepared.plan.replay_profile = None;
            assert_eq!(session.snapshot().memory.reserved_bytes, baseline);
            drop(prepared);
            assert_eq!(session.snapshot().memory.reserved_bytes, 0);
        }
    }
}

#[test]
fn parquet_design_interner_priority_respects_live_headroom_and_releases_the_plan() {
    const INTERNER: u64 = 96 * 1024;
    let fixture = Fixture::new();
    let input = batch(1024, false);
    let prepared = prepare_output(&input, 1024, 16 << 20);
    let memory = prepared.plan.session.memory().clone();
    let baseline = memory.snapshot().reserved_bytes;
    for slots in [0, 1, 2, 3, 5] {
        let mut file = File::create(fixture.0.join(format!("slots-{slots}.parquet"))).unwrap();
        let overhead = prepared.writer_overhead().unwrap();
        let mut owner = memory
            .reserve(overhead + prepared.limits.metadata_reservation(6).unwrap())
            .unwrap();
        let mut writer = Writer::new(&prepared, &mut file, 64 << 10, &mut owner, overhead).unwrap();
        let initial = owner.bytes();
        let snapshot = memory.snapshot();
        let first_bytes = 65536;
        let retained = memory
            .reserve(
                snapshot.limit_bytes
                    - snapshot.reserved_bytes
                    - first_bytes * 8
                    - 6 * 4096
                    - slots * INTERNER
                    - 4096,
            )
            .unwrap();
        let mut work = CompatibilityWork::default();
        writer
            .bind(
                &prepared,
                Some((&input, first_bytes)),
                &mut owner,
                &mut work,
            )
            .unwrap();
        let expected = if slots == 5 { slots } else { slots.min(2) };
        assert_eq!(work.parquet_dictionary_columns, expected);
        assert_eq!(owner.bytes(), initial + expected * INTERNER);
        assert_eq!(work.writer_reserved_bytes, owner.bytes());
        drop((writer, owner, retained));
        assert_eq!(memory.snapshot().reserved_bytes, baseline);
    }
    drop(prepared);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn parquet_design_samples_actual_decimal_width_and_preserves_integer_high_bits() {
    let objective = first_objective;
    let decimal = |distinct: i128| {
        DecimalArray::from_iter(
            (0..1024_i128).map(|v| v % distinct - 9),
            DecimalDType::new(15, 2),
        )
        .into_array()
    };
    assert_eq!(objective(decimal(1024)), Objective::SeparateBytes);
    assert_eq!(objective(decimal(16)), Objective::PreferDictionary);
    assert_eq!(objective(decimal(17)), Objective::Existing);
    let wide = |distinct: i128| {
        DecimalArray::from_iter(
            (0..1024_i128).map(|v| (v % distinct) << 72),
            DecimalDType::new(30, 2),
        )
        .into_array()
    };
    assert_eq!(objective(wide(16)), Objective::PreferDictionary);
    assert_eq!(objective(wide(17)), Objective::Existing);
    let narrow =
        PrimitiveArray::from_iter((0..1024_u64).map(|row| u64::MAX - row % 16)).into_array();
    assert_eq!(objective(narrow), Objective::PreferDictionary);
    let shifted = PrimitiveArray::from_iter((0..1024_u64).map(|v| v << 48)).into_array();
    assert_eq!(objective(shifted), Objective::Existing);
    let changed =
        PrimitiveArray::from_iter((0..1024_u64).map(|v| v / 512 * 16 + v % 16)).into_array();
    assert_eq!(objective(changed), Objective::Existing);
}
