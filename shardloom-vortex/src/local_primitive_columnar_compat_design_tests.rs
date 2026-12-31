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
        .unwrap();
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
        let input = if first_rows == 0 {
            &input[..0]
        } else {
            &input[..]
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
            if name == "tight" { 0 } else { 5 }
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
            assert_eq!(
                group.column(1).dictionary_page_offset().is_some(),
                name != "tight"
            );
        }
    }
}

#[test]
fn parquet_design_qualifies_slices_and_declines_sparse_flat_or_irregular_decimal_samples() {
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
        numeric_objective(&sample, Scope::FirstBatch).unwrap()
    };
    let high = (0..1024).map(|n| prices(n, true)).collect::<Vec<_>>();
    assert_eq!(objective(high.clone()), Objective::SeparateBytes);
    for values in [
        vec![None; 1024],
        vec![Some(1); 1024],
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
