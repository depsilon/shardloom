// SPDX-License-Identifier: Apache-2.0
//! A cache hit may skip building a key. It must not skip a selector observation.

use super::*;
use crate::local_primitives::native_relational_observation::Session;

#[path = "local_primitive_relational_unary_packed_tests.rs"]
mod packed_tests;

fn repeated_rows() -> Vec<Row> {
    let mut rows: Vec<_> = (0..2048)
        .map(|i| {
            let text = [
                None,
                Some(""),
                Some("a\0"),
                Some("東京"),
                Some("exactly-12!!"),
            ][i % 5];
            let number = [Some(-1), Some(0), Some(1), None][(i / 5) % 4];
            (number, text, Some(if i < 1024 { "[1]" } else { "[2]" }))
        })
        .collect();
    // A long value that cannot be represented inline, and an unseen late key.
    rows[1023] = (Some(1), Some("longer than twelve bytes"), Some("[3]"));
    rows[1024] = (Some(1), Some("longer than twelve bytes"), Some("[4]"));
    rows[2047] = (Some(9), Some("new"), None);
    rows
}

fn same_key(left: &Row, right: &Row) -> bool {
    left.0 == right.0 && left.1 == right.1
}

#[test]
fn unary_key_reuse_exact_pairs_keep_first_rows_and_observe_each_repeat() {
    let rows = repeated_rows();
    for keep in [Keep::First, Keep::Last, Keep::AllDuplicates] {
        let mut selected = Vec::new();
        let mut mask = Vec::new();
        let mut distinct = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            let previous = rows[..i].iter().any(|other| same_key(row, other));
            let following = rows[i + 1..].iter().any(|other| same_key(row, other));
            let duplicate = match keep {
                Keep::First => previous,
                Keep::Last => following,
                Keep::AllDuplicates => previous || following,
            };
            if !duplicate {
                selected.push(row_value(*row));
            }
            if !previous {
                distinct.push(json!({"n":row.0, "s":row.1}));
            }
            mask.push(json!({"duplicated":duplicate}));
        }
        let mut dedup = request(Kind::DropDuplicateRows, &["n", "s", "items"]);
        dedup.deduplicate_key_projection = Some(columns(&["n", "s"]));
        dedup.duplicate_keep = keep;
        let mut flags = request(Kind::DuplicateMaskRows, &["n", "s"]);
        flags.duplicate_keep = keep;
        let mut policies = vec![("dedup", dedup, selected), ("mask", flags, mask)];
        if keep == Keep::First {
            policies.push((
                "distinct",
                request(Kind::DistinctRows, &["n", "s"]),
                distinct,
            ));
        }
        for (name, req, expected) in policies {
            let observation = Session::start();
            retained_case(&rows, 1024, name, req.clone(), &expected, false);
            let counts = observation.finish();
            assert_eq!(counts.key_inline_cache_batches, 2, "{name}/{keep:?}");
            assert!(
                counts.key_inline_cache_hits > 1700,
                "{name}/{keep:?} {counts:?}"
            );
            // The same projection and policy must produce the same independent
            // answer when the producer yields much smaller batches.
            let observation = Session::start();
            retained_case(&rows, 137, name, req, &expected, false);
            assert_eq!(observation.finish().key_inline_cache_hits, 0);
        }
    }
}

fn observe_distinct(
    batches: &[ArrayRef],
    request: &VortexQueryPrimitiveRequest,
) -> Result<Vec<Value>> {
    use crate::local_primitives::prepared_unary::BoundUnary;
    let session = ResidentVortexSession::new(8 << 20, 1)?;
    let memory = session.shared_memory_pool();
    let bound = BoundUnary::for_relation(request, batches[0].dtype(), session.memory())?;
    let result = session.with_native_execution_context(&CancellationToken::default(), |context| {
        let mut rows = Vec::new();
        let mut delivered = 0;
        bound.consume_relation(
            context,
            None,
            37,
            |accept| {
                for batch in batches {
                    accept(batch.clone())?;
                    delivered += 1;
                }
                Ok(())
            },
            &mut |output| {
                rows.extend(values(&output, context)?);
                Ok(())
            },
        )?;
        assert_eq!(delivered, batches.len());
        Ok(rows)
    });
    drop(bound);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    result
}

fn dictionary_batch(labels: [Option<&str>; 4]) -> ArrayRef {
    use vortex::array::arrays::{DictArray, VarBinViewArray};
    let codes = PrimitiveArray::from_option_iter((0..1024).map(|i| match i % 5 {
        0 => None,
        n => Some(u8::try_from(n - 1).unwrap()),
    }))
    .into_array();
    let dictionary = DictArray::try_new(
        codes,
        VarBinViewArray::from_iter_nullable_str(labels).into_array(),
    )
    .unwrap()
    .into_array();
    StructArray::new(
        FieldNames::from(["n", "s"]),
        vec![
            PrimitiveArray::from_iter(std::iter::repeat_n(7_i64, 1024)).into_array(),
            dictionary,
        ],
        1024,
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn unary_key_reuse_dictionary_aliases_nulls_and_changed_epochs_have_exact_first_values() {
    let batches = [
        dictionary_batch([Some("alpha"), Some("beta"), Some("alpha"), None]),
        dictionary_batch([Some("gamma"), Some("alpha"), None, Some("")]),
    ];
    let mut req = request(Kind::DistinctRows, &["n", "s"]);
    let session = Session::start();
    let actual = observe_distinct(&batches, &req).unwrap();
    let counts = session.finish();
    let expected =
        [None, Some("alpha"), Some("beta"), Some("gamma"), Some("")].map(|s| json!({"n":7,"s":s}));
    assert_eq!(actual, expected);
    assert_eq!(counts.key_inline_cache_batches, 2);
    assert!(counts.key_inline_cache_hits > 2000);
    req.source_order_limit = Some(2);
    let session = Session::start();
    assert_eq!(observe_distinct(&batches, &req).unwrap(), expected[..2]);
    assert_eq!(session.finish().key_cache_batches, 0);
}

#[test]
fn unary_key_reuse_floating_bits_are_observed_by_the_exact_selector() {
    let values =
        PrimitiveArray::from_iter((0..1024).map(|i| if i % 2 == 0 { -0.0_f64 } else { 0.0 }))
            .into_array();
    let input = StructArray::new(
        FieldNames::from(["x"]),
        vec![values],
        1024,
        Validity::NonNullable,
    )
    .into_array();
    let session = Session::start();
    let result = observe_distinct(&[input], &request(Kind::DistinctRows, &["x"])).unwrap();
    assert_eq!(session.finish().key_cache_batches, 0);
    assert_eq!(
        result
            .iter()
            .map(|r| r["x"].as_f64().unwrap().to_bits())
            .collect::<Vec<_>>(),
        [(-0.0_f64).to_bits(), 0.0_f64.to_bits()]
    );
}

#[test]
fn unary_key_reuse_bounded_integer_directory_counts_only_proved_duplicates() {
    let source = PrimitiveArray::from_option_iter(
        (0..1024).map(|row| [None, Some(-2_i64), Some(-1), Some(0)][row % 4]),
    )
    .into_array();
    let input = StructArray::new(
        FieldNames::from(["x"]),
        vec![source],
        1024,
        Validity::NonNullable,
    )
    .into_array();
    let session = Session::start();
    let result = observe_distinct(&[input], &request(Kind::DistinctRows, &["x"])).unwrap();
    assert_eq!(
        result,
        [None, Some(-2_i64), Some(-1), Some(0)].map(|x| json!({"x": x}))
    );
    let counts = session.finish();
    assert_eq!(counts.key_cache_batches, 1);
    assert_eq!(counts.key_inline_cache_batches, 0);
    assert_eq!(counts.key_cache_hits, 1024 - 4);
}

#[cfg(feature = "universal-format-io")]
#[test]
fn unary_key_reuse_stored_pairs_share_one_selector_and_preserve_late_first_occurrences() {
    use crate::universal_format_io::demanded::LocalColumnarSource;
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    use vortex::array::arrays::VarBinViewArray;

    let rows = repeated_rows();
    let numbers = rows.iter().map(|row| row.0).collect::<Vec<_>>();
    let labels = rows.iter().map(|row| row.1).collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(numbers.clone())),
            Arc::new(StringArray::from(labels.clone())),
        ],
    )
    .unwrap();
    let file = Fixture::new(
        StructArray::new(
            FieldNames::from(["n", "s"]),
            vec![
                PrimitiveArray::from_option_iter(numbers).into_array(),
                VarBinViewArray::from_iter_nullable_str(labels).into_array(),
            ],
            rows.len(),
            Validity::NonNullable,
        )
        .into_array(),
        1024,
    );
    let expected = rows
        .iter()
        .enumerate()
        .filter(|(i, row)| !rows[..*i].iter().any(|prior| same_key(row, prior)))
        .map(|(_, row)| json!({"n":row.0,"s":row.1}))
        .collect::<Vec<_>>();
    for format in ["parquet", "arrow-ipc", "vortex"] {
        let wrap = |scan| unary(scan, request(Kind::DistinctRows, &["n", "s"]));
        let prepared = if format == "vortex" {
            prepare_relational(&wrap(file.scan()), policy()).unwrap()
        } else {
            let path = file.0.join(format!("input.{format}"));
            let out = fs::File::create(&path).unwrap();
            if format == "parquet" {
                let mut writer =
                    parquet::arrow::ArrowWriter::try_new(out, batch.schema(), None).unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
            } else {
                let mut writer =
                    arrow_ipc::writer::FileWriter::try_new(out, &batch.schema()).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
            }
            prepare_relational_with_schema(policy(), |schemas| {
                let source = LocalColumnarSource::admit(
                    &path,
                    format,
                    &schemas.shared_memory_pool(),
                    &schemas.cancellation_token(),
                )?;
                let uri = DatasetUri::new(path.display().to_string())?;
                schemas.register_local_source(uri.clone(), source)?;
                Ok(wrap(VortexRelationalPlan::Scan(VortexRelationalScan {
                    source_uri: uri,
                    projection: ProjectionRequest::All,
                    predicate: None,
                })))
            })
            .unwrap()
        };
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let observation = Session::start();
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let counts = observation.finish();
        assert_eq!(json_rows(&output), expected, "{format}");
        assert!(output.execution.native_io_certificate.is_certified());
        assert!(!output.execution.native_io_certificate.fallback_attempted);
        assert!(counts.key_inline_cache_batches >= 1, "{format}");
        assert!(
            counts.key_cache_hits > 1700,
            "{format} {}",
            counts.key_cache_hits
        );
        drop(output);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before,
            "{format}"
        );
    }
}
