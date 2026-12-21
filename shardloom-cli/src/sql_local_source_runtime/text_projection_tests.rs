//! Verify work at the adapter boundary, before the output row discards fields.
use super::super::TEXT_PAYLOADS;
use super::*;
use shardloom_vortex::universal_format_io::text_stream::resolve_record_fields;

impl RecordDecoder {
    // The outer text reader resolves duplicate fields before observing a row.
    fn decode(
        &self,
        record: &str,
        projection: Option<(&Schema, &[usize])>,
    ) -> Result<Vec<(String, ScalarValue)>> {
        let order = projection
            .filter(|(_, slots)| !slots.is_sorted())
            .map(|(_, slots)| {
                let mut ordered = (0..slots.len()).collect::<Vec<_>>();
                ordered.sort_unstable_by_key(|&pos| slots[pos]);
                ordered
            });
        let token = CancellationToken::default();
        if let Some(delimiter) = self.delimiter {
            let values = self.decode_delimited(
                record,
                delimiter,
                projection.map(|(schema, indices)| delimited::Projection {
                    schema,
                    indices,
                    order: order.as_deref(),
                }),
                &token,
            )?;
            return Ok(values
                .into_iter()
                .enumerate()
                .map(|(i, v)| {
                    let source = projection.map_or(i, |(_, indices)| indices[i]);
                    (self.header[source].clone(), v)
                })
                .collect());
        }
        let fields = self.decode_json(
            record,
            |name| {
                projection.is_none_or(|(schema, slots)| {
                    schema.index_of(name).is_ok_and(|i| slots.contains(&i))
                })
            },
            &token,
        )?;
        Ok(resolve_record_fields(fields))
    }
}

#[test]
fn demanded_text_json_requested_and_omitted_values_share_validation_and_keys() {
    let (decoder, schema) = adapter(None, &["id", "unused"]);
    for raw in [
        r#""\uD83D\uDE42""#,
        r#""\u0000""#,
        r#""🐳東京""#,
        r#"[{"nested":{"same":true,"same":null}},["\b\t\\",0.25],-8,18446744073709551615]"#,
        "true",
        "false",
        "null",
        "-1.25e-10",
        "-9223372036854775808",
        "18446744073709551615",
        r#"{"ключ":"雪","symbols":"}]"}"#,
    ] {
        let row = format!("{{\"id\":17,\u{2003}\"un\\u0075sed\":{raw}}}");
        let full = decoder.decode(&row, None).unwrap();
        let keep = decoder.decode(&row, Some((&schema, &[1]))).unwrap();
        let skip = decoder.decode(&row, Some((&schema, &[0]))).unwrap();
        assert_eq!(full[0], ("id".to_owned(), ScalarValue::Int64(17)));
        assert_eq!(full[0], skip[0]);
        assert_eq!(full[1], keep[1]);
        assert_eq!(skip[1], ("unused".to_owned(), ScalarValue::Null));
    }
}

#[test]
fn demanded_text_json_depth_and_cancellation_fail_before_output() {
    let (decoder, schema) = adapter(None, &["id", "skip"]);
    let row = format!(
        r#"{{"id":1,"skip":{}0{}}}"#,
        "[".repeat(512),
        "]".repeat(512)
    );
    for projection in [None, Some((&schema, &[0][..]))] {
        let error = decoder.decode(&row, projection).unwrap_err().to_string();
        assert!(error.contains("recursion limit"), "{error}");
    }
    let token = CancellationToken::default();
    token.cancel();
    for delimiter in [Some(','), None] {
        let (decoder, _) = adapter(delimiter, &["key"]);
        let record = if delimiter.is_some() {
            "東京"
        } else {
            r#"{"key":"東京"}"#
        };
        let failure = if let Some(delimiter) = delimiter {
            decoder
                .decode_delimited(record, delimiter, None, &token)
                .unwrap_err()
        } else {
            decoder.decode_json(record, |_| true, &token).unwrap_err()
        };
        assert!(failure.to_string().contains("cancel"), "{failure}");
    }
}

#[test]
fn demanded_text_real_reader_compiles_reordered_slots_once_and_changes_projection() {
    use crate::test_dir::TestDir;
    use arrow_array::{Int64Array, StringArray};
    use shardloom_vortex::universal_format_io::text_stream::TextReadMetrics;

    let root = TestDir::new("text-field-demand");
    let pool = LiveMemoryPool::new(8 << 20).unwrap();
    for (format, content, per_row) in [
        (
            "csv",
            "id,hidden,tag\n1,\"hidden\"\"value\",alpha\n2,\"ignored,too\",Ω\n",
            2,
        ),
        (
            "tsv",
            "id\thidden\ttag\n1\t\"hidden\"\"value\"\talpha\n2\t\"ignored\ttoo\"\tΩ\n",
            2,
        ),
        (
            "jsonl",
            "{\"id\":1,\"hidden\":[1,2],\"tag\":\"alpha\"}\n{\"tag\":\"Ω\",\"id\":2,\"hidden\":\"\\u03a9\"}\n",
            1,
        ),
    ] {
        let path = root.join(format!("fields.{format}"));
        std::fs::write(&path, content).unwrap();
        let hints = Hints::parsed(&[], &pool).unwrap();
        let discovery = CancellationToken::default();
        let source = prepare(&path, format, &hints, None, &pool, &discovery).unwrap();
        discovery.cancel();
        let after_prepare = pool.snapshot().reserved_bytes;
        for indices in [[2, 0], [0, 2]] {
            let operation = CancellationToken::default();
            let mut reader = source
                .open(
                    &indices,
                    1,
                    &operation,
                    Arc::new(TextReadMetrics::default()),
                )
                .unwrap();
            TEXT_PAYLOADS.set(0);
            for (id, tag) in [(1, "alpha"), (2, "Ω")] {
                let batch = reader.next().unwrap().unwrap();
                assert_eq!(batch.num_rows(), 1);
                assert_eq!(
                    batch
                        .column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    id
                );
                assert_eq!(
                    batch
                        .column_by_name("tag")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(0),
                    tag
                );
            }
            assert!(reader.next().is_none());
            assert_eq!(TEXT_PAYLOADS.get(), 2 * per_row);
            drop(reader);
            assert_eq!(pool.snapshot().reserved_bytes, after_prepare);
        }
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn demanded_text_header_hints_are_file_local_and_granted_before_binding() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let fields = (0..257)
        .map(|i| {
            (
                format!("k{i}"),
                if i == 256 {
                    LogicalDType::Utf8
                } else {
                    LogicalDType::Int64
                },
            )
        })
        .collect::<Vec<_>>();
    let hints = Hints::parsed(&fields, &memory).unwrap();
    let held = memory.snapshot().reserved_bytes;
    let header = |names: &[&str]| {
        names
            .iter()
            .map(|&name| name.to_owned())
            .collect::<Vec<_>>()
    };
    let bind = |delimiter, names: &[&str]| {
        RecordDecoder::bind(Some(delimiter), header(names), Arc::clone(&hints), &memory)
    };
    let spare = memory.snapshot().limit_bytes - held;
    let denied = memory.reserve(spare - 1).unwrap();
    assert!(bind(',', &["k256", "k0"]).is_err());
    drop(denied);
    assert_eq!(memory.snapshot().reserved_bytes, held);
    {
        let csv = bind(',', &["k256", "free", "k0"]).unwrap();
        let tsv = bind('\t', &["k0", "k256", "free"]).unwrap();
        assert!(Arc::ptr_eq(&csv.hints, &tsv.hints));
        assert_eq!(
            csv.delimited_hints.as_ref().unwrap().value(),
            &[Some(256), None, Some(0)]
        );
        assert_eq!(
            tsv.delimited_hints.as_ref().unwrap().value(),
            &[Some(0), Some(256), None]
        );
        assert_eq!(
            memory.snapshot().reserved_bytes - held,
            6 * std::mem::size_of::<Option<usize>>() as u64
        );
        let key = ("k0".to_owned(), ScalarValue::Int64(27));
        let padded = value("k256", "0007");
        let free = value("free", "hello");
        assert_eq!(
            csv.decode("0007,hello,27", None).unwrap(),
            [padded.clone(), free.clone(), key.clone()]
        );
        assert_eq!(
            tsv.decode("27\t0007\thello", None).unwrap(),
            [key, padded, free]
        );
        assert!(csv.decode("0007,hello,bad", None).is_err());
    }
    assert_eq!(memory.snapshot().reserved_bytes, held);
    drop(hints);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn demanded_text_json_hints_apply_to_winners_before_profile_and_after_projection() {
    use crate::test_dir::TestDir;
    use arrow_array::{Array as _, Int64Array, StringArray};
    use shardloom_vortex::universal_format_io::text_stream::TextReadMetrics;

    let root = TestDir::new("bound-text-json-hints");
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let hints = Hints::parsed(
        &[
            ("code".to_owned(), LogicalDType::Utf8),
            ("id".to_owned(), LogicalDType::Int64),
        ],
        &memory,
    )
    .unwrap();
    let held = memory.snapshot().reserved_bytes;
    for format in ["json", "jsonl", "ndjson"] {
        let path = root.join(format!("hints.{format}"));
        let rows = [
            r#"{"id":"bad","code":120,"extra":true,"\u0069d":3}"#,
            r#"{"code":false,"id":5,"id":null,"extra":false,"code":"007"}"#,
        ];
        let content = if format == "json" {
            format!("[{}]", rows.join(","))
        } else {
            rows.join("\n")
        };
        std::fs::write(&path, content).unwrap();
        let source = prepare(&path, format, &hints, None, &memory, &token).unwrap();
        assert_eq!(source.schema().fields().len(), 3);
        let mut reader = source
            .open(&[1, 0], 2, &token, Arc::new(TextReadMetrics::default()))
            .unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.schema().field(0).name(), "id");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let codes = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), 3);
        assert!(ids.is_null(1));
        assert_eq!((codes.value(0), codes.value(1)), ("120", "007"));
        assert!(reader.next().is_none());
        drop((reader, batch, source));
        assert_eq!(memory.snapshot().reserved_bytes, held);
        for invalid in [r#"{"id":1,"id":"bad"}"#, r#"{"id":[1,],"id":8}"#] {
            std::fs::write(&path, invalid).unwrap();
            assert!(prepare(&path, format, &hints, None, &memory, &token).is_err());
            assert_eq!(memory.snapshot().reserved_bytes, held);
        }
    }
    drop(hints);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn adapter(delimiter: Option<char>, names: &[&str]) -> (RecordDecoder, Schema) {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let header = names.iter().map(|name| (*name).to_owned()).collect();
    let schema = Schema::new(
        names
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, true))
            .collect::<Vec<_>>(),
    );
    let decoder = RecordDecoder::bind(
        delimiter,
        header,
        Hints::parsed(&[], &memory).unwrap(),
        &memory,
    )
    .unwrap();
    (decoder, schema)
}

fn counted(
    f: impl FnOnce() -> Result<Vec<(String, ScalarValue)>>,
) -> (Vec<(String, ScalarValue)>, usize) {
    TEXT_PAYLOADS.set(0);
    let fields = f().unwrap();
    (fields, TEXT_PAYLOADS.get())
}

fn value(key: &str, text: &str) -> (String, ScalarValue) {
    (key.to_owned(), ScalarValue::Utf8(text.to_owned()))
}

#[test]
fn demanded_text_delimited_opens_only_requested_fields_after_width_and_quote_checks() {
    for delimiter in [',', '\t'] {
        let (decoder, schema) = adapter(Some(delimiter), &["id", "skip", "keep", "last"]);
        let raw = format!(
            "007{delimiter}\"hidden{delimiter}a\"\"b\né💠\"{delimiter}\"a\"\"β\"{delimiter}"
        );
        let (full, count) = counted(|| decoder.decode(&raw, None));
        assert_eq!(full.len(), 4);
        assert_eq!(
            full[1],
            value("skip", &format!("hidden{delimiter}a\"b\né💠"))
        );
        assert_eq!(count, 4);
        for indexes in [&[2, 0][..], &[0, 2], &[0, 2, 2], &[2, 0, 2], &[]] {
            let (cells, payloads) = counted(|| decoder.decode(&raw, Some((&schema, indexes))));
            let expected = indexes
                .iter()
                .map(|&i| {
                    if i == 0 {
                        value("id", "007")
                    } else {
                        value("keep", "a\"β")
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(cells, expected);
            assert_eq!(
                payloads,
                indexes.len(),
                "hidden CSV/TSV values were materialized"
            );
        }
    }
}

#[test]
fn delimited_span_storage_preserves_order_and_errors_across_projection_widths() {
    let names = (0..33).map(|i| format!("c{i}")).collect::<Vec<_>>();
    let header = names.iter().map(String::as_str).collect::<Vec<_>>();
    for delimiter in [',', '\t'] {
        let (decoder, schema) = adapter(Some(delimiter), &header);
        let raw = names
            .iter()
            .map(|x| format!("\"{x}{delimiter}é\""))
            .collect::<Vec<_>>()
            .join(&delimiter.to_string());
        for count in [0, 1, 15, 16, 17, 32, 33, 65] {
            let indices = (0..count).map(|i| 32 - i % 33).collect::<Vec<_>>();
            let wanted = indices
                .iter()
                .map(|&i| value(header[i], &format!("{}{delimiter}é", header[i])))
                .collect::<Vec<_>>();
            let (got, payloads) = counted(|| decoder.decode(&raw, Some((&schema, &indices))));
            assert_eq!(got, wanted);
            assert_eq!(payloads, count);
            for malformed in [format!("{raw}{delimiter}x"), format!("{raw}{delimiter}\"")] {
                TEXT_PAYLOADS.set(0);
                assert!(
                    decoder
                        .decode(&malformed, Some((&schema, &indices)))
                        .is_err()
                );
                assert_eq!(TEXT_PAYLOADS.get(), 0);
            }
        }
    }
}

#[test]
fn demanded_text_typed_cells_survive_discovery_projection_and_held_batches() {
    use crate::test_dir::TestDir;
    use arrow_array::{Array, Decimal128Array, Int64Array, ListArray, StringArray};
    use shardloom_vortex::universal_format_io::text_stream::TextReadMetrics;

    let root = TestDir::new("declared-typed-cells");
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let hints = super::super::parse_vortex_ingest_schema_hints(
        "amount:decimal128(18,2),items:list<int64>,text:utf8",
    )
    .unwrap();
    for (format, separator) in [("csv", ','), ("tsv", '\t')] {
        let path = root.join(format!("cells.{format}"));
        let body =
            "text|items|amount\n\"\"|\"[1,null,-4]\"|-0.07\n|[]|\n\"null\"||12.30\n\" \"|[0]|0\n";
        std::fs::write(&path, body.replace('|', &separator.to_string())).unwrap();
        let hints = Hints::parsed(&hints, &memory).unwrap();
        let source = prepare(&path, format, &hints, None, &memory, &token).unwrap();
        let schema = source.schema();
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::new_list(DataType::Int64, true)
        );
        assert_eq!(schema.field(2).data_type(), &DataType::Decimal128(18, 2));
        let mut reader = source
            .open(&[2, 0, 1], 2, &token, Arc::new(TextReadMetrics::default()))
            .unwrap();
        let first = reader.next().unwrap().unwrap();
        let second = reader.next().unwrap().unwrap();
        assert!(reader.next().is_none());
        drop(reader);
        drop(source);
        drop(hints);
        let text = first
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text.value(0), "");
        assert!(!text.is_null(0));
        assert!(text.is_null(1));
        let text = second
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text.iter().collect::<Vec<_>>(), [Some("null"), Some(" ")]);
        let numbers = first
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(numbers.iter().collect::<Vec<_>>(), [Some(-7), None]);
        let lists = first
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let elements = lists.value(0);
        let values = elements.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some(1), None, Some(-4)]);
        assert!(!lists.is_null(1));
        assert_eq!(lists.value_length(1), 0);
        assert!(second.column(2).is_null(0));
        drop((first, second));
        assert!(memory.snapshot().reserved_bytes > 0);
        drop(elements);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn demanded_text_preserves_inferred_nulls_with_partial_hints() {
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    for delimiter in [',', '\t'] {
        let hints = Hints::parsed(&[("text".into(), LogicalDType::Utf8)], &pool).unwrap();
        let decoder = RecordDecoder::bind(
            Some(delimiter),
            vec!["n".into(), "text".into()],
            hints,
            &pool,
        )
        .unwrap();
        for cell in ["", "NULL", " ", "null"] {
            let row = format!("\"{cell}\"{delimiter}\"{cell}\"");
            let got = decoder.decode(&row, None).unwrap();
            assert_eq!(got[0].1, ScalarValue::Null);
            assert_eq!(got[1].1, ScalarValue::Utf8(cell.into()));
        }
        assert_eq!(
            decoder.decode(&delimiter.to_string(), None).unwrap()[1].1,
            ScalarValue::Null
        );
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn delimited_discovery_profiles_only_the_prefix_and_checks_every_late_cell() {
    use crate::test_dir::TestDir;
    use arrow_array::{Array, StringArray};
    use shardloom_vortex::universal_format_io::{
        first_batch_profile::MAX_PROFILE_SAMPLE_ROWS, text_stream::TextReadMetrics,
    };

    let root = TestDir::new("late-csv-discovery");
    let pool = LiveMemoryPool::new(16 << 20).unwrap();
    let token = CancellationToken::default();
    let types = super::super::parse_vortex_ingest_schema_hints(
        "items:list<int64>,label:utf8,amount:decimal128(6,2),id:int64",
    )
    .unwrap();
    let hints = Hints::parsed(&types, &pool).unwrap();
    let held = pool.snapshot().reserved_bytes;
    let prefix = format!(
        "id|label|items|amount|inferred\n{}",
        "1|a|[1]|1.25|0007\n".repeat(MAX_PROFILE_SAMPLE_ROWS)
    );
    for (format, delimiter) in [("csv", ","), ("tsv", "\t")] {
        let path = root.join(format!("late.{format}"));
        let write = |tail: &str| {
            std::fs::write(&path, format!("{prefix}{tail}").replace('|', delimiter)).unwrap();
        };
        // Nullability, escaped text and inference still depend on this suffix.
        write(
            "2|\"\"|\"[2,null,-3]\"|7.10|new\n3|\"NULL\"|[]||null\n4|\"a\"\"b\"||1.0|Ω\n5|NULL|[4]|.2|1",
        );
        TEXT_PAYLOADS.set(0);
        {
            let source = prepare(&path, format, &hints, None, &pool, &token).unwrap();
            assert_eq!(source.rows(), MAX_PROFILE_SAMPLE_ROWS + 4);
            assert_eq!(
                source.discovery_bytes(),
                std::fs::metadata(&path).unwrap().len()
            );
            let profile = source.first_batch_profile().unwrap();
            assert_eq!(profile.sample_rows, MAX_PROFILE_SAMPLE_ROWS);
            assert_eq!(profile.columns[1].null_count, 0);
            assert_eq!(source.schema().field(4).data_type(), &DataType::Utf8);
            assert!(!source.schema().field(0).is_nullable());
            for index in 1..5 {
                assert!(source.schema().field(index).is_nullable(), "{index}");
            }
            assert_eq!(TEXT_PAYLOADS.get(), MAX_PROFILE_SAMPLE_ROWS * 5 + 5);
            let reader = source
                .open(&[4, 1], 97, &token, Arc::new(TextReadMetrics::default()))
                .unwrap();
            let mut output = Vec::new();
            for batch in reader {
                let batch = batch.unwrap();
                let string = |index| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                };
                output.extend(
                    string(0)
                        .iter()
                        .zip(string(1).iter())
                        .map(|(x, y)| (x.map(str::to_owned), y.map(str::to_owned))),
                );
            }
            assert_eq!(output.len(), MAX_PROFILE_SAMPLE_ROWS + 4);
            assert_eq!(output[0].0.as_deref(), Some("0007"));
            assert_eq!(
                &output[MAX_PROFILE_SAMPLE_ROWS..],
                &[
                    (Some("new".into()), Some(String::new())),
                    (None, Some("NULL".into())),
                    (Some("Ω".into()), Some("a\"b".into())),
                    (Some("1".into()), None),
                ]
            );
        }
        assert_eq!(pool.snapshot().reserved_bytes, held);
        for (tail, expected) in [
            ("2|abc|[]|0.001|q", "decimal128"),
            ("2|abc|[01]|1|q", "list of int64"),
            ("bad|abc|[01]|1|q", "not int64"),
            ("bad|abc|[01]|1", "width must match"),
            ("bad|abc|[01]|1|a\"b\"", "quote may only open"),
            ("bad|abc|[01]|1|a\"b", "quoted record is not closed"),
        ] {
            write(tail);
            let err = prepare(&path, format, &hints, None, &pool, &token)
                .err()
                .unwrap();
            assert!(err.to_string().contains(expected), "{tail}: {err}");
            assert_eq!(pool.snapshot().reserved_bytes, held);
        }
    }
    drop(hints);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[test]
fn delimited_discovery_lends_declared_text_without_allocating_owned_scalars() {
    use crate::test_dir::TestDir;
    use shardloom_vortex::{
        resident_session::ResidentVortexSession,
        universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS,
    };

    let directory = TestDir::new("csv-borrowed-text");
    let path = directory.join("names.csv");
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let token = CancellationToken::default();
    let original = pool.snapshot().reserved_bytes;
    let text = format!(
        "label\n{}{}",
        "λ-value\n".repeat(10_000),
        "NULL\n\"\"\n\"a\"\"b\"\n"
    );
    std::fs::write(&path, text).unwrap();
    let hints = Hints::parsed(&[("label".into(), LogicalDType::Utf8)], &pool).unwrap();
    let reader = TextDiscovery::open(&path, TextFraming::Csv, &pool, &token)
        .unwrap()
        .with_projection_hint(&session, &["label".into()].into());
    SCALAR_OBSERVATIONS.set(0);
    let source = bind_discovery(reader, "csv", &hints, None, &pool, &token).unwrap();
    assert_eq!(source.rows(), 10_003);
    assert!(source.schema().field(0).is_nullable());
    assert_eq!(SCALAR_OBSERVATIONS.get(), MAX_PROFILE_SAMPLE_ROWS);
    assert!(pool.snapshot().reserved_bytes >= 10_000 * 8);
    drop((hints, source));
    assert_eq!(pool.snapshot().reserved_bytes, original);
}

#[test]
fn declared_discovery_checks_small_integer_and_boolean_tokens_without_building_values() {
    use crate::test_dir::TestDir;
    use shardloom_vortex::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;

    let dir = TestDir::new("csv-observation");
    let path = dir.join("numbers.csv");
    let pool = LiveMemoryPool::new(16 << 20).unwrap();
    let token = CancellationToken::default();
    let hints = Hints::parsed(
        &[
            ("b".into(), LogicalDType::Boolean),
            ("s".into(), LogicalDType::Int64),
            ("u".into(), LogicalDType::UInt64),
        ],
        &pool,
    )
    .unwrap();
    let sample = format!("s,u,b\n{}", "0,123,true\n".repeat(MAX_PROFILE_SAMPLE_ROWS));
    let tail = "1,0,true\n-123,004,false\n-999999999999999999,9999999999999999999,false\n,,\n";
    std::fs::write(&path, format!("{sample}{}", tail.repeat(100))).unwrap();
    SCALAR_OBSERVATIONS.set(0);
    let source = prepare(&path, "csv", &hints, None, &pool, &token).unwrap();
    assert_eq!(source.rows(), MAX_PROFILE_SAMPLE_ROWS + 400);
    assert!(source.schema().fields().iter().all(|f| f.is_nullable()));
    assert_eq!(SCALAR_OBSERVATIONS.get(), 3 * MAX_PROFILE_SAMPLE_ROWS);
    drop(source);
    let decoder = RecordDecoder::bind(
        Some(','),
        vec!["s".into(), "u".into(), "b".into()],
        Arc::clone(&hints),
        &pool,
    )
    .unwrap();
    let initial = pool.snapshot().reserved_bytes;
    for last in [
        "-9223372036854775808,18446744073709551615,true",
        "9223372036854775807,18446744073709551616,false",
        "9223372036854775808,4,true",
        "-9223372036854775809,8,true",
        "+0,+1,false",
        "-0,-0,true",
        "null,NulL,NULL",
        "1,2,False",
        " +1 ,34, false ",
        "\"-1\",\"0001\",\"true\"",
        "-,1,true",
        "1,7e2,false",
        "\"3\"\"0\",2,true",
        "١,1,true",
        "0,0000000000000000000000000,true",
    ] {
        let full = decoder.decode_delimited(last, ',', None, &token);
        std::fs::write(&path, format!("{sample}{last}")).unwrap();
        let discovery = prepare(&path, "csv", &hints, None, &pool, &token);
        match (full, discovery) {
            (Err(left), Err(right)) => assert_eq!(left.to_string(), right.to_string(), "{last}"),
            (Ok(values), Ok(source)) => {
                for (index, value) in values.iter().enumerate() {
                    assert_eq!(
                        source.schema().field(index).is_nullable(),
                        matches!(value, ScalarValue::Null),
                        "{last}"
                    );
                }
            }
            _ => panic!("discovery differed from ordinary decode on {last}"),
        }
        assert_eq!(pool.snapshot().reserved_bytes, initial);
    }
}

#[test]
fn declared_discovery_checks_bounded_numbers_without_materializing_hidden_values() {
    use crate::test_dir::TestDir;
    use shardloom_vortex::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;

    let root = TestDir::new("csv-observed-numbers");
    let pool = LiveMemoryPool::new(16 << 20).unwrap();
    let token = CancellationToken::default();
    let schema = super::super::parse_vortex_ingest_schema_hints(
        "price:decimal128(5,2),counter:uint64,score:float64,items:list<int64>",
    )
    .unwrap();
    let hints = Hints::parsed(&schema, &pool).unwrap();
    let held = pool.snapshot().reserved_bytes;
    let prefix = format!(
        "counter|score|price|items\n{}",
        "1|12.25|2.00|[1]\n".repeat(MAX_PROFILE_SAMPLE_ROWS)
    );
    let tail = concat!(
        "18446744073709551615|-525.125|-999.99|\"[9,-3,-0,null]\"\n",
        "00000000000000000000|0.0|0|[]\n",
        "|||\n",
    );
    for (format, delimiter) in [("csv", ","), ("tsv", "\t")] {
        let path = root.join(format!("ordinary.{format}"));
        let write = |text: &str| {
            std::fs::write(&path, format!("{prefix}{text}").replace('|', delimiter)).unwrap();
        };
        write(&tail.repeat(100));
        SCALAR_OBSERVATIONS.set(0);
        let source = prepare(&path, format, &hints, None, &pool, &token).unwrap();
        assert_eq!(source.rows(), MAX_PROFILE_SAMPLE_ROWS + 300);
        assert!(source.schema().fields().iter().all(|f| f.is_nullable()));
        assert_eq!(SCALAR_OBSERVATIONS.get(), MAX_PROFILE_SAMPLE_ROWS * 3);
        drop(source);
        let decoder = RecordDecoder::bind(
            delimiter.chars().next(),
            ["counter", "score", "price", "items"]
                .map(str::to_owned)
                .to_vec(),
            Arc::clone(&hints),
            &pool,
        )
        .unwrap();
        for row in [
            "18446744073709551616|1|1|[]",
            "1844674407370955161x|1|1|[]",
            "-1|1|1|[2]",
            "+10|+0.3|000001.2|[-0]",
            "0|NaN|1|[]",
            "0|1e309|1|[]",
            "0|1e-309|.2|[9223372036854775807]",
            "0|.|1|[]",
            "0|1.0.0|1|[]",
            "0|1|999.999|[]",
            "0|1|1000|[]",
            "0|1|-0.0|[-9223372036854775808]",
            "0|1|.9|[01]",
            "0|1|.12|[-01]",
            "0|1|1e1|[1e1]",
            "0|1|1|[+2]",
            "0|1|1|[--1]",
            "0|1|1|[-]",
            "0|1|1|[2.5]",
            "0|1|1|[9223372036854775808]",
            "0|1|1|[١]",
            "0|1|1|\"[1,,2]\"",
            "0|1|1|\"[0, null,-1]\"",
            "0|\"1\"\"2\"|.3|[]",
            "null|NULL|Null|NULL",
        ] {
            let record = row.replace('|', delimiter);
            let full =
                decoder.decode_delimited(&record, delimiter.chars().next().unwrap(), None, &token);
            write(row);
            let observed = prepare(&path, format, &hints, None, &pool, &token);
            match (full, observed) {
                (Err(left), Err(right)) => assert_eq!(left.to_string(), right.to_string(), "{row}"),
                (Ok(values), Ok(source)) => {
                    for (i, v) in values.iter().enumerate() {
                        assert_eq!(
                            source.schema().field(i).is_nullable(),
                            matches!(v, ScalarValue::Null),
                            "{row}"
                        );
                    }
                }
                _ => panic!("declared validation differs from scalar parsing for {row}"),
            }
        }
        drop(decoder);
        assert_eq!(pool.snapshot().reserved_bytes, held);
    }
}

#[test]
fn declared_discovery_checks_hidden_dates_and_utc_clocks_without_building_scalars() {
    use crate::test_dir::TestDir;
    use shardloom_vortex::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;

    let root = TestDir::new("declared-calendar-cells");
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let token = CancellationToken::default();
    let hints = Hints::parsed(
        &[
            ("ts".into(), LogicalDType::TimestampMicros),
            ("d".into(), LogicalDType::Date32),
        ],
        &memory,
    )
    .unwrap();
    let initial = memory.snapshot().reserved_bytes;
    let prefix = format!(
        "d|ts\n{}",
        "2000-02-29|1969-12-31T23:59:59.123456Z\n".repeat(MAX_PROFILE_SAMPLE_ROWS)
    );
    let tail = concat!(
        "0001-01-01|0001-01-01T00:00:00Z\n",
        "\"2000-02-29\"|\"2024-02-29T23:59:59.1Z\"\n",
        "9999-12-31|9999-12-31T23:59:59.999999Z\n",
        "|\n",
    );
    for (format, delimiter) in [("csv", ','), ("tsv", '\t')] {
        let path = root.join(format!("calendar.{format}"));
        let write = |suffix: &str| {
            let input = format!("{prefix}{suffix}").replace('|', &delimiter.to_string());
            std::fs::write(&path, input).unwrap();
        };
        write(&tail.repeat(100));
        SCALAR_OBSERVATIONS.set(0);
        let source = prepare(&path, format, &hints, None, &memory, &token).unwrap();
        assert_eq!(source.rows(), MAX_PROFILE_SAMPLE_ROWS + 400);
        assert!(source.schema().fields().iter().all(|f| f.is_nullable()));
        assert_eq!(SCALAR_OBSERVATIONS.get(), MAX_PROFILE_SAMPLE_ROWS * 2);
        drop(source);
        assert_eq!(memory.snapshot().reserved_bytes, initial);

        let decoder = RecordDecoder::bind(
            Some(delimiter),
            vec!["d".into(), "ts".into()],
            Arc::clone(&hints),
            &memory,
        )
        .unwrap();
        let held = memory.snapshot().reserved_bytes;
        for suffix in [
            "1900-02-29|2020-01-01T00:00:00Z",
            "2000-02-29|1900-02-29T00:00:00Z",
            "0000-01-01|2000-02-29T00:00:00Z",
            "2000-04-31|2000-02-29T24:00:00Z",
            "2000-00-01|2000-02-29T00:00:00Z",
            "2024-01-00|2024-02-29T00:00:00Z",
            "2024-02-29|2024-01-01T24:00:00Z",
            "2024-02-29|2024-01-01T23:60:00Z",
            "2024-02-29|2024-01-01T23:59:60Z",
            "2024-02-29|2024-01-01T23:59:59.Z",
            "2024-02-29|2024-01-01T23:59:59.1234567Z",
            "2024-02-29|2024-01-01T23:59:59.12aZ",
            "2024-02-29|2024-01-01T23:59:59",
            "2024-02-29|2024-01-01T23:59:59.01-03:30",
            " 2024-02-29 | 2024-01-01T23:59:59+01:00 ",
            "null|\"Null\"",
            "\"\"|",
            "2024-02-29|\"2024-01-01T23:59:59\"\"Z\"",
            "２０２４-01-01|null",
            "2024-02-29|2024-01-01T23:59:5éZ",
            "2024-02-29|2000-02-29T12:00:00.123456Z|extra",
        ] {
            let row = suffix.replace('|', &delimiter.to_string());
            let reference = decoder.decode_delimited(&row, delimiter, None, &token);
            write(suffix);
            let source = prepare(&path, format, &hints, None, &memory, &token);
            match (reference, source) {
                (Err(left), Err(right)) => assert_eq!(left.to_string(), right.to_string(), "{row}"),
                (Ok(values), Ok(source)) => {
                    for (i, value) in values.iter().enumerate() {
                        assert_eq!(
                            source.schema().field(i).is_nullable(),
                            matches!(value, ScalarValue::Null),
                            "{row}"
                        );
                    }
                }
                _ => panic!("discovery differs from decoding for {row}"),
            }
            assert_eq!(memory.snapshot().reserved_bytes, held);
        }
    }
}

#[test]
fn demanded_text_exact_types_refuse_invalid_cells_and_restore_credit() {
    use crate::test_dir::TestDir;
    let root = TestDir::new("rejected-typed-cells");
    let path = root.join("cells.csv");
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let types = super::super::parse_vortex_ingest_schema_hints(
        "id:int64,price:decimal128(5,2),items:list<int64>",
    )
    .unwrap();
    for row in [
        "1,1234.56,[]",
        "1,0.001,[]",
        "1,NaN,[]",
        "1,7.0,[1.5]",
        "1,0,\"[1,]\"",
        "1,0,[01]",
        "1,0,[true]",
        "1,0,[9223372036854775808]",
        "1,0,[[1]]",
        "1,0,[\"\"1\"\"]",
        "1,0,[1]bad",
    ] {
        std::fs::write(&path, format!("id,price,items\n0,0,[]\n{row}\n")).unwrap();
        let hints = Hints::parsed(&types, &memory).unwrap();
        assert!(
            prepare(&path, "csv", &hints, None, &memory, &token).is_err(),
            "{row}"
        );
        drop(hints);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    for ty in ["list", "list<string>", "list<int64>tail", "decimal128(3,4)"] {
        assert!(super::super::parse_vortex_ingest_schema_hints(&format!("x:{ty}")).is_err());
    }
}

#[test]
fn demanded_text_delimited_preserves_complete_errors_on_omitted_fields() {
    let (decoder, schema) = adapter(Some(','), &["id", "skip", "keep"]);
    for row in [
        "a,b",
        "a,b,c,d",
        "a,\"b\"x,c",
        "a,b\"c,d",
        "a,\"never closed,c",
    ] {
        let full = decoder.decode(row, None).unwrap_err().to_string();
        for indexes in [&[][..], &[0], &[4]] {
            let demand = decoder
                .decode(row, Some((&schema, indexes)))
                .unwrap_err()
                .to_string();
            assert_eq!(demand, full, "{row:?} {indexes:?}");
        }
    }
    let failure = decoder
        .decode("a,b,c", Some((&schema, &[3])))
        .unwrap_err()
        .to_string();
    assert!(failure.contains("projection exceeds its header"));
}

#[test]
fn demanded_text_json_skips_unused_strings_and_nested_normalization_but_retains_names() {
    let (decoder, schema) = adapter(None, &["keep", "skip", "nested", "other"]);
    let row = r#"{"skip":"a \uD834\uDD1E", "keep":"007","nested":{"a":[1,2,3]},"other":"é💠", "keep":"Ω\n","new_name":"absent"}"#;
    let (full, count) = counted(|| decoder.decode(row, None));
    assert_eq!(count, 6);
    assert_eq!(full[0], value("skip", "a 𝄞"));
    assert_eq!(full[2], value("nested", r#"{"a":[1,2,3]}"#));
    for indexes in [&[0][..], &[], &[2, 0], &[1, 2, 3]] {
        let (cells, payloads) = counted(|| decoder.decode(row, Some((&schema, indexes))));
        let expected = full
            .iter()
            .map(|(name, v)| {
                let keep = schema.index_of(name).is_ok_and(|i| indexes.contains(&i));
                (
                    name.clone(),
                    if keep { v.clone() } else { ScalarValue::Null },
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(cells, expected);
        assert_eq!(cells[1].0, "keep");
        if indexes.contains(&0) {
            assert_eq!(cells[1], value("keep", "Ω\n"));
        }
        assert_eq!(
            payloads,
            indexes.len() + usize::from(indexes.contains(&0)),
            "hidden JSON payloads were constructed"
        );
    }
}

#[test]
fn demanded_text_json_rejects_invalid_omitted_payloads_before_duplicate_resolution() {
    let (decoder, schema) = adapter(None, &["id", "skip"]);
    for raw in [
        r#""\uD800""#,
        r#""\uDC00""#,
        r#""\u0x01""#,
        "\"raw\ncontrol\"",
        "18446744073709551616",
        "1e9999",
        "[1,]",
        r#"{"bad":1,}"#,
        r#"[{"key":"\uD800"}]"#,
        "[18446744073709551616]",
        "[01]",
        "[true false]",
        "{\"abc\":1e9999}",
    ] {
        let row = format!(r#"{{"id":1,"skip":{raw},"skip":null}}"#);
        let full = decoder.decode(&row, None).unwrap_err().to_string();
        for indexes in [&[][..], &[0]] {
            let demand = decoder
                .decode(&row, Some((&schema, indexes)))
                .unwrap_err()
                .to_string();
            assert_eq!(demand, full, "{row}");
        }
    }
}
