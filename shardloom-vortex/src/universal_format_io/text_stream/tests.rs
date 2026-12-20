use super::*;
use arrow_array::{Array as _, Int64Array, StringArray};
use std::{fs, path::PathBuf, sync::atomic::AtomicU64};

mod adaptive;
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
mod declared_pages;

struct Fixture(PathBuf);
impl Fixture {
    fn new(content: &str) -> Self {
        Self::bytes("json", content.as_bytes())
    }
    fn bytes(extension: &str, content: &[u8]) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "shardloom-text-stream-{}-{}.{extension}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::write(&path, content).unwrap();
        Self(path)
    }
    fn source(
        &self,
        memory: &LiveMemoryPool,
        token: &CancellationToken,
    ) -> Result<Arc<TextSource>> {
        TextSource::admit(
            &self.0,
            TextFraming::JsonDocument,
            false,
            decoder(),
            None,
            None,
            memory,
            token,
        )
    }
}

fn compressed(codec: &str, raw: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    match codec {
        "gz" => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(raw).unwrap();
            encoder.finish().unwrap()
        }
        "zst" | "zstd" => {
            let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
            encoder.include_checksum(true).unwrap();
            encoder.write_all(raw).unwrap();
            encoder.finish().unwrap()
        }
        _ => unreachable!(),
    }
}

#[test]
fn compressed_text_reads_all_members_counts_physical_bytes_and_preserves_values() {
    let raw = "\u{feff}[{\"id\":1,\"text\":\"東京🙂\"},{\"id\":2,\"text\":null}]";
    for codec in ["gz", "zst", "zstd"] {
        // A record crosses a member/frame boundary. Framing belongs to the
        // decoded stream, not to each compressed member.
        let split = raw.len() / 2;
        let mut bytes = compressed(codec, &raw.as_bytes()[..split]);
        bytes.extend(compressed(codec, &raw.as_bytes()[split..]));
        let fixture = Fixture::bytes(&format!("json.{codec}"), &bytes);
        let memory = LiveMemoryPool::new(32 << 20).unwrap();
        let token = CancellationToken::default();
        let source = fixture.source(&memory, &token).unwrap();
        assert_eq!(source.discovery_bytes(), bytes.len() as u64, "{codec}");
        let metrics = Arc::new(TextReadMetrics::default());
        let batches = source
            .open(&[0, 1], 1, &token, Arc::clone(&metrics))
            .unwrap()
            .map(|batch| batch.unwrap())
            .collect::<Vec<_>>();
        assert_eq!(batches.len(), 2, "{codec}");
        assert_eq!(
            metrics.bytes.load(Ordering::Relaxed),
            bytes.len() as u64,
            "{codec}"
        );
        assert!(metrics.requests.load(Ordering::Relaxed) > 0);
        let text = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text.value(0), "東京🙂");
        assert!(batches[1].column(1).is_null(0));
        drop(source);
        assert!(memory.snapshot().reserved_bytes > 0);
        drop(batches);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn compressed_text_rejects_truncation_checksums_and_unadmitted_workspace() {
    let raw = br#"[{"id":1},{"id":2}]"#;
    for codec in ["gz", "zst"] {
        let original = compressed(codec, raw);
        let mut truncated = original.clone();
        truncated.truncate(truncated.len() - 3);
        let mut checksum = original.clone();
        // Both fixtures use checksummed formats. Mutating the final checksum
        // (or gzip size trailer) must fail even after valid rows were decoded.
        *checksum.last_mut().unwrap() ^= 0x40;
        for invalid in [truncated, checksum, b"not compressed".to_vec()] {
            let fixture = Fixture::bytes(&format!("json.{codec}"), &invalid);
            let memory = LiveMemoryPool::new(32 << 20).unwrap();
            assert!(
                fixture
                    .source(&memory, &CancellationToken::default())
                    .is_err(),
                "{codec}"
            );
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
        let fixture = Fixture::bytes(&format!("json.{codec}"), &original);
        let denied = LiveMemoryPool::new(512 << 10).unwrap();
        assert!(
            fixture
                .source(&denied, &CancellationToken::default())
                .err()
                .unwrap()
                .to_string()
                .contains("reservation denied")
        );
        assert_eq!(denied.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn compressed_text_cancellation_and_changed_generation_poison_replay() {
    for codec in ["gz", "zst"] {
        let fixture = Fixture::bytes(
            &format!("json.{codec}"),
            &compressed(codec, br#"[{"id":1},{"id":2}]"#),
        );
        let memory = LiveMemoryPool::new(32 << 20).unwrap();
        let token = CancellationToken::default();
        let source = fixture.source(&memory, &token).unwrap();
        let mut reader = source
            .open(&[0], 1, &token, Arc::new(TextReadMetrics::default()))
            .unwrap();
        drop(reader.next().unwrap().unwrap());
        token.cancel();
        assert!(
            reader
                .next()
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("cancel")
        );
        assert!(reader.next().is_none());
        drop(reader);
        let token = CancellationToken::default();
        let mut reader = source
            .open(&[0], 1, &token, Arc::new(TextReadMetrics::default()))
            .unwrap();
        drop(reader.next().unwrap().unwrap());
        fs::write(&fixture.0, compressed(codec, br#"[{"id":3},{"id":4}]"#)).unwrap();
        assert!(
            reader
                .next()
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("changed")
        );
        assert!(reader.next().is_none());
        drop(reader);
        drop(source);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
#[test]
fn text_inventory_accounts_compressed_members_before_decoding() {
    use crate::universal_format_io::demanded::LocalColumnarSource;
    use std::cell::OnceCell;

    let raw = br#"[{"id":1},{"id":2}]"#;
    for codec in ["gz", "zst"] {
        let mut bytes = compressed(codec, &raw[..5]);
        bytes.extend(compressed(codec, &raw[5..]));
        let fixture = Fixture::bytes(&format!("json.{codec}"), &bytes);
        let memory = LiveMemoryPool::new(32 << 20).unwrap();
        let token = CancellationToken::default();
        let measured = OnceCell::new();
        let source = LocalColumnarSource::admit_text_discovery(
            &fixture.0,
            "json",
            true,
            &memory,
            &token,
            |discovery| {
                let io = Arc::clone(&discovery.metrics);
                assert_eq!(io.readers.load(Ordering::Relaxed), 1);
                let adapter = TextRecordAdapter {
                    discover: decoder(),
                    replay: None,
                    coerce_field: None,
                };
                let text = discovery.admit(adapter.into(), None, None, &[], None)?;
                assert_eq!(text.discovery_bytes(), bytes.len() as u64);
                assert_eq!(io.bytes.load(Ordering::Relaxed), bytes.len() as u64);
                assert!(measured.set(io).is_ok());
                Ok(text)
            },
        )
        .unwrap();
        let io = measured.into_inner().unwrap();
        assert_eq!(io.bytes.load(Ordering::Relaxed), bytes.len() as u64);
        let expected = bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |v, &b| {
            (v ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        });
        assert_eq!(
            source.content_fingerprints(),
            [format!("fnv64:{expected:016x}")]
        );
        let mut complete = source.complete_stream(None, &memory, &token).unwrap();
        let ids = complete
            .reader
            .by_ref()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, [1, 2]);
        drop((complete, source));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn standalone_cursors_share_the_held_file_without_sharing_offsets() {
    let fixture = Fixture::new(r#"[{"id":1},{"id":2},{"id":3}]"#);
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let source = fixture.source(&memory, &token).unwrap();
    let metrics = Arc::new(TextReadMetrics::default());
    let mut a = source.open(&[0], 1, &token, Arc::clone(&metrics)).unwrap();
    let mut b = source.open(&[0], 1, &token, Arc::clone(&metrics)).unwrap();
    for expected in 1..=3 {
        for reader in [&mut a, &mut b] {
            let batch = reader.next().unwrap().unwrap();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.values(), &[expected]);
        }
    }
    assert!(a.next().is_none());
    assert!(b.next().is_none());
    assert_eq!(
        metrics.bytes.load(Ordering::Relaxed),
        2 * source.discovery_bytes()
    );
    drop((a, b));
    fs::write(&fixture.0, b"[]").unwrap();
    let error = source.open(&[0], 1, &token, metrics).err().unwrap();
    assert!(error.to_string().contains("changed"), "{error}");
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

fn decoder() -> TextRecordDecoder {
    Arc::new(|raw| {
        let value: serde_json::Value = serde_json::from_str(raw).map_err(failed)?;
        value
            .as_object()
            .ok_or_else(|| failed("expected object"))?
            .iter()
            .map(|(name, value)| {
                let value = match value {
                    serde_json::Value::Null => ScalarValue::Null,
                    serde_json::Value::Bool(value) => ScalarValue::Boolean(*value),
                    serde_json::Value::Number(value) => {
                        ScalarValue::Int64(value.as_i64().ok_or_else(|| failed("expected int64"))?)
                    }
                    serde_json::Value::String(value) => ScalarValue::Utf8(value.clone()),
                    _ => ScalarValue::Utf8(serde_json::to_string(value).map_err(failed)?),
                };
                Ok((name.clone(), value))
            })
            .collect()
    })
}

#[test]
fn field_resolution_preserves_first_position_and_last_value_for_every_interleaving() {
    // Deliberately quadratic independent oracle, including adjacent repeats
    // and a winning position that crosses another field's first occurrence.
    let names = ["x", "X", "λ", "long field name"];
    let mut bound = [record::Occurrence::default(), record::Occurrence::default()];
    for code in 0..4usize.pow(6) {
        let mut input = Vec::new();
        let mut expected = Vec::<(String, ScalarValue)>::new();
        for i in 0..6 {
            let name = names[(code >> (i * 2)) & 3];
            let value = if i == 4 {
                ScalarValue::Null
            } else {
                ScalarValue::Int64(i)
            };
            input.push((name.to_owned(), value.clone()));
            if let Some((_, previous)) = expected.iter_mut().find(|(key, _)| key == name) {
                *previous = value;
            } else {
                expected.push((name.to_owned(), value));
            }
        }
        let mut visits = 0;
        let mixed = record::resolve(input.clone(), |name, next| {
            visits += 1;
            let index = match name {
                "x" => 0,
                "λ" => 1,
                _ => return None,
            };
            Some(bound[index].position(code, next))
        });
        assert_eq!(visits, input.len());
        assert_eq!(mixed, expected, "mixed bound and new names {code}");
        assert_eq!(resolve_record_fields(input), expected, "input {code}");
    }
    assert_eq!(resolve_record_fields(Vec::new()), Vec::new());
}

#[test]
fn text_discovery_keeps_declaration_and_header_validation_in_source_order() {
    let file = Fixture::new("a\nb\n");
    let memory = LiveMemoryPool::new(2 << 20).unwrap();
    let cancel = CancellationToken::default();
    let admit = |seeds: &[String], hints: &[&str]| {
        let declared = Schema::new(
            hints
                .iter()
                .map(|name| Field::new(*name, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        );
        TextSource::admit_adapted(
            &file.0,
            TextFraming::JsonLines,
            false,
            Arc::new(|line| {
                let value = if line.trim() == "a" {
                    ScalarValue::Int64(1)
                } else {
                    ScalarValue::Utf8("mixed".into())
                };
                Ok(vec![("v".into(), value)])
            }),
            Some(Arc::new(declared)),
            None,
            seeds,
            None,
            &memory,
            &cancel,
        )
    };
    for (seeds, hints, diagnostic) in [
        (
            vec!["v".into(), "v".into()],
            vec!["v"],
            "duplicate column names",
        ),
        (
            Vec::new(),
            vec!["v", "z", "a"],
            "declared column 'z' is absent",
        ),
        (Vec::new(), vec!["missing"], "column 'v' changes type"),
    ] {
        let error = admit(&seeds, &hints).err().expect("must reject");
        assert!(error.to_string().contains(diagnostic), "{error}");
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    let source = admit(&["header_only".into()], &["v"]).unwrap();
    assert!(source.schema.field(0).is_nullable());
    assert_eq!(source.schema.field(1).data_type(), &DataType::Utf8);
    assert!(!source.schema.field(1).is_nullable());
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn duplicate_row(line: &str) -> Result<Vec<(String, ScalarValue)>> {
    let cells = match line.trim() {
        "0" => vec![("x", -1), ("z", 1), ("x", 2), ("y", 3)],
        "1" => vec![("z", -1), ("x", 4), ("z", 5), ("z", 6)],
        "2" => vec![("y", 7), ("x", -1), ("y", 8), ("x", 9)],
        "3" => vec![("x", 10), ("x", 11), ("z", 12), ("y", 13)],
        _ => return Err(failed("bad input")),
    };
    Ok(cells
        .into_iter()
        .map(|(key, number)| {
            let value = if number < 0 {
                ScalarValue::Utf8("shadowed".to_owned())
            } else {
                ScalarValue::Int64(number)
            };
            (key.to_owned(), value)
        })
        .collect())
}

#[test]
fn text_discovery_and_replay_reuse_only_the_current_rows_winners() {
    let file = Fixture::new("0\n1\n2\n3\n");
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let cancel = CancellationToken::default();
    let declared = Arc::new(Schema::new(vec![Field::new("z", DataType::Int64, true)]));
    let visits = Arc::new(AtomicU64::default());
    let observed = Arc::clone(&visits);
    let source = TextSource::admit_records(
        &file.0,
        TextFraming::JsonLines,
        false,
        TextRecordAdapter {
            discover: Arc::new(duplicate_row),
            replay: None,
            coerce_field: Some(Arc::new(move |_, value| {
                observed.fetch_add(1, Ordering::Relaxed);
                match value {
                    ScalarValue::Int64(_) => Ok(value),
                    _ => Err(failed("adapter observed a superseded type")),
                }
            })),
        },
        Some(declared),
        None,
        &[],
        Some(TextTypePolicy {
            merge: |_, _| Err(failed("observed a superseded type")),
            coerce: |value, _, _| match value {
                ScalarValue::Int64(_) => Ok(value),
                _ => Err(failed("attempted to coerce a superseded field")),
            },
        }),
        &memory,
        &cancel,
    )
    .unwrap();
    assert_eq!(
        source
            .schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        ["x", "z", "y"]
    );
    assert_eq!(visits.swap(0, Ordering::Relaxed), 10);
    let bound = memory.snapshot().reserved_bytes;
    let expected = [
        [Some(2), Some(1), Some(3)],
        [Some(4), Some(6), None],
        [Some(9), None, Some(8)],
        [Some(11), Some(12), Some(13)],
    ];
    for (projection, batch_rows) in [([2, 0], 1), ([1, 2], 2), ([0, 1], 4)] {
        let reader = source
            .open(
                &projection,
                batch_rows,
                &cancel,
                Arc::new(TextReadMetrics::default()),
            )
            .unwrap();
        let mut offset = 0;
        for batch in reader {
            let batch = batch.unwrap();
            for (slot, key) in projection.into_iter().enumerate() {
                let cells = batch
                    .column(slot)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for (i, cell) in cells.iter().enumerate() {
                    assert_eq!(cell, expected[offset + i][key]);
                }
            }
            offset += batch.num_rows();
        }
        assert_eq!(offset, 4);
        assert_eq!(visits.swap(0, Ordering::Relaxed), 10);
        assert_eq!(memory.snapshot().reserved_bytes, bound);
    }
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn wide_readers_share_the_source_index_and_own_independent_record_slots() {
    let file = Fixture::new("0\n1\n");
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let cancel = CancellationToken::default();
    let decode: TextRecordDecoder = Arc::new(|line| {
        let mut row: Vec<_> = (0..257)
            .map(|n| (format!("key{n}"), ScalarValue::Int64(n)))
            .collect();
        if line.trim() == "1" {
            row.reverse();
        }
        row.push(("key0".to_owned(), ScalarValue::Int64(-1)));
        Ok(row)
    });
    let source = TextSource::admit(
        &file.0,
        TextFraming::JsonLines,
        false,
        decode,
        None,
        None,
        &memory,
        &cancel,
    )
    .unwrap();
    let held = memory.snapshot().reserved_bytes;
    let reader = |slots: &[usize]| {
        source
            .open(slots, 1, &cancel, Arc::new(TextReadMetrics::default()))
            .unwrap()
    };
    {
        let mut left = reader(&[256, 0]);
        let mut right = reader(&[0, 128]);
        assert!(Arc::ptr_eq(&left.source, &right.source));
        assert_eq!(source.ordinals.get("key256"), Some(&256));
        assert_eq!(left.binding.positions.len(), 257);
        assert_ne!(
            left.binding.positions.as_ptr(),
            right.binding.positions.as_ptr()
        );
        for _ in 0..2 {
            for (reader, expected) in [(&mut left, [256, -1]), (&mut right, [-1, 128])] {
                let batch = reader.next().unwrap().unwrap();
                for (slot, value) in expected.into_iter().enumerate() {
                    assert_eq!(
                        batch
                            .column(slot)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .value(0),
                        value
                    );
                }
            }
        }
        assert!(left.next().is_none() && right.next().is_none());
    }
    assert_eq!(memory.snapshot().reserved_bytes, held);
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn demanded_text_replay_borrows_the_current_projection_and_operation() {
    let fixture = Fixture::new(r#"[{"id":1,"payload":"x","score":9}]"#);
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let discovery = CancellationToken::default();
    let mut source = fixture.source(&memory, &discovery).unwrap();
    TextSource::set_replay_decoder(
        &mut source,
        Arc::new(|_, replay| {
            replay.cancellation.check()?;
            assert_eq!(replay.source_schema.fields().len(), 3);
            assert!(!replay.requests("unknown"));
            for (index, field) in replay.source_schema.fields().iter().enumerate() {
                assert_eq!(
                    replay.requests(field.name()),
                    replay.indices.contains(&index)
                );
            }
            if replay.requests("payload") {
                replay.cancellation.cancel();
                replay.cancellation.check()?;
            }
            let fields = replay
                .indices
                .iter()
                .map(|&i| {
                    let name = replay.source_schema.field(i).name();
                    (
                        name.clone(),
                        ScalarValue::Int64(if name == "score" { 9 } else { 1 }),
                    )
                })
                .collect();
            Ok(fields)
        }),
    )
    .unwrap();
    discovery.cancel();
    let interrupted = CancellationToken::default();
    let mut reader = source
        .open(&[1], 1, &interrupted, Arc::new(TextReadMetrics::default()))
        .unwrap();
    let error = reader.next().unwrap().unwrap_err();
    assert!(error.to_string().contains("cancel"), "{error}");
    assert!(interrupted.is_cancelled());
    drop(reader);

    let fresh = CancellationToken::default();
    let mut reader = source
        .open(&[2, 0], 1, &fresh, Arc::new(TextReadMetrics::default()))
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        9
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    assert!(!fresh.is_cancelled());
    drop((reader, source));
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(batch);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn streaming_json_discovers_late_fields_and_retains_credited_output_lifetime() {
    let fixture =
        Fixture::new(r#"[{"id":1,"text":"東京🙂"},{"id":2,"late":true},{"id":3,"text":null}]"#);
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let source = fixture.source(&memory, &token).unwrap();
    assert_eq!(source.rows(), 3);
    assert_eq!(
        source.discovery_bytes(),
        fs::metadata(&fixture.0).unwrap().len()
    );
    let names = source
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(names, ["id", "text", "late"]);
    assert!(source.schema().field(1).is_nullable());
    assert!(source.schema().field(2).is_nullable());
    let mut reader = source
        .open(&[0, 1, 2], 2, &token, Arc::new(TextReadMetrics::default()))
        .unwrap();
    let first = reader.next().unwrap().unwrap();
    let second = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    assert_eq!(second.num_rows(), 1);
    drop(reader);
    drop(source);
    assert!(memory.snapshot().reserved_bytes > 0);
    let text = first
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(text.value(0), "東京🙂");
    assert!(text.is_null(1));
    assert!(second.column(1).is_null(0));
    let ids = first
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.values().as_ref(), &[1, 2]);
    drop(first);
    drop(second);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn streaming_json_framing_keeps_nested_strings_unicode_and_rejects_suffixes() {
    let token = CancellationToken::default();
    for content in [
        "\u{feff}[{\"id\":1,\"text\":\"[ } \\\" 東京\"},{\"id\":2,\"text\":\"🙂\"},]",
        r#"{"id":1,"text":{"a":[1,{"q":"} ["}]}}"#,
    ] {
        let fixture = Fixture::new(content);
        let memory = LiveMemoryPool::new(8 << 20).unwrap();
        let source = fixture.source(&memory, &token).unwrap();
        let rows = source
            .open(&[0, 1], 1, &token, Arc::new(TextReadMetrics::default()))
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum::<usize>();
        assert_eq!(rows, source.rows());
    }
    for content in [
        r#"[{"id":1}] {}"#,
        r#"[{"id":1} {"id":2}]"#,
        r#"[{"id":1},{"id":2]"#,
        r#"{"id":1} []"#,
        r#"[{"id":1},invalid]"#,
        r#"[{"id":1},{"id":"changed"}]"#,
    ] {
        let fixture = Fixture::new(content);
        let memory = LiveMemoryPool::new(8 << 20).unwrap();
        assert!(fixture.source(&memory, &token).is_err(), "{content}");
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn streaming_json_many_batches_do_not_retain_document_rows() {
    let content = format!(
        "[{}]",
        (0..20_001)
            .map(|id| format!("{{\"id\":{id}}}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let fixture = Fixture::new(&content);
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let source = fixture.source(&memory, &token).unwrap();
    assert!(memory.snapshot().reserved_bytes < 64 << 10);
    let mut seen = 0_i64;
    let mut batches = 0;
    for batch in source
        .open(&[0], 4096, &token, Arc::new(TextReadMetrics::default()))
        .unwrap()
    {
        let batch = batch.unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for id in ids.values() {
            assert_eq!(*id, seen);
            seen += 1;
        }
        batches += 1;
    }
    assert_eq!(seen, 20_001);
    assert!(batches > 4);
    assert!(memory.snapshot().peak_reserved_bytes < 8 << 20);
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn streaming_json_large_record_has_explicit_admission_and_owned_complete_value() {
    let text = "z".repeat(9 << 20);
    let fixture = Fixture::new(&format!("[{{\"text\":\"{text}\"}}]"));
    let token = CancellationToken::default();
    let denied = LiveMemoryPool::new(64 << 20).unwrap();
    assert!(
        fixture
            .source(&denied, &token)
            .err()
            .unwrap()
            .to_string()
            .contains("reservation denied")
    );
    assert_eq!(denied.snapshot().reserved_bytes, 0);
    let memory = LiveMemoryPool::new(512 << 20).unwrap();
    let source = fixture.source(&memory, &token).unwrap();
    let mut reader = source
        .open(&[0], 8192, &token, Arc::new(TextReadMetrics::default()))
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    drop(reader);
    drop(source);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        text
    );
    drop(batch);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn streaming_json_cancel_change_and_decode_errors_release_all_owners() {
    let fixture = Fixture::new(r#"[{"id":1},{"id":2}]"#);
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    token.cancel();
    assert!(
        fixture
            .source(&memory, &token)
            .err()
            .unwrap()
            .to_string()
            .contains("cancel")
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let token = CancellationToken::default();
    let source = fixture.source(&memory, &token).unwrap();
    let mut reader = source
        .open(&[0], 1, &token, Arc::new(TextReadMetrics::default()))
        .unwrap();
    drop(reader.next().unwrap().unwrap());
    fs::write(&fixture.0, r#"[{"id":3},{"id":4}]"#).unwrap();
    assert!(
        reader
            .next()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("changed")
    );
    assert!(reader.next().is_none());
    assert!(
        source
            .open(&[0], 1, &token, Arc::new(TextReadMetrics::default()))
            .is_err()
    );
    drop(reader);
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn csv_profile_decoder(
    headers: &'static [&'static str],
    int_column: &'static str,
) -> TextRecordDecoder {
    Arc::new(move |raw| {
        let fields = raw
            .trim_end_matches(['\r', '\n'])
            .split(',')
            .collect::<Vec<_>>();
        if fields.len() != headers.len() {
            return Err(failed("unexpected csv column count"));
        }
        headers
            .iter()
            .zip(fields)
            .map(|(&name, val)| {
                let scalar = if name == int_column {
                    ScalarValue::Int64(val.parse().map_err(failed)?)
                } else {
                    ScalarValue::Utf8(val.to_owned())
                };
                Ok((name.to_owned(), scalar))
            })
            .collect()
    })
}

fn assert_positive_profile_and_specs(label: &str, source: &TextSource) {
    use crate::universal_format_io::{
        EmbeddedDerivedColumnKind, EmbeddedDerivedColumnMode,
        embedded_derived_column_specs_with_profile,
    };

    let profile = source
        .first_batch_profile()
        .unwrap_or_else(|| panic!("{label} must attach first_batch_profile"));
    assert!(
        profile.column("landing_link").unwrap().looks_like_url,
        "{label}"
    );
    assert!(
        profile
            .column("observed_at")
            .unwrap()
            .looks_like_epoch_seconds,
        "{label}"
    );
    assert!(
        profile.column("iso_ts").unwrap().looks_like_timestamp_text,
        "{label}"
    );
    assert!(
        profile.column("raw_note").unwrap().has_varied_or_long_utf8,
        "{label}"
    );
    assert!(
        !profile.column("raw_note").unwrap().looks_like_url,
        "{label}"
    );
    assert!(!profile.column("status").unwrap().looks_like_url, "{label}");
    assert!(
        !profile.column("status").unwrap().has_varied_or_long_utf8,
        "{label}"
    );

    let specs = embedded_derived_column_specs_with_profile(
        source.schema().as_ref(),
        Some(profile),
        EmbeddedDerivedColumnMode::FullAdapter,
    );
    let names = specs
        .iter()
        .map(|spec| (spec.source_column.as_str(), spec.kind))
        .collect::<Vec<_>>();
    assert!(
        names.contains(&("landing_link", EmbeddedDerivedColumnKind::Utf8Length)),
        "{label}"
    );
    assert!(
        names.contains(&("landing_link", EmbeddedDerivedColumnKind::UrlDomain)),
        "{label}"
    );
    assert!(
        names.contains(&("observed_at", EmbeddedDerivedColumnKind::ExtractMinute)),
        "{label}"
    );
    assert!(
        names.contains(&("observed_at", EmbeddedDerivedColumnKind::DateTruncMinute)),
        "{label}"
    );
    assert!(
        names.contains(&("iso_ts", EmbeddedDerivedColumnKind::ExtractMinute)),
        "{label}"
    );
    assert!(
        names.contains(&("raw_note", EmbeddedDerivedColumnKind::Utf8Length)),
        "{label}"
    );
    assert!(
        !names.contains(&("raw_note", EmbeddedDerivedColumnKind::UrlDomain)),
        "{label}"
    );
    assert!(!names.iter().any(|(col, _)| *col == "status"), "{label}");
}

#[test]
fn first_batch_profile_populates_across_csv_jsonl_and_json_without_clickbench_names() {
    let positive_csv = "\
landing_link,observed_at,iso_ts,raw_note,status\n\
https://shardloom.io/docs/vortex,1700002861,2024-05-01T12:34:56Z,a long unindexed payload message,ok\n\
https://docs.rs/arrow/index.html,1700002920,2024-05-01T12:35:00Z,tiny,ko\n";
    let positive_jsonl = concat!(
        r#"{"landing_link":"https://shardloom.io/docs/vortex","observed_at":1700002861,"iso_ts":"2024-05-01T12:34:56Z","raw_note":"a long unindexed payload message","status":"ok"}"#,
        "\n",
        r#"{"landing_link":"https://docs.rs/arrow/index.html","observed_at":1700002920,"iso_ts":"2024-05-01T12:35:00Z","raw_note":"tiny","status":"ko"}"#,
        "\n"
    );
    let positive_json = concat!(
        r#"[{"landing_link":"https://shardloom.io/docs/vortex","observed_at":1700002861,"iso_ts":"2024-05-01T12:34:56Z","raw_note":"a long unindexed payload message","status":"ok"},"#,
        r#"{"landing_link":"https://docs.rs/arrow/index.html","observed_at":1700002920,"iso_ts":"2024-05-01T12:35:00Z","raw_note":"tiny","status":"ko"}]"#
    );
    let csv_headers: &[&str] = &[
        "landing_link",
        "observed_at",
        "iso_ts",
        "raw_note",
        "status",
    ];
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let token = CancellationToken::default();

    for (label, framing, skip_first, bytes, dec) in [
        (
            "csv",
            TextFraming::Csv,
            true,
            positive_csv.as_bytes(),
            csv_profile_decoder(csv_headers, "observed_at"),
        ),
        (
            "jsonl",
            TextFraming::JsonLines,
            false,
            positive_jsonl.as_bytes(),
            decoder(),
        ),
        (
            "json",
            TextFraming::JsonDocument,
            false,
            positive_json.as_bytes(),
            decoder(),
        ),
    ] {
        let fixture = Fixture::bytes(label, bytes);
        let source = TextSource::admit(
            &fixture.0, framing, skip_first, dec, None, None, &memory, &token,
        )
        .unwrap();
        assert_positive_profile_and_specs(label, &source);
    }
}

#[test]
fn first_batch_profile_rejects_misnamed_clickbench_csv_columns() {
    use crate::universal_format_io::{
        EmbeddedDerivedColumnMode, embedded_derived_column_specs_with_profile,
    };

    let misnamed_csv = "URL,Referer,EventTime\nblue,cyan,1\npink,gold,2\n";
    let misnamed_headers: &[&str] = &["URL", "Referer", "EventTime"];
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let token = CancellationToken::default();
    let misnamed_fixture = Fixture::bytes("csv", misnamed_csv.as_bytes());
    let misnamed_src = TextSource::admit(
        &misnamed_fixture.0,
        TextFraming::Csv,
        true,
        csv_profile_decoder(misnamed_headers, "EventTime"),
        None,
        None,
        &memory,
        &token,
    )
    .unwrap();
    let misnamed_profile = misnamed_src.first_batch_profile().unwrap();
    let misnamed_specs = embedded_derived_column_specs_with_profile(
        misnamed_src.schema().as_ref(),
        Some(misnamed_profile),
        EmbeddedDerivedColumnMode::FullAdapter,
    );
    assert!(misnamed_specs.is_empty(), "{misnamed_specs:?}");
}

#[test]
fn projected_decoder_skips_unprojected_fields_and_preserves_undiscovered_field_errors() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let csv_fixture = Fixture::bytes("csv", b"a,b,c\n1,alpha,100\n2,beta,200\n");
    let header = ["a", "b", "c"];
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let full_parses = Arc::new(AtomicUsize::new(0));
    let full_decoder: TextRecordDecoder = Arc::new(move |raw| {
        let cells: Vec<&str> = raw.trim_end_matches(['\r', '\n']).split(',').collect();
        if cells.len() != 3 {
            return Err(failed("bad csv width"));
        }
        Ok(header
            .iter()
            .zip(cells)
            .map(|(k, v)| ((*k).to_string(), ScalarValue::Utf8(v.to_string())))
            .collect())
    });
    let mut source = TextSource::admit_adapted(
        &csv_fixture.0,
        TextFraming::Csv,
        true,
        full_decoder,
        None,
        None,
        &["a".into(), "b".into(), "c".into()],
        None,
        &memory,
        &token,
    )
    .unwrap();
    let parse_counter = Arc::clone(&full_parses);
    TextSource::set_projected_decoder(
        &mut source,
        Arc::new(move |raw, projection| {
            let cells: Vec<&str> = raw.trim_end_matches(['\r', '\n']).split(',').collect();
            if cells.len() != 3 {
                return Err(failed("bad csv width"));
            }
            parse_counter.fetch_add(projection.len(), Ordering::Relaxed);
            Ok(projection
                .iter()
                .map(|&idx| {
                    (
                        header[idx].to_string(),
                        ScalarValue::Utf8(cells[idx].to_string()),
                    )
                })
                .collect())
        }),
    )
    .unwrap();

    let mut reader = source
        .open(&[1], 16, &token, Arc::new(TextReadMetrics::default()))
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_columns(), 1);
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(col.value(0), "alpha");
    assert_eq!(col.value(1), "beta");
    // Only 1 projected column parsed per row across 2 rows = 2 parses (not 6).
    assert_eq!(full_parses.load(Ordering::Relaxed), 2);
    assert!(reader.next().is_none());
    drop((batch, reader, source));
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    // Undiscovered field check remains active even with a projected decoder installed.
    let jsonl_fixture = Fixture::bytes("jsonl", b"{\"a\":1,\"b\":\"x\"}\n");
    let mut jsonl_source = TextSource::admit(
        &jsonl_fixture.0,
        TextFraming::JsonLines,
        false,
        decoder(),
        None,
        None,
        &memory,
        &token,
    )
    .unwrap();
    TextSource::set_projected_decoder(
        &mut jsonl_source,
        Arc::new(|_, _| {
            Ok(vec![(
                "injected_unknown".to_string(),
                ScalarValue::Int64(9),
            )])
        }),
    )
    .unwrap();
    let mut bad_reader = jsonl_source
        .open(&[0], 16, &token, Arc::new(TextReadMetrics::default()))
        .unwrap();
    assert!(bad_reader.next().unwrap().is_err());
    drop((bad_reader, jsonl_source));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn header_and_discovery_share_read_ahead_for_plain_and_compressed_inputs() {
    let token = CancellationToken::default();
    let memory = LiveMemoryPool::new(32 << 20).unwrap();
    let raw = b"id\n1\n2\n3\n";
    let decode: TextRecordDecoder = Arc::new(|raw| {
        Ok(vec![(
            "id".to_owned(),
            ScalarValue::Int64(raw.parse().map_err(failed)?),
        )])
    });
    for (ext, data) in [
        ("csv", raw.to_vec()),
        ("csv.gz", compressed("gz", raw)),
        ("csv.zst", compressed("zst", raw)),
    ] {
        let fixture = Fixture::bytes(ext, &data);
        let mut input = TextDiscovery::open(&fixture.0, TextFraming::Csv, &memory, &token).unwrap();
        assert_eq!(input.header().unwrap().value(), b"id");
        assert!(input.header().is_err());
        let adapter = TextRecordAdapter {
            discover: Arc::clone(&decode),
            replay: None,
            coerce_field: None,
        };
        let source = input
            .admit(adapter.into(), None, None, &["id".to_owned()], None)
            .unwrap();
        assert_eq!(source.discovery_bytes(), data.len() as u64);
        assert_eq!(source.rows(), 3);
        let metrics = Arc::new(TextReadMetrics::default());
        let mut reader = source.open(&[0], 4, &token, Arc::clone(&metrics)).unwrap();
        let batch = reader.next().unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values().as_ref(), &[1, 2, 3]);
        assert!(reader.next().is_none());
        assert_eq!(metrics.bytes.load(Ordering::Relaxed), data.len() as u64);
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let fixture = Fixture::bytes("csv", raw);
    let mut input = TextDiscovery::open(&fixture.0, TextFraming::Csv, &memory, &token).unwrap();
    drop(input.header().unwrap());
    fs::write(&fixture.0, b"id\n9999\n").unwrap();
    let adapter = TextRecordAdapter {
        discover: decode,
        replay: None,
        coerce_field: None,
    };
    let err = input
        .admit(adapter.into(), None, None, &["id".to_owned()], None)
        .err()
        .unwrap();
    assert!(err.to_string().contains("changed"), "{err}");
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn complete_lines_borrow_input_and_spanning_records_release_spikes() {
    let token = CancellationToken::default();
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let bytes = format!("a\n\nb\n{}\nlast", "c".repeat(70_000));
    let file = Fixture::bytes("csv", bytes.as_bytes());
    {
        let mut frames = Frames::new(
            Arc::new(SourceIdentity::capture(&file.0).unwrap()),
            TextFraming::Csv,
            false,
            &pool,
            &token,
            Arc::new(TextReadMetrics::default()),
        )
        .unwrap();
        let baseline = pool.snapshot().reserved_bytes;
        let mut record = frames.new_record().unwrap();
        for expected in [b"a", b"b"] {
            assert!(frames.next_into(&mut record).unwrap());
            let bytes = frames.bytes(&record);
            assert_eq!(bytes, expected);
            assert_eq!(bytes.as_ptr(), frames.reader.buffer().as_ptr());
            assert_eq!(record.credit.bytes(), 0);
            assert_eq!(pool.snapshot().reserved_bytes, baseline);
        }
        assert!(frames.next_into(&mut record).unwrap());
        assert_eq!(frames.bytes(&record).len(), 70_000);
        assert!(record.credit.bytes() >= 70_000);
        assert!(frames.next_into(&mut record).unwrap());
        assert_eq!(frames.bytes(&record), b"last");
        assert_eq!(pool.snapshot().reserved_bytes, baseline + 4096);
        assert!(!frames.next_into(&mut record).unwrap());
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn complete_lines_can_replay_with_only_the_reader_reservation() {
    let token = CancellationToken::default();
    let pool = LiveMemoryPool::new(65_536).unwrap();
    for (framing, data, wanted) in [
        (
            TextFraming::Csv,
            "\r\nheader\n\nx,y\r\n  \n\r\n\"\",z\n\n",
            ["x,y\r", "  ", "\"\",z"],
        ),
        (
            TextFraming::JsonLines,
            "\nheader\r\n  \n1\n  \r\n2\n3\n",
            ["1", "2", "3"],
        ),
    ] {
        let mut frames = Frames::from_reader(
            Path::new("input"),
            Box::new(std::io::Cursor::new(data.as_bytes())),
            framing,
            true,
            &pool,
            &token,
        )
        .unwrap();
        let mut record = frames.new_record().unwrap();
        for expected in wanted {
            assert!(frames.next_into(&mut record).unwrap());
            assert_eq!(frames.bytes(&record), expected.as_bytes());
            assert_eq!(record.bytes.capacity(), 0);
        }
        assert!(!frames.next_into(&mut record).unwrap());
        assert!(!frames.next_into(&mut record).unwrap());
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn multiline_records_borrow_the_whole_buffer_across_scan_boundaries() {
    let token = CancellationToken::default();
    let pool = LiveMemoryPool::new(65_536).unwrap();
    for length in [4093, 4094, 4095, 4096, 32_766, 65_515] {
        let wanted = format!("\"{}\"\"\n雪\r\nx\",y\r", "x".repeat(length));
        let input = format!("{wanted}\nlast\n");
        assert!(input.len() <= 65_536);
        let mut frames = Frames::from_reader(
            Path::new("input"),
            Box::new(std::io::Cursor::new(input)),
            TextFraming::Csv,
            false,
            &pool,
            &token,
        )
        .unwrap();
        let mut record = frames.new_record().unwrap();
        for value in [wanted.as_str(), "last"] {
            assert!(frames.next_into(&mut record).unwrap());
            assert_eq!(frames.bytes(&record), value.as_bytes());
            assert_eq!(record.bytes.capacity(), 0);
        }
        assert!(!frames.next_into(&mut record).unwrap());
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn every_read_split_yields_the_same_quoted_records_and_owned_header() {
    let token = CancellationToken::default();
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let rows = [
        "\"x\nx\",k\r",
        "  ",
        "\"é\"\"\n雪\r\nx\",y\r",
        ",\r",
        "\"\",",
        "end",
    ];
    let input = format!("hdr,name\r\n\n{}\nlast", rows.join("\n\r\n"));
    for split in 0..=input.len() {
        let (left, right) = input.as_bytes().split_at(split);
        let reader =
            std::io::Cursor::new(left.to_vec()).chain(std::io::Cursor::new(right.to_vec()));
        let mut frames = Frames::from_reader(
            Path::new("input"),
            Box::new(reader),
            TextFraming::Csv,
            false,
            &pool,
            &token,
        )
        .unwrap();
        let header = frames.next_record().unwrap().unwrap();
        assert!(header.credit.bytes() >= header.bytes.capacity() as u64);
        let mut record = frames.new_record().unwrap();
        for expected in rows.into_iter().chain(["last"]) {
            assert!(frames.next_into(&mut record).unwrap());
            assert_eq!(frames.bytes(&record), expected.as_bytes(), "split {split}");
        }
        assert!(!frames.next_into(&mut record).unwrap());
        assert_eq!(header.value(), b"hdr,name\r");
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn a_borrowed_row_does_not_hide_split_record_pressure_or_cancellation() {
    for cancel in [false, true] {
        let token = CancellationToken::default();
        let pool = LiveMemoryPool::new(65_536).unwrap();
        {
            let mut frames = Frames::from_reader(
                Path::new("input"),
                Box::new(std::io::Cursor::new(format!(
                    "first\n\"across\n{}\"\n",
                    "a".repeat(65_536)
                ))),
                TextFraming::Csv,
                false,
                &pool,
                &token,
            )
            .unwrap();
            let mut record = frames.new_record().unwrap();
            assert!(frames.next_into(&mut record).unwrap());
            assert_eq!(frames.bytes(&record), b"first");
            if cancel {
                token.cancel();
            }
            let error = frames.next_into(&mut record).unwrap_err().to_string();
            assert!(
                error.contains(if cancel {
                    "cancel"
                } else {
                    "reservation denied"
                }),
                "{error}"
            );
        }
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn observations_must_cover_every_header_field_once() {
    let pool = LiveMemoryPool::new(4 << 20).unwrap();
    let header = ["id".to_owned(), "city".to_owned()];
    let hints = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    {
        let mut columns =
            discovery::Discovery::new(Some(&hints), &header, pool.reserve(0).unwrap()).unwrap();
        let mut row = columns.positions(None);
        row.declared(false).unwrap();
        assert!(row.finish().is_err());
        let mut row = columns.positions(None);
        row.declared(true).unwrap();
        assert!(row.declared(false).is_err());
        let mut row = columns.positions(None);
        row.declared(false).unwrap();
        row.text().unwrap();
        assert!(row.text().is_err());
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn delimited_framing_carries_quotes_across_refills_and_charges_growth() {
    let token = CancellationToken::default();
    // The two escaped quotes straddle the 64 KiB reader boundary. Include
    // both a quoted LF and CRLF, empty records and a final unterminated line.
    let first = format!("\"{}\"\"\n東京\r\nend\",k\r", "x".repeat(65_534));
    let content = format!("{first}\n\r\n\n\"\",z\nlast,row");
    for (extension, data) in [
        ("csv", content.as_bytes().to_vec()),
        ("csv.gz", compressed("gz", content.as_bytes())),
        ("csv.zst", compressed("zst", content.as_bytes())),
    ] {
        let file = Fixture::bytes(extension, &data);
        let memory = LiveMemoryPool::new(32 << 20).unwrap();
        {
            let mut frames = Frames::new(
                Arc::new(SourceIdentity::capture(&file.0).unwrap()),
                TextFraming::Csv,
                false,
                &memory,
                &token,
                Arc::new(TextReadMetrics::default()),
            )
            .unwrap();
            for wanted in [first.as_str(), "\"\",z", "last,row"] {
                let record = frames.next_record().unwrap().unwrap();
                assert_eq!(record.value(), wanted.as_bytes(), "{extension}");
                assert!(record.credit.bytes() >= record.bytes.capacity() as u64);
            }
            assert!(frames.next_record().unwrap().is_none());
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    let file = Fixture::bytes("csv", content.as_bytes());
    let memory = LiveMemoryPool::new(65_536 + 4096).unwrap();
    {
        let mut frames = Frames::new(
            Arc::new(SourceIdentity::capture(&file.0).unwrap()),
            TextFraming::Csv,
            false,
            &memory,
            &token,
            Arc::new(TextReadMetrics::default()),
        )
        .unwrap();
        assert!(
            frames
                .next_record()
                .err()
                .unwrap()
                .to_string()
                .contains("reservation denied")
        );
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn positional_decoder_without_observer_still_checks_every_record_after_sampling() {
    let count = crate::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;
    let raw = format!("id\n{}bad\n", "42\n".repeat(count));
    let input = Fixture::bytes("csv", raw.as_bytes());
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    let result = TextSource::admit_records(
        &input.0,
        TextFraming::Csv,
        true,
        TextRecords::Positional(Arc::new(|raw, _, _| {
            let value = raw
                .parse::<i64>()
                .map_err(|_| failed("invalid integer after sample"))?;
            Ok(vec![ScalarValue::Int64(value)])
        })),
        None,
        None,
        &["id".to_owned()],
        None,
        &pool,
        &token,
    );
    let error = result.err().unwrap();
    assert!(
        error.to_string().contains("invalid integer after sample"),
        "{error}"
    );
    let cursor = TextDiscovery::open(&input.0, TextFraming::Csv, &pool, &token)
        .unwrap()
        .with_positional_observer(Arc::new(|_, _, _| unreachable!()));
    let named = TextRecordAdapter {
        discover: decoder(),
        replay: None,
        coerce_field: None,
    };
    let error = cursor
        .admit(named.into(), None, None, &[], None)
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("requires a positional decoder"),
        "{error}"
    );
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn positional_records_require_a_stable_header_and_exact_projection_width() {
    let fixture = Fixture::bytes("csv", b"a,b\n1,2\n");
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    let admit = |names: &[String], width: usize| {
        TextSource::admit_records(
            &fixture.0,
            TextFraming::Csv,
            true,
            TextRecords::Positional(Arc::new(move |_, _, token| {
                token.check()?;
                Ok(vec![ScalarValue::Int64(7); width])
            })),
            None,
            None,
            names,
            None,
            &pool,
            &token,
        )
    };
    let names = ["a".to_owned(), "b".to_owned()];
    assert!(admit(&[], 2).is_err());
    assert!(admit(&["a".to_owned(), "a".to_owned()], 2).is_err());
    for width in [0, 1, 3] {
        let error = admit(&names, width).err().unwrap();
        assert!(error.to_string().contains("discovery width"), "{error}");
    }
    {
        let source = admit(&names, 2).unwrap();
        let mut reader = source
            .open(&[1], 1, &token, Arc::new(TextReadMetrics::default()))
            .unwrap();
        let error = reader.next().unwrap().err().unwrap();
        assert!(error.to_string().contains("replay width"), "{error}");
        assert!(reader.next().is_none());
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}
