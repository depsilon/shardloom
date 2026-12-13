//! Omit a manifest body only when the selected list proves it has no live entries.

use super::*;

fn table_file(fixture: &Fixture, list: &Path) -> std::path::PathBuf {
    metadata(
        fixture,
        &iceberg_schema(&fields(), 0),
        &json!([{"spec-id":0,"fields":[]}]),
        list,
    )
}

fn empty(row: &mut Value) {
    row["added_files_count"] = json!(0);
    row["existing_files_count"] = json!(0);
    row["deleted_files_count"] = json!(1);
}

#[test]
fn iceberg_empty_manifest_skips_payload_but_holds_generation_and_destination() {
    for (content, change_list) in [(0, false), (1, true)] {
        let fixture = Fixture::new();
        let manifest = fixture.0.join("empty.avro");
        // A decoder would reject this body. Only the selected list has to be decoded.
        fs::write(&manifest, b"damaged unreferenced payload").unwrap();
        let link = fixture.0.join("alias");
        fs::hard_link(&manifest, &link).unwrap();
        let list = iceberg_list_with(
            &fixture,
            "list.avro",
            &[(&manifest, content, 1, 0)],
            |_, rows| empty(&mut rows[0]),
        );
        let path = table_file(&fixture, &list);
        let memory = pool();
        let source = admit(&path, "iceberg", &LocalTableSelection::default(), &memory);
        let (rows, report) = scan(&source, &memory, &["id"], None);
        assert_eq!(rows, Vec::<Value>::new());
        assert_eq!(source.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(report.data_read_bytes, 0);
        assert_eq!(
            report.metadata_read_bytes,
            fs::metadata(&path).unwrap().len() + fs::metadata(&list).unwrap().len()
        );
        for alias in [&manifest, &list, &link] {
            assert!(source.validate_destination(alias).is_err());
        }
        let stale = if change_list { &list } else { &manifest };
        let replacement = fixture.0.join("replacement");
        fs::copy(stale, &replacement).unwrap();
        fs::rename(replacement, stale).unwrap();
        assert!(source.validate_generation().is_err());
        drop(source);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn iceberg_empty_manifest_proof_keeps_list_integrity_checks() {
    for (case, expected) in [
        ("negative", "file count"),
        ("contradiction", "live row counts"),
        ("unknown_spec", "unknown partition spec"),
        ("size", "size differs"),
        ("future", "exceeds selected snapshot"),
        ("minimum", "minimum manifest sequence"),
        ("content", "manifest content"),
        ("encrypted", "encrypted Iceberg manifest"),
        ("duplicate", "more than once"),
    ] {
        let fixture = Fixture::new();
        let manifest = fixture.0.join("empty.avro");
        fs::write(&manifest, b"unread payload").unwrap();
        let descriptors = vec![(manifest.as_path(), 0, 1, 0); 1 + usize::from(case == "duplicate")];
        let list = iceberg_list_with(&fixture, "list.avro", &descriptors, |schema, rows| {
            for row in rows.iter_mut() {
                empty(row);
            }
            let row = &mut rows[0];
            match case {
                "negative" => row["existing_files_count"] = json!(-1),
                "contradiction" => row["added_rows_count"] = json!(10),
                "unknown_spec" => row["partition_spec_id"] = json!(9),
                "size" => row["manifest_length"] = json!(99),
                "future" => row["sequence_number"] = json!(3),
                "minimum" => row["min_sequence_number"] = json!(2),
                "content" => row["content"] = json!(2),
                "encrypted" => {
                    schema["fields"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!({"name":"key_metadata","type":"string","field-id":519}));
                    row["key_metadata"] = json!("not-readable");
                }
                "duplicate" => {}
                _ => unreachable!(),
            }
        });
        let memory = pool();
        let error = LocalColumnarSource::admit_table(
            &table_file(&fixture, &list),
            "iceberg",
            &LocalTableSelection::default(),
            false,
            &memory,
            &CancellationToken::default(),
        )
        .err()
        .unwrap();
        assert!(error.to_string().contains(expected), "{case}: {error}");
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn iceberg_zero_and_live_manifests_share_the_ordered_snapshot() {
    let fixture = Fixture::new();
    let empty_path = fixture.0.join("empty.avro");
    fs::write(&empty_path, b"unread payload").unwrap();
    let logical = iceberg_schema(&fields(), 0);
    let live = |name: &str, id: i64| {
        let input = ints(&fixture, &format!("{name}.parquet"), "id", &[id], Some(1));
        iceberg_manifest(
            &fixture,
            &format!("{name}.avro"),
            &logical,
            "data",
            &[iceberg_entry(&input, 1, 0, Some(1), &Value::Null)],
        )
    };
    let first = live("first", 33);
    let last = live("last", 11);
    let list = iceberg_list_with(
        &fixture,
        "list.avro",
        &[(&first, 0, 1, 0), (&empty_path, 0, 1, 0), (&last, 0, 1, 0)],
        |schema, rows| {
            for field in schema["fields"].as_array_mut().unwrap() {
                if field["name"] == "added_files_count" || field["name"] == "existing_files_count" {
                    field["type"] = json!(["null", "int"]);
                }
            }
            empty(&mut rows[1]);
        },
    );
    let memory = pool();
    let source = admit(
        &table_file(&fixture, &list),
        "iceberg",
        &LocalTableSelection::default(),
        &memory,
    );
    let (rows, _) = scan(&source, &memory, &["id"], None);
    assert_eq!(rows, vec![json!({"id":33}), json!({"id":11})]);
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn iceberg_unknown_or_nonempty_manifest_counts_retain_live_entries() {
    for case in [
        "added",
        "existing",
        "null_added",
        "null_existing",
        "missing",
        "other_id",
        "wrong_width",
    ] {
        let fixture = Fixture::new();
        let data = ints(&fixture, "data.parquet", "id", &[41, 43], Some(1));
        let mut entry = iceberg_entry(&data, 2, 0, Some(1), &Value::Null);
        if matches!(case, "existing" | "null_existing") {
            entry["status"] = json!(0);
        }
        let manifest = iceberg_manifest(
            &fixture,
            "data.avro",
            &iceberg_schema(&fields(), 0),
            "data",
            &[entry],
        );
        let list = iceberg_list_with(
            &fixture,
            "list.avro",
            &[(&manifest, 0, 1, 0)],
            |schema, rows| {
                let row = &mut rows[0];
                let fields = schema["fields"].as_array_mut().unwrap();
                row["added_files_count"] = json!(0);
                match case {
                    "added" => row["added_files_count"] = json!(1),
                    "existing" => row["existing_files_count"] = json!(1),
                    "null_added" | "null_existing" => {
                        let name = if case == "null_added" {
                            "added_files_count"
                        } else {
                            "existing_files_count"
                        };
                        fields
                            .iter_mut()
                            .find(|field| field["name"] == name)
                            .unwrap()["type"] = json!(["null", "int"]);
                        row[name] = Value::Null;
                    }
                    "missing" => fields.retain(|field| field["name"] != "added_files_count"),
                    "other_id" => {
                        fields
                            .iter_mut()
                            .find(|field| field["name"] == "added_files_count")
                            .unwrap()["field-id"] = json!(900);
                    }
                    "wrong_width" => {
                        fields
                            .iter_mut()
                            .find(|field| field["name"] == "existing_files_count")
                            .unwrap()["type"] = json!("long");
                    }
                    _ => unreachable!(),
                }
            },
        );
        let path = table_file(&fixture, &list);
        let memory = pool();
        let source = admit(&path, "iceberg", &LocalTableSelection::default(), &memory);
        let (rows, _) = scan(&source, &memory, &["id"], None);
        assert_eq!(rows, vec![json!({"id":41}), json!({"id":43})], "{case}");
        drop(source);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
