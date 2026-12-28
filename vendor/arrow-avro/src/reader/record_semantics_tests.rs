// SPDX-License-Identifier: Apache-2.0
// Original ShardLoom controls for record continuation and output semantics.

use super::*;

#[test]
fn sized_array_and_map_checks_stay_within_their_block_and_stop_on_the_first_error() {
    // Two-byte payload followed by the array terminator and a valid id.
    // The second boolean is malformed. A later column cannot fix that.
    let list = Skipper::List(Box::new(Skipper::Boolean));
    let map = Skipper::Map(Box::new(Skipper::Boolean));
    let nested = Skipper::List(Box::new(Skipper::List(Box::new(Skipper::Boolean))));
    for (skipper, bytes, at) in [
        (&list, &[3, 4, 1, 7, 0, 18][..], 4),
        (&map, &[1, 6, 2, b'k', 7, 0, 18][..], 5),
        (&nested, &[1, 8, 1, 2, 7, 0, 0, 18][..], 5),
    ] {
        let mut cur = AvroCursor::new(bytes);
        let error = skipper.skip(&mut cur).unwrap_err().to_string();
        assert!(error.contains("boolean byte 7"), "{error}");
        assert_eq!(cur.position(), at);
    }
}

#[test]
fn sized_collections_require_exact_encoded_item_bytes() {
    let list = Skipper::List(Box::new(Skipper::Boolean));
    for (bytes, at) in [
        (&[1, 4, 1, 7, 0, 18][..], 3),
        (&[3, 2, 1, 0, 18][..], 3),
        (&[1, 0, 0, 18][..], 2),
        (&[1, 4, 1][..], 3),
    ] {
        for projected in [false, true] {
            let mut cur = AvroCursor::new(bytes);
            let result = if projected {
                list.skip(&mut cur)
            } else {
                read_blocks(&mut cur, |c| c.get_bool().map(drop)).map(drop)
            };
            assert!(result.is_err(), "{bytes:?}");
            assert_eq!(cur.position(), at, "{bytes:?}");
        }
    }
    // A sized block can follow an ordinary block. The id must be untouched.
    let bytes = [2, 1, 3, 4, 0, 1, 0, 18];
    let mut cur = AvroCursor::new(&bytes);
    list.skip(&mut cur).unwrap();
    assert_eq!(cur.get_long().unwrap(), 9);
    assert_eq!(cur.position(), bytes.len());
}

#[test]
fn zero_width_fixed_values_keep_their_length_across_flushes_and_defaults() {
    let dtype = AvroDataType::new(Codec::Fixed(0), Default::default(), None);
    let mut decoder = Decoder::try_new(&dtype).unwrap();
    let mut cursor = AvroCursor::new(&[18]);
    decoder.decode(&mut cursor).unwrap();
    decoder.append_default(&AvroLiteral::Bytes(vec![])).unwrap();
    assert!(
        decoder
            .append_default(&AvroLiteral::Bytes(vec![1]))
            .is_err()
    );
    let first = decoder.flush(None).unwrap();
    decoder.decode(&mut cursor).unwrap();
    let second = decoder.flush(None).unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(second.len(), 1);
    assert_eq!(second.data_type(), &DataType::FixedSizeBinary(0));
    assert_eq!(second.null_count(), 0);
    assert_eq!(cursor.get_long().unwrap(), 9);

    let nullable = AvroDataType::new(
        Codec::Fixed(0),
        Default::default(),
        Some(Nullability::NullFirst),
    );
    let mut decoder = Decoder::try_new(&nullable).unwrap();
    let mut cursor = AvroCursor::new(&[0, 2, 0, 18]);
    for _ in 0..3 {
        decoder.decode(&mut cursor).unwrap();
    }
    let result = decoder.flush(None).unwrap();
    assert_eq!(result.len(), 3);
    assert!(result.is_null(0) && result.is_valid(1) && result.is_null(2));
    assert_eq!(cursor.get_long().unwrap(), 9);
}

#[test]
fn zero_width_records_keep_nested_counts_without_consuming_the_next_field() {
    let wire = r#"{"type":"record","name":"row","fields":[
        {"name":"empty","type":{"type":"record","name":"empty","fields":[]}},
        {"name":"fixed","type":{"type":"fixed","name":"zero","size":0}},
        {"name":"absent","type":"null"}
    ]}"#;
    let schema: crate::schema::Schema<'_> = serde_json::from_str(wire).unwrap();
    let value = crate::codec::AvroField::try_from(&schema).unwrap();
    let dtype = AvroDataType::new(
        Codec::List(Arc::new(value.data_type().clone())),
        Default::default(),
        None,
    );
    let mut decoder = Decoder::try_new(&dtype).unwrap();
    let omitted = Skipper::from_avro(&dtype).unwrap();
    // Both encodings of a zero-byte run must preserve the exact child lengths.
    for (wire, count) in [
        (&[0xfd, 0xff, 0xff, 0xff, 0x0f, 0, 0, 18][..], i32::MAX),
        (&[4, 3, 0, 0, 18][..], 4),
        (&[0, 18][..], 0),
    ] {
        let mut selected = AvroCursor::new(wire);
        let mut skipped = AvroCursor::new(wire);
        decoder.decode(&mut selected).unwrap();
        omitted.skip(&mut skipped).unwrap();
        let result = decoder.flush(None).unwrap();
        let list = result.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.value_length(0), count);
        let records = list
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(records.len(), count as usize);
        for col in records.columns() {
            assert_eq!(col.len(), count as usize);
        }
        assert_eq!(selected.get_long().unwrap(), 9);
        assert_eq!(skipped.get_long().unwrap(), 9);
    }
}

#[test]
fn projected_empty_record_still_validates_each_omitted_field() {
    // An empty *output* record can consume nonempty writer fields.
    let projector = Projector {
        writer_projections: vec![FieldProjection::Skip(Skipper::Boolean)],
        default_injections: vec![].into(),
    };
    let mut decoder = Decoder::Record {
        fields: Fields::empty(),
        decoders: vec![],
        defaults: vec![],
        projector: Some(projector),
        row_count: 0,
    };
    let mut input = AvroCursor::new(&[0, 7, 1, 18]);
    let error = decoder.decode_run(&mut input, 3).unwrap_err().to_string();
    assert!(error.contains("boolean byte 7"), "{error}");
    assert_eq!(input.position(), 2);
}

#[test]
fn zero_width_runs_keep_exact_counts_and_reject_extent_or_offset_overflow() {
    let child = AvroDataType::new(Codec::Null, Default::default(), None);
    let dtype = AvroDataType::new(Codec::List(Arc::new(child)), Default::default(), None);
    let omitted = Skipper::from_avro(&dtype).unwrap();
    // -i32::MAX entries, zero payload bytes, terminator and the next field.
    let valid = [0xfd, 0xff, 0xff, 0xff, 0x0f, 0, 0, 18];
    let mut decoder = Decoder::try_new(&dtype).unwrap();
    let mut selected = AvroCursor::new(&valid);
    decoder.decode(&mut selected).unwrap();
    let result = decoder.flush(None).unwrap();
    let list = result.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_length(0), i32::MAX);
    assert_eq!(list.values().data_type(), &DataType::Null);
    assert_eq!(list.values().len(), i32::MAX as usize);
    // Offsets accumulate across records until flush.
    let mut batch = Decoder::try_new(&dtype).unwrap();
    batch.decode(&mut AvroCursor::new(&valid)).unwrap();
    let error = batch.decode(&mut AvroCursor::new(&[2, 0])).unwrap_err();
    assert!(error.to_string().contains("Avro record offset overflow"));
    let mut skipped = AvroCursor::new(&valid);
    omitted.skip(&mut skipped).unwrap();
    assert_eq!(selected.get_long().unwrap(), 9);
    assert_eq!(skipped.get_long().unwrap(), 9);
    for bytes in [
        &[1, 2, 0, 0][..], // null element with an unexplained payload byte
        &[1, 1, 0][..],    // negative byte size
        &[0xfd, 0xff, 0xff, 0xff, 0x0f, 0, 2, 0][..], // one more element
        &[
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1, 0, 0,
        ][..], // i64::MIN
    ] {
        let mut selected = AvroCursor::new(bytes);
        let mut skipped = AvroCursor::new(bytes);
        let error = Decoder::try_new(&dtype)
            .unwrap()
            .decode(&mut selected)
            .unwrap_err();
        let skip_error = omitted.skip(&mut skipped).unwrap_err();
        assert_eq!(error.to_string(), skip_error.to_string());
        if bytes == [1, 1, 0] {
            assert!(
                error
                    .to_string()
                    .contains("Block size cannot be negative, got -1")
            );
        }
        assert_eq!(selected.position(), skipped.position());
    }
}

#[test]
fn projected_runs_end_at_materialization_width_and_null_order_changes() {
    let field = |codec, null| AvroDataType::new(codec, Default::default(), null);
    let skip = |codec, null| ResolvedField::Skip(field(codec, null));
    let first = Some(Nullability::NullFirst);
    let second = Some(Nullability::NullSecond);
    let rec = ResolvedRecord {
        writer_fields: vec![
            skip(Codec::Int64, None),
            skip(Codec::TimeMicros, None),
            ResolvedField::ToReader(0, field(Codec::Int64, None)),
            skip(Codec::Int64, None),
            skip(Codec::Int64, first),
            skip(Codec::Int64, first),
            skip(Codec::Int64, second),
            skip(Codec::Int32, None),
            skip(Codec::Utf8, None),
            skip(Codec::Binary, None),
        ]
        .into(),
        default_fields: Arc::from([]),
    };
    let plan = ProjectorBuilder::try_new(&rec, &[]).build().unwrap();
    use FieldProjection::{Skip, SkipRun, ToReader};
    use Nullability::{NullFirst, NullSecond};
    use SkipKind::{Bytes, Long};
    assert!(matches!(
        plan.writer_projections.as_slice(),
        [
            SkipRun(Long(None), 2),
            ToReader(0),
            SkipRun(Long(None), 1),
            SkipRun(Long(Some(NullFirst)), 2),
            SkipRun(Long(Some(NullSecond)), 1),
            Skip(Skipper::Int32),
            SkipRun(Bytes(None), 2),
        ]
    ));
    for invalid in [&[0x80; 10][..], &[0; 0], &[0, 0x80]] {
        assert!(Long(None).skip(2, &mut AvroCursor::new(invalid)).is_err());
    }
    assert!(Bytes(None).skip(2, &mut AvroCursor::new(&[0, 2])).is_err());
    assert!(
        Long(first)
            .skip(2, &mut AvroCursor::new(&[0, 4, 0]))
            .is_err()
    );
}

#[test]
fn run_skips_stop_on_the_same_value_and_byte_as_scalar_validation() {
    fn check(bytes: &[u8], count: usize) {
        let mut scalar = AvroCursor::new(bytes);
        let mut grouped = AvroCursor::new(bytes);
        let expected = (0..count).try_for_each(|_| scalar.skip_long());
        let actual = SkipKind::Long(None).skip(count, &mut grouped);
        assert_eq!(
            actual.err().map(|e| e.to_string()),
            expected.err().map(|e| e.to_string())
        );
        assert_eq!(scalar.position(), grouped.position(), "{bytes:x?} {count}");
    }

    // Every possible arrangement of terminators in one word, including a
    // continuation into the next word, and a requested field just past it.
    for mask in 0..=u8::MAX {
        let mut bytes = vec![0x80; 8];
        for (i, byte) in bytes.iter_mut().enumerate() {
            if mask & (1 << i) != 0 {
                *byte = 0x7f;
            }
        }
        bytes.extend_from_slice(&[0x80, 1, 0, 3, 0x81, 1, 0, 0, 0, 0, 0, 0]);
        for count in 0..=14 {
            check(&bytes, count);
        }
    }
    // A tenth byte may only be zero or one. Fail on the exact bad
    // integer, including after a partially consumed word and at EOF.
    for prefix in 0..=16 {
        for last in [0, 1, 2, 0x80, 0xff] {
            let mut bytes = vec![42; prefix];
            bytes.extend_from_slice(&[0xff; 9]);
            bytes.push(last);
            bytes.extend_from_slice(&[6; 12]);
            for end in prefix..=bytes.len() {
                for count in [prefix, prefix + 1, prefix + 8] {
                    check(&bytes[..end], count);
                }
            }
        }
    }
}

#[test]
fn projected_long_width_matches_scalar_decode_at_every_possible_terminator() {
    let mut bytes = [0xff; 12];
    for mask in 0..1024 {
        for (i, byte) in bytes[..10].iter_mut().enumerate() {
            *byte = if mask & (1 << i) == 0 { 0xff } else { 0x01 };
        }
        for end in 0..=bytes.len() {
            let data = &bytes[..end];
            let mut decoded = AvroCursor::new(data);
            let mut skipped = AvroCursor::new(data);
            let wanted = decoded.get_long().map(|_| ()).map_err(|e| e.to_string());
            let actual = skipped.skip_long().map_err(|e| e.to_string());
            assert_eq!(wanted, actual, "{data:x?}");
            assert_eq!(decoded.position(), skipped.position(), "{data:x?}");
        }
    }
    for last in 0..=u8::MAX {
        let mut data = [0x80; 11];
        data[9] = last;
        let mut cur = AvroCursor::new(&data);
        assert_eq!(cur.skip_long().is_ok(), last <= 1, "last byte {last}");
        assert_eq!(cur.position(), if last <= 1 { 10 } else { 0 });
    }
}

#[test]
fn projected_byte_lengths_preserve_first_error_and_position() {
    fn compare(data: &[u8]) {
        let mut full = AvroCursor::new(data);
        let mut omitted = AvroCursor::new(data);
        let expected = full.get_bytes().map(|_| ()).map_err(|e| e.to_string());
        let actual = omitted.skip_bytes().map_err(|e| e.to_string());
        assert_eq!(
            expected,
            actual,
            "length {} prefix {:?}",
            data.len(),
            data.first_chunk::<2>()
        );
        assert_eq!(full.position(), omitted.position());
    }

    compare(&[]);
    // Every one- and two-byte prefix, including overlong, negative and
    // unterminated encodings. The complete payload ends just before a sentinel.
    let mut data = vec![12; 8192 + 3];
    for lo in 0..=u8::MAX {
        data[0] = lo;
        compare(&data[..1]);
        for hi in 0..=u8::MAX {
            data[1] = hi;
            compare(&data[..2]);
            if lo & 1 == 0 && (lo < 128 || hi < 128) {
                let end = if lo < 128 {
                    1 + usize::from(lo >> 1)
                } else {
                    2 + usize::from((lo & 127) >> 1) + (usize::from(hi) << 6)
                };
                for last in [end - 1, end, end + 1] {
                    compare(&data[..last]);
                }
            }
        }
    }
    for terminal in [0, 1, 2, 0xff] {
        let mut bytes = [0x80; 11];
        bytes[9] = terminal;
        for end in 2..=bytes.len() {
            compare(&bytes[..end]);
        }
    }
    // Three-byte length for 8192 bytes, both short and complete.
    data[..3].copy_from_slice(&[0x80, 0x80, 1]);
    compare(&data[..data.len() - 1]);
    compare(&data);
}

#[test]
fn projected_byte_runs_stop_at_the_next_field_or_sized_block() {
    for order in [
        None,
        Some(Nullability::NullFirst),
        Some(Nullability::NullSecond),
    ] {
        let mut data = Vec::new();
        for present in [false, true, true] {
            if let Some(n) = order {
                data.push(if present == (n == Nullability::NullFirst) {
                    2
                } else {
                    0
                });
                if !present {
                    continue;
                }
            }
            if present {
                data.extend_from_slice(&[0x80, 1]);
                data.extend_from_slice(&[0x80; 64]);
            } else {
                data.push(0);
            }
        }
        let end = data.len();
        data.push(18);
        for length in 0..=end {
            let mut scalar = AvroCursor::new(&data);
            let mut grouped = AvroCursor::new(&data);
            let expected = scalar.sized_block(length, |b| {
                for _ in 0..3 {
                    if present(b, order)? {
                        b.get_bytes()?;
                    }
                }
                Ok(())
            });
            let actual = grouped.sized_block(length, |b| SkipKind::Bytes(order).skip(3, b));
            assert_eq!(actual.is_ok(), length == end);
            assert_eq!(
                expected.map_err(|e| e.to_string()),
                actual.map_err(|e| e.to_string())
            );
            assert_eq!(scalar.position(), grouped.position());
            if length == end {
                assert_eq!(grouped.get_long().unwrap(), 9);
            }
        }
    }
}

#[test]
fn projected_bytes_stop_before_an_invalid_branch_or_map_value() {
    for order in [Nullability::NullFirst, Nullability::NullSecond] {
        let tag = if order == Nullability::NullFirst {
            2
        } else {
            0
        };
        for invalid in [&[4][..], &[1], &[0x84, 0], &[0x80]] {
            let mut wire = vec![tag, 2, b'a'];
            wire.extend_from_slice(invalid);
            let mut scalar = AvroCursor::new(&wire);
            let mut grouped = AvroCursor::new(&wire);
            assert!(read_non_null(&mut scalar, order).unwrap());
            assert_eq!(scalar.get_bytes().unwrap(), b"a");
            let expected = read_non_null(&mut scalar, order).unwrap_err();
            let actual = SkipKind::Bytes(Some(order))
                .skip(2, &mut grouped)
                .unwrap_err();
            assert_eq!(expected.to_string(), actual.to_string());
            assert_eq!(scalar.position(), grouped.position());
        }
    }

    let map = Skipper::Map(Box::new(Skipper::Boolean));
    // One sized entry. A bad boolean must not hide truncation of its key.
    for (len, marker, at) in [
        (2, "Unexpected EOF reading bytes", 3),
        (4, "Invalid boolean byte 2", 6),
    ] {
        let wire = [1, len * 2, 4, b'a', b'b', 2, 0, 18];
        let mut cursor = AvroCursor::new(&wire);
        assert!(
            map.skip(&mut cursor)
                .unwrap_err()
                .to_string()
                .contains(marker)
        );
        assert_eq!(cursor.position(), at);
    }
}

#[test]
fn projected_list_runs_match_individual_items_through_sized_and_unsized_blocks() {
    // Two items, then a sized two-item block, terminator and a projected field.
    for (item, payload) in [
        (Skipper::Int64, vec![2, 0x81, 1]),
        (Skipper::String, vec![0, 2, b'a']),
        (
            Skipper::Nullable(Nullability::NullFirst, Box::new(Skipper::Int64)),
            vec![0, 2, 6],
        ),
        (
            Skipper::Nullable(Nullability::NullSecond, Box::new(Skipper::String)),
            vec![0, 2, b'q', 2],
        ),
    ] {
        let list = Skipper::List(Box::new(item));
        let Skipper::List(child) = &list else {
            unreachable!()
        };
        let mut bytes = vec![4];
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(&[3, (payload.len() as u8) * 2]);
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(&[0, 22]);
        let mut cur = AvroCursor::new(&bytes);
        list.skip(&mut cur).unwrap();
        assert_eq!(cur.get_long().unwrap(), 11);
        for i in 0..bytes.len() - 1 {
            for b in [0, 2, 4, 0x80, 0xff] {
                let mut changed = bytes.clone();
                changed[i] = b;
                for end in i..=changed.len() {
                    let mut a = AvroCursor::new(&changed[..end]);
                    let mut b = AvroCursor::new(&changed[..end]);
                    let expected = read_blocks(&mut a, |c| child.skip(c)).map(|_| ());
                    let actual = list.skip(&mut b);
                    assert_eq!(
                        expected.err().map(|e| e.to_string()),
                        actual.err().map(|e| e.to_string())
                    );
                    assert_eq!(a.position(), b.position());
                }
            }
        }
    }
}

#[test]
fn dense_union_offsets_restart_for_each_retained_batch() {
    let fields = UnionFields::try_new(
        [2, 7],
        [
            ArrowField::new("number", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
        ],
    )
    .unwrap();
    let children = [Codec::Int32, Codec::Utf8]
        .into_iter()
        .map(|codec| AvroDataType::new(codec, Default::default(), None))
        .collect::<Vec<_>>();
    let dtype = AvroDataType::new(
        Codec::Union(children.into(), fields, UnionMode::Dense),
        Default::default(),
        None,
    );
    let mut decoder = Decoder::try_new(&dtype).unwrap();
    let mut held = Vec::new();
    for number in [7_u8, 11, 19] {
        for bytes in [&[0, number * 2][..], &[2, 2, b'x'][..], &[0, 1][..]] {
            decoder.decode(&mut AvroCursor::new(bytes)).unwrap();
        }
        held.push(decoder.flush(None).unwrap());
    }
    for (array, number) in held.iter().zip([7, 11, 19]) {
        let union = array.as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(union.type_ids().as_ref(), &[2, 7, 2]);
        assert_eq!(union.offsets().unwrap().as_ref(), &[0, 0, 1]);
        let ints = union
            .child(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ints.values().as_ref(), &[number, -1]);
        let strings = union
            .child(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(strings.iter().collect::<Vec<_>>(), vec![Some("x")]);
    }
}

#[test]
fn string_views_preserve_nulls_and_complete_values_across_batches() {
    let dtype = AvroDataType::new(
        Codec::Utf8View,
        Default::default(),
        Some(Nullability::NullFirst),
    );
    let mut decoder = Decoder::try_new(&dtype).unwrap();
    let mut held = Vec::new();
    for text in ["short", "a longer 東京 value for an external view", ""] {
        decoder.decode(&mut AvroCursor::new(&[0])).unwrap();
        let mut encoded = vec![2, u8::try_from(text.len() * 2).unwrap()];
        encoded.extend_from_slice(text.as_bytes());
        decoder.decode(&mut AvroCursor::new(&encoded)).unwrap();
        decoder.decode(&mut AvroCursor::new(&[0])).unwrap();
        held.push((decoder.flush(None).unwrap(), text));
    }
    for (array, expected) in held {
        let views = array.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(
            views.iter().collect::<Vec<_>>(),
            vec![None, Some(expected), None]
        );
    }
}

#[test]
fn nested_empty_records_keep_their_row_count_across_batches() {
    let dtype = AvroDataType::new(Codec::Struct(Vec::new().into()), Default::default(), None);
    let mut decoder = Decoder::try_new(&dtype).unwrap();
    let mut held = Vec::new();
    for rows in [3, 1, 7] {
        for _ in 0..rows {
            decoder.decode(&mut AvroCursor::new(&[])).unwrap();
        }
        held.push((decoder.flush(None).unwrap(), rows));
    }
    for (array, rows) in held {
        let record = array.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(record.len(), rows);
        assert_eq!(record.num_columns(), 0);
        assert_eq!(record.null_count(), 0);
    }
}
