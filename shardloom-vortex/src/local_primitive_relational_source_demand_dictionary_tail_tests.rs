//! A short final batch must not disable reuse of a repeated build-side text key.
use super::super::indexed::Indexed;
use super::*;
use crate::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;

fn scan(path: &std::path::Path) -> VortexRelationalPlan {
    VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
        projection: ProjectionRequest::All,
        predicate: None,
    })
}

// Each chunk starts in a different label domain. Using raw codes as
// global keys would incorrectly combine rows from different regions.
fn region(id: i64) -> i64 {
    (id + id / 8192) % 8
}

fn import(path: &std::path::Path, rows: usize, build: bool) -> VortexRelationalPlan {
    let input = Indexed::new();
    let count = if build { rows } else { 5 * rows };
    let batches = (0..count)
        .step_by(8192)
        .map(|start| {
            let ids = (start..count.min(start + 8192)).map(|i| i64::try_from(i % rows).unwrap());
            let values: arrow_array::ArrayRef = if build {
                Arc::new(StringArray::from_iter_values(
                    ids.clone().map(|n| format!("region-{}", region(n))),
                ))
            } else {
                Arc::new(Int64Array::from_iter_values(
                    ids.clone().map(|n| region(n) + 1),
                ))
            };
            let name = if build { "text" } else { "other" };
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("n", DataType::Int64, false),
                    Field::new(name, values.data_type().clone(), false),
                ])),
                vec![Arc::new(Int64Array::from_iter_values(ids)), values],
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    input.write("source.arrow", &batches, None);
    input
        .with_policy(
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap(),
            |scan| scan,
        )
        .write(path, Format::Vortex, false)
        .unwrap();
    scan(path)
}

#[test]
fn direct_vortex_import_reuses_build_dictionary_with_a_short_tail() {
    for rows in [16384, 16384 + 288] {
        let output = Indexed::new();
        let left = import(&output.0.join("left.vortex"), rows, false);
        let right = import(&output.0.join("right.vortex"), rows, true);
        let input = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left,
            right,
            kind: JoinKind::Inner,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("n").unwrap(),
                right: ColumnRef::new("n").unwrap(),
            }],
            condition: None,
            columns: [(Side::Left, "other"), (Side::Right, "text")]
                .map(|(side, name)| VortexRelationalJoinColumn {
                    side,
                    column: ColumnRef::new(name).unwrap(),
                    output_column: name.into(),
                })
                .into(),
        }));
        let plan = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
            input,
            group_by: vec![ColumnRef::new("text").unwrap()],
            grouping_sets: None,
            measures: vec![VortexSimpleAggregateMeasure::new(
                "sum",
                Some(ColumnRef::new("other").unwrap()),
                "total".into(),
            )],
        }));
        let prepared = prepare_relational(
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap(),
        )
        .unwrap();
        let pool = prepared.session.shared_memory_pool();
        let observation = Observation::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let work = observation.finish();
        let certificate = &result.execution.native_io_certificate;
        assert!(certificate.is_certified() && !certificate.fallback_attempted);
        assert_eq!(
            certificate.join_work.direct_aggregate.aggregate_rows,
            u64::try_from(5 * rows).unwrap()
        );
        let mut actual = json_rows(&result);
        actual.sort_by_key(|row| row["text"].as_str().unwrap().to_owned());
        let per_group = u32::try_from(5 * rows / 8).unwrap();
        assert_eq!(
            actual,
            (0..8)
                .map(|i| {
                    let total = f64::from(per_group * (i + 1));
                    json!({"text": format!("region-{i}"), "total": total})
                })
                .collect::<Vec<_>>()
        );
        assert_eq!(work.join_dictionary_bindings, 1, "build rows {rows}");
        assert!(work.join_dictionary_borrowed_rows > u64::try_from(3 * rows).unwrap());
        drop((prepared, result));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}
