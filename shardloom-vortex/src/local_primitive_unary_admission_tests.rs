//! File preparation must agree on the same schema under the same grant.
use super::*;

fn wide_input(width: usize) -> (ArrayRef, Vec<String>) {
    let names = (0..width).map(|i| format!("value_{i}")).collect::<Vec<_>>();
    let input = StructArray::new(
        names.iter().map(String::as_str).collect::<FieldNames>(),
        (0..width).map(|i| {
            PrimitiveArray::from_iter((0..5u64).map(|row| row * 1000 + i as u64)).into_array()
        }),
        5,
        Validity::NonNullable,
    )
    .into_array();
    (input, names)
}

fn assert_tail(output: &OwnedVortexResultBatch, names: &[String]) {
    assert_tail_values(&json_rows(output), names);
}

fn assert_tail_values(rows: &[serde_json::Value], names: &[String]) {
    assert_eq!(rows.len(), 2);
    for (row, values) in rows.iter().enumerate() {
        assert_eq!(values.as_object().unwrap().len(), names.len());
        for (i, name) in names.iter().enumerate() {
            assert_eq!(values[name.as_str()], (row + 3) * 1000 + i);
        }
    }
}

#[test]
fn optional_reuse_preserves_unsupported_shapes_and_propagates_errors() {
    use vortex::array::{arrays::BoolArray, dtype::StructFields};

    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory();
    let initial = memory.snapshot().reserved_bytes;
    let mut request = VortexQueryPrimitiveRequest::for_relational_input(
        VortexQueryPrimitiveKind::TailRows,
        ProjectionRequest::All,
    );
    request.source_order_limit = Some(2);
    let overlong = "x".repeat(257);
    for (name, field) in [
        (overlong.as_str(), DType::Bool(Nullability::NonNullable)),
        (
            "nested",
            DType::List(DType::Null.into(), Nullability::Nullable),
        ),
    ] {
        let dtype = DType::Struct(
            StructFields::from_iter([(name, field)]),
            Nullability::NonNullable,
        );
        let metadata = memory
            .reserve(memory::request_bytes(&request).unwrap())
            .unwrap();
        let bound = BoundUnary::bind(
            &request,
            &dtype,
            runtime::scan_plan::Input::File,
            memory.into(),
            metadata,
            true,
        )
        .unwrap();
        assert!(bound.is_none());
        drop(bound);
        assert!(
            BoundUnary::for_relation(&request, &dtype, memory)
                .err()
                .unwrap()
                .to_string()
                .contains("composed unary state does not admit")
        );
        assert_eq!(memory.snapshot().reserved_bytes, initial);
    }
    let cancel = CancellationToken::default();
    cancel.cancel();
    let (input, _) = wide_input(129);
    let err = BoundUnary::for_relation(&request, input.dtype(), (memory, &cancel))
        .err()
        .unwrap();
    assert!(err.to_string().contains("cancel"));
    assert_eq!(memory.snapshot().reserved_bytes, initial);

    let input = StructArray::new(
        FieldNames::from([KEY, VALUE]),
        [
            PrimitiveArray::from_iter([1u64, 2]).into_array(),
            BoolArray::from_iter([true, false]).into_array(),
        ],
        2,
        Validity::NonNullable,
    )
    .into_array();
    let fixture = Fixture::from_array(input, 2);
    let mut request =
        VortexQueryPrimitiveRequest::sample_rows(fixture.uri(), projection(&[KEY]), None, 1, 7);
    request.sample_weight_column = Some(ColumnRef::new(VALUE).unwrap());
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4).unwrap();
    let error = prepare_unary_for_optional_reuse(&request, policy)
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("sampling weights require"),
        "{error}"
    );
}

#[test]
fn repeated_keys_reuse_an_ordinal_but_output_names_must_be_unique() {
    let (input, _) = wide_input(3);
    let memory = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let mut request = VortexQueryPrimitiveRequest::for_relational_input(
        VortexQueryPrimitiveKind::DropDuplicateRows,
        projection(&["value_1", "value_1", "value_0"]),
    );
    request.deduplicate_key_projection =
        Some(projection(&["value_2", "value_0", "value_1", "value_2"]));
    let before = memory.memory().snapshot().reserved_bytes;
    let error = BoundUnary::for_relation(&request, input.dtype(), memory.memory())
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("field names must be nonempty and distinct"),
        "{error}"
    );
    assert_eq!(memory.memory().snapshot().reserved_bytes, before);

    request.projection = projection(&["value_1", "value_0"]);
    let bound = BoundUnary::for_relation(&request, input.dtype(), memory.memory()).unwrap();
    assert_eq!(bound.columns, ["value_1", "value_0", "value_2"]);
    assert_eq!(bound.output_indices, [0, 1]);
    assert_eq!(bound.dedup_indices.unwrap(), [2, 1, 0, 2]);
}

#[test]
fn wide_unary_relation_preserves_fields_order_rows_and_credits() {
    let (input, names) = wide_input(129);
    let mut request = VortexQueryPrimitiveRequest::for_relational_input(
        VortexQueryPrimitiveKind::TailRows,
        ProjectionRequest::All,
    );
    request.source_order_limit = Some(2);
    for batch_rows in [1, 3, 5] {
        let (rows, usage) = bound_tests::consume(&request, &input, Some(5), batch_rows).unwrap();
        assert_eq!(usage.items, 2);
        assert!(!usage.all_input_retained);
        assert_tail_values(&rows, &names);
    }
}

#[test]
fn hidden_duplicate_key_crosses_the_old_width_limit_without_changing_output() {
    let (input, names) = wide_input(129);
    let fixture = Fixture::from_array(input.clone(), 2);
    let visible = names[..128].iter().map(String::as_str).collect::<Vec<_>>();
    let request = VortexQueryPrimitiveRequest::drop_duplicate_rows(
        fixture.uri(),
        projection(&visible),
        projection(&["value_128", "value_0"]),
    );
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4).unwrap();
    let prepared = prepare_unary_for_optional_reuse(&request, policy)
        .unwrap()
        .unwrap();
    let result = prepared.execute_owned().unwrap();
    let rows = json_rows(&result.result);
    assert_eq!(rows.len(), 5);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row.as_object().unwrap().len(), visible.len());
        assert!(row.get("value_128").is_none());
        for (i, name) in visible.iter().enumerate() {
            assert_eq!(row[*name], index * 1000 + i);
        }
    }
    let mut composed = request;
    composed.source_uri = None;
    let (relation, _) = bound_tests::consume(&composed, &input, Some(5), 3).unwrap();
    assert_eq!(relation, rows);
}

#[test]
fn wide_unary_checks_the_schema_grant_before_expanding_names() {
    let (input, _) = wide_input(129);
    let mut request = VortexQueryPrimitiveRequest::for_relational_input(
        VortexQueryPrimitiveKind::TailRows,
        ProjectionRequest::All,
    );
    request.source_order_limit = Some(2);
    let scope = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = scope.memory();
    let initial = memory.snapshot();
    let pressure = memory
        .reserve(
            initial.limit_bytes
                - initial.reserved_bytes
                - memory::request_bytes(&request).unwrap()
                - 65536,
        )
        .unwrap();
    #[cfg(debug_assertions)]
    let observation = runtime::native_relational_observation::Session::start();
    let result = BoundUnary::for_relation(&request, input.dtype(), memory);
    assert!(result.is_err());
    assert!(memory.snapshot().denied_reservations > initial.denied_reservations);
    #[cfg(debug_assertions)]
    assert_eq!(observation.finish().row_export_scan_plans, 0);
    drop(pressure);
    assert_eq!(memory.snapshot().reserved_bytes, initial.reserved_bytes);
    drop(BoundUnary::for_relation(&request, input.dtype(), memory).unwrap());
    assert_eq!(memory.snapshot().reserved_bytes, initial.reserved_bytes);
}

#[test]
fn wide_unary_file_uses_the_same_bound_operation_with_and_without_reuse() {
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4).unwrap();
    let (input, names) = wide_input(129);
    let fixture = Fixture::from_array(input, 2);
    let columns = names.iter().map(String::as_str).collect::<Vec<_>>();
    for projection in [ProjectionRequest::All, projection(&columns)] {
        let request = VortexQueryPrimitiveRequest::tail_rows(fixture.uri(), projection, 2);
        let explicit = prepare(&request).execute_owned().unwrap();
        assert_tail(&explicit.result, &names);

        let retained = prepare_unary_for_optional_reuse(&request, policy)
            .unwrap()
            .expect("a wide source accepted by mandatory preparation must remain reusable");
        for _ in 0..2 {
            let output = retained.execute_owned().unwrap();
            assert_tail(&output.result, &names);
            assert!(output.execution.native_io_certificate.is_certified());
            assert_eq!(output.execution.runtime.prepared_source_opens, 1);
        }
        let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
        #[cfg(debug_assertions)]
        let observation = runtime::native_relational_observation::Session::start();
        let owned = runtime::execution::execute_in_session(
            &request,
            policy,
            &session,
            &CancellationToken::default(),
        )
        .unwrap();
        let immediate =
            runtime::execute_vortex_local_primitive_with_policy(&request, policy).unwrap();
        for report in [&owned, &immediate] {
            assert_eq!(report.rows_selected, Some(2));
            assert_eq!(report.projected_columns, names);
            assert_eq!(
                report.result_summary,
                explicit.execution.report.result_summary
            );
            assert!(!report.has_errors());
        }
        #[cfg(debug_assertions)]
        {
            let work = observation.finish();
            assert_eq!(work.row_export_scan_plans, 2);
            assert_eq!(work.file_view_checkouts, 2);
        }
    }
}
