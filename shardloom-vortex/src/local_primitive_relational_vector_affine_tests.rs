//! Per-row affine conversion through the same bound native vector functions.

use super::*;

fn roundtrip() -> Input {
    call(
        "vector_dequantize_int8",
        vec![call("vector_quantize_int8", vec![col("v")])],
    )
}

#[test]
fn native_vector_affine_masked_components_overlapping_spans_and_lifetime() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let values = PrimitiveArray::from_option_iter([
        Some(7.0f64),
        Some(7.0),
        Some(-7.0),
        Some(-7.0),
        Some(0.0),
        None,
        Some(f64::INFINITY),
    ])
    .into_array();
    let child = DictArray::try_new(
        PrimitiveArray::from_iter([0u8, 1, 2, 3, 4, 5, 6]).into_array(),
        values,
    )
    .unwrap()
    .into_array();
    let values = list(
        child,
        &[
            (0, 2),
            (2, 2),
            (1, 2),
            (4, 1),
            (5, 1),
            (6, 1),
            (2, 0),
            (0, 2),
        ],
        Validity::from_iter([true, true, true, true, true, false, true, true]),
    );
    let result = evaluate(&session, &roundtrip(), &batch(&[("v", values)], 8)).unwrap();
    let rows = list_numbers(&result);
    assert_eq!(rows[0], rows[7]);
    for (row, expected) in rows
        .iter()
        .zip([&[7., 7.][..], &[-7., -7.], &[7., -7.], &[0.]])
    {
        let actual = row.as_ref().unwrap();
        assert_eq!(actual.len(), expected.len());
        for (value, expected) in actual.iter().zip(expected) {
            assert!((value.unwrap() - expected).abs() <= 7. / 127.);
        }
    }
    assert_eq!(&rows[4..7], &[None, None, Some(vec![])]);
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_vector_affine_refuses_bad_scale_loss_and_denied_reservations() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for value in [1e-90f64, 1e90, f64::NAN, f64::NEG_INFINITY] {
        let child = PrimitiveArray::from_iter([0., 1., value]).into_array();
        let input = batch(
            &[("v", list(child, &[(0, 2), (2, 1)], Validity::NonNullable))],
            2,
        );
        let error = evaluate(&session, &roundtrip(), &input).unwrap_err();
        assert!(error.to_string().contains("affine"), "{error}");
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    let session = ResidentVortexSession::new(128 << 10, 1).unwrap();
    let memory = session.memory().clone();
    let child = PrimitiveArray::from_iter([0.0f32, 1.]).into_array();
    let input = batch(
        &[(
            "v",
            list(child, &vec![(0, 2); 16384], Validity::NonNullable),
        )],
        16384,
    );
    let err = evaluate(&session, &roundtrip(), &input).unwrap_err();
    assert!(err.to_string().contains("memory"), "{err}");
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
