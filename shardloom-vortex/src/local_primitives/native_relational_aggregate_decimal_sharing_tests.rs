//! Compare compact exact totals to independent state and explicit coefficients.

use super::{track_a_merge_tests::collect_scalars, *};
use crate::resident_session::ResidentVortexSession;
use shardloom_core::decimal_output::{DecimalOutput, DecimalRounding};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::arrays::{BoolArray, DecimalArray, PrimitiveArray},
    buffer::Buffer,
};

fn decimal(function: Function, name: &str, output: DecimalOutput, filter: Option<&str>) -> Measure {
    let source = DecimalDType::new(10, 2);
    let distinct_fields = if function.is_distinct() {
        vec![
            (
                "group".into(),
                DType::Primitive(PType::U64, Nullability::NonNullable),
            ),
            (
                "value".into(),
                DType::Decimal(source, Nullability::Nullable),
            ),
        ]
        .into()
    } else {
        Arc::default()
    };
    Measure {
        function,
        column: Some(name.into()),
        secondary_column: None,
        quantile_level: None,
        separator: None,
        filter_column: filter.map(str::to_owned),
        selection: None,
        dtype: DType::Decimal(
            native_decimal_reduce::declared_dtype(output),
            Nullability::Nullable,
        ),
        input_ptype: None,
        decimal_source: Some(source),
        decimal_output: Some(output),
        distinct_fields,
    }
}

fn program(measures: Vec<Measure>) -> Program {
    let groups = ["g", "h"].map(|name| {
        (
            name.to_string(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
        )
    });
    let mut fields = groups.to_vec();
    fields.extend(
        measures
            .iter()
            .enumerate()
            .map(|(i, m)| (format!("m{i}"), m.dtype.clone())),
    );
    Program::new(Spec {
        fields,
        groups: groups.into(),
        group_names: vec!["g".into(), "h".into()].into(),
        measures,
    })
}

fn input() -> ArrayRef {
    let values = |v: [i128; 6]| {
        DecimalArray::try_new(
            Buffer::from(v.to_vec()),
            DecimalDType::new(10, 2),
            Validity::from_iter([true, true, true, true, true, false]),
        )
        .unwrap()
        .into_array()
    };
    StructArray::try_new(
        FieldNames::from(["g", "h", "d", "e", "keep"]),
        vec![
            PrimitiveArray::from_iter([1_i64, 1, 1, 1, 1, 2]).into_array(),
            PrimitiveArray::from_iter([1_i64, 2, 1, 2, 1, 1]).into_array(),
            values([125, -125, 125, -126, 155, 0]),
            values([100, 200, 300, 400, 500, 0]),
            BoolArray::from_iter([
                Some(true),
                Some(true),
                None,
                Some(false),
                Some(false),
                Some(true),
            ])
            .into_array(),
        ],
        6,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

#[test]
fn decimal_sharing_preserves_nonadjacent_filter_distinct_and_output_rules() {
    use DecimalRounding::{Exact, HalfAway, HalfEven};
    let hundredths = DecimalOutput::new(12, 2, Exact).unwrap();
    let even = DecimalOutput::new(12, 1, HalfEven).unwrap();
    let away = DecimalOutput::new(12, 1, HalfAway).unwrap();
    let binding = program(vec![
        decimal(Function::Avg, "d", even, Some("keep")),
        decimal(Function::Sum, "d", hundredths, None),
        decimal(Function::SumDistinct, "d", hundredths, None),
        decimal(Function::Sum, "d", hundredths, Some("keep")),
        decimal(Function::Avg, "d", away, Some("keep")),
        decimal(Function::Sum, "e", hundredths, None),
        decimal(Function::Avg, "d", even, None),
        decimal(Function::AvgDistinct, "d", away, None),
        decimal(Function::Avg, "e", hundredths, None),
    ]);
    assert_eq!(
        &**binding.slots.as_ref().unwrap(),
        &[0, 1, 2, 0, 0, 5, 1, 7, 5]
    );
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let data = input();
            let mut shared = binding.start(context.memory())?;
            let mut independent = Aggregate::new(&binding, context.memory())?;
            assert_eq!((shared.decimal_width, independent.decimal_width), (5, 9));
            independent.consume(&data, context, 2)?;
            shared.consume(&data, context, 2)?;
            let expected = [
                [12, -12],
                [405, -251],
                [280, -251],
                [125, -125],
                [13, -13],
                [900, 600],
                [14, -13],
                [14, -13],
                [300, 300],
            ];
            for (index, [a, b]) in expected.into_iter().enumerate() {
                let actual = collect_scalars(&shared, context, index + 2);
                assert_eq!(actual, collect_scalars(&independent, context, index + 2));
                let values: Vec<_> = actual
                    .iter()
                    .map(|s| {
                        s.as_decimal()
                            .decimal_value()
                            .map(|d| d.cast::<i128>().unwrap())
                    })
                    .collect();
                assert_eq!(values, [Some(a), Some(b), None], "measure {index}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn decimal_sharing_keeps_errors_local_to_each_output() {
    let wide = DecimalOutput::new(12, 2, DecimalRounding::Exact).unwrap();
    for strict in [
        DecimalOutput::new(12, 1, DecimalRounding::Exact).unwrap(),
        DecimalOutput::new(2, 2, DecimalRounding::HalfEven).unwrap(),
    ] {
        let binding = program(vec![
            decimal(Function::Sum, "d", wide, None),
            decimal(Function::Avg, "d", strict, None),
        ]);
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let data = input();
                let mut shared = binding.start(context.memory())?;
                let mut independent = Aggregate::new(&binding, context.memory())?;
                assert_eq!(shared.decimal_width, 1);
                let error = |agg: &mut Aggregate<'_>| -> Result<String> {
                    agg.consume(&data, context, 2)?;
                    Ok(agg
                        .finish(context, 1, &mut |_| panic!("unexpected output"))
                        .unwrap_err()
                        .to_string())
                };
                assert_eq!(error(&mut shared)?, error(&mut independent)?);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn decimal_sharing_requires_equal_source_precision_and_scale() {
    let out = DecimalOutput::new(12, 2, DecimalRounding::HalfEven).unwrap();
    let mut measures: Vec<_> = [Function::Sum, Function::Avg, Function::Sum]
        .into_iter()
        .map(|function| decimal(function, "d", out, None))
        .collect();
    measures[1].decimal_source = Some(DecimalDType::new(10, 3));
    measures[2].decimal_source = Some(DecimalDType::new(11, 2));
    assert!(compute_canonical_slots(&measures).is_none());
}
