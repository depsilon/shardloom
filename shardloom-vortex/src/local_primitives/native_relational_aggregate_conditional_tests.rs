use super::super::{Spec, compact_tests::measure};
use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::optimizer::ArrayOptimizer as _;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{ConstantArray, PrimitiveArray, Struct, StructArray, struct_::StructArrayExt as _},
    dtype::FieldNames,
    scalar::Scalar,
    validity::Validity,
};

fn column(name: &str) -> Expression {
    Expression::new(
        DType::Primitive(PType::I64, Nullability::Nullable),
        Kind::Column(name.into()),
    )
}

fn conditional(op: ComparisonOp, cut: i64, other: i64) -> Expression {
    let literal = |n| {
        Expression::new(
            DType::Primitive(PType::I64, Nullability::NonNullable),
            Kind::Literal(Scalar::from(n)),
        )
    };
    let test = Expression::new(
        DType::Bool(Nullability::Nullable),
        Kind::Compare(Box::new(column("day")), op, Box::new(literal(cut))),
    );
    Expression::new(
        column("amount").dtype,
        Kind::Conditional(
            Box::new(test),
            Box::new(column("amount")),
            Box::new(literal(other)),
        ),
    )
}

fn program() -> Program {
    let groups = vec![("zone".into(), column("zone").dtype)];
    let mut fields = groups.clone();
    let mut measures = Vec::new();
    for (name, function, input) in [
        ("hits", Function::Count, None),
        ("back", Function::Sum, Some("after")),
        ("front", Function::Avg, Some("before")),
        ("again", Function::Sum, Some("before")),
    ] {
        let mut m = measure(function, input);
        if input.is_some() {
            m.input_ptype = Some(PType::I64);
        }
        fields.push((name.to_owned(), m.dtype.clone()));
        measures.push(m);
    }
    Program::new(Spec {
        fields,
        groups: groups.into(),
        group_names: vec!["zone".into()].into(),
        measures,
    })
}

fn projection(op: ComparisonOp) -> (Vec<(String, DType)>, Vec<Expression>) {
    let exprs = vec![
        conditional(ComparisonOp::Lt, 5, 7),
        column("zone"),
        conditional(op, 5, -11),
    ];
    (
        ["before", "zone", "after"]
            .into_iter()
            .zip(&exprs)
            .map(|(name, e)| (name.to_string(), e.dtype.clone()))
            .collect(),
        exprs,
    )
}

fn input(n: usize, groups: usize, encoded: bool) -> ArrayRef {
    let key = PrimitiveArray::from_option_iter(
        (0..n).map(|i| (!i.is_multiple_of(13)).then(|| i64::try_from(i % groups).unwrap() - 8)),
    );
    let days = PrimitiveArray::from_option_iter(
        (0..n).map(|i| (!i.is_multiple_of(7)).then(|| i64::try_from(i % 12).unwrap())),
    );
    let amount = if encoded {
        ConstantArray::new(Scalar::null(column("amount").dtype), n).into_array()
    } else {
        PrimitiveArray::from_option_iter((0..n).map(|i| match i % 8 {
            0 => None,
            1 => Some(i64::MIN),
            2 => Some(i64::MAX),
            _ => Some(i64::try_from(i).unwrap() - 155),
        }))
        .into_array()
    };
    StructArray::new(
        FieldNames::from(["zone", "day", "amount"]),
        vec![key.into_array(), days.into_array(), amount],
        n,
        Validity::NonNullable,
    )
    .into_array()
}

fn project(
    expressions: &[Expression],
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let fields = expressions
        .iter()
        .map(|e| e.evaluate(input, context))
        .collect::<Result<Vec<_>>>()?;
    Ok(StructArray::new(
        FieldNames::from(["before", "zone", "after"]),
        fields,
        input.len(),
        Validity::NonNullable,
    )
    .into_array())
}

fn collect(aggregate: &Aggregate<'_>, context: &NativeExecutionContext<'_>) -> Result<Vec<Scalar>> {
    let mut values = Vec::new();
    let mut execution = context.native_session().create_execution_ctx();
    aggregate.finish(context, 17, &mut |batch| {
        let fields = batch.as_opt::<Struct>().unwrap();
        for row in 0..batch.len() {
            for index in 0..aggregate.spec.fields.len() {
                values.push(
                    fields
                        .unmasked_field(index)
                        .execute_scalar(row, &mut execution)
                        .map_err(crate::local_primitives::vortex_error)?,
                );
            }
        }
        Ok(())
    })?;
    Ok(values)
}

#[test]
fn condition_words_keep_null_else_order_and_repeated_measures_across_domains() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let plan = program();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for op in [ComparisonOp::Lt, ComparisonOp::GtEq] {
                let (fields, exprs) = projection(op);
                let rule = Conditional::bind(&plan, &fields, &exprs).unwrap();
                let mut actual = plan.start(ctx.memory())?;
                let mut reference = plan.start(ctx.memory())?;
                for (n, groups, encoded, direct) in [
                    (2077, 11, false, true),
                    (801, 20, false, true),
                    (13, 2, false, false),
                    (2048, 7, true, true),
                    (1111, 8, false, true),
                    (1811, 401, false, false),
                    (1901, 2, false, false),
                ] {
                    let array = input(n + 5, groups, encoded);
                    let slice = array.slice(5..n + 5).unwrap();
                    // The logical slice and the optimized record must
                    // agree without losing their offset validity.
                    if n == 2077 {
                        let values = project(&exprs, &slice, ctx)?;
                        reference.consume(&values, ctx, 37)?;
                        let mut projected = false;
                        rule.consume(&mut actual, &exprs, &slice, ctx, 37, || {
                            projected = true;
                            Ok(values)
                        })?;
                        assert!(!projected);
                    }
                    let page = slice.optimize_ctx(ctx.native_session()).unwrap();
                    let values = project(&exprs, &page, ctx)?;
                    reference.consume(&values, ctx, 37)?;
                    let mut projected = false;
                    rule.consume(&mut actual, &exprs, &page, ctx, 37, || {
                        projected = true;
                        Ok(values)
                    })?;
                    assert_eq!(projected, !direct, "{n} rows, {groups} groups");
                    assert_eq!(collect(&actual, ctx)?, collect(&reference, ctx)?);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn grouped_case_retains_checked_zigzag_and_declines_patches_or_denied_headroom() {
    use vortex::encodings::{fastlanes::BitPackedData, zigzag::ZigZag};

    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let plan = program();
    let (fields, exprs) = projection(ComparisonOp::GtEq);
    let rule = Conditional::bind(&plan, &fields, &exprs).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut execution = ctx.native_session().create_execution_ctx();
            for patched in [false, true] {
                let base = input(4096, 6, false);
                let fields = base.as_opt::<Struct>().unwrap();
                let raw = PrimitiveArray::from_option_iter((0..4096_u64).map(|i| {
                    (i % 23 != 10).then_some(if patched && i == 4047 { 1024 } else { i % 29 })
                }))
                .into_array();
                let packed = BitPackedData::encode(&raw, 5, &mut execution)
                    .unwrap()
                    .into_array();
                let signed = ZigZag::try_new(packed).unwrap().into_array();
                let visible = signed.slice(11..4082).unwrap();
                assert_eq!(
                    native_payload::carried_key_extent(&visible)?,
                    (!patched).then_some(4096)
                );
                let array = StructArray::new(
                    FieldNames::from(["zone", "day", "amount"]),
                    vec![
                        fields.unmasked_field(0).clone(),
                        fields.unmasked_field(1).clone(),
                        signed,
                    ],
                    4096,
                    Validity::NonNullable,
                )
                .into_array()
                .slice(11..4082)
                .unwrap();
                let values = project(&exprs, &array, ctx)?;
                let mut reference = plan.start(ctx.memory())?;
                reference.consume(&values, ctx, 91)?;
                let mut actual = plan.start(ctx.memory())?;
                let mut projected = false;
                rule.consume(&mut actual, &exprs, &array, ctx, 91, || {
                    projected = true;
                    Ok(values)
                })?;
                assert_eq!(projected, patched);
                assert_eq!(collect(&actual, ctx)?, collect(&reference, ctx)?);
                if !patched {
                    let snapshot = ctx.memory().snapshot();
                    let pressure = ctx
                        .memory()
                        .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 4096)?;
                    assert!(!resident_value(rule.value.as_deref(), &array, ctx));
                    drop(pressure);
                    assert!(resident_value(rule.value.as_deref(), &array, ctx));
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn grouped_case_dictionary_checks_visible_codes_only_and_keeps_lazy_values() {
    use vortex::{array::arrays::DictArray, encodings::fastlanes::BitPackedData};

    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let plan = program();
    let (fields, exprs) = projection(ComparisonOp::GtEq);
    let rule = Conditional::bind(&plan, &fields, &exprs).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut execution = ctx.native_session().create_execution_ctx();
            let base = input(5000, 9, false);
            let fields = base.as_opt::<Struct>().unwrap();
            let codes = PrimitiveArray::from_option_iter((0..5000_u16).map(|i| match i {
                0 | 4700 => Some(3),
                2004 => None,
                _ => Some(i % 3),
            }))
            .into_array();
            let packed = BitPackedData::encode(&codes, 2, &mut execution)
                .unwrap()
                .into_array();
            let values = PrimitiveArray::from_iter([6_i64, -1, 3]).into_array();
            for storage in [codes, packed] {
                let dict = DictArray::try_new(storage, values.clone())
                    .unwrap()
                    .into_array();
                // Out-of-window codes must stay outside the predicate
                // owner's evaluation, even when both boundaries are shifted.
                let record = |day, amount| {
                    StructArray::new(
                        FieldNames::from(["zone", "day", "amount"]),
                        vec![fields.unmasked_field(0).clone(), day, amount],
                        5000,
                        Validity::NonNullable,
                    )
                    .into_array()
                    .slice(11..4604)
                    .unwrap()
                };
                let input = record(dict.clone(), fields.unmasked_field(2).clone());
                let mut actual = plan.start(ctx.memory())?;
                let mut reference = plan.start(ctx.memory())?;
                reference.consume(&project(&exprs, &input, ctx)?, ctx, 111)?;
                rule.consume(&mut actual, &exprs, &input, ctx, 111, || {
                    panic!("expected direct totals")
                })?;
                assert_eq!(collect(&actual, ctx)?, collect(&reference, ctx)?);
                let optional = record(fields.unmasked_field(1).clone(), dict);
                assert!(!resident_value(rule.value.as_deref(), &optional, ctx));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn column_reuse_mixed_conditions_and_lazy_cast_do_not_cross_the_binding() {
    let plan = program();
    let (fields, mut exprs) = projection(ComparisonOp::Gt);
    assert!(Conditional::bind(&plan, &fields, &exprs).is_none());
    exprs[2] = conditional(ComparisonOp::GtEq, 6, 0);
    assert!(Conditional::bind(&plan, &fields, &exprs).is_none());
    exprs[2] = conditional(ComparisonOp::GtEq, 5, 0);
    exprs[2].reuse_output = Some(0);
    assert!(Conditional::bind(&plan, &fields, &exprs).is_none());
    exprs[2].reuse_output = None;
    let Kind::Conditional(_, yes, _) = &mut exprs[2].kind else {
        unreachable!()
    };
    yes.kind = Kind::Cast {
        input: Box::new(column("amount")),
        tolerant: false,
        temporal: None,
    };
    assert!(Conditional::bind(&plan, &fields, &exprs).is_none());
}

#[test]
fn conditional_state_checks_count_overflow_before_later_updates_and_refunds_on_cancel() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let plan = program();
    let (fields, exprs) = projection(ComparisonOp::GtEq);
    let rule = Conditional::bind(&plan, &fields, &exprs).unwrap();
    let page = input(2053, 3, false);
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let mut actual = plan.start(ctx.memory())?;
        actual.specialize = false;
        rule.consume(&mut actual, &exprs, &page, ctx, 59, || {
            panic!("direct page")
        })?;
        let prior = actual.states.values[1].count;
        actual.states.values[0].count = u64::MAX;
        let e = rule
            .consume(&mut actual, &exprs, &page, ctx, 59, || {
                panic!("direct page")
            })
            .unwrap_err();
        assert!(e.to_string().contains("overflow"), "{e}");
        assert_eq!(actual.states.values[1].count, prior);
        drop(actual);
        let mut next = plan.start(ctx.memory())?;
        token.cancel();
        let err = rule.consume(&mut next, &exprs, &page, ctx, 59, || panic!("cancelled"));
        assert!(matches!(
            err,
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        assert_eq!(next.partial_group_count(), 0);
        Ok(())
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
