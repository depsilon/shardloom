use super::*;

#[path = "native_relational_predicate_segments_tests.rs"]
mod segment_tests;
use crate::{local_primitives::result_batch::Value, resident_session::ResidentVortexSession};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    VortexSessionDefault as _,
    array::{
        IntoArray as _, VortexSessionExecute as _,
        arrays::{BoolArray, ChunkedArray, ConstantArray, DictArray, PrimitiveArray, StructArray},
        dtype::{FieldNames, Nullability},
        scalar::Scalar,
        validity::Validity,
    },
};

fn col(name: &str, nullable: bool) -> Expression {
    Expression::new(
        DType::Primitive(
            PType::I64,
            if nullable {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        ),
        Kind::Column(name.into()),
    )
}

fn lit(value: i64) -> Expression {
    let scalar = Scalar::from(value);
    Expression::new(scalar.dtype().clone(), Kind::Literal(scalar))
}

fn comparison(left: Expression, op: ComparisonOp, right: Expression) -> Expression {
    Expression::new(
        DType::Bool(if left.dtype.is_nullable() || right.dtype.is_nullable() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        }),
        Kind::Compare(Box::new(left), op, Box::new(right)),
    )
}

fn cmp(name: &str, op: ComparisonOp, value: i64, nullable: bool, reversed: bool) -> Expression {
    if reversed {
        comparison(lit(value), op, col(name, nullable))
    } else {
        comparison(col(name, nullable), op, lit(value))
    }
}

fn binary(left: Expression, op: BinaryOp, right: Expression) -> Expression {
    Expression::new(
        DType::Bool(if left.dtype.is_nullable() || right.dtype.is_nullable() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        }),
        Kind::Binary(Box::new(left), op, Box::new(right)),
    )
}

fn not(child: Expression) -> Expression {
    Expression::new(
        child.dtype.clone(),
        Kind::Unary(UnaryOp::Not, Box::new(child)),
    )
}

fn batch(columns: &[(&str, ArrayRef)]) -> ArrayRef {
    StructArray::try_new(
        columns
            .iter()
            .map(|(name, _)| *name)
            .collect::<FieldNames>(),
        columns.iter().map(|(_, array)| array.clone()),
        columns[0].1.len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn check(
    expression: &Expression,
    input: &ArrayRef,
    expected: &[Option<bool>],
    session: &ResidentVortexSession,
) {
    assert!(Recipe::compile(expression).is_some());
    let mask = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            Recipe::compile(expression)
                .unwrap()
                .evaluate_mask(input, context)
        })
        .unwrap();
    assert_eq!(mask.len(), expected.len());
    assert_eq!(
        mask.iter().collect::<Vec<_>>(),
        expected
            .iter()
            .map(|value| *value == Some(true))
            .collect::<Vec<_>>()
    );
    drop(mask);
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            expression.evaluate(input, context)
        })
        .unwrap();
    assert_eq!(output.dtype(), &expression.dtype);
    assert_eq!(output.len(), expected.len());
    let mut execution = vortex::session::VortexSession::default().create_execution_ctx();
    let values = output.execute::<BoolArray>(&mut execution).unwrap();
    let valid = values
        .validity()
        .unwrap()
        .execute_mask(values.len(), &mut execution)
        .unwrap();
    for (row, expected) in expected.iter().enumerate() {
        assert_eq!(
            valid
                .value(row)
                .then(|| values.bit_buffer_view().value(row)),
            *expected,
            "row {row}"
        );
    }
}

fn and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

fn decimal_column(dtype: DecimalDType) -> Expression {
    Expression::new(
        DType::Decimal(dtype, Nullability::Nullable),
        Kind::Column("d".into()),
    )
}

fn decimal_literal(value: i128, scale: i8) -> Expression {
    let scalar = Scalar::decimal(
        vortex::array::scalar::DecimalValue::I128(value),
        DecimalDType::new(38, scale),
        Nullability::NonNullable,
    );
    Expression::new(scalar.dtype().clone(), Kind::Literal(scalar))
}

#[test]
fn separately_evaluated_boolean_words_preserve_nulls_and_unaligned_views() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let domain = [Some(false), Some(true), None];
    for len in [0, 1, 7, 63, 64, 65, 257, 2049] {
        let sliced = |step: usize, offset: usize| {
            BoolArray::from_iter((0..len + offset).map(|i| domain[i / step % 3]))
                .into_array()
                .slice(offset..len + offset)
                .unwrap()
        };
        let a = sliced(3, 5);
        let b = sliced(1, 2);
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let left = keys(&a, ctx)?;
                let right = keys(&b, ctx)?;
                let dtype = DType::Bool(Nullability::Nullable);
                assert!(combine(&left, BinaryOp::Add, &right, &dtype, ctx)?.is_none());
                if len >= 9 {
                    // The same missing values would be illegal for a required output.
                    let error = combine(
                        &left,
                        BinaryOp::And,
                        &right,
                        &DType::Bool(Nullability::NonNullable),
                        ctx,
                    )
                    .unwrap_err();
                    assert!(
                        error
                            .to_string()
                            .contains("null in a nonnullable output column")
                    );
                }
                for op in [BinaryOp::And, BinaryOp::Or] {
                    let result = combine(&left, op, &right, &dtype, ctx)?.unwrap();
                    assert_eq!(result.dtype(), &dtype);
                    let mut execution = ctx.native_session().create_execution_ctx();
                    let values = result.execute::<BoolArray>(&mut execution).unwrap();
                    let validity = values
                        .validity()
                        .unwrap()
                        .execute_mask(len, &mut execution)
                        .unwrap();
                    for i in 0..len {
                        let x = domain[(i + 5) / 3 % 3];
                        let y = domain[(i + 2) % 3];
                        let expect = if op == BinaryOp::And {
                            and(x, y)
                        } else {
                            or(x, y)
                        };
                        assert_eq!(
                            validity.value(i).then(|| values.bit_buffer_view().value(i)),
                            expect
                        );
                    }
                }
                Ok(())
            })
            .unwrap();
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn independent_decimal_filters_observe_both_children_in_order() {
    use crate::native_provider_memory::decimal;
    use vortex::buffer::Buffer;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DecimalDType::new(2, 0);
    let cmp = |name: &str, op| {
        comparison(
            Expression::new(
                DType::Decimal(dtype, Nullability::Nullable),
                Kind::Column(name.into()),
            ),
            op,
            lit(0),
        )
    };
    let raw = |values: Vec<i128>| decimal::fixture(Buffer::from(values), dtype, Validity::AllValid);
    for op in [BinaryOp::And, BinaryOp::Or] {
        let expr = binary(
            cmp("first", ComparisonOp::Gt),
            op,
            cmp("second", ComparisonOp::Lt),
        );
        // The root cannot inspect words of two different fallible columns
        // together. A decisive left child must not hide a later error.
        assert!(Recipe::compile(&expr).is_none());
        let left = if op == BinaryOp::And { -1_i128 } else { 1 };
        let mut invalid_tail = vec![left; 129];
        invalid_tail[128] = 100;
        let bad = batch(&[
            ("first", raw(vec![left; 129])),
            ("second", raw(invalid_tail)),
        ]);
        let error = session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                expr.filter_mask(&bad, ctx)
            })
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("decimal key exceeds its declared precision")
        );
        let good = batch(&[
            ("first", raw(vec![left; 129])),
            ("second", raw(vec![left; 129])),
        ]);
        let result = session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                expr.filter_mask(&good, ctx)
            })
            .unwrap();
        assert_eq!(
            result.iter().collect::<Vec<_>>(),
            vec![op == BinaryOp::Or; 129]
        );
    }
}

#[test]
fn decimal_blocks_match_exact_order_on_sliced_nullable_words_and_reversed_bounds() {
    use vortex::array::arrays::DecimalArray;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DecimalDType::new(15, 2);
    let domain = [
        Some(-101_i64),
        Some(-100),
        Some(-99),
        None,
        Some(0),
        Some(5),
        Some(6),
        Some(7),
        Some(8),
    ];
    for rows in [0, 1, 63, 64, 65, 131] {
        let source: Vec<_> = domain.into_iter().cycle().take(rows + 3).collect();
        let input = batch(&[(
            "d",
            DecimalArray::from_option_iter(source.iter().copied(), dtype).into_array(),
        )])
        .slice(3..rows + 3)
        .unwrap();
        for op in [
            ComparisonOp::Eq,
            ComparisonOp::NotEq,
            ComparisonOp::Lt,
            ComparisonOp::LtEq,
            ComparisonOp::Gt,
            ComparisonOp::GtEq,
        ] {
            let predicate = comparison(decimal_literal(-1000, 3), op, decimal_column(dtype));
            let expected: Vec<_> = source[3..]
                .iter()
                .map(|v| v.map(|v| op_matches((-100_i64).cmp(&v), op)))
                .collect();
            check(&predicate, &input, &expected, &session);
        }
        let predicate = binary(
            comparison(decimal_column(dtype), ComparisonOp::GtEq, lit(-1)),
            BinaryOp::And,
            comparison(
                decimal_column(dtype),
                ComparisonOp::LtEq,
                decimal_literal(70, 3),
            ),
        );
        let expected: Vec<_> = source[3..]
            .iter()
            .map(|v| v.map(|v| (-100..=7).contains(&v)))
            .collect();
        check(&predicate, &input, &expected, &session);
    }
}

#[test]
fn decimal_blocks_validate_only_live_values_and_keep_full_precision() {
    use vortex::buffer::Buffer;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DecimalDType::new(38, 2);
    let bound = 10_i128.pow(38) - 1;
    let predicate = comparison(
        decimal_column(dtype),
        ComparisonOp::Eq,
        decimal_literal(bound, 2),
    );
    let recipe = Recipe::compile(&predicate).unwrap();
    let input = |visible| {
        batch(&[(
            "d",
            crate::native_provider_memory::decimal::fixture(
                Buffer::from(vec![bound - 1, bound, i128::MAX, i128::MIN]),
                dtype,
                Validity::from_iter([true, true, visible, false]),
            ),
        )])
    };
    check(
        &predicate,
        &input(false),
        &[Some(false), Some(true), None, None],
        &session,
    );
    let error = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            recipe.evaluate_mask(&input(true), context)
        })
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("decimal key exceeds its declared precision")
    );
}

#[test]
fn decimal_blocks_leave_rounding_overflow_and_other_fallible_columns_to_ordered_evaluation() {
    let dtype = DecimalDType::new(15, 2);
    let cmp = |literal| comparison(decimal_column(dtype), ComparisonOp::Lt, literal);
    for literal in [decimal_literal(501, 3), decimal_literal(10_i128.pow(37), 0)] {
        assert!(Recipe::compile(&cmp(literal)).is_none());
    }
    let other = Expression::new(
        DType::Decimal(dtype, Nullability::Nullable),
        Kind::Column("other".into()),
    );
    assert!(
        Recipe::compile(&binary(
            cmp(lit(0)),
            BinaryOp::Or,
            comparison(other, ComparisonOp::Eq, lit(0))
        ))
        .is_none()
    );
}

#[test]
fn pure_predicate_blocks_preserve_nullable_truth_tables_slices_and_tails() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    for rows in [0, 1, 9, 63, 64, 65, 2047, 2048, 2049] {
        let domain = [Some(-1_i64), Some(1), None];
        let a: Vec<_> = (0..rows + 3).map(|row| domain[(row / 3) % 3]).collect();
        let b: Vec<_> = (0..rows + 3).map(|row| domain[row % 3]).collect();
        let input = batch(&[
            (
                "a",
                PrimitiveArray::from_option_iter(a.iter().copied()).into_array(),
            ),
            (
                "b",
                PrimitiveArray::from_option_iter(b.iter().copied()).into_array(),
            ),
        ])
        .slice(3..rows + 3)
        .unwrap();
        for op in [BinaryOp::And, BinaryOp::Or] {
            for negate in [false, true] {
                let expr = binary(
                    cmp("a", ComparisonOp::Gt, 0, true, false),
                    op,
                    cmp("b", ComparisonOp::Gt, 0, true, false),
                );
                let expr = if negate { not(expr) } else { expr };
                let expected: Vec<_> = (3..rows + 3)
                    .map(|row| {
                        let a = a[row].map(|x| x > 0);
                        let b = b[row].map(|x| x > 0);
                        let result = if op == BinaryOp::And {
                            and(a, b)
                        } else {
                            or(a, b)
                        };
                        if negate { result.map(|x| !x) } else { result }
                    })
                    .collect();
                check(&expr, &input, &expected, &session);
            }
        }
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn pure_predicate_blocks_compare_i64_edges_in_both_operand_orders() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let values = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
    for nullable in [false, true] {
        let mut optional: Vec<_> = values.into_iter().map(Some).collect();
        let array = if nullable {
            optional.push(None);
            PrimitiveArray::from_option_iter(optional.iter().copied()).into_array()
        } else {
            PrimitiveArray::from_iter(values).into_array()
        };
        let input = batch(&[("a", array)]);
        for op in [
            ComparisonOp::Eq,
            ComparisonOp::NotEq,
            ComparisonOp::Lt,
            ComparisonOp::LtEq,
            ComparisonOp::Gt,
            ComparisonOp::GtEq,
        ] {
            for literal in [i64::MIN, -1, 0, 1, i64::MAX] {
                for reversed in [false, true] {
                    let expr = binary(
                        cmp("a", op, literal, nullable, reversed),
                        BinaryOp::Or,
                        cmp("a", op, literal, nullable, reversed),
                    );
                    let expected: Vec<_> = optional
                        .iter()
                        .map(|value| {
                            value.map(|value| {
                                let (a, b) = if reversed {
                                    (literal, value)
                                } else {
                                    (value, literal)
                                };
                                match op {
                                    ComparisonOp::Eq => a == b,
                                    ComparisonOp::NotEq => a != b,
                                    ComparisonOp::Lt => a < b,
                                    ComparisonOp::LtEq => a <= b,
                                    ComparisonOp::Gt => a > b,
                                    ComparisonOp::GtEq => a >= b,
                                }
                            })
                        })
                        .collect();
                    let recipe = Recipe::compile(&expr).unwrap();
                    assert_eq!(recipe.column_count, 1);
                    assert_eq!(recipe.instruction_count, 2);
                    check(&expr, &input, &expected, &session);
                }
            }
        }
    }
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn dictionary(rows: usize) -> ArrayRef {
    DictArray::try_new(
        PrimitiveArray::from_iter((0..rows).map(|row| u8::try_from(row % 5).unwrap())).into_array(),
        PrimitiveArray::from_option_iter([
            Some(i64::MIN),
            Some(-1_i64),
            Some(0),
            Some(i64::MAX),
            None,
        ])
        .into_array(),
    )
    .unwrap()
    .into_array()
}

#[test]
fn pure_predicate_blocks_use_existing_constant_dictionary_and_chunk_owners() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let rows = 137;
    let dict = dictionary(rows + 3).slice(3..rows + 3).unwrap();
    let chunked = ChunkedArray::try_new(
        vec![dict.slice(0..31).unwrap(), dict.slice(31..rows).unwrap()],
        dict.dtype().clone(),
    )
    .unwrap()
    .into_array();
    let choices = [Some(i64::MIN), Some(-1), Some(0), Some(i64::MAX), None];
    let expr = binary(
        cmp("a", ComparisonOp::Gt, -1, true, false),
        BinaryOp::And,
        not(cmp("a", ComparisonOp::Eq, i64::MAX, true, false)),
    );
    let expected: Vec<_> = (3..rows + 3)
        .map(|row| choices[row % 5].map(|v| v > -1 && v != i64::MAX))
        .collect();
    for array in [dict, chunked] {
        check(&expr, &batch(&[("a", array)]), &expected, &session);
    }
    for value in [Some(-1), Some(0), Some(i64::MAX), None] {
        let scalar = value.map_or_else(
            || Scalar::null(DType::Primitive(PType::I64, Nullability::Nullable)),
            |value| Scalar::primitive(value, Nullability::Nullable),
        );
        check(
            &expr,
            &batch(&[("a", ConstantArray::new(scalar, rows).into_array())]),
            &vec![value.map(|v| v > -1 && v != i64::MAX); rows],
            &session,
        );
    }
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn tree(depth: usize) -> Expression {
    if depth == 0 {
        cmp("a", ComparisonOp::Eq, 0, true, false)
    } else {
        binary(tree(depth - 1), BinaryOp::Or, tree(depth - 1))
    }
}

fn chain(count: usize, distinct_columns: bool) -> Expression {
    let mut expr = cmp("a0", ComparisonOp::Eq, 0, true, false);
    for index in 1..count {
        let name = if distinct_columns {
            format!("a{index}")
        } else {
            "a0".into()
        };
        expr = binary(
            expr,
            BinaryOp::And,
            cmp(
                &name,
                ComparisonOp::Eq,
                i64::try_from(index).unwrap(),
                true,
                false,
            ),
        );
    }
    expr
}

#[test]
fn pure_predicate_blocks_bound_recipe_work_and_reuse_only_identical_nodes() {
    assert!(Recipe::compile(&chain(16, false)).is_some());
    assert!(Recipe::compile(&chain(17, false)).is_none());
    assert!(Recipe::compile(&chain(8, true)).is_some());
    assert!(Recipe::compile(&chain(9, true)).is_none());
    let within = tree(5);
    let recipe = Recipe::compile(&within).unwrap();
    assert_eq!(recipe.visits, 63);
    assert_eq!(recipe.instruction_count, 6);
    assert!(Recipe::compile(&tree(6)).is_none());
    // Single comparison now compiles cleanly in generalized FilterRecipe.
    assert!(Recipe::compile(&cmp("a", ComparisonOp::Eq, 0, true, false)).is_some());
    // Bare root column remains zero-copy pass-through outside FilterRecipe.
    assert!(
        Recipe::compile(&Expression::new(
            DType::Bool(Nullability::Nullable),
            Kind::Column("flag".into()),
        ))
        .is_none()
    );
    let ordered = binary(
        binary(
            cmp("a", ComparisonOp::Lt, 0, true, false),
            BinaryOp::And,
            cmp("a", ComparisonOp::Gt, 0, true, false),
        ),
        BinaryOp::Or,
        binary(
            cmp("a", ComparisonOp::Gt, 0, true, false),
            BinaryOp::And,
            cmp("a", ComparisonOp::Lt, 0, true, false),
        ),
    );
    assert_eq!(Recipe::compile(&ordered).unwrap().instruction_count, 5);
}

#[test]
fn pure_predicate_prepared_recipe_owns_bounded_names_without_expression_borrows() {
    let name = "x".repeat(MAX_COLUMN_NAME_BYTES);
    let expression = binary(
        cmp(&name, ComparisonOp::Gt, 0, true, false),
        BinaryOp::And,
        cmp(&name, ComparisonOp::Lt, 4, true, false),
    );
    let recipe = Recipe::compile(&expression).unwrap();
    assert_eq!(recipe.column_count, 1);
    drop(expression);
    let input = batch(&[(
        &name,
        PrimitiveArray::from_option_iter([Some(-1_i64), Some(1), None, Some(4)]).into_array(),
    )]);
    drop(name);
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            assert_eq!(
                recipe
                    .evaluate_mask(&input, context)?
                    .iter()
                    .collect::<Vec<_>>(),
                vec![false, true, false, false]
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    let too_long = "x".repeat(MAX_COLUMN_NAME_BYTES + 1);
    let rejected = binary(
        cmp(&too_long, ComparisonOp::Gt, 0, true, false),
        BinaryOp::And,
        cmp(&too_long, ComparisonOp::Lt, 4, true, false),
    );
    assert!(rejected.filter_recipe().is_none());
}

#[test]
fn generalized_predicate_blocks_handle_all_widths_floats_bools_null_checks_and_col_comparisons() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let i32_col = || {
        Expression::new(
            DType::Primitive(PType::I32, Nullability::Nullable),
            Kind::Column("i32c".into()),
        )
    };
    let i32_lit = Expression::new(
        DType::Primitive(PType::I32, Nullability::NonNullable),
        Kind::Literal(Scalar::from(10_i32)),
    );
    let f64_col = || {
        Expression::new(
            DType::Primitive(PType::F64, Nullability::Nullable),
            Kind::Column("f64c".into()),
        )
    };
    let make_f64_lit = || {
        Expression::new(
            DType::Primitive(PType::F64, Nullability::NonNullable),
            Kind::Literal(Scalar::from(2.5_f64)),
        )
    };
    let bool_col = Expression::new(
        DType::Bool(Nullability::Nullable),
        Kind::Column("flag".into()),
    );
    let expr = binary(
        binary(
            comparison(i32_col(), ComparisonOp::Lt, col("a", true)),
            BinaryOp::And,
            comparison(f64_col(), ComparisonOp::GtEq, make_f64_lit()),
        ),
        BinaryOp::And,
        binary(
            bool_col,
            BinaryOp::Or,
            Expression::new(
                DType::Bool(Nullability::NonNullable),
                Kind::Unary(UnaryOp::IsNotNull, Box::new(i32_lit)), // literal IsNotNull stays general
            ),
        ),
    );
    assert!(Recipe::compile(&expr).is_none());

    let valid_expr = binary(
        binary(
            comparison(i32_col(), ComparisonOp::Lt, col("a", true)),
            BinaryOp::And,
            comparison(f64_col(), ComparisonOp::GtEq, make_f64_lit()),
        ),
        BinaryOp::And,
        binary(
            Expression::new(
                DType::Bool(Nullability::Nullable),
                Kind::Column("flag".into()),
            ),
            BinaryOp::And,
            Expression::new(
                DType::Bool(Nullability::NonNullable),
                Kind::Unary(UnaryOp::IsNotNull, Box::new(i32_col())),
            ),
        ),
    );
    let input = batch(&[
        (
            "a",
            PrimitiveArray::from_option_iter([Some(20_i64), Some(5), Some(10), Some(100)])
                .into_array(),
        ),
        (
            "i32c",
            PrimitiveArray::from_option_iter([Some(10_i32), Some(8), None, Some(10)]).into_array(),
        ),
        (
            "f64c",
            PrimitiveArray::from_option_iter([Some(2.5_f64), Some(3.0), Some(4.0), Some(1.0)])
                .into_array(),
        ),
        (
            "flag",
            BoolArray::from_iter([Some(true), Some(true), Some(true), None]).into_array(),
        ),
    ]);
    check(
        &valid_expr,
        &input,
        &[Some(true), Some(false), Some(false), Some(false)],
        &session,
    );
}

#[test]
fn generalized_predicate_blocks_enforce_strict_and_extended_float_policies() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let f64_col = Expression::new(
        DType::Primitive(PType::F64, Nullability::Nullable),
        Kind::Column("f64c".into()),
    );
    let f64_lit = Expression::new(
        DType::Primitive(PType::F64, Nullability::NonNullable),
        Kind::Literal(Scalar::from(2.5_f64)),
    );
    // Strict float policy rejects active NaN in FilterRecipe just like scalar comparison.
    let nan_input = batch(&[(
        "f64c",
        PrimitiveArray::from_option_iter([Some(f64::NAN), Some(3.0)]).into_array(),
    )]);
    let f64_cmp = comparison(f64_col, ComparisonOp::Gt, f64_lit);
    assert!(Recipe::compile(&f64_cmp).is_some());
    assert!(
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                f64_cmp.evaluate(&nan_input, ctx)
            })
            .is_err()
    );
    let ext_session = ResidentVortexSession::new_with_float_policy(
        1 << 20,
        1,
        shardloom_core::FloatPolicy::Extended,
    )
    .unwrap();
    check(
        &f64_cmp,
        &nan_input,
        &[Some(true), Some(true)],
        &ext_session,
    );
}

fn divided_compare() -> Expression {
    comparison(
        Expression::new(
            col("a", true).dtype,
            Kind::Binary(Box::new(col("a", true)), BinaryOp::Divide, Box::new(lit(0))),
        ),
        ComparisonOp::Gt,
        lit(0),
    )
}

#[test]
fn pure_predicate_blocks_reject_outside_typed_predicate_contract() {
    let nullable_i64 = DType::Primitive(PType::I64, Nullability::Nullable);
    let null_literal = Expression::new(
        nullable_i64.clone(),
        Kind::Literal(Scalar::null(nullable_i64)),
    );
    let null_comparison = comparison(col("a", true), ComparisonOp::Eq, null_literal);
    let column_comparison = comparison(col("a", true), ComparisonOp::Eq, col("b", true));
    let i32_column = Expression::new(
        DType::Primitive(PType::I32, Nullability::NonNullable),
        Kind::Column("c".into()),
    );
    let i32_literal = Expression::new(
        DType::Primitive(PType::I32, Nullability::NonNullable),
        Kind::Literal(Scalar::from(1_i32)),
    );
    let i32_comparison = comparison(i32_column, ComparisonOp::Eq, i32_literal);
    let bool_column = Expression::new(
        DType::Bool(Nullability::Nullable),
        Kind::Column("flag".into()),
    );
    let mismatched_literal = Expression::new(
        DType::Primitive(PType::I64, Nullability::NonNullable),
        Kind::Literal(Scalar::primitive(1_i64, Nullability::Nullable)),
    );
    let mismatched_comparison = comparison(col("a", true), ComparisonOp::Eq, mismatched_literal);
    for other in [null_comparison, mismatched_comparison] {
        assert!(
            Recipe::compile(&binary(
                cmp("a", ComparisonOp::Eq, 1, true, false),
                BinaryOp::Or,
                other,
            ))
            .is_none()
        );
    }
    for supported in [
        column_comparison,
        i32_comparison,
        bool_column,
        not(cmp("a", ComparisonOp::Eq, 1, true, false)),
    ] {
        assert!(
            Recipe::compile(&binary(
                cmp("a", ComparisonOp::Eq, 1, true, false),
                BinaryOp::Or,
                supported,
            ))
            .is_some()
        );
    }
    assert!(Recipe::compile(&not(cmp("a", ComparisonOp::Eq, 1, true, false))).is_some());
}

#[test]
fn pure_predicate_blocks_leave_fallible_and_lazy_branches_in_existing_evaluation() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let input = batch(&[(
        "a",
        PrimitiveArray::from_option_iter([Some(1_i64), Some(-1), None]).into_array(),
    )]);
    let rejected = binary(
        cmp("a", ComparisonOp::Eq, 1, true, false),
        BinaryOp::And,
        divided_compare(),
    );
    assert!(Recipe::compile(&rejected).is_none());
    let safe = binary(
        cmp("a", ComparisonOp::Eq, 1, true, false),
        BinaryOp::Or,
        cmp("a", ComparisonOp::Gt, 0, true, false),
    );
    let condition = Expression::new(
        DType::Bool(Nullability::NonNullable),
        Kind::Literal(Scalar::from(true)),
    );
    let selected = Expression::new(
        safe.dtype.clone(),
        Kind::Conditional(
            Box::new(condition),
            Box::new(safe),
            Box::new(divided_compare()),
        ),
    );
    assert!(Recipe::compile(&selected).is_none());
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            selected.evaluate(&input, context)
        })
        .unwrap();
    let reference = binary(
        cmp("a", ComparisonOp::Gt, 0, true, false),
        BinaryOp::Or,
        cmp("a", ComparisonOp::Gt, 0, true, false),
    );
    check(
        &reference,
        &input,
        &[Some(true), Some(false), None],
        &session,
    );
    let mut execution = vortex::session::VortexSession::default().create_execution_ctx();
    let actual = output.clone().execute::<BoolArray>(&mut execution).unwrap();
    assert!(actual.bit_buffer_view().value(0));
    assert!(!actual.bit_buffer_view().value(1));
    assert!(
        !actual
            .validity()
            .unwrap()
            .execute_mask(3, &mut execution)
            .unwrap()
            .value(2)
    );
    assert!(
        session
            .with_native_execution_context(&CancellationToken::default(), |context| rejected
                .evaluate(&input, context))
            .is_err()
    );
    drop((actual, output));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn pure_predicate_blocks_keep_output_credits_through_clones_and_release_partial_failures() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let input = batch(&[("a", dictionary(4097))]);
    let expr = binary(
        cmp("a", ComparisonOp::Gt, -1, true, false),
        BinaryOp::Or,
        cmp("a", ComparisonOp::Eq, i64::MIN, true, false),
    );
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            expr.evaluate(&input, context)
        })
        .unwrap();
    let slice = output.slice(3..4096).unwrap();
    let clone = slice.clone();
    drop((slice, output, input, session));
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(clone);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let source = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            crate::local_primitives::result_batch::build_column(
                &DType::Primitive(PType::I64, Nullability::Nullable),
                4097,
                &context.native_session().host_allocator(),
                |row| Ok(Value::Int(i64::try_from(row).unwrap())),
            )
        })
        .unwrap();
    let input = batch(&[("a", source)]);
    let retained = session.memory().snapshot().reserved_bytes;
    assert!(retained > 0);
    let missing = binary(
        cmp("a", ComparisonOp::Gt, 0, true, false),
        BinaryOp::And,
        cmp("missing", ComparisonOp::Gt, 0, true, false),
    );
    assert!(
        session
            .with_native_execution_context(&CancellationToken::default(), |context| missing
                .evaluate(&input, context))
            .is_err()
    );
    assert_eq!(session.memory().snapshot().reserved_bytes, retained);
    drop(input);
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn pure_predicate_blocks_deny_before_output_growth_and_honor_cancellation() {
    let rows = 4096_usize;
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let input = batch(&[(
        "a",
        PrimitiveArray::from_option_iter((0..rows).map(|row| Some(i64::try_from(row).unwrap())))
            .into_array(),
    )]);
    let expr = binary(
        cmp("a", ComparisonOp::Gt, 0, true, false),
        BinaryOp::Or,
        cmp("a", ComparisonOp::Eq, 0, true, false),
    );
    for available in [0, 576] {
        let block = memory.reserve((1 << 20) - available).unwrap();
        let prior = memory.snapshot();
        assert!(
            session
                .with_native_execution_context(&CancellationToken::default(), |context| expr
                    .evaluate(&input, context))
                .is_err()
        );
        assert_eq!(memory.snapshot().reserved_bytes, prior.reserved_bytes);
        assert!(memory.snapshot().denied_reservations > prior.denied_reservations);
        drop(block);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    let cancellation = CancellationToken::default();
    let result = session.with_native_execution_context(&cancellation, |context| {
        cancellation.cancel();
        expr.evaluate(&input, context)
    });
    assert!(result.is_err());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    check(&expr, &input, &vec![Some(true); rows], &session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn pure_predicate_masks_retain_credits_and_release_failed_or_cancelled_preparation() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let input = batch(&[(
        "a",
        PrimitiveArray::from_option_iter((0..4097).map(|row| Some(i64::from(row % 3))))
            .into_array(),
    )]);
    let expression = binary(
        cmp("a", ComparisonOp::Eq, 0, true, false),
        BinaryOp::Or,
        cmp("a", ComparisonOp::Eq, 2, true, false),
    );
    let recipe = Recipe::compile(&expression).unwrap();
    let mask = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            recipe.evaluate_mask(&input, context)
        })
        .unwrap();
    let retained = memory.snapshot().reserved_bytes;
    assert!(retained >= 4097_usize.div_ceil(8) as u64);
    let clone = mask.clone();
    drop(mask);
    assert_eq!(memory.snapshot().reserved_bytes, retained);
    drop(clone);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let occupied = memory.reserve(1 << 20).unwrap();
    let prior = memory.snapshot();
    assert!(
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                recipe.evaluate_mask(&input, context)
            })
            .is_err()
    );
    assert_eq!(memory.snapshot().reserved_bytes, prior.reserved_bytes);
    assert!(memory.snapshot().denied_reservations > prior.denied_reservations);
    drop(occupied);
    let cancellation = CancellationToken::default();
    assert!(
        session
            .with_native_execution_context(&cancellation, |context| {
                cancellation.cancel();
                recipe.evaluate_mask(&input, context)
            })
            .is_err()
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let missing = binary(
        cmp("a", ComparisonOp::Gt, 0, true, false),
        BinaryOp::And,
        cmp("missing", ComparisonOp::Gt, 0, true, false),
    );
    assert!(
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                Recipe::compile(&missing)
                    .unwrap()
                    .evaluate_mask(&input, context)
            })
            .is_err()
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn integer_inverse_requires_a_strict_wider_domain_and_a_representable_literal() {
    let compare = |from: PType, to: PType, value: Scalar, tolerant: bool, reversed: bool| {
        let col = Expression::new(
            DType::Primitive(from, Nullability::Nullable),
            Kind::Column("amount".into()),
        );
        let cast = Box::new(Expression::new(
            DType::Primitive(to, Nullability::Nullable),
            Kind::Cast {
                input: Box::new(col),
                tolerant,
                temporal: None,
            },
        ));
        let lit = Box::new(Expression::new(value.dtype().clone(), Kind::Literal(value)));
        let comparison = if reversed {
            Expression::comparison(lit, ComparisonOp::GtEq, cast)
        } else {
            Expression::comparison(cast, ComparisonOp::LtEq, lit)
        };
        let Kind::Compare(left, op, right) = comparison else {
            unreachable!()
        };
        if matches!(left.kind, Kind::Column(_)) {
            assert_eq!(op, ComparisonOp::LtEq);
            assert_eq!(left.dtype, DType::Primitive(from, Nullability::Nullable));
            assert!(matches!(right.kind, Kind::Literal(_)));
            true
        } else {
            assert!(matches!(
                if reversed { &right.kind } else { &left.kind },
                Kind::Cast { .. }
            ));
            false
        }
    };
    for reversed in [false, true] {
        for (from, to, value, expected) in [
            (PType::I8, PType::I64, Scalar::from(-128i64), true),
            (PType::I8, PType::I64, Scalar::from(127u64), true),
            (PType::I8, PType::I64, Scalar::from(128u64), false),
            (PType::U16, PType::I64, Scalar::from(65_535i64), true),
            (
                PType::U32,
                PType::U64,
                Scalar::from(u64::from(u32::MAX)),
                true,
            ),
            (PType::U16, PType::I64, Scalar::from(-1i64), false),
            (PType::U32, PType::I64, Scalar::from(u64::MAX), false),
            (PType::I32, PType::U64, Scalar::from(7i64), false),
            (PType::U64, PType::I64, Scalar::from(7i64), false),
            (PType::I64, PType::I32, Scalar::from(7i64), false),
            (PType::I32, PType::F64, Scalar::from(7i64), false),
            (PType::F32, PType::I64, Scalar::from(7i64), false),
            (PType::I16, PType::I64, Scalar::from(1.0f64), false),
            (
                PType::I16,
                PType::I64,
                Scalar::null(DType::Primitive(PType::I64, Nullability::Nullable)),
                false,
            ),
        ] {
            assert_eq!(compare(from, to, value, false, reversed), expected);
        }
        assert!(!compare(
            PType::I16,
            PType::I64,
            Scalar::from(1i64),
            true,
            reversed
        ));
    }
}
