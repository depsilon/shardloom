//! Bind operations on every visible input field. These forms disappear here,
//! before ordinary operator selection, source demand and expression planning.
use super::{
    BinaryOp, CanonicalLowering, ColumnRef, ComparisonOp, Expression, ExpressionKind, LogicalExpr,
    LogicalProjectionItem, NativeResult, ScalarValue, ScopedRelation, UnaryOp,
    parse_core_dtype_label, unsupported_sql_error,
};
use shardloom_core::LogicalDType;

fn call(expr: &LogicalExpr) -> Option<(&str, &[LogicalExpr])> {
    match expr {
        LogicalExpr::Function {
            name,
            args,
            distinct: false,
            filter: None,
            order_by,
            over: None,
        } if order_by.is_empty() => Some((name, args)),
        _ => None,
    }
}

fn all(args: &[LogicalExpr]) -> bool {
    matches!(args, [LogicalExpr::Wildcard { qualifier: None }])
}

fn columns(expr: &LogicalExpr) -> bool {
    call(expr).is_some_and(|(name, args)| name.eq_ignore_ascii_case("columns") && all(args))
}

pub(super) enum FieldMap<'a> {
    Test(UnaryOp),
    Cast(LogicalDType, bool),
    Fill(&'a LogicalExpr),
}

impl<'a> FieldMap<'a> {
    pub(super) fn parse(items: &'a [LogicalProjectionItem]) -> Option<Self> {
        let [LogicalProjectionItem::Expr { expr, alias: None }] = items else {
            return None;
        };
        match expr.as_ref() {
            LogicalExpr::Unary {
                op: op @ (UnaryOp::IsNull | UnaryOp::IsNotNull),
                expr,
            } if columns(expr) => Some(Self::Test(*op)),
            LogicalExpr::Cast {
                expr,
                target_dtype,
                try_cast,
            } if columns(expr) => Some(Self::Cast(
                parse_core_dtype_label(target_dtype).ok()?,
                *try_cast,
            )),
            function => {
                let (name, [input, value]) = call(function)? else {
                    return None;
                };
                if name.eq_ignore_ascii_case("coalesce")
                    && columns(input)
                    && matches!(value, LogicalExpr::Literal(_))
                {
                    Some(Self::Fill(value))
                } else {
                    None
                }
            }
        }
    }

    pub(super) fn apply(
        &self,
        ctx: &mut CanonicalLowering<'_, '_, '_>,
        input: Expression,
        scope: &ScopedRelation,
    ) -> NativeResult<Expression> {
        let kind = match self {
            Self::Test(op) => ExpressionKind::Unary {
                op: *op,
                expr: Box::new(input),
            },
            Self::Cast(dtype, false) => ExpressionKind::Cast {
                expr: Box::new(input),
                target_dtype: dtype.clone(),
            },
            Self::Cast(dtype, true) => ExpressionKind::TryCast {
                expr: Box::new(input),
                target_dtype: dtype.clone(),
            },
            Self::Fill(value) => ExpressionKind::FunctionCall {
                name: "coalesce".into(),
                args: vec![input, ctx.lower_expr(value, scope)?],
            },
        };
        Ok(Expression::new(ctx.next_id("canon.fields")?, kind))
    }
}

/// A threshold has no dependency on column order. Keep the common all/any
/// case a Boolean tree. Other thresholds sum one null indicator per column.
pub(super) struct RowTest<'a> {
    args: &'a [LogicalExpr],
    minimum: Option<u64>,
}

impl<'a> RowTest<'a> {
    pub(super) fn parse(expr: &'a LogicalExpr) -> Option<Self> {
        let LogicalExpr::Compare { left, op, right } = expr else {
            return None;
        };
        let (name, args) = call(left)?;
        if !all(args)
            && (args.is_empty() || !args.iter().all(|a| matches!(a, LogicalExpr::Column { .. })))
        {
            return None;
        }
        let value = match right.as_ref() {
            LogicalExpr::Literal(ScalarValue::Int64(n)) => u64::try_from(*n).ok()?,
            LogicalExpr::Literal(ScalarValue::UInt64(n)) => *n,
            _ => return None,
        };
        let minimum =
            if name.eq_ignore_ascii_case("num_nulls") && *op == ComparisonOp::Eq && value == 0 {
                None
            } else if name.eq_ignore_ascii_case("num_nonnulls") && *op == ComparisonOp::GtEq {
                Some(value)
            } else {
                return None;
            };
        Some(Self { args, minimum })
    }

    pub(super) fn lower(
        self,
        ctx: &mut CanonicalLowering<'_, '_, '_>,
        scope: &ScopedRelation,
    ) -> NativeResult<Expression> {
        let whole = all(self.args);
        let width = if whole {
            scope.entries.len()
        } else {
            self.args.len()
        };
        let count = self.minimum.unwrap_or(width as u64);
        let op = if count == 1 {
            BinaryOp::Or
        } else if count == width as u64 {
            BinaryOp::And
        } else {
            BinaryOp::Add
        };
        // Resolve explicit names even if no possible row can meet the threshold.
        if count == 0 || count > width as u64 {
            if !whole {
                for arg in self.args {
                    ctx.lower_expr(arg, scope)?;
                }
            }
            return Ok(Expression::literal(
                ctx.next_id("canon.threshold")?,
                ScalarValue::Boolean(count == 0),
            ));
        }
        let reduced = ctx.balanced_expression(0..width, op, "canon.reduce", &|ctx, index| {
            let input = if whole {
                Expression::column(
                    ctx.next_id("canon.col")?,
                    ColumnRef::new(scope.entries[index].internal.clone())?,
                )
            } else {
                ctx.lower_expr(&self.args[index], scope)?
            };
            let is_set = Expression::new(
                ctx.next_id("canon.present")?,
                ExpressionKind::Unary {
                    op: UnaryOp::IsNotNull,
                    expr: Box::new(input),
                },
            );
            let term = if op == BinaryOp::Add {
                Expression::new(
                    ctx.next_id("canon.indicator")?,
                    ExpressionKind::FunctionCall {
                        name: "case_when".into(),
                        args: vec![
                            is_set,
                            Expression::literal(ctx.next_id("canon.one")?, ScalarValue::Int64(1)),
                            Expression::literal(ctx.next_id("canon.zero")?, ScalarValue::Int64(0)),
                        ],
                    },
                )
            } else {
                is_set
            };
            Ok(term)
        })?;
        if op != BinaryOp::Add {
            return Ok(reduced);
        }
        let count =
            i64::try_from(count).map_err(|_| unsupported_sql_error("null threshold overflow"))?;
        Ok(Expression::new(
            ctx.next_id("canon.threshold")?,
            ExpressionKind::Compare {
                left: Box::new(reduced),
                op: ComparisonOp::GtEq,
                right: Box::new(Expression::literal(
                    ctx.next_id("canon.minimum")?,
                    ScalarValue::Int64(count),
                )),
            },
        ))
    }
}

impl CanonicalLowering<'_, '_, '_> {
    /// Visit leaves in source order without allocating a second list or
    /// consuming one level of expression depth per field or IN value.
    pub(super) fn balanced_expression(
        &mut self,
        range: std::ops::Range<usize>,
        op: BinaryOp,
        id: &str,
        leaf: &impl Fn(&mut Self, usize) -> NativeResult<Expression>,
    ) -> NativeResult<Expression> {
        match range.len() {
            0 => return Err(unsupported_sql_error("expected a nonempty expression list")),
            1 => return leaf(self, range.start),
            _ => {}
        }
        let middle = range.start + range.len().div_ceil(2);
        let left = self.balanced_expression(range.start..middle, op, id, leaf)?;
        let right = self.balanced_expression(middle..range.end, op, id, leaf)?;
        Ok(Expression::new(
            self.next_id(id)?,
            ExpressionKind::Binary {
                left: Box::new(left),
                op,
                right: Box::new(right),
            },
        ))
    }
}
