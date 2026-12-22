// SPDX-License-Identifier: Apache-2.0

//! Expression lowering from `sqlparser::ast::Expr` into canonical `ShardLoom`
//! logical and core expression nodes without fallback execution.

use shardloom_core::{
    BinaryOp, ColumnRef, ComparisonOp, Diagnostic, DiagnosticCode, ExprId, Expression,
    ExpressionKind, LogicalDType, Result, ScalarValue, ShardLoomError, UnaryOp, parse_iso_date32,
    parse_iso_timestamp_micros,
};
use sqlparser::ast::{
    self, BinaryOperator as SqlBinaryOp, CastKind, DataType as SqlDataType, Expr as SqlExpr,
    FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments, InTarget,
    TrimWhereField, UnaryOperator as SqlUnaryOp, Value as SqlValue, WindowFrameUnits, WindowType,
};
use sqlparser::{
    keywords::Keyword,
    parser::{Parser, ParserError},
};

use crate::sql_binder::{
    BindContext, LogicalRelation, LogicalSortKey, LogicalWindowFrame, LogicalWindowSpec,
    LogicalWindowUnits, bind_ast_query, decode_object_name_value, decode_wildcard_qualifier,
    unavailable_sql_feature, unsupported_sql_error,
};

#[path = "sql_cast_literal.rs"]
mod cast_literal;
pub use cast_literal::decimal_comparison_literal;

/// Canonical AST-bound expression node independent of external engines.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalExpr {
    Literal(ScalarValue),
    /// A fractional operand whose domain depends on a bound peer.
    Number {
        token: String,
        value: f64,
    },
    Column {
        qualifier: Option<String>,
        name: String,
    },
    Parameter(String),
    Unary {
        op: UnaryOp,
        expr: Box<LogicalExpr>,
    },
    Binary {
        left: Box<LogicalExpr>,
        op: BinaryOp,
        right: Box<LogicalExpr>,
    },
    Compare {
        left: Box<LogicalExpr>,
        op: ComparisonOp,
        right: Box<LogicalExpr>,
    },
    IsDistinctFrom {
        left: Box<LogicalExpr>,
        right: Box<LogicalExpr>,
        negated: bool,
    },
    Between {
        expr: Box<LogicalExpr>,
        low: Box<LogicalExpr>,
        high: Box<LogicalExpr>,
        negated: bool,
    },
    InList {
        expr: Box<LogicalExpr>,
        list: Vec<LogicalExpr>,
        negated: bool,
    },
    InSubquery {
        expr: Box<LogicalExpr>,
        subquery: Box<LogicalRelation>,
        negated: bool,
    },
    Exists {
        subquery: Box<LogicalRelation>,
        negated: bool,
    },
    ScalarSubquery(Box<LogicalRelation>),
    Like {
        expr: Box<LogicalExpr>,
        pattern: Box<LogicalExpr>,
        escape: Option<String>,
        negated: bool,
        case_insensitive: bool,
    },
    Cast {
        expr: Box<LogicalExpr>,
        target_dtype: String,
        try_cast: bool,
    },
    Case {
        operand: Option<Box<LogicalExpr>>,
        when_then: Vec<(LogicalExpr, LogicalExpr)>,
        else_expr: Option<Box<LogicalExpr>>,
    },
    Function {
        name: String,
        args: Vec<LogicalExpr>,
        distinct: bool,
        filter: Option<Box<LogicalExpr>>,
        order_by: Vec<LogicalSortKey>,
        over: Option<LogicalWindowSpec>,
    },
    Interval {
        value: String,
        unit: Option<String>,
    },
    Array(Vec<LogicalExpr>),
    Tuple(Vec<LogicalExpr>),
    Wildcard {
        qualifier: Option<String>,
    },
}

impl LogicalExpr {
    /// A directly projected reduction with an argument-dependent default
    /// name must retain its source spelling until the naming policy is known.
    #[must_use]
    pub fn needs_aggregate_spelling(&self) -> bool {
        matches!(self, Self::Function { name, args, filter, order_by, over: None, .. }
            if super::is_sql_agg_name(name) && (filter.is_some() || !order_by.is_empty()
                || !matches!(args.as_slice(), [Self::Wildcard { .. } | Self::Column { .. }])))
    }

    /// Visit immediate scalar children in binding order. A subquery owns its
    /// own name scope. Its relation is deliberately left to the caller, while
    /// the left operand of IN still belongs to this scope.
    pub fn for_each_child<'a>(&'a self, mut visit: impl FnMut(&'a Self)) {
        let Ok(()) = self.try_for_each_child(|expr| {
            visit(expr);
            Ok::<_, std::convert::Infallible>(())
        });
    }

    /// Short-circuit over the same children as [`Self::for_each_child`].
    pub fn any_child<'a>(&'a self, mut matches: impl FnMut(&'a Self) -> bool) -> bool {
        self.try_for_each_child(|expr| if matches(expr) { Err(()) } else { Ok(()) })
            .is_err()
    }

    /// The nested relation, when this expression introduces a new scope.
    #[must_use]
    pub fn subquery(&self) -> Option<&LogicalRelation> {
        match self {
            Self::InSubquery { subquery, .. }
            | Self::Exists { subquery, .. }
            | Self::ScalarSubquery(subquery) => Some(subquery),
            _ => None,
        }
    }

    /// Fallible traversal in the same order as [`Self::for_each_child`].
    ///
    /// # Errors
    /// Returns the first visitor error and leaves subsequent children unvisited.
    pub fn try_for_each_child<'a, E>(
        &'a self,
        mut visit: impl FnMut(&'a Self) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        match self {
            Self::Literal(_)
            | Self::Number { .. }
            | Self::Column { .. }
            | Self::Parameter(_)
            | Self::Interval { .. }
            | Self::Wildcard { .. }
            | Self::ScalarSubquery(_)
            | Self::Exists { .. } => {}
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::InSubquery { expr, .. } => {
                visit(expr)?;
            }
            Self::Binary { left, right, .. }
            | Self::Compare { left, right, .. }
            | Self::IsDistinctFrom { left, right, .. }
            | Self::Like {
                expr: left,
                pattern: right,
                ..
            } => {
                visit(left)?;
                visit(right)?;
            }
            Self::Between {
                expr, low, high, ..
            } => {
                visit(expr)?;
                visit(low)?;
                visit(high)?;
            }
            Self::InList { expr, list, .. } => {
                visit(expr)?;
                list.iter().try_for_each(visit)?;
            }
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(expr) = operand {
                    visit(expr)?;
                }
                for (when, then) in when_then {
                    visit(when)?;
                    visit(then)?;
                }
                if let Some(expr) = else_expr {
                    visit(expr)?;
                }
            }
            Self::Function {
                args,
                filter,
                order_by,
                over,
                ..
            } => {
                args.iter().try_for_each(&mut visit)?;
                if let Some(expr) = filter {
                    visit(expr)?;
                }
                for key in order_by {
                    visit(&key.expr)?;
                }
                if let Some(spec) = over {
                    spec.partition_by.iter().try_for_each(&mut visit)?;
                    for key in &spec.order_by {
                        visit(&key.expr)?;
                    }
                }
            }
            Self::Array(items) | Self::Tuple(items) => items.iter().try_for_each(visit)?,
        }
        Ok(())
    }

    /// Converts pure scalar expressions into `shardloom_core::Expression`.
    ///
    /// # Errors
    /// Returns [`ShardLoomError::InvalidOperation`] or
    /// [`ShardLoomError::NotImplemented`] with explicit no-fallback
    /// diagnostics when an expression contains relational/window/parameter
    /// nodes that require full relational lowering.
    pub fn try_into_core_expression(&self, id_prefix: &str) -> Result<Expression> {
        let id = ExprId::new(id_prefix)?;
        match self {
            Self::Literal(value) => Ok(Expression::literal(id, value.clone())),
            Self::Number { token, value } => Ok(Expression::sql_literal(
                id,
                ScalarValue::Float64(*value),
                token,
            )),
            Self::Column { qualifier, name } => {
                let raw = match qualifier {
                    Some(q) => format!("{q}.{name}"),
                    None => name.clone(),
                };
                Ok(Expression::column(id, ColumnRef::new(raw)?))
            }
            Self::Parameter(name) => Err(ShardLoomError::InvalidOperation(format!(
                "unresolved SQL parameter :{name} cannot be converted into a literal core expression; bind parameters first; fallback_attempted=false external_engine_invoked=false"
            ))),
            Self::Unary { op, expr } => Ok(Expression::new(
                id,
                ExpressionKind::Unary {
                    op: *op,
                    expr: Box::new(expr.try_into_core_expression(&format!("{id_prefix}.u"))?),
                },
            )),
            Self::Binary { left, op, right } => Ok(Expression::new(
                id,
                ExpressionKind::Binary {
                    left: Box::new(left.try_into_core_expression(&format!("{id_prefix}.l"))?),
                    op: *op,
                    right: Box::new(right.try_into_core_expression(&format!("{id_prefix}.r"))?),
                },
            )),
            Self::Compare { left, op, right } => Ok(Expression::new(
                id,
                ExpressionKind::Compare {
                    left: Box::new(left.try_into_core_expression(&format!("{id_prefix}.l"))?),
                    op: *op,
                    right: Box::new(right.try_into_core_expression(&format!("{id_prefix}.r"))?),
                },
            )),
            Self::Cast {
                expr,
                target_dtype,
                try_cast,
            } => {
                let inner = expr.try_into_core_expression(&format!("{id_prefix}.c"))?;
                let dtype = parse_core_dtype_label(target_dtype)?;
                let kind = if *try_cast {
                    ExpressionKind::TryCast {
                        expr: Box::new(inner),
                        target_dtype: dtype,
                    }
                } else {
                    ExpressionKind::Cast {
                        expr: Box::new(inner),
                        target_dtype: dtype,
                    }
                };
                Ok(Expression::new(id, kind))
            }
            Self::Array(items) => {
                let values = items
                    .iter()
                    .enumerate()
                    .map(|(i, item)| item.try_into_core_expression(&format!("{id_prefix}.{i}")))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Expression::new(id, ExpressionKind::List { values }))
            }
            Self::Function {
                name,
                args,
                distinct: false,
                filter: None,
                order_by,
                over: None,
            } if order_by.is_empty() => {
                let lowered = args
                    .iter()
                    .enumerate()
                    .map(|(i, arg)| arg.try_into_core_expression(&format!("{id_prefix}.{i}")))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Expression::new(
                    id,
                    ExpressionKind::FunctionCall {
                        name: name.to_ascii_lowercase(),
                        args: lowered,
                    },
                ))
            }
            other => Err(ShardLoomError::NotImplemented(format!(
                "expression variant `{other:?}` requires relational lowering before core Expression evaluation; fallback_attempted=false external_engine_invoked=false"
            ))),
        }
    }
}

pub(super) fn depth_error(diagnostics: &mut Vec<Diagnostic>) -> ShardLoomError {
    let message = "recursive scalar expression exceeds 24 levels";
    diagnostics.push(unsupported_diag("sql.expression_depth", message));
    unsupported_sql_error(message)
}

// The parser limits nested calls, but extends a flat sequence in a loop.
// Limit that left edge before the AST can be formatted, bound or dropped.
fn infix_input(expr: &SqlExpr) -> Option<&SqlExpr> {
    match expr {
        SqlExpr::BinaryOp { left, .. }
        | SqlExpr::AnyOp { left, .. }
        | SqlExpr::AllOp { left, .. }
        | SqlExpr::IsDistinctFrom(left, _)
        | SqlExpr::IsNotDistinctFrom(left, _)
        | SqlExpr::IsNull(left)
        | SqlExpr::IsNotNull(left)
        | SqlExpr::IsTrue(left)
        | SqlExpr::IsNotTrue(left)
        | SqlExpr::IsFalse(left)
        | SqlExpr::IsNotFalse(left)
        | SqlExpr::In { expr: left, .. }
        | SqlExpr::Between { expr: left, .. }
        | SqlExpr::Like { expr: left, .. }
        | SqlExpr::ILike { expr: left, .. }
        | SqlExpr::Cast { expr: left, .. } => Some(left),
        _ => None,
    }
}

/// Only combine adjacent occurrences of the same Boolean operator. The
/// parser still owns precedence. An explicit group is a separate Nested node.
pub(super) fn parse_infix(
    parser: &mut Parser<'_>,
    expr: &SqlExpr,
    precedence: u8,
) -> Option<std::result::Result<SqlExpr, ParserError>> {
    if std::iter::successors(Some(expr), |node| infix_input(node))
        .nth(super::MAX_SQL_NESTING_DEPTH)
        .is_some()
    {
        return Some(Err(ParserError::RecursionLimitExceeded));
    }
    let SqlExpr::BinaryOp { left, op, right } = expr else {
        return None;
    };
    let keyword = match op {
        SqlBinaryOp::And => Keyword::AND,
        SqlBinaryOp::Or => Keyword::OR,
        _ => return None,
    };
    if !parser.parse_keyword(keyword) {
        return None;
    }
    let mut terms = vec![left.clone(), right.clone()];
    loop {
        match parser.parse_subexpr(precedence) {
            Ok(term) => terms.push(Box::new(term)),
            Err(error) => return Some(Err(error)),
        }
        if !parser.parse_keyword(keyword) {
            break;
        }
    }
    let count = terms.len();
    Some(Ok(*predicate_tree(op, &mut terms.into_iter(), count)))
}

fn predicate_tree(
    op: &SqlBinaryOp,
    terms: &mut impl Iterator<Item = Box<SqlExpr>>,
    count: usize,
) -> Box<SqlExpr> {
    if count == 1 {
        return terms.next().expect("counted predicate term");
    }
    Box::new(SqlExpr::BinaryOp {
        left: predicate_tree(op, terms, count.div_ceil(2)),
        op: op.clone(),
        right: predicate_tree(op, terms, count / 2),
    })
}

pub(crate) fn bind_ast_expr(
    expr: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    if context.expression_depth > super::MAX_SQL_NESTING_DEPTH {
        return Err(depth_error(diagnostics));
    }
    context.expression_depth += 1;
    let result = bind_expression_node(expr, diagnostics, context);
    context.expression_depth -= 1;
    result
}

fn bind_expression_node(
    expr: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    match expr {
        SqlExpr::Identifier(ident) => Ok(LogicalExpr::Column {
            qualifier: None,
            name: ident.value.clone(),
        }),
        SqlExpr::CompoundIdentifier(parts) => bind_compound_identifier(parts),
        SqlExpr::Nested(inner) => bind_ast_expr(inner, diagnostics, context),
        SqlExpr::Value(v) => bind_value(&v.value, diagnostics),
        SqlExpr::TypedString(ts) => bind_typed_string(ts, diagnostics),
        SqlExpr::UnaryOp { op, expr } => bind_unary(*op, expr, diagnostics, context),
        SqlExpr::BinaryOp { left, op, right } => bind_binary(left, op, right, diagnostics, context),
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => bind_case(
            operand.as_deref(),
            conditions,
            else_result.as_deref(),
            diagnostics,
            context,
        ),
        SqlExpr::Function(func) => bind_function(func, diagnostics, context),
        SqlExpr::IsNull(_)
        | SqlExpr::IsNotNull(_)
        | SqlExpr::IsTrue(_)
        | SqlExpr::IsNotTrue(_)
        | SqlExpr::IsFalse(_)
        | SqlExpr::IsNotFalse(_)
        | SqlExpr::IsDistinctFrom(_, _)
        | SqlExpr::IsNotDistinctFrom(_, _)
        | SqlExpr::Between { .. }
        | SqlExpr::In { .. }
        | SqlExpr::Like { .. }
        | SqlExpr::ILike { .. } => bind_predicate_expr(expr, diagnostics, context),
        _ => bind_extended_expr(expr, diagnostics, context),
    }
}

fn bind_predicate_expr(
    expr: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    match expr {
        SqlExpr::IsNull(inner) => Ok(LogicalExpr::Unary {
            op: UnaryOp::IsNull,
            expr: Box::new(bind_ast_expr(inner, diagnostics, context)?),
        }),
        SqlExpr::IsNotNull(inner) => Ok(LogicalExpr::Unary {
            op: UnaryOp::IsNotNull,
            expr: Box::new(bind_ast_expr(inner, diagnostics, context)?),
        }),
        SqlExpr::IsTrue(inner) => Ok(LogicalExpr::IsDistinctFrom {
            left: Box::new(bind_ast_expr(inner, diagnostics, context)?),
            right: Box::new(LogicalExpr::Literal(ScalarValue::Boolean(true))),
            negated: true,
        }),
        SqlExpr::IsNotTrue(inner) => Ok(LogicalExpr::IsDistinctFrom {
            left: Box::new(bind_ast_expr(inner, diagnostics, context)?),
            right: Box::new(LogicalExpr::Literal(ScalarValue::Boolean(true))),
            negated: false,
        }),
        SqlExpr::IsFalse(inner) => Ok(LogicalExpr::IsDistinctFrom {
            left: Box::new(bind_ast_expr(inner, diagnostics, context)?),
            right: Box::new(LogicalExpr::Literal(ScalarValue::Boolean(false))),
            negated: true,
        }),
        SqlExpr::IsNotFalse(inner) => Ok(LogicalExpr::IsDistinctFrom {
            left: Box::new(bind_ast_expr(inner, diagnostics, context)?),
            right: Box::new(LogicalExpr::Literal(ScalarValue::Boolean(false))),
            negated: false,
        }),
        SqlExpr::IsDistinctFrom(left, right) | SqlExpr::IsNotDistinctFrom(left, right) => {
            let (left, right) = bind_comparison(left, right, diagnostics, context)?;
            Ok(LogicalExpr::IsDistinctFrom {
                left,
                right,
                negated: matches!(expr, SqlExpr::IsNotDistinctFrom(..)),
            })
        }
        SqlExpr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let expr = Box::new(bind_ast_expr(expr, diagnostics, context)?);
            let low = Box::new(bind_operand(&expr, low, diagnostics, context)?);
            let high = Box::new(bind_operand(&expr, high, diagnostics, context)?);
            Ok(LogicalExpr::Between {
                expr,
                low,
                high,
                negated: *negated,
            })
        }
        SqlExpr::In {
            expr,
            target,
            negated,
            global,
        } => bind_in_expr(expr, target, *negated, *global, diagnostics, context),
        SqlExpr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char,
        } => bind_like_expr(
            expr,
            pattern,
            escape_char.as_deref(),
            *negated,
            false,
            diagnostics,
            context,
        ),
        SqlExpr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char,
        } => bind_like_expr(
            expr,
            pattern,
            escape_char.as_deref(),
            *negated,
            true,
            diagnostics,
            context,
        ),
        other => {
            let msg = format!("unsupported SQL predicate expression syntax `{other}`");
            diagnostics.push(unsupported_diag("sql.expression", &msg));
            Err(unsupported_sql_error(&msg))
        }
    }
}

fn bind_extended_expr(
    expr: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    match expr {
        SqlExpr::Cast {
            kind,
            expr,
            data_type,
            format,
        } => {
            if format.is_some() {
                return Err(unsupported_sql_error(
                    "CAST(... FORMAT ...) is not admitted",
                ));
            }
            let try_cast = matches!(kind, CastKind::TryCast | CastKind::SafeCast);
            let mut input = Box::new(bind_ast_expr(expr, diagnostics, context)?);
            let target_dtype = normalize_sql_dtype(data_type, diagnostics)?;
            cast_literal::preserve_number(&target_dtype, expr, &mut input);
            Ok(LogicalExpr::Cast {
                expr: input,
                target_dtype,
                try_cast,
            })
        }
        SqlExpr::Extract { .. }
        | SqlExpr::Trim { .. }
        | SqlExpr::Substring { .. }
        | SqlExpr::Position { .. } => bind_text_special_expr(expr, diagnostics, context),
        SqlExpr::Exists { subquery, negated } => Ok(LogicalExpr::Exists {
            subquery: Box::new(bind_ast_query(subquery, diagnostics, context)?),
            negated: *negated,
        }),
        SqlExpr::Subquery(query) => Ok(LogicalExpr::ScalarSubquery(Box::new(bind_ast_query(
            query,
            diagnostics,
            context,
        )?))),
        SqlExpr::Interval(interval) => {
            let value = match interval.value.as_ref() {
                SqlExpr::Value(v) => match &v.value {
                    SqlValue::SingleQuotedString(s) | SqlValue::Number(s, _) => s.clone(),
                    other => other.to_string(),
                },
                other => other.to_string(),
            };
            Ok(LogicalExpr::Interval {
                value,
                unit: interval.leading_field.as_ref().map(ToString::to_string),
            })
        }
        SqlExpr::Array(arr) => Ok(LogicalExpr::Array(
            arr.elem
                .iter()
                .map(|e| bind_ast_expr(e, diagnostics, context))
                .collect::<Result<Vec<_>>>()?,
        )),
        SqlExpr::Tuple(items) => Ok(LogicalExpr::Tuple(
            items
                .iter()
                .map(|e| bind_ast_expr(e, diagnostics, context))
                .collect::<Result<Vec<_>>>()?,
        )),
        SqlExpr::Wildcard(_) => Ok(LogicalExpr::Wildcard { qualifier: None }),
        SqlExpr::QualifiedWildcard(name, _) => Ok(LogicalExpr::Wildcard {
            qualifier: Some(decode_wildcard_qualifier(name)?),
        }),
        SqlExpr::Collate { collation, .. } => {
            let msg = format!(
                "SQL COLLATE, ILIKE, and locale-aware collation/case-folding semantics are not admitted (found COLLATE {collation}); UTF-8 comparisons remain codepoint comparisons"
            );
            Err(unavailable_sql_feature(diagnostics, "sql.collate", &msg))
        }
        SqlExpr::AtTimeZone { .. } => {
            let msg =
                "timezone database semantics are not admitted; use UTC or naive timestamp_micros";
            Err(unavailable_sql_feature(
                diagnostics,
                "sql.timezone_dtype",
                msg,
            ))
        }
        SqlExpr::AnyOp { .. } | SqlExpr::AllOp { .. } => Err(unsupported_sql_error(&format!(
            "quantified comparison `{expr}` requires specialized native subquery lowering"
        ))),
        other => {
            let msg = format!("unsupported SQL expression syntax `{other}`");
            diagnostics.push(unsupported_diag("sql.expression", &msg));
            Err(unsupported_sql_error(&msg))
        }
    }
}

/// Resolve SQL EXTRACT fields to the same typed declarations as scalar calls.
#[must_use]
pub fn extract_kernel(field: &str) -> Option<&'static str> {
    match field.to_ascii_lowercase().as_str() {
        "year" => Some("date_year"),
        "month" => Some("date_month"),
        "day" => Some("date_day"),
        "minute" => Some("extract_minute"),
        _ => None,
    }
}

fn bind_text_special_expr(
    expr: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    match expr {
        SqlExpr::Extract { field, expr, .. } => Ok(LogicalExpr::Function {
            name: extract_kernel(&field.to_string())
                .ok_or_else(|| {
                    unsupported_sql_error("EXTRACT requires year, month, day or minute")
                })?
                .to_owned(),
            args: vec![bind_ast_expr(expr, diagnostics, context)?],
            distinct: false,
            filter: None,
            order_by: Vec::new(),
            over: None,
        }),
        SqlExpr::Trim {
            expr,
            trim_where,
            trim_what,
            trim_characters,
        } => bind_trim(
            expr,
            *trim_where,
            trim_what.as_deref(),
            trim_characters.as_deref(),
            diagnostics,
            context,
        ),
        SqlExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => bind_substring(
            expr,
            substring_from.as_deref(),
            substring_for.as_deref(),
            diagnostics,
            context,
        ),
        SqlExpr::Position { expr, r#in } => Ok(LogicalExpr::Function {
            name: "position".to_string(),
            args: vec![
                bind_ast_expr(expr, diagnostics, context)?,
                bind_ast_expr(r#in, diagnostics, context)?,
            ],
            distinct: false,
            filter: None,
            order_by: Vec::new(),
            over: None,
        }),
        _ => unreachable!("non-text-special expr dispatched to bind_text_special_expr"),
    }
}

fn bind_compound_identifier(parts: &[ast::Ident]) -> Result<LogicalExpr> {
    match parts {
        [] => Err(unsupported_sql_error("empty identifier reference")),
        [only] => Ok(LogicalExpr::Column {
            qualifier: None,
            name: only.value.clone(),
        }),
        [qualifier, name] => Ok(LogicalExpr::Column {
            qualifier: Some(qualifier.value.clone()),
            name: name.value.clone(),
        }),
        _ => Err(unsupported_sql_error(
            "qualified columns admit at most <alias>.<column> syntax",
        )),
    }
}

fn bind_value(value: &SqlValue, diagnostics: &mut Vec<Diagnostic>) -> Result<LogicalExpr> {
    match value {
        SqlValue::Null => Ok(LogicalExpr::Literal(ScalarValue::Null)),
        SqlValue::Boolean(b) => Ok(LogicalExpr::Literal(ScalarValue::Boolean(*b))),
        SqlValue::Number(raw, _) => {
            if let Ok(i) = raw.parse::<i64>() {
                Ok(LogicalExpr::Literal(ScalarValue::Int64(i)))
            } else if let Ok(u) = raw.parse::<u64>() {
                Ok(LogicalExpr::Literal(ScalarValue::UInt64(u)))
            } else if let Ok(f) = raw.parse::<f64>()
                && f.is_finite()
            {
                Ok(LogicalExpr::Literal(ScalarValue::Float64(f)))
            } else {
                Err(unsupported_sql_error(&format!(
                    "numeric literal `{raw}` exceeds admitted int64/uint64/finite float64 range"
                )))
            }
        }
        SqlValue::SingleQuotedString(s) => Ok(LogicalExpr::Literal(ScalarValue::Utf8(s.clone()))),
        SqlValue::HexStringLiteral(hex) => {
            let bytes = decode_hex_bytes(hex)?;
            Ok(LogicalExpr::Literal(ScalarValue::Binary(bytes)))
        }
        SqlValue::Placeholder(raw) => {
            if let Some(name) = raw.strip_prefix(':') {
                validate_named_param(name)?;
                Ok(LogicalExpr::Parameter(name.to_string()))
            } else {
                let msg =
                    "positional parameters are not admitted; use named scalar parameters :name";
                diagnostics.push(unsupported_diag("sql.positional_parameter", msg));
                Err(unsupported_sql_error(msg))
            }
        }
        other => {
            let msg = format!("unsupported SQL literal `{other}`");
            diagnostics.push(unsupported_diag("sql.literal", &msg));
            Err(unsupported_sql_error(&msg))
        }
    }
}

fn bind_typed_string(
    ts: &ast::TypedString,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<LogicalExpr> {
    let raw_str = match &ts.value.value {
        SqlValue::SingleQuotedString(s) => s.as_str(),
        _ => {
            return Err(unsupported_sql_error(
                "typed literal requires a single-quoted string",
            ));
        }
    };
    let dtype_label = normalize_sql_dtype(&ts.data_type, diagnostics)?;
    match dtype_label.as_str() {
        "date32" => {
            let days = parse_iso_date32(raw_str)?;
            Ok(LogicalExpr::Literal(ScalarValue::Date32(days)))
        }
        "timestamp_micros" => {
            let micros = parse_iso_timestamp_micros(raw_str)?;
            Ok(LogicalExpr::Literal(ScalarValue::TimestampMicros(micros)))
        }
        "binary" => Ok(LogicalExpr::Literal(ScalarValue::Binary(
            raw_str.as_bytes().to_vec(),
        ))),
        _ => Ok(LogicalExpr::Cast {
            expr: Box::new(LogicalExpr::Literal(ScalarValue::Utf8(raw_str.to_string()))),
            target_dtype: dtype_label,
            try_cast: false,
        }),
    }
}

fn bind_unary(
    op: SqlUnaryOp,
    expr: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    if matches!(op, SqlUnaryOp::Minus)
        && let SqlExpr::Value(v) = expr
        && let SqlValue::Number(raw, _) = &v.value
    {
        let signed = format!("-{raw}");
        if let Ok(i) = signed.parse::<i64>() {
            return Ok(LogicalExpr::Literal(ScalarValue::Int64(i)));
        }
        if let Ok(f) = signed.parse::<f64>()
            && f.is_finite()
        {
            return Ok(LogicalExpr::Literal(ScalarValue::Float64(f)));
        }
    }
    let inner = bind_ast_expr(expr, diagnostics, context)?;
    match op {
        SqlUnaryOp::Plus => Ok(inner),
        SqlUnaryOp::Minus => Ok(LogicalExpr::Unary {
            op: UnaryOp::Negate,
            expr: Box::new(inner),
        }),
        SqlUnaryOp::Not => Ok(LogicalExpr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(inner),
        }),
        other => {
            let msg = format!("unsupported SQL unary operator `{other}`");
            diagnostics.push(unsupported_diag("sql.unary_operator", &msg));
            Err(unsupported_sql_error(&msg))
        }
    }
}

fn bind_operand(
    peer: &LogicalExpr,
    raw: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    let mut operand = bind_ast_expr(raw, diagnostics, context)?;
    cast_literal::comparison(peer, raw, &mut operand, diagnostics)?;
    cast_literal::preserve_fraction(raw, &mut operand);
    Ok(operand)
}

fn bind_comparison(
    left: &SqlExpr,
    right: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<(Box<LogicalExpr>, Box<LogicalExpr>)> {
    let mut lhs = Box::new(bind_ast_expr(left, diagnostics, context)?);
    let rhs = Box::new(bind_operand(&lhs, right, diagnostics, context)?);
    cast_literal::comparison(&rhs, left, &mut lhs, diagnostics)?;
    cast_literal::preserve_fraction(left, &mut lhs);
    Ok((lhs, rhs))
}

fn bind_binary(
    left: &SqlExpr,
    op: &SqlBinaryOp,
    right: &SqlExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    let comparison = match op {
        SqlBinaryOp::Eq => Some(ComparisonOp::Eq),
        SqlBinaryOp::NotEq => Some(ComparisonOp::NotEq),
        SqlBinaryOp::Lt => Some(ComparisonOp::Lt),
        SqlBinaryOp::LtEq => Some(ComparisonOp::LtEq),
        SqlBinaryOp::Gt => Some(ComparisonOp::Gt),
        SqlBinaryOp::GtEq => Some(ComparisonOp::GtEq),
        _ => None,
    };
    if let Some(op) = comparison {
        let (left, right) = bind_comparison(left, right, diagnostics, context)?;
        return Ok(LogicalExpr::Compare { left, op, right });
    }
    let mut lhs = Box::new(bind_ast_expr(left, diagnostics, context)?);
    let mut rhs = Box::new(bind_ast_expr(right, diagnostics, context)?);
    cast_literal::preserve_fraction(left, &mut lhs);
    cast_literal::preserve_fraction(right, &mut rhs);
    match op {
        SqlBinaryOp::Plus => Ok(LogicalExpr::Binary {
            left: lhs,
            op: BinaryOp::Add,
            right: rhs,
        }),
        SqlBinaryOp::Minus => Ok(LogicalExpr::Binary {
            left: lhs,
            op: BinaryOp::Subtract,
            right: rhs,
        }),
        SqlBinaryOp::Multiply => Ok(LogicalExpr::Binary {
            left: lhs,
            op: BinaryOp::Multiply,
            right: rhs,
        }),
        SqlBinaryOp::Divide => Ok(LogicalExpr::Binary {
            left: lhs,
            op: BinaryOp::Divide,
            right: rhs,
        }),
        SqlBinaryOp::Modulo => Ok(LogicalExpr::Binary {
            left: lhs,
            op: BinaryOp::Remainder,
            right: rhs,
        }),
        SqlBinaryOp::And => Ok(LogicalExpr::Binary {
            left: lhs,
            op: BinaryOp::And,
            right: rhs,
        }),
        SqlBinaryOp::Or => Ok(LogicalExpr::Binary {
            left: lhs,
            op: BinaryOp::Or,
            right: rhs,
        }),
        SqlBinaryOp::StringConcat => Ok(LogicalExpr::Function {
            name: "concat".to_string(),
            args: vec![*lhs, *rhs],
            distinct: false,
            filter: None,
            order_by: Vec::new(),
            over: None,
        }),
        other => {
            let msg = format!("unsupported SQL binary operator `{other}`");
            diagnostics.push(unsupported_diag("sql.binary_operator", &msg));
            Err(unsupported_sql_error(&msg))
        }
    }
}

fn bind_in_expr(
    expr: &SqlExpr,
    target: &InTarget,
    negated: bool,
    global: bool,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    if global {
        return Err(unsupported_sql_error(
            "GLOBAL IN modifier is not admitted; use ordinary IN",
        ));
    }
    let lhs = Box::new(bind_ast_expr(expr, diagnostics, context)?);
    match target {
        InTarget::List(items) => Ok(LogicalExpr::InList {
            list: items
                .iter()
                .map(|item| bind_operand(&lhs, item, diagnostics, context))
                .collect::<Result<Vec<_>>>()?,
            expr: lhs,
            negated,
        }),
        InTarget::Subquery(query) => Ok(LogicalExpr::InSubquery {
            expr: lhs,
            subquery: Box::new(bind_ast_query(query, diagnostics, context)?),
            negated,
        }),
        other => Err(unsupported_sql_error(&format!(
            "unsupported IN target `{other}`"
        ))),
    }
}

fn bind_like_expr(
    expr: &SqlExpr,
    pattern: &SqlExpr,
    escape_char: Option<&SqlExpr>,
    negated: bool,
    case_insensitive: bool,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    let escape = match escape_char {
        Some(SqlExpr::Value(v)) => match &v.value {
            SqlValue::SingleQuotedString(s) => Some(s.clone()),
            _ => return Err(unsupported_sql_error("LIKE ESCAPE must be a string")),
        },
        Some(_) => return Err(unsupported_sql_error("LIKE ESCAPE must be a string")),
        None => None,
    };
    Ok(LogicalExpr::Like {
        expr: Box::new(bind_ast_expr(expr, diagnostics, context)?),
        pattern: Box::new(bind_ast_expr(pattern, diagnostics, context)?),
        escape,
        negated,
        case_insensitive,
    })
}

fn bind_case(
    operand: Option<&SqlExpr>,
    conditions: &[ast::CaseWhen],
    else_result: Option<&SqlExpr>,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    // Each ordered WHEN introduces a nested native conditional. Its
    // first-match semantics do not permit balancing like AND or OR.
    if conditions.len() > super::MAX_SQL_NESTING_DEPTH {
        return Err(depth_error(diagnostics));
    }
    let operand = operand
        .map(|expr| bind_ast_expr(expr, diagnostics, context).map(Box::new))
        .transpose()?;
    let when_then = conditions
        .iter()
        .map(|branch| {
            Ok((
                bind_ast_expr(&branch.condition, diagnostics, context)?,
                bind_ast_expr(&branch.result, diagnostics, context)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let else_expr = else_result
        .map(|expr| bind_ast_expr(expr, diagnostics, context).map(Box::new))
        .transpose()?;
    Ok(LogicalExpr::Case {
        operand,
        when_then,
        else_expr,
    })
}

fn validate_null_treatment(
    nt: ast::NullTreatment,
    fn_lower: &str,
    has_over: bool,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<()> {
    match nt {
        ast::NullTreatment::IgnoreNulls => {
            let msg = "window and aggregate IGNORE NULLS modifiers are not admitted";
            Err(unavailable_sql_feature(diagnostics, "sql.function", msg))
        }
        ast::NullTreatment::RespectNulls => {
            if has_over
                && matches!(
                    fn_lower,
                    "first_value" | "last_value" | "nth_value" | "lag" | "lead"
                )
            {
                Ok(())
            } else {
                let msg = "RESPECT NULLS is only admitted on window navigation functions";
                Err(unavailable_sql_feature(diagnostics, "sql.function", msg))
            }
        }
    }
}

fn bind_function_arg_list(
    list: &ast::FunctionArgumentList,
    fn_lower: &str,
    has_over: bool,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<(Vec<LogicalExpr>, bool, Vec<LogicalSortKey>)> {
    let distinct = matches!(
        list.duplicate_treatment,
        Some(ast::DuplicateTreatment::Distinct)
    );
    let mut args = Vec::with_capacity(list.args.len());
    for arg in &list.args {
        args.push(bind_function_arg(arg, diagnostics, context)?);
    }
    let mut order_by = Vec::new();
    for clause in &list.clauses {
        match clause {
            FunctionArgumentClause::OrderBy(keys) => {
                for key in keys {
                    order_by.push(bind_sort_key(key, diagnostics, context)?);
                }
            }
            FunctionArgumentClause::Separator(sep) => {
                let SqlValue::SingleQuotedString(text) = &sep.value else {
                    return Err(unsupported_sql_error(
                        "SEPARATOR clause requires a single-quoted string literal",
                    ));
                };
                args.push(LogicalExpr::Literal(ScalarValue::Utf8(text.clone())));
            }
            FunctionArgumentClause::IgnoreOrRespectNulls(nt) => {
                validate_null_treatment(*nt, fn_lower, has_over, diagnostics)?;
            }
            other => {
                return Err(unsupported_sql_error(&format!(
                    "unsupported function argument clause `{other}`"
                )));
            }
        }
    }
    Ok((args, distinct, order_by))
}

pub(super) fn function_location(func: &ast::Function) -> Option<sqlparser::tokenizer::Location> {
    func.name.0.first().map(|part| match part {
        ast::ObjectNamePart::Identifier(ident) => ident.span.start,
        ast::ObjectNamePart::Function(fn_part) => fn_part.name.span.start,
    })
}

fn bind_function(
    func: &ast::Function,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    if func.uses_odbc_syntax {
        return Err(unsupported_sql_error(
            "ODBC `{fn ...}` function syntax is not admitted",
        ));
    }
    if !matches!(func.parameters, FunctionArguments::None) {
        return Err(unsupported_sql_error(
            "parametric SQL function syntax is not admitted",
        ));
    }
    let fn_name = decode_object_name_value(&func.name);
    let fn_lower = fn_name.to_ascii_lowercase();
    let has_over = func.over.is_some();
    if let Some(nt) = func.null_treatment {
        validate_null_treatment(nt, &fn_lower, has_over, diagnostics)?;
    }

    let mut args = Vec::new();
    let mut distinct = false;
    let mut order_by = Vec::new();
    match &func.args {
        FunctionArguments::None => {}
        FunctionArguments::Subquery(query) => {
            args.push(LogicalExpr::ScalarSubquery(Box::new(bind_ast_query(
                query,
                diagnostics,
                context,
            )?)));
        }
        FunctionArguments::List(list) => {
            (args, distinct, order_by) =
                bind_function_arg_list(list, &fn_lower, has_over, diagnostics, context)?;
        }
    }
    let filter = func
        .filter
        .as_deref()
        .map(|expr| bind_ast_expr(expr, diagnostics, context).map(Box::new))
        .transpose()?;
    for key in &func.within_group {
        order_by.push(bind_sort_key(key, diagnostics, context)?);
    }
    let fn_start_loc = function_location(func);
    let mut over = func
        .over
        .as_ref()
        .map(|window| bind_window_type(window, diagnostics, context))
        .transpose()?;
    if let Some(label) = fn_start_loc.and_then(|loc| context.windows.consume_inline(loc)) {
        let has_local_frame = matches!(
            &func.over,
            Some(WindowType::WindowSpec(raw_spec)) if raw_spec.window_frame.is_some()
        );
        let Some(frame) = over.as_mut().and_then(|spec| spec.frame.as_mut()) else {
            let msg =
                "window EXCLUDE clause requires an explicit ROWS, RANGE, or GROUPS window frame";
            diagnostics.push(unsupported_diag("sql.window_exclude", msg));
            return Err(unsupported_sql_error(msg));
        };
        if !has_local_frame {
            let msg =
                "window EXCLUDE clause requires an explicit ROWS, RANGE, or GROUPS window frame";
            diagnostics.push(unsupported_diag("sql.window_exclude", msg));
            return Err(unsupported_sql_error(msg));
        }
        frame.exclusion = Some(label);
    }
    Ok(LogicalExpr::Function {
        name: fn_name,
        args,
        distinct,
        filter,
        order_by,
        over,
    })
}

pub(crate) fn bind_function_arg(
    arg: &FunctionArg,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    match arg {
        FunctionArg::Unnamed(expr) => match expr {
            FunctionArgExpr::Expr(e) => bind_ast_expr(e, diagnostics, context),
            FunctionArgExpr::Wildcard => Ok(LogicalExpr::Wildcard { qualifier: None }),
            FunctionArgExpr::WildcardWithOptions(opts) => {
                crate::sql_binder::validate_wildcard_options(opts, diagnostics)?;
                Ok(LogicalExpr::Wildcard { qualifier: None })
            }
            FunctionArgExpr::QualifiedWildcard(name) => Ok(LogicalExpr::Wildcard {
                qualifier: Some(decode_wildcard_qualifier(name)?),
            }),
        },
        FunctionArg::Named { .. } | FunctionArg::ExprNamed { .. } => {
            let msg = "named SQL function arguments are not admitted; pass positional arguments";
            Err(unavailable_sql_feature(diagnostics, "sql.function", msg))
        }
    }
}

fn bind_trim(
    expr: &SqlExpr,
    trim_where: Option<TrimWhereField>,
    trim_what: Option<&SqlExpr>,
    trim_characters: Option<&[SqlExpr]>,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    let fn_name = match trim_where {
        Some(TrimWhereField::Leading) => "ltrim",
        Some(TrimWhereField::Trailing) => "rtrim",
        Some(TrimWhereField::Both) | None => "trim",
    };
    let mut args = vec![bind_ast_expr(expr, diagnostics, context)?];
    if let Some(what) = trim_what {
        args.push(bind_ast_expr(what, diagnostics, context)?);
    } else if let Some(chars) = trim_characters {
        for ch in chars {
            args.push(bind_ast_expr(ch, diagnostics, context)?);
        }
    }
    Ok(LogicalExpr::Function {
        name: fn_name.to_string(),
        args,
        distinct: false,
        filter: None,
        order_by: Vec::new(),
        over: None,
    })
}

fn bind_substring(
    expr: &SqlExpr,
    from: Option<&SqlExpr>,
    len: Option<&SqlExpr>,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalExpr> {
    let mut args = vec![bind_ast_expr(expr, diagnostics, context)?];
    match (from, len) {
        (Some(from), Some(len)) => {
            args.push(bind_ast_expr(from, diagnostics, context)?);
            args.push(bind_ast_expr(len, diagnostics, context)?);
        }
        (Some(from), None) => {
            args.push(bind_ast_expr(from, diagnostics, context)?);
        }
        (None, Some(len)) => {
            // SQL `SUBSTRING(str FOR len)` omits `FROM`, so default start is 1-based offset 1.
            args.push(LogicalExpr::Literal(ScalarValue::Int64(1)));
            args.push(bind_ast_expr(len, diagnostics, context)?);
        }
        (None, None) => {
            return Err(unsupported_sql_error(
                "SUBSTRING requires at least a FROM or FOR argument",
            ));
        }
    }
    Ok(LogicalExpr::Function {
        name: "substring".to_string(),
        args,
        distinct: false,
        filter: None,
        order_by: Vec::new(),
        over: None,
    })
}

pub(crate) fn bind_sort_key(
    key: &ast::OrderByExpr,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalSortKey> {
    if key.with_fill.is_some() {
        let msg = "ORDER BY WITH FILL is not admitted";
        return Err(unavailable_sql_feature(diagnostics, "sql.order_by", msg));
    }
    let descending = match &key.options.sort {
        None | Some(ast::OrderBySort::Asc) => false,
        Some(ast::OrderBySort::Desc) => true,
        Some(ast::OrderBySort::Using(op)) => {
            let msg = format!("ORDER BY USING `{op}` is not admitted");
            return Err(unavailable_sql_feature(diagnostics, "sql.order_by", &msg));
        }
    };
    Ok(LogicalSortKey {
        expr: bind_ast_expr(&key.expr, diagnostics, context)?,
        descending,
        nulls_first: key.options.nulls_first,
    })
}

pub(crate) fn bind_window_spec_ast(
    spec: &ast::WindowSpec,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalWindowSpec> {
    let partition_by = spec
        .partition_by
        .iter()
        .map(|e| bind_ast_expr(e, diagnostics, context))
        .collect::<Result<Vec<_>>>()?;
    let order_by = spec
        .order_by
        .iter()
        .map(|k| bind_sort_key(k, diagnostics, context))
        .collect::<Result<Vec<_>>>()?;
    let frame = spec
        .window_frame
        .as_ref()
        .map(|f| -> Result<LogicalWindowFrame> {
            let units = match f.units {
                WindowFrameUnits::Rows => LogicalWindowUnits::Rows,
                WindowFrameUnits::Range => LogicalWindowUnits::Range,
                WindowFrameUnits::Groups => LogicalWindowUnits::Groups,
            };
            Ok(LogicalWindowFrame {
                units,
                start: f.start_bound.to_string(),
                end: f.end_bound.as_ref().map(ToString::to_string),
                exclusion: None,
            })
        })
        .transpose()?;
    Ok(LogicalWindowSpec {
        name: spec.window_name.as_ref().map(|n| n.value.clone()),
        partition_by,
        order_by,
        frame,
    })
}

fn bind_window_type(
    window: &WindowType,
    diagnostics: &mut Vec<Diagnostic>,
    context: &mut BindContext,
) -> Result<LogicalWindowSpec> {
    match window {
        WindowType::WindowSpec(spec) => bind_window_spec_ast(spec, diagnostics, context),
        WindowType::NamedWindow(ident) => Ok(LogicalWindowSpec {
            name: Some(ident.value.clone()),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
        }),
    }
}

fn format_decimal128_dtype(
    precision: u64,
    scale: i64,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<String> {
    if !(1..=38).contains(&precision) || scale < 0 {
        let msg = format!(
            "decimal CAST precision/scale must satisfy 1 <= precision <= 38 and 0 <= scale <= precision (got decimal128({precision},{scale}))"
        );
        diagnostics.push(unsupported_diag("sql.decimal_bounds", &msg));
        return Err(unsupported_sql_error(&msg));
    }
    let scale_u64 = u64::try_from(scale).map_err(|_| {
        unsupported_sql_error(&format!(
            "decimal CAST precision/scale must satisfy 1 <= precision <= 38 and 0 <= scale <= precision (got decimal128({precision},{scale}))"
        ))
    })?;
    if scale_u64 > precision {
        let msg = format!(
            "decimal CAST precision/scale must satisfy 1 <= precision <= 38 and 0 <= scale <= precision (got decimal128({precision},{scale}))"
        );
        diagnostics.push(unsupported_diag("sql.decimal_bounds", &msg));
        return Err(unsupported_sql_error(&msg));
    }
    Ok(format!("decimal128({precision},{scale})"))
}

fn normalize_decimal128_label(
    raw: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<Option<String>> {
    let normalized = raw
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();
    let Some(rest) = normalized.strip_prefix("decimal128(") else {
        return Ok(None);
    };
    let Some(args) = rest.strip_suffix(')') else {
        return Err(unsupported_sql_error(
            "decimal128 cast targets require decimal128(<precision>,<scale>)",
        ));
    };
    let Some((p_raw, s_raw)) = args.split_once(',') else {
        return Err(unsupported_sql_error(
            "decimal128 cast targets require decimal128(<precision>,<scale>)",
        ));
    };
    let precision = p_raw.parse::<u64>().map_err(|_| {
        unsupported_sql_error("decimal128 precision must be an integer between 1 and 38")
    })?;
    let scale = s_raw.parse::<i64>().map_err(|_| {
        unsupported_sql_error("decimal128 scale must be an integer between 0 and precision")
    })?;
    format_decimal128_dtype(precision, scale, diagnostics).map(Some)
}

fn normalize_sql_dtype(dtype: &SqlDataType, diagnostics: &mut Vec<Diagnostic>) -> Result<String> {
    match dtype {
        SqlDataType::Boolean | SqlDataType::Bool => Ok("boolean".to_string()),
        SqlDataType::BigInt(None)
        | SqlDataType::Int64
        | SqlDataType::Int(None)
        | SqlDataType::Integer(None) => Ok("int64".to_string()),
        SqlDataType::BigIntUnsigned(None) | SqlDataType::UInt64 => Ok("uint64".to_string()),
        SqlDataType::Double(ast::ExactNumberInfo::None)
        | SqlDataType::DoublePrecision
        | SqlDataType::Float(ast::ExactNumberInfo::None)
        | SqlDataType::Float64 => Ok("float64".to_string()),
        SqlDataType::Varchar(None) | SqlDataType::Text | SqlDataType::String(None) => {
            Ok("utf8".to_string())
        }
        SqlDataType::Binary(None)
        | SqlDataType::Varbinary(None)
        | SqlDataType::Blob(None)
        | SqlDataType::Bytea => Ok("binary".to_string()),
        SqlDataType::Date | SqlDataType::Date32 => Ok("date32".to_string()),
        SqlDataType::Timestamp(prec, tz) => {
            if !matches!(
                tz,
                ast::TimezoneInfo::None | ast::TimezoneInfo::WithoutTimeZone
            ) {
                let msg = "timezone database semantics are not admitted; use UTC or naive timestamp_micros";
                return Err(unavailable_sql_feature(
                    diagnostics,
                    "sql.timezone_dtype",
                    msg,
                ));
            }
            match prec {
                None | Some(6) => Ok("timestamp_micros".to_string()),
                Some(p) => {
                    let msg = format!(
                        "SQL TIMESTAMP({p}) precision is not admitted; use TIMESTAMP or TIMESTAMP(6)"
                    );
                    Err(unavailable_sql_feature(
                        diagnostics,
                        "sql.timestamp_precision",
                        &msg,
                    ))
                }
            }
        }
        SqlDataType::Decimal(info) | SqlDataType::Numeric(info) => match info {
            ast::ExactNumberInfo::PrecisionAndScale(p, s) => {
                format_decimal128_dtype(*p, *s, diagnostics)
            }
            ast::ExactNumberInfo::Precision(p) => format_decimal128_dtype(*p, 0, diagnostics),
            ast::ExactNumberInfo::None => Ok("decimal128(38,0)".to_string()),
        },
        SqlDataType::Union(_) => {
            let msg = "union dtype casts are not admitted by the current complex dtype profile";
            Err(unavailable_sql_feature(diagnostics, "sql.union_dtype", msg))
        }
        SqlDataType::Custom(..) => normalize_custom_sql_dtype(dtype, diagnostics),
        other => {
            let msg = format!("unsupported SQL data type `{other}`");
            diagnostics.push(unsupported_diag("sql.dtype", &msg));
            Err(unsupported_sql_error(&msg))
        }
    }
}

fn normalize_custom_sql_dtype(
    dtype: &SqlDataType,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<String> {
    let raw = dtype.to_string();
    if let Some(canon) = normalize_decimal128_label(&raw, diagnostics)? {
        return Ok(canon);
    }
    if let Some(temporal) = shardloom_core::temporal::TemporalDType::parse_declaration(&raw) {
        return Ok(temporal.as_str().to_string());
    }
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "boolean" | "bool" => Ok("boolean".to_string()),
        "int64" => Ok("int64".to_string()),
        "uint64" => Ok("uint64".to_string()),
        "float64" => Ok("float64".to_string()),
        "utf8" => Ok("utf8".to_string()),
        "binary" => Ok("binary".to_string()),
        "date32" => Ok("date32".to_string()),
        "timestamp_micros" => Ok("timestamp_micros".to_string()),
        "timestamptz" | "timestamp_tz" => {
            let msg =
                "timezone database semantics are not admitted; use UTC or naive timestamp_micros";
            Err(unavailable_sql_feature(
                diagnostics,
                "sql.timezone_dtype",
                msg,
            ))
        }
        s if s == "union" || s.starts_with("union<") || s.starts_with("union(") => {
            let msg = "union dtype casts are not admitted by the current complex dtype profile";
            Err(unavailable_sql_feature(diagnostics, "sql.union_dtype", msg))
        }
        _ => {
            let msg = format!("unsupported SQL data type `{dtype}`");
            diagnostics.push(unsupported_diag("sql.dtype", &msg));
            Err(unsupported_sql_error(&msg))
        }
    }
}

/// Parses a normalized core `DType` label into a [`LogicalDType`].
///
/// # Errors
/// Returns [`ShardLoomError::NotImplemented`] when `label` is not an admitted
/// core dtype string.
pub fn parse_core_dtype_label(label: &str) -> Result<LogicalDType> {
    let mut diagnostics = Vec::new();
    if let Some(canon) = normalize_decimal128_label(label, &mut diagnostics)? {
        return Ok(LogicalDType::Extension(canon));
    }
    if let Some(temporal) = shardloom_core::temporal::TemporalDType::parse_declaration(label) {
        return Ok(temporal.logical());
    }
    match label {
        "boolean" => Ok(LogicalDType::Boolean),
        "int64" => Ok(LogicalDType::Int64),
        "uint64" => Ok(LogicalDType::UInt64),
        "float64" => Ok(LogicalDType::Float64),
        "utf8" => Ok(LogicalDType::Utf8),
        "binary" => Ok(LogicalDType::Binary),
        "date32" => Ok(LogicalDType::Date32),
        "timestamp_micros" => Ok(LogicalDType::TimestampMicros),
        other => Err(unsupported_sql_error(&format!(
            "unsupported cast target type `{other}`"
        ))),
    }
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return Err(unsupported_sql_error(
            "binary hex literals require an even number of hexadecimal digits",
        ));
    }
    hex.as_bytes()
        .chunks(2)
        .map(|pair| {
            let text = std::str::from_utf8(pair).map_err(|_| {
                unsupported_sql_error("binary hex literals admit hexadecimal digits only")
            })?;
            u8::from_str_radix(text, 16).map_err(|_| {
                unsupported_sql_error("binary hex literals admit hexadecimal digits only")
            })
        })
        .collect()
}

fn validate_named_param(name: &str) -> Result<()> {
    let valid = !name.is_empty()
        && name
            .chars()
            .next()
            .is_some_and(|ch| ch == '_' || ch.is_ascii_alphabetic())
        && name
            .chars()
            .all(|ch| ch == '_' || ch.is_ascii_alphanumeric());
    if !valid {
        return Err(unsupported_sql_error(&format!(
            "invalid SQL named parameter `:{name}`"
        )));
    }
    Ok(())
}

pub(crate) fn unsupported_diag(feature: &str, message: &str) -> Diagnostic {
    Diagnostic::unsupported(
        DiagnosticCode::NotImplemented,
        feature,
        message,
        Some(
            "Rewrite query using supported ShardLoom SQL syntax without external fallback.".into(),
        ),
    )
}
