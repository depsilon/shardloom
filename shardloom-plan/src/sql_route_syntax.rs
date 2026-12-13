// SPDX-License-Identifier: Apache-2.0

//! Source spelling and inert SQL inspection. Borrow the binder's tokens before
//! the parser consumes them. Route metadata never authorizes an operation.

use super::{
    ByteToken, LineIndex, SqlInspectionSummary, SqlSingleSourceShape, SqlSourceRef,
    SqlSourceRefSpan, parameter_names, parse_single_ast_statement,
    preceding_is_distinct_comparison, significant_tokens, tokenize_raw, tokenize_with_spans,
    tokens_with_spans, unsupported_sql_error, word_eq,
};
use shardloom_core::Result;
use sqlparser::{
    ast::{
        self, Expr as SqlExpr, GroupByExpr, InTarget, LimitClause, ObjectNamePart, OrderByKind,
        Query, SelectItem, SetExpr, Statement, TableFactor, Value as SqlValue,
    },
    tokenizer::Token,
};

/// Public command syntax captured during the existing AST pass. Source spans
/// index the original SQL, including leading whitespace. A syntactic match is
/// never sufficient for admission.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SqlRoutingSyntax {
    pub relational: bool,
    pub single_source: Option<SqlSingleSourceShape>,
    pub sources: Vec<SqlSourceRefSpan>,
    pub has_top_level_limit: bool,
}

impl SqlRoutingSyntax {
    pub(super) fn capture<'a>(
        &mut self,
        sql: &'a str,
        base: usize,
        tokens: &[ByteToken],
    ) -> Option<&'a str> {
        let sig = significant_tokens(tokens);
        self.sources = source_ref_spans(&sig, base);
        self.has_top_level_limit = limit_span(&sig).is_some();
        self.relational = lexical_relational_candidate(&sig);
        let select = sig.first().filter(|tok| word_eq(tok, "select"))?;
        let projection = sql.get(select.end..top_level_from(&sig)?)?.trim();
        (!projection.is_empty()).then_some(projection)
    }

    pub(super) fn bind_query(&mut self, query: &Query, projection: Option<&str>) {
        self.relational = query_is_relational(query);
        self.single_source = projection.and_then(|text| single_source_shape(text, query));
    }

    /// Inspect routing syntax without constructing an executable declaration.
    #[must_use]
    pub fn inspect(raw: &str) -> Self {
        let trimmed = raw.trim().trim_end_matches(';').trim();
        let Ok(tokens) = tokenize_with_spans(trimmed) else {
            return Self::default();
        };
        let mut syntax = Self::default();
        let projection = syntax.capture(trimmed, raw.len() - raw.trim_start().len(), &tokens);
        if let Ok((Statement::Query(query), _)) =
            parse_single_ast_statement(tokens, &mut Vec::new())
        {
            syntax.bind_query(&query, projection);
        }
        syntax
    }
}

fn top_level_from(sig: &[&ByteToken]) -> Option<usize> {
    sig.iter().enumerate().find_map(|(index, token)| {
        (token.paren_depth == 0
            && token.bracket_depth == 0
            && word_eq(token, "from")
            && !preceding_is_distinct_comparison(sig, index))
        .then_some(token.start)
    })
}

fn limit_span(sig: &[&ByteToken]) -> Option<(usize, usize)> {
    let pos = sig.iter().rposition(|token| {
        token.paren_depth == 0 && token.bracket_depth == 0 && word_eq(token, "limit")
    })?;
    let limit = sig[pos];
    let end = sig
        .get(pos + 1)
        .filter(|tok| {
            tok.paren_depth == 0
                && tok.bracket_depth == 0
                && matches!(tok.token, Token::Number(_, false))
        })
        .map_or(limit.end, |tok| tok.end);
    Some((limit.start, end))
}

#[derive(Clone, Copy, Default)]
struct SourceScopeState {
    in_select: bool,
    in_from_clause: bool,
    expect_source: bool,
}

/// Extracts source reference byte spans (`FROM` and `JOIN` targets), skipping
/// string literals, comments, and `IS [NOT] DISTINCT FROM`.
#[must_use]
pub fn extract_source_ref_spans(raw: &str) -> Vec<SqlSourceRefSpan> {
    let Ok(tokens) = tokenize_with_spans(raw) else {
        return Vec::new();
    };
    source_ref_spans(&significant_tokens(&tokens), 0)
}

fn source_ref_spans(sig: &[&ByteToken], base: usize) -> Vec<SqlSourceRefSpan> {
    let mut spans = Vec::new();
    let mut scopes = vec![SourceScopeState::default()];
    for (idx, tok) in sig.iter().enumerate() {
        step_source_ref_token(
            tok,
            idx,
            sig,
            base + tok.start,
            base + tok.end,
            &mut scopes,
            &mut spans,
        );
    }
    spans
}

fn step_source_ref_token(
    tok: &ByteToken,
    idx: usize,
    sig: &[&ByteToken],
    start: usize,
    end: usize,
    scopes: &mut Vec<SourceScopeState>,
    spans: &mut Vec<SqlSourceRefSpan>,
) {
    if matches!(tok.token, Token::LParen) {
        if let Some(scope) = scopes.last_mut() {
            scope.expect_source = false;
        }
        scopes.push(SourceScopeState::default());
        return;
    }
    if matches!(tok.token, Token::RParen) {
        if scopes.len() > 1 {
            scopes.pop();
        } else if let Some(scope) = scopes.last_mut() {
            scope.expect_source = false;
        }
        return;
    }
    let Some(scope) = scopes.last_mut() else {
        return;
    };
    match &tok.token {
        Token::SingleQuotedString(value) => {
            if scope.expect_source {
                spans.push(SqlSourceRefSpan {
                    value: value.clone(),
                    start,
                    end,
                    quoted: true,
                });
            }
            scope.expect_source = false;
        }
        Token::Word(word) if word.quote_style == Some('"') => {
            if scope.expect_source {
                spans.push(SqlSourceRefSpan {
                    value: word.value.clone(),
                    start,
                    end,
                    quoted: true,
                });
            }
            scope.expect_source = false;
        }
        Token::Word(word) => step_source_ref_word(scope, &word.value, idx, sig, start, end, spans),
        _ => {
            scope.expect_source = false;
        }
    }
}

fn step_source_ref_word(
    scope: &mut SourceScopeState,
    word_value: &str,
    idx: usize,
    sig: &[&ByteToken],
    start: usize,
    end: usize,
    spans: &mut Vec<SqlSourceRefSpan>,
) {
    if scope.expect_source {
        spans.push(SqlSourceRefSpan {
            value: word_value.to_string(),
            start,
            end,
            quoted: false,
        });
        scope.expect_source = false;
    } else if word_value.eq_ignore_ascii_case("SELECT") {
        scope.in_select = true;
        scope.in_from_clause = false;
    } else if scope.in_select && word_value.eq_ignore_ascii_case("FROM") {
        if !preceding_is_distinct_comparison(sig, idx) {
            scope.in_from_clause = true;
            scope.expect_source = true;
        }
    } else if scope.in_select && scope.in_from_clause && word_value.eq_ignore_ascii_case("JOIN") {
        scope.expect_source = true;
    } else if ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET"]
        .iter()
        .any(|kw| word_value.eq_ignore_ascii_case(kw))
    {
        scope.in_select = false;
        scope.in_from_clause = false;
        scope.expect_source = false;
    }
}

/// Returns `true` when an AST or lexical structure contains relational operators
/// (joins, set ops, window specs, CTEs, or nested `SELECT` subqueries).
#[must_use]
pub fn is_relational_sql_candidate(raw: &str) -> bool {
    let Ok(tokens) = tokenize_with_spans(raw) else {
        return false;
    };
    let lexical = lexical_relational_candidate(&significant_tokens(&tokens));
    match parse_single_ast_statement(tokens, &mut Vec::new()) {
        Ok((Statement::Query(query), _)) => query_is_relational(&query),
        _ => lexical,
    }
}

fn lexical_relational_candidate(sig: &[&ByteToken]) -> bool {
    let mut selects = 0usize;
    for tok in sig {
        if matches!(&tok.token, Token::Word(w) if w.quote_style.is_none()) {
            if word_eq(tok, "select") {
                selects += 1;
            }
            if ["join", "union", "intersect", "except", "over", "with"]
                .iter()
                .any(|kw| word_eq(tok, kw))
            {
                return true;
            }
        }
    }
    selects > 1
}

fn query_is_relational(query: &Query) -> bool {
    if query.with.is_some() {
        return true;
    }
    set_expr_is_relational(&query.body)
}

fn set_expr_is_relational(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => {
            if select.from.len() != 1 || !select.from[0].joins.is_empty() {
                return true;
            }
            if !matches!(
                select.from[0].relation,
                TableFactor::Table { args: None, .. }
            ) {
                return true;
            }
            select.projection.iter().any(|item| match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    expr_is_relational(e)
                }
                _ => false,
            }) || select.selection.as_ref().is_some_and(expr_is_relational)
                || select.having.as_ref().is_some_and(expr_is_relational)
        }
        SetExpr::Query(inner) => query_is_relational(inner),
        _ => true,
    }
}

fn function_arg_is_relational(arg: &ast::FunctionArg) -> bool {
    match arg {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
        | ast::FunctionArg::Named {
            arg: ast::FunctionArgExpr::Expr(e),
            ..
        }
        | ast::FunctionArg::ExprNamed {
            arg: ast::FunctionArgExpr::Expr(e),
            ..
        } => expr_is_relational(e),
        _ => false,
    }
}

fn expr_is_relational(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Function(f) => {
            f.over.is_some()
                || f.filter.as_deref().is_some_and(expr_is_relational)
                || match &f.args {
                    ast::FunctionArguments::Subquery(_) => true,
                    ast::FunctionArguments::List(list) => {
                        list.args.iter().any(function_arg_is_relational)
                    }
                    ast::FunctionArguments::None => false,
                }
        }
        SqlExpr::Subquery(_) | SqlExpr::Exists { .. } => true,
        SqlExpr::In { expr, target, .. } => {
            expr_is_relational(expr)
                || match target {
                    InTarget::Subquery(_) => true,
                    InTarget::List(items) => items.iter().any(expr_is_relational),
                    _ => false,
                }
        }
        SqlExpr::BinaryOp { left, right, .. }
        | SqlExpr::AnyOp { left, right, .. }
        | SqlExpr::AllOp { left, right, .. }
        | SqlExpr::Like {
            expr: left,
            pattern: right,
            ..
        }
        | SqlExpr::ILike {
            expr: left,
            pattern: right,
            ..
        }
        | SqlExpr::IsDistinctFrom(left, right)
        | SqlExpr::IsNotDistinctFrom(left, right) => {
            expr_is_relational(left) || expr_is_relational(right)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => expr_is_relational(expr) || expr_is_relational(low) || expr_is_relational(high),
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Nested(expr)
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull(expr)
        | SqlExpr::IsNotNull(expr)
        | SqlExpr::IsTrue(expr)
        | SqlExpr::IsNotTrue(expr)
        | SqlExpr::IsFalse(expr)
        | SqlExpr::IsNotFalse(expr) => expr_is_relational(expr),
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_is_relational)
                || conditions
                    .iter()
                    .any(|w| expr_is_relational(&w.condition) || expr_is_relational(&w.result))
                || else_result.as_deref().is_some_and(expr_is_relational)
        }
        _ => false,
    }
}

/// AST-backed extraction of single-source `SELECT` clause slices for
/// deterministic fast-path primitive routing in `public_workflow_route.rs`.
#[must_use]
pub fn extract_single_source_shape(raw: &str) -> Option<SqlSingleSourceShape> {
    SqlRoutingSyntax::inspect(raw).single_source
}

fn single_source_shape(projection: &str, query: &Query) -> Option<SqlSingleSourceShape> {
    if query.with.is_some() || query.fetch.is_some() || !query.locks.is_empty() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if select.from.len() != 1
        || !select.from[0].joins.is_empty()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || !select.lateral_views.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
    {
        return None;
    }
    let TableFactor::Table {
        name,
        args: None,
        alias: None,
        ..
    } = &select.from[0].relation
    else {
        return None;
    };
    if name.0.len() != 1 {
        return None;
    }
    let ObjectNamePart::Identifier(source_ident) = &name.0[0] else {
        return None;
    };
    let source_ref = source_ident.value.clone();
    let source_is_identifier = source_ident.quote_style.is_none();

    let projection = projection.to_owned();
    let where_clause = select.selection.as_ref().map(ToString::to_string);
    let group_by = match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers)
            if !exprs.is_empty() || !modifiers.is_empty() =>
        {
            let mut parts: Vec<String> = exprs.iter().map(ToString::to_string).collect();
            for m in modifiers {
                parts.push(m.to_string());
            }
            Some(parts.join(", "))
        }
        GroupByExpr::All(modifiers) => {
            let mut parts = vec!["ALL".to_string()];
            for m in modifiers {
                parts.push(m.to_string());
            }
            Some(parts.join(" "))
        }
        GroupByExpr::Expressions(..) => None,
    };
    let having = select.having.as_ref().map(ToString::to_string);
    let order_by = query.order_by.as_ref().map(|o| match &o.kind {
        OrderByKind::Expressions(exprs) => exprs
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", "),
        OrderByKind::All(_) => "ALL".to_string(),
    });
    let (limit, offset) = match &query.limit_clause {
        Some(LimitClause::LimitOffset { limit, offset, .. }) => (
            limit
                .as_ref()
                .map(parse_positive_limit_text)
                .transpose()
                .ok()?,
            offset
                .as_ref()
                .map(|o| parse_positive_limit_text(&o.value))
                .transpose()
                .ok()?,
        ),
        Some(LimitClause::OffsetCommaLimit { offset, limit }) => (
            Some(parse_positive_limit_text(limit).ok()?),
            Some(parse_positive_limit_text(offset).ok()?),
        ),
        None => (None, None),
    };

    Some(SqlSingleSourceShape {
        projection,
        source_ref,
        source_is_identifier,
        where_clause,
        group_by,
        having,
        order_by,
        limit,
        offset,
    })
}

fn parse_positive_limit_text(expr: &SqlExpr) -> Result<String> {
    match expr {
        SqlExpr::Value(v) => match &v.value {
            SqlValue::Number(n, false)
                if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) =>
            {
                let parsed = n.parse::<u64>().map_err(|_| {
                    unsupported_sql_error(
                        "LIMIT/OFFSET requires a non-negative u64 integer literal",
                    )
                })?;
                Ok(parsed.to_string())
            }
            _ => Err(unsupported_sql_error(
                "LIMIT/OFFSET requires a non-negative integer literal",
            )),
        },
        _ => Err(unsupported_sql_error(
            "LIMIT/OFFSET requires a non-negative integer literal",
        )),
    }
}

/// Inspect the statement using one bounded token stream. If the general AST
/// parser does not recognize a specialized form, retain lexical evidence only.
///
/// # Errors
/// Returns [`shardloom_core::ShardLoomError::InvalidOperation`] on lexical or parameter errors.
pub fn inspect_sql(raw: &str) -> Result<SqlInspectionSummary> {
    let trimmed = raw.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err(unsupported_sql_error("SQL statement must not be empty"));
    }
    let tokens = tokenize_raw(trimmed)?;
    let mut index = LineIndex::new(trimmed);
    let named_parameters = parameter_names(&tokens, &mut index)?;
    let tokens = tokens_with_spans(tokens, &mut index)?;
    let sig = significant_tokens(&tokens);
    let top_level_limit_span = limit_span(&sig);
    let statement_kind = sig
        .first()
        .and_then(|token| match &token.token {
            Token::Word(word) => Some(word.value.to_ascii_lowercase()),
            _ => None,
        })
        .unwrap_or_else(|| "unknown".to_string());
    let mut summary = SqlInspectionSummary {
        is_source_free: statement_kind == "values"
            || (statement_kind == "select" && top_level_from(&sig).is_none()),
        statement_kind,
        is_generator: false,
        source_refs: source_ref_spans(&sig, 0)
            .into_iter()
            .map(|span| SqlSourceRef {
                reference: span.value,
                quoted_path: span.quoted,
            })
            .collect(),
        has_top_level_limit: top_level_limit_span.is_some(),
        top_level_limit: top_level_limit_span.map(|(s, e)| trimmed[s..e].to_owned()),
        top_level_limit_span,
        named_parameters,
        is_relational_candidate: lexical_relational_candidate(&sig),
    };
    if let Ok((statement, _)) = parse_single_ast_statement(tokens, &mut Vec::new()) {
        inspect_statement(&mut summary, &statement);
    }
    Ok(summary)
}

fn inspect_statement(summary: &mut SqlInspectionSummary, statement: &Statement) {
    let Statement::Query(query) = statement else {
        summary.statement_kind = "other".into();
        summary.source_refs.clear();
        summary.is_source_free = false;
        summary.is_relational_candidate = false;
        return;
    };
    summary.is_source_free = false;
    summary.is_relational_candidate = true;
    match query.body.as_ref() {
        SetExpr::Values(_) => {
            summary.statement_kind = "values".into();
            summary.is_source_free = true;
            summary.source_refs.clear();
        }
        SetExpr::Select(select) => {
            summary.statement_kind = "select".into();
            summary.is_relational_candidate = query_is_relational(query);
            if select.from.is_empty() {
                summary.source_refs.clear();
                summary.is_source_free = true;
                return;
            }
            summary.is_generator = select.from.len() == 1
                && select.from[0].joins.is_empty()
                && matches!(
                    &select.from[0].relation,
                    TableFactor::Table { name, args: Some(_), .. }
                        if matches!(name.to_string().to_ascii_lowercase().as_str(), "range" | "generate_series")
                );
            summary.is_source_free = summary.is_generator;
        }
        _ => summary.statement_kind = "query".into(),
    }
}
