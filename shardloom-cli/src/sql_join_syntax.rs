//! Inert JOIN syntax. Both ordinary and ASOF joins recognize the same
//! qualified equality keys, including compact and parenthesized spelling.

use super::{
    LogicalPredicateOp, ParsedJoinKeyPair, ParsedJoinOn, ParsedPredicate, ShardLoomError,
    contains_array_literal_outside_quotes, contains_function_call_outside_quotes,
    find_keyword_outside_quotes_and_parentheses, find_top_level_comparison_operator,
    parse_comparison_op, parse_generic_expression_predicate, parse_qualified_column_ref,
    parse_sql_literal, parse_token_predicate, split_whitespace_outside_quotes,
    trim_enclosing_predicate_parentheses, unavailable_sql_feature, unsupported_sql_error,
    validate_sql_column_ref,
};

pub(super) fn parse(raw: &str) -> Result<ParsedJoinOn, ShardLoomError> {
    parse_join_on_complex_key_blocker(raw)?;
    if let Ok(key_pairs) = equality_keys(raw)
        && key_pairs
            .iter()
            .all(|pair| pair.left.alias != pair.right.alias)
    {
        return Ok(ParsedJoinOn {
            key_pairs,
            predicate: None,
        });
    }
    let predicate = parse_join_on_predicate(raw)?;
    if predicate.columns().is_empty() {
        return Err(unsupported_sql_error("JOIN ON requires a qualified column"));
    }
    Ok(ParsedJoinOn {
        key_pairs: Vec::new(),
        predicate: Some(predicate),
    })
}

fn parse_join_on_complex_key_blocker(raw: &str) -> Result<(), ShardLoomError> {
    if contains_array_literal_outside_quotes(raw)
        || contains_function_call_outside_quotes(raw, "struct")
        || contains_function_call_outside_quotes(raw, "row")
    {
        return Err(unavailable_sql_feature(
            "JOIN ON complex key expressions are not admitted by the current join profile; use scalar qualified columns or admitted scalar expression predicates",
        ));
    }
    Ok(())
}

pub(super) fn unqualified_keyword(
    raw: &str,
    keyword: &str,
) -> Result<Option<usize>, ShardLoomError> {
    let mut offset = 0;
    while let Some(found) = find_keyword_outside_quotes_and_parentheses(&raw[offset..], keyword)? {
        let index = offset + found;
        let end = index + keyword.len();
        // A qualified alias or column named after a keyword remains a key.
        if !raw[..index].trim_end().ends_with('.') && !raw[end..].trim_start().starts_with('.') {
            return Ok(Some(index));
        }
        offset = end;
    }
    Ok(None)
}

pub(super) fn equality_keys(raw: &str) -> Result<Vec<ParsedJoinKeyPair>, ShardLoomError> {
    let mut pending = vec![raw];
    let mut keys = Vec::new();
    while let Some(raw) = pending.pop() {
        let raw = trim_enclosing_predicate_parentheses(raw)?;
        if let Some(index) = unqualified_keyword(raw, "and")? {
            pending.extend([raw[index + "and".len()..].trim(), raw[..index].trim()]);
            continue;
        }
        let (index, operator) = find_top_level_comparison_operator(raw)?.ok_or_else(|| {
            unsupported_sql_error("ASOF ON requires equality between qualified keys")
        })?;
        if operator != "=" {
            return Err(unsupported_sql_error(
                "ASOF ON admits equality partition keys only",
            ));
        }
        keys.push(pair(
            raw[..index].trim(),
            raw[index + operator.len()..].trim(),
        )?);
    }
    Ok(keys)
}

pub(super) fn pair(left: &str, right: &str) -> Result<ParsedJoinKeyPair, ShardLoomError> {
    Ok(ParsedJoinKeyPair {
        left: parse_qualified_column_ref(left)?,
        right: parse_qualified_column_ref(right)?,
    })
}

fn parse_join_on_predicate(raw: &str) -> Result<ParsedPredicate, ShardLoomError> {
    let raw = trim_enclosing_predicate_parentheses(raw)?;
    if let Some(predicate) = parse_join_on_logical_predicate(raw)? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_join_on_column_compare_predicate(raw)? {
        return Ok(predicate);
    }
    if let Some(predicate) = parse_generic_expression_predicate(raw)? {
        return Ok(predicate);
    }
    // A qualified column compared with a literal is an ON residual, evaluated
    // before outer null extension just like a column-to-column comparison.
    parse_token_predicate(raw)
}

fn parse_join_on_logical_predicate(raw: &str) -> Result<Option<ParsedPredicate>, ShardLoomError> {
    if let Some(or_index) = unqualified_keyword(raw, "or")? {
        return parse_join_on_logical_binary_predicate(raw, or_index, "or", LogicalPredicateOp::Or)
            .map(Some);
    }
    if let Some(and_index) = unqualified_keyword(raw, "and")? {
        return parse_join_on_logical_binary_predicate(
            raw,
            and_index,
            "and",
            LogicalPredicateOp::And,
        )
        .map(Some);
    }
    Ok(None)
}

fn parse_join_on_logical_binary_predicate(
    raw: &str,
    keyword_index: usize,
    keyword: &str,
    op: LogicalPredicateOp,
) -> Result<ParsedPredicate, ShardLoomError> {
    let left_raw = raw[..keyword_index].trim();
    let right_raw = raw[keyword_index + keyword.len()..].trim();
    if left_raw.is_empty() || right_raw.is_empty() {
        return Err(unsupported_sql_error(
            "JOIN ON logical predicates require non-empty predicates on both sides",
        ));
    }
    Ok(ParsedPredicate::Logical {
        op,
        left: Box::new(parse_join_on_predicate(left_raw)?),
        right: Box::new(parse_join_on_predicate(right_raw)?),
    })
}

fn parse_join_on_column_compare_predicate(
    raw: &str,
) -> Result<Option<ParsedPredicate>, ShardLoomError> {
    let tokens = split_whitespace_outside_quotes(raw)?;
    let [left, op_raw, right] = tokens.as_slice() else {
        return Ok(None);
    };
    if parse_sql_literal(left).is_ok() || parse_sql_literal(right).is_ok() {
        return Ok(None);
    }
    validate_sql_column_ref(left)?;
    validate_sql_column_ref(right)?;
    Ok(Some(ParsedPredicate::ColumnCompare {
        left_column: left.clone(),
        op: parse_comparison_op(op_raw)?,
        right_column: right.clone(),
    }))
}
