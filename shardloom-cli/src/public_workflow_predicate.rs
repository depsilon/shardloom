//! Convert representable diagnostic predicates without evaluating a source.
use super::super::find_sql_keyword_outside_quotes_and_parens;
use super::projection::split_sql_projection_list;

pub(in crate::public_workflow_route) fn quoted_source_refs(value: &str) -> Vec<String> {
    shardloom_plan::sql_binder::extract_source_ref_spans(value)
        .into_iter()
        .filter(|span| span.quoted && !span.value.is_empty())
        .map(|span| span.value)
        .collect()
}

pub(super) fn compact_ascii_lower(value: &str) -> String {
    value
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect()
}

pub(in crate::public_workflow_route) fn summary_tiny_predicate_from_sql(
    value: &str,
) -> Option<String> {
    let text = value.trim();
    if text.is_empty() {
        return None;
    }
    let conjuncts = split_sql_conjunction_predicates(text);
    if conjuncts.len() > 1 {
        let predicates = conjuncts
            .into_iter()
            .map(summary_tiny_predicate_from_sql)
            .collect::<Option<Vec<_>>>()?;
        return Some(format!("and({})", predicates.join(";")));
    }
    if is_summary_compact_tiny_predicate(text) {
        return Some(text.to_string());
    }
    if let Some((column, is_not)) = parse_summary_null_predicate(text) {
        return Some(format!(
            "{}:{column}",
            if is_not { "is_not_null" } else { "is_null" }
        ));
    }
    if let Some((column, needle, negated)) = parse_summary_like_predicate(text) {
        return Some(format!(
            "{}:{column}:{needle}",
            if negated { "not_contains" } else { "contains" }
        ));
    }
    if let Some((column, values, negated)) = parse_summary_in_predicate(text) {
        return Some(format!(
            "{}:{column}:{}",
            if negated { "not_in" } else { "in" },
            values.join(",")
        ));
    }
    for (sql_op, tiny_op) in [
        ("!=", "neq"),
        ("<>", "neq"),
        (">=", "gte"),
        ("<=", "lte"),
        (">", "gt"),
        ("<", "lt"),
        ("=", "eq"),
    ] {
        let Some((column, literal)) = text.split_once(sql_op) else {
            continue;
        };
        let column = column.trim();
        let literal = literal.trim();
        if is_summary_identifier(column)
            && let Some(literal) = summary_sql_literal_to_tiny_scalar(literal)
        {
            return Some(format!("{tiny_op}:{column}:{literal}"));
        }
    }
    None
}

fn is_summary_compact_tiny_predicate(value: &str) -> bool {
    if let Some(inner) = value
        .strip_prefix("and(")
        .and_then(|value| value.strip_suffix(')'))
    {
        return inner
            .split(';')
            .filter(|part| !part.trim().is_empty())
            .all(|part| is_summary_compact_tiny_predicate(part.trim()));
    }
    let parts = value.splitn(3, ':').collect::<Vec<_>>();
    match parts.as_slice() {
        ["is_null" | "is_not_null", column] => is_summary_identifier(column),
        [
            "contains" | "string_contains" | "not_contains" | "not_string_contains",
            column,
            needle,
        ] => is_summary_identifier(column) && !needle.is_empty(),
        ["in" | "not_in", column, literals] => {
            is_summary_identifier(column)
                && literals
                    .split(',')
                    .map(str::trim)
                    .any(|literal| !literal.is_empty())
        }
        [
            "eq" | "neq" | "not_eq" | "gt" | "gte" | "lt" | "lte",
            column,
            _literal,
        ] => is_summary_identifier(column),
        _ => false,
    }
}

fn parse_summary_like_predicate(value: &str) -> Option<(&str, String, bool)> {
    for (keyword, negated) in [("NOT LIKE", true), ("LIKE", false)] {
        let Some(position) = find_sql_keyword_outside_quotes_and_parens(value, keyword) else {
            continue;
        };
        let column = value[..position].trim();
        if !is_summary_identifier(column) {
            continue;
        }
        let pattern = parse_sql_single_quoted_literal(&value[position + keyword.len()..])?;
        let needle = sql_like_contains_needle(&pattern)?;
        if !tiny_predicate_preserves_text(&needle) {
            return None;
        }
        return Some((column, needle, negated));
    }
    None
}

fn sql_like_contains_needle(pattern: &str) -> Option<String> {
    if pattern.contains('_') {
        return None;
    }
    let inner = pattern.strip_prefix('%')?.strip_suffix('%')?;
    if inner.is_empty() || inner.contains('%') {
        return None;
    }
    Some(inner.to_string())
}

fn parse_summary_in_predicate(value: &str) -> Option<(&str, Vec<String>, bool)> {
    for (keyword, negated) in [("NOT IN", true), ("IN", false)] {
        let Some(position) = find_sql_keyword_outside_quotes_and_parens(value, keyword) else {
            continue;
        };
        let column = value[..position].trim();
        if !is_summary_identifier(column) {
            continue;
        }
        let tail = value[position + keyword.len()..].trim();
        let inner = tail.strip_prefix('(')?.strip_suffix(')')?;
        let values = split_sql_projection_list(inner)
            .into_iter()
            .map(summary_sql_literal_to_tiny_scalar)
            .collect::<Option<Vec<_>>>()?;
        // The compact IN grammar discards empty entries. Keep quoted empty
        // strings on the ordinary typed SQL binder instead of losing a member.
        if values.is_empty() || values.iter().any(String::is_empty) {
            return None;
        }
        return Some((column, values, negated));
    }
    None
}

pub(super) fn split_sql_conjunction_predicates(value: &str) -> Vec<&str> {
    shardloom_plan::sql_binder::split_top_level_conjunctions(value)
}

pub(super) fn summary_sql_literal_to_tiny_scalar(value: &str) -> Option<String> {
    if value.parse::<i64>().is_ok() {
        return Some(value.to_string());
    }
    let text = parse_sql_single_quoted_literal(value)?;
    // This compact CLI grammar trims predicates, uses unescaped delimiters and
    // infers integers. Only lower SQL strings that survive it without changing
    // their value or type. Other SQL uses the shared typed native binder.
    (tiny_predicate_preserves_text(&text) && text.parse::<i64>().is_err()).then_some(text)
}

fn tiny_predicate_preserves_text(value: &str) -> bool {
    value.trim() == value && !value.contains([',', ';', '|'])
}

pub(super) fn parse_sql_single_quoted_literal(value: &str) -> Option<String> {
    let value = value.trim();
    if !value.starts_with('\'') || !value.ends_with('\'') || value.len() < 2 {
        return None;
    }
    let inner = &value[1..value.len() - 1];
    let mut out = String::new();
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.peek() == Some(&'\'') {
                chars.next();
                out.push('\'');
            } else {
                return None;
            }
        } else {
            out.push(ch);
        }
    }
    Some(out)
}

fn parse_summary_null_predicate(value: &str) -> Option<(&str, bool)> {
    let mut parts = value.split_whitespace();
    let column = parts.next()?;
    if !is_summary_identifier(column) {
        return None;
    }
    let is_token = parts.next()?;
    if !is_token.eq_ignore_ascii_case("is") {
        return None;
    }
    let third = parts.next()?;
    if third.eq_ignore_ascii_case("null") && parts.next().is_none() {
        return Some((column, false));
    }
    if third.eq_ignore_ascii_case("not") {
        let fourth = parts.next()?;
        if fourth.eq_ignore_ascii_case("null") && parts.next().is_none() {
            return Some((column, true));
        }
    }
    None
}

pub(in crate::public_workflow_route) fn is_summary_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first == '_' || first.is_ascii_alphabetic())
        && chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}
