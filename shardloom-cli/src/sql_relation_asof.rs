//! Inert ASOF syntax; matching executes only in the shared native operator.

use super::join::{equality_keys, pair, unqualified_keyword};
use super::{
    ParsedAsOfJoin, ParsedJoin, ParsedJoinKeyPair, ParsedJoinType, ParsedSourceClause,
    ShardLoomError, find_keyword_outside_quotes_and_parentheses,
    find_top_level_comparison_operator, matching_closing_parenthesis, parse_qualified_column_ref,
    parse_source, starts_with_keyword, unsupported_sql_error,
};
use shardloom_vortex::relational_query::{
    VortexRelationalAsOfDirection as Direction, VortexRelationalAsOfOptions as Options,
};

pub(super) fn parse(raw: &str) -> Result<Option<ParsedSourceClause>, ShardLoomError> {
    let mut found = None;
    for keyword in ["asof left join", "asof join"] {
        if let Some(index) = find_keyword_outside_quotes_and_parentheses(raw, keyword)?
            && found.is_none_or(|(prior, _)| index < prior)
        {
            found = Some((index, keyword.len()));
        }
    }
    let Some((index, length)) = found else {
        return Ok(None);
    };
    let tail = raw[index + length..].trim();
    let condition = find_keyword_outside_quotes_and_parentheses(tail, "match_condition")?
        .ok_or_else(|| {
            unsupported_sql_error(
                "ASOF JOIN requires MATCH_CONDITION (<left key> >= <right key>) or NEAREST keys",
            )
        })?;
    let (source, left_alias) = parse_source(raw[..index].trim(), true)?;
    let (right_source, right_alias) = parse_source(tail[..condition].trim(), true)?;
    let left_alias = left_alias.expect("required alias checked");
    let right_alias = right_alias.expect("required alias checked");
    if left_alias == right_alias {
        return Err(unsupported_sql_error(
            "ASOF JOIN requires distinct source aliases",
        ));
    }
    let condition = tail[condition + "match_condition".len()..].trim();
    if !condition.starts_with('(') {
        return Err(unsupported_sql_error(
            "ASOF MATCH_CONDITION requires parentheses",
        ));
    }
    let end = matching_closing_parenthesis(condition, 0)?.ok_or_else(|| {
        unsupported_sql_error("ASOF MATCH_CONDITION parentheses must be balanced")
    })?;
    let (on, mut options) = matching(&condition[1..end])?;
    let mut remaining = condition[end + 1..].trim();
    if let Some(index) = unqualified_keyword(remaining, "tolerance")? {
        let number = remaining[index + "tolerance".len()..].trim();
        if number.is_empty() || !number.bytes().all(|value| value.is_ascii_digit()) {
            return Err(unsupported_sql_error(
                "ASOF TOLERANCE requires a nonnegative integer in ordering-key ticks",
            ));
        }
        options.tolerance = Some(
            number
                .parse()
                .map_err(|_| unsupported_sql_error("ASOF TOLERANCE exceeds uint64"))?,
        );
        remaining = remaining[..index].trim();
    }
    let (right_valid_from, remaining) = valid_from(remaining, &right_alias, options)?;
    let key_pairs = if remaining.is_empty() {
        Vec::new()
    } else if starts_with_keyword(remaining, "on") {
        equality_keys(remaining["on".len()..].trim())?
    } else {
        return Err(unsupported_sql_error(
            "ASOF MATCH_CONDITION accepts optional VALID_FROM, ON equality keys and TOLERANCE",
        ));
    };
    for pair in key_pairs.iter().chain(std::iter::once(&on)) {
        if pair.left.alias != left_alias || pair.right.alias != right_alias {
            return Err(unsupported_sql_error(
                "ASOF keys must name the left alias first and the right alias second",
            ));
        }
    }
    Ok(Some(ParsedSourceClause {
        source,
        source_alias: Some(left_alias),
        join: Some(ParsedJoin {
            join_type: ParsedJoinType::LeftOuterEqui,
            right_source,
            right_alias,
            key_pairs,
            on_predicate: None,
            asof: Some(ParsedAsOfJoin {
                on,
                right_valid_from,
                options,
            }),
        }),
    }))
}

fn valid_from<'a>(
    remaining: &'a str,
    right_alias: &str,
    options: Options,
) -> Result<(Option<super::QualifiedColumn>, &'a str), ShardLoomError> {
    if !starts_with_keyword(remaining, "valid_from") {
        return Ok((None, remaining));
    }
    if options.direction != Direction::Backward {
        return Err(unsupported_sql_error(
            "ASOF VALID_FROM requires backward matching",
        ));
    }
    let rest = remaining["valid_from".len()..].trim_start();
    let (key, tail) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
    let column = parse_qualified_column_ref(key)?;
    if column.alias != right_alias {
        return Err(unsupported_sql_error(
            "ASOF VALID_FROM must name a right input column",
        ));
    }
    Ok((Some(column), tail.trim_start()))
}

fn matching(raw: &str) -> Result<(ParsedJoinKeyPair, Options), ShardLoomError> {
    let raw = raw.trim();
    if let Some(open) = raw.find('(')
        && raw[..open].trim().eq_ignore_ascii_case("nearest")
    {
        let close = matching_closing_parenthesis(raw, open)?
            .ok_or_else(|| unsupported_sql_error("ASOF NEAREST parentheses must be balanced"))?;
        if !raw[close + 1..].trim().is_empty() {
            return Err(unsupported_sql_error("unexpected ASOF NEAREST suffix"));
        }
        // Arguments are qualified identifiers and an optional Boolean, not arbitrary expressions.
        let arguments: Vec<_> = raw[open + 1..close].split(',').map(str::trim).collect();
        let (left, right, exact) = match arguments.as_slice() {
            [left, right] => (*left, *right, true),
            [left, right, exact] if exact.eq_ignore_ascii_case("true") => (*left, *right, true),
            [left, right, exact] if exact.eq_ignore_ascii_case("false") => (*left, *right, false),
            _ => {
                return Err(unsupported_sql_error(
                    "ASOF NEAREST requires two qualified keys and optional allow-exact TRUE/FALSE",
                ));
            }
        };
        return Ok((
            pair(left, right)?,
            Options {
                direction: Direction::Nearest,
                allow_exact_matches: exact,
                tolerance: None,
            },
        ));
    }
    let (index, operator) = find_top_level_comparison_operator(raw)?.ok_or_else(|| {
        unsupported_sql_error("ASOF MATCH_CONDITION requires >=, >, <=, < or NEAREST")
    })?;
    let direction = match operator {
        ">=" | ">" => Direction::Backward,
        "<=" | "<" => Direction::Forward,
        _ => {
            return Err(unsupported_sql_error(
                "ASOF MATCH_CONDITION requires >=, >, <=, < or NEAREST",
            ));
        }
    };
    Ok((
        pair(raw[..index].trim(), raw[index + operator.len()..].trim())?,
        Options {
            direction,
            tolerance: None,
            allow_exact_matches: operator.ends_with('='),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asof_syntax_binds_direction_exactness_partitions_and_tolerance_without_execution() {
        for (condition, direction, exact) in [
            ("l.t>=r.t", Direction::Backward, true),
            ("l.t > r.t", Direction::Backward, false),
            ("l.t<=r.t", Direction::Forward, true),
            ("l.t < r.t", Direction::Forward, false),
            ("NEAREST(l.t,r.t)", Direction::Nearest, true),
            ("nearest(l.t, r.t, FALSE)", Direction::Nearest, false),
        ] {
            let parsed = parse(&format!("'missing-left.vortex' AS l ASOF LEFT JOIN 'missing-right.vortex' AS r MATCH_CONDITION ({condition}) ON l.entity = r.entity AND l.currency = r.currency TOLERANCE 17")).unwrap().unwrap();
            let join = parsed.join.unwrap();
            assert_eq!(join.key_pairs.len(), 2);
            let asof = join.asof.unwrap();
            assert_eq!(
                asof.options,
                Options {
                    direction,
                    tolerance: Some(17),
                    allow_exact_matches: exact
                }
            );
            assert_eq!(asof.on.left.column, "t");
            assert_eq!(asof.on.right.column, "t");
        }
        assert!(
            parse("'l' AS l INNER JOIN 'r' AS r ON l.x = r.x")
                .unwrap()
                .is_none()
        );
        assert!(parse("'asof join.vortex'").unwrap().is_none());
        assert_eq!(
            parse("'l' AS l ASOF JOIN 'r' AS r MATCH_CONDITION(l.t>=r.t)")
                .unwrap()
                .unwrap()
                .join
                .unwrap()
                .key_pairs,
            [] as [ParsedJoinKeyPair; 0]
        );
    }

    #[test]
    fn asof_syntax_rejects_ambiguous_or_unhandled_matching() {
        for suffix in [
            "ON l.t = r.t",
            "MATCH_CONDITION(l.t = r.t)",
            "MATCH_CONDITION(r.t >= l.t)",
            "MATCH_CONDITION(l.t>=r.t) ON l.x > r.x",
            "MATCH_CONDITION(l.t>=r.t) TOLERANCE -1",
            "MATCH_CONDITION(l.t>=r.t) TOLERANCE 1.5",
            "MATCH_CONDITION(l.t>=r.t) TOLERANCE 18446744073709551616",
            "MATCH_CONDITION(NEAREST(l.t,r.t,0))",
            "MATCH_CONDITION(l.t >= r.t) VALID_FROM",
            "MATCH_CONDITION(l.t >= r.t) VALID_FROM l.active",
            "MATCH_CONDITION(l.t >= r.t) VALID_FROM r.a VALID_FROM r.b",
            "MATCH_CONDITION(l.t <= r.t) VALID_FROM r.active",
            "MATCH_CONDITION(NEAREST(l.t,r.t)) VALID_FROM r.active",
            "MATCH_CONDITION(l.t>=r.t) EXTRA",
        ] {
            assert!(
                parse(&format!("'l' AS l ASOF JOIN 'r' AS r {suffix}")).is_err(),
                "{suffix}"
            );
        }
    }

    #[test]
    fn asof_validity_start_belongs_to_the_right_and_preserves_the_ordering_key() {
        for (tail, parts, limit) in [
            ("", 0, None),
            (" ON l.g = r.g TOLERANCE 7", 1, Some(7)),
            (" TOLERANCE 0", 0, Some(0)),
        ] {
            let parsed = parse(&format!("'l' AS l ASOF JOIN 'r' AS r MATCH_CONDITION(l.t > r.published) VALID_FROM r.tolerance{tail}")).unwrap().unwrap();
            let join = parsed.join.unwrap();
            assert_eq!(join.key_pairs.len(), parts);
            let policy = join.asof.unwrap();
            assert_eq!(policy.right_valid_from.unwrap().column, "tolerance");
            assert_eq!(policy.on.right.column, "published");
            assert_eq!(policy.options.tolerance, limit);
            assert!(!policy.options.allow_exact_matches);
        }
    }

    #[test]
    fn asof_tolerance_keyword_does_not_capture_qualified_partition_names() {
        for suffix in ["", " TOLERANCE 7"] {
            let parsed = parse(&format!("'l' AS tolerance ASOF JOIN 'r' AS r MATCH_CONDITION(tolerance.t>=r.t) ON (tolerance.tolerance=r.tolerance) AND tolerance.and=r.and{suffix}"))
                .unwrap().unwrap();
            let join = parsed.join.unwrap();
            assert_eq!(join.key_pairs.len(), 2);
            assert_eq!(join.key_pairs[0].left.column, "tolerance");
            assert_eq!(
                join.asof.unwrap().options.tolerance,
                if suffix.is_empty() { None } else { Some(7) }
            );
        }
    }
}
