//! A wildcard edits the immediate input schema, in its existing order.
//! File hints and frontend declarations are never an inventory of that schema.

use super::{
    ParsedProjectionList, ParsedProjectionOutput, ShardLoomError, matching_closing_parenthesis,
    parse_projection_list, unsupported_sql_error,
};
use shardloom_plan::sql_binder::{WildcardEdit, parse_wildcard_edit};
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Edit {
    ReplaceOrAdd,
    Columns(WildcardEdit),
}

pub(super) fn parse(raw: &str) -> Result<Option<ParsedProjectionList>, ShardLoomError> {
    let Some(modifier) = raw.trim().strip_prefix('*') else {
        return Ok(None);
    };
    let Some(open) = modifier.find('(') else {
        return Ok(None);
    };
    let keyword = modifier[..open].trim();
    let is_replace = keyword.eq_ignore_ascii_case("replace or add");
    let is_rename = keyword.eq_ignore_ascii_case("rename");
    if !is_replace && !is_rename && !keyword.eq_ignore_ascii_case("exclude") {
        return Ok(None);
    }
    let args = &modifier[open..];
    if matching_closing_parenthesis(args, 0)? != Some(args.len() - 1) {
        return Err(unsupported_sql_error(
            "wildcard projection requires one parenthesized list",
        ));
    }
    let body = args[1..args.len() - 1].trim();
    if body.is_empty() || body.starts_with('*') || body.ends_with(',') {
        return Err(unsupported_sql_error(
            "expected a non-empty wildcard edit list",
        ));
    }
    if is_replace {
        let mut parsed = parse_projection_list(body)?;
        let mut aliases = BTreeSet::new();
        if !parsed.aggregates.is_empty()
            || !parsed.window_projections.is_empty()
            || parsed.projection_order.iter().any(|output| {
                output
                    .computed_alias()
                    .is_none_or(|alias| !aliases.insert(alias.to_owned()))
            })
        {
            return Err(unsupported_sql_error(
                "REPLACE OR ADD requires scalar expressions with distinct explicit aliases",
            ));
        }
        parsed.wildcard_edit = Some(Edit::ReplaceOrAdd);
        parsed
            .projection_order
            .insert(0, ParsedProjectionOutput::Raw("*".into()));
        parsed.projections.insert(0, "*".into());
        return Ok(Some(parsed));
    }
    let edit = parse_wildcard_edit(raw)?;
    let mut parsed = parse_projection_list("*")?;
    parsed.wildcard_edit = Some(Edit::Columns(edit));
    Ok(Some(parsed))
}
