// SPDX-License-Identifier: Apache-2.0
//! A wildcard edit preserves every unmentioned slot of its immediate input.
//! The AST admits a bounded declaration. Only the resolved native scope can
//! decide if those input names exist or if an alias would collide.

use super::{
    Diagnostic, MAX_SQL_NESTING_DEPTH, ObjectNamePart, Parser, Result, SelectItem,
    ShardLoomSqlDialect, Token, TokenWithSpan, ast, expr, tokenize_with_spans,
    unsupported_sql_error,
};
use std::collections::{BTreeMap, BTreeSet};

/// Simultaneous renames or exclusions in an unqualified wildcard projection.
/// Input names map to a replacement or to removal. No value expression runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WildcardEdit(BTreeMap<String, Option<String>>);

impl WildcardEdit {
    /// Preserve order and ownership of each surviving input expression.
    ///
    /// # Errors
    /// Rejects unknown or ambiguous inputs, duplicate outputs and empty schemas.
    pub fn apply<T>(&self, mut slots: Vec<(String, T)>) -> Result<Vec<(String, T)>> {
        let mut inputs = BTreeSet::new();
        for (name, _) in &slots {
            if !inputs.insert(name.as_str()) {
                return Err(unsupported_sql_error(
                    "wildcard edit requires unambiguous input names",
                ));
            }
        }
        if let Some(name) = self.0.keys().find(|name| !inputs.contains(name.as_str())) {
            return Err(unsupported_sql_error(&format!(
                "wildcard edit column {name:?} is not present"
            )));
        }
        drop(inputs);
        slots.retain_mut(|(name, _)| match self.0.get(name) {
            Some(Some(target)) => {
                name.clone_from(target);
                true
            }
            Some(None) => false,
            None => true,
        });
        if slots.is_empty() {
            return Err(unsupported_sql_error(
                "EXCLUDE must leave at least one column",
            ));
        }
        let mut outputs = BTreeSet::new();
        for (name, _) in &slots {
            if !outputs.insert(name.as_str()) {
                return Err(unsupported_sql_error(&format!(
                    "duplicate projected column name {name:?}; assign distinct aliases"
                )));
            }
        }
        Ok(slots)
    }
}

fn simple(ident: &ast::Ident) -> Result<String> {
    let value = &ident.value;
    if ident.quote_style.is_some()
        || !value.starts_with(|c: char| c == '_' || c.is_ascii_alphabetic())
        || !value.chars().all(|c| c == '_' || c.is_ascii_alphanumeric())
    {
        return Err(unsupported_sql_error(
            "wildcard edits require bare column names",
        ));
    }
    Ok(value.clone())
}

fn edit(opts: &ast::WildcardAdditionalOptions) -> Result<Option<WildcardEdit>> {
    if opts.opt_ilike.is_some()
        || opts.opt_except.is_some()
        || opts.opt_replace.is_some()
        || opts.opt_alias.is_some()
    {
        return Ok(None);
    }
    let mut fields = BTreeMap::new();
    match (&opts.opt_exclude, &opts.opt_rename) {
        (Some(ast::ExcludeSelectItem::Multiple(names)), None) => {
            for name in names {
                let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
                    return Err(unsupported_sql_error("EXCLUDE requires bare column names"));
                };
                if fields.insert(simple(ident)?, None).is_some() {
                    return Err(unsupported_sql_error(
                        "EXCLUDE requires distinct input names",
                    ));
                }
            }
        }
        (None, Some(ast::RenameSelectItem::Multiple(pairs))) => {
            let mut targets = BTreeSet::new();
            for pair in pairs {
                let target = simple(&pair.alias)?;
                if !targets.insert(target.clone())
                    || fields.insert(simple(&pair.ident)?, Some(target)).is_some()
                {
                    return Err(unsupported_sql_error(
                        "RENAME requires distinct inputs and distinct aliases",
                    ));
                }
            }
        }
        _ => return Ok(None),
    }
    if fields.is_empty() {
        return Err(unsupported_sql_error(
            "expected a non-empty wildcard edit list",
        ));
    }
    Ok(Some(WildcardEdit(fields)))
}

pub(super) fn bind(
    opts: &ast::WildcardAdditionalOptions,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<Option<WildcardEdit>> {
    edit(opts).inspect_err(|err| {
        diagnostics.push(expr::unsupported_diag("sql.wildcard", &err.to_string()));
    })
}

/// Bind the wildcard item inside a native extension such as a table expression.
/// This uses the same lexer, AST and checks as an ordinary SQL projection.
///
/// # Errors
/// Rejects extra tokens, invalid names and every other wildcard modifier.
pub fn parse_wildcard_edit(raw: &str) -> Result<WildcardEdit> {
    let tokens = tokenize_with_spans(raw)?
        .into_iter()
        .map(|bt| TokenWithSpan {
            token: bt.token,
            span: bt.raw_span,
        })
        .collect();
    let mut parser = Parser::new(&ShardLoomSqlDialect)
        .with_recursion_limit(MAX_SQL_NESTING_DEPTH)
        .with_tokens_with_locations(tokens);
    if let Ok(SelectItem::Wildcard(opts)) = parser.parse_select_item()
        && parser.peek_token().token == Token::EOF
        && let Some(edit) = edit(&opts)?
    {
        return Ok(edit);
    }
    Err(unsupported_sql_error(
        "expected a wildcard EXCLUDE or RENAME list",
    ))
}
