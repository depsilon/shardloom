//! Parameter inventory is lexical; values bind typed scalar syntax nodes.
//! Include unused WITH declarations in the parameter contract, while ignoring
//! quoted text. Nothing here rewrites a statement or evaluates a value.

use super::{BTreeMap, BTreeSet, NativeResult, unsupported_sql_error, validate_sql_identifier};

pub(super) fn validate<T>(
    expected: &BTreeSet<String>,
    values: &BTreeMap<String, T>,
) -> NativeResult<()> {
    for name in values.keys() {
        validate_sql_identifier(name)?;
    }
    if let Some(name) = expected.iter().find(|name| !values.contains_key(*name)) {
        return Err(unsupported_sql_error(&format!(
            "missing scalar parameter :{name}"
        )));
    }
    if let Some(name) = values.keys().find(|name| !expected.contains(*name)) {
        return Err(unsupported_sql_error(&format!(
            "extra scalar parameter :{name}"
        )));
    }
    Ok(())
}

pub(super) fn names(raw: &str) -> NativeResult<BTreeSet<String>> {
    shardloom_plan::sql_binder::extract_named_parameters(raw)
}
