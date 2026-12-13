//! Decode primitive projections consistently at the argument boundary.
//! A string is a comma-separated selection or the all-fields selector.
//! JSON arrays name literal columns, including names containing commas or '*'.

use serde_json::{Map, Value};
use shardloom_core::{ColumnRef, ShardLoomError};
use shardloom_plan::ProjectionRequest;

type Result<T> = std::result::Result<T, ShardLoomError>;

pub(crate) fn parse_projection_columns(value: &str) -> Result<ProjectionRequest> {
    if value == "*" {
        return Ok(ProjectionRequest::all());
    }
    let columns: Result<Vec<_>> = value
        .split(',')
        .map(str::trim)
        .map(|name| {
            if name.is_empty() {
                return Err(ShardLoomError::InvalidOperation(
                    "projection contains empty column name".to_string(),
                ));
            }
            ColumnRef::new(name)
        })
        .collect();
    Ok(ProjectionRequest::columns(columns?))
}

pub(super) fn parse_value(
    value: &Value,
    label: impl std::fmt::Display,
) -> Result<ProjectionRequest> {
    match value {
        Value::String(text) => parse_projection_columns(text),
        Value::Array(names) => names
            .iter()
            .map(|name| {
                let name = name.as_str().ok_or_else(|| {
                    ShardLoomError::InvalidOperation(format!("{label} array must contain strings"))
                })?;
                ColumnRef::new(name)
            })
            .collect::<Result<Vec<_>>>()
            .map(ProjectionRequest::columns),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "{label} must be a string or string array"
        ))),
    }
}

fn conflict() -> ShardLoomError {
    ShardLoomError::InvalidOperation(
        "conflicting projection declarations; provide one consistent column list; no fallback execution was attempted".into(),
    )
}

pub(super) fn field(
    object: &Map<String, Value>,
    fields: &[&str],
    family: &str,
) -> Result<Option<ProjectionRequest>> {
    let mut selected = None;
    for &name in fields {
        if let Some(value) = object.get(name) {
            let projection = parse_value(value, format_args!("{family} field {name}"))?;
            if selected.as_ref().is_some_and(|p| *p != projection) {
                return Err(conflict());
            }
            selected = Some(projection);
        }
    }
    Ok(selected)
}

pub(super) fn json_optional_column_array_field_any(
    object: &Map<String, Value>,
    fields: &[&str],
) -> Result<Option<Vec<ColumnRef>>> {
    match field(object, fields, "aggregate")? {
        Some(ProjectionRequest::All) => Err(ShardLoomError::InvalidOperation(format!(
            "aggregate field {} must name explicit columns, not *",
            fields.join("/")
        ))),
        Some(ProjectionRequest::Columns(columns)) => Ok(Some(columns)),
        None => Ok(None),
    }
}

pub(super) fn melt_field(
    object: &Map<String, Value>,
    fields: &[&str],
) -> Result<ProjectionRequest> {
    field(object, fields, "melt")?.ok_or_else(|| {
        ShardLoomError::InvalidOperation(format!(
            "melt payload missing required field {}",
            fields.join("/")
        ))
    })
}

/// A wildcard at one layer preserves the projection at the other.
/// Two explicit lists must agree, including column order.
pub(crate) fn declared_projection(
    object: &Map<String, Value>,
    fields: &[&str],
    columns: Option<&str>,
) -> Result<Option<ProjectionRequest>> {
    let inner = field(object, fields, "projection")?;
    let outer = columns.map(parse_projection_columns).transpose()?;
    match (inner, outer) {
        (Some(ProjectionRequest::Columns(a)), Some(ProjectionRequest::Columns(b))) if a != b => {
            Err(conflict())
        }
        (Some(ProjectionRequest::Columns(names)), _)
        | (_, Some(ProjectionRequest::Columns(names))) => {
            Ok(Some(ProjectionRequest::columns(names)))
        }
        (inner, outer) => Ok(inner.or(outer)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_aliases_preserve_literal_names_and_reject_conflicting_wildcards() {
        let payload = serde_json::json!({"columns":["*","a,b"],"projection":["*","a,b"]});
        let names = ["columns", "projection"];
        let projection =
            declared_projection(payload.as_object().unwrap(), &names, Some("*")).unwrap();
        let Some(ProjectionRequest::Columns(columns)) = projection else {
            panic!("array entries must remain literal names");
        };
        assert_eq!(
            columns.iter().map(ColumnRef::as_str).collect::<Vec<_>>(),
            ["*", "a,b"]
        );
        for (first, second) in [
            (serde_json::json!("*"), serde_json::json!(["*"])),
            (serde_json::json!("b,a"), serde_json::json!(["a", "b"])),
        ] {
            let conflicting = serde_json::json!({"columns":first, "projection":second});
            assert!(declared_projection(conflicting.as_object().unwrap(), &names, None).is_err());
        }
    }
}
