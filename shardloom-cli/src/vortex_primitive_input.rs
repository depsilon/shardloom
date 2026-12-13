//! The compact CLI syntax and separately supplied workflow options share
//! this borrowed declaration. Only the compact syntax has delimiters.
//! Formatting a report must never influence how an operation is executed.

use shardloom_core::{DatasetUri, ShardLoomError};
use shardloom_vortex::VortexQueryPrimitiveRequest as Request;

use super::{
    parse_explode_primitive_request, parse_expression_project_primitive_request,
    parse_melt_primitive_request, parse_pivot_primitive_request, parse_projection_columns,
    parse_rolling_primitive_request, parse_simple_aggregate_primitive_request,
    parse_sort_rows_primitive_request, parse_tiny_predicate,
};

type Result<T> = std::result::Result<T, ShardLoomError>;

#[derive(Clone, Copy, Debug)]
pub(crate) enum PrimitiveInput<'a> {
    Count,
    CountWhere(&'a str),
    Filter(&'a str),
    Project(&'a str),
    FilterProject {
        predicate: &'a str,
        columns: &'a str,
    },
    Distinct {
        predicate: Option<&'a str>,
        columns: &'a str,
    },
    DropDuplicates {
        predicate: Option<&'a str>,
        columns: &'a str,
        keys: &'a str,
    },
    DuplicateMask(&'a str),
    Tail(&'a str),
    Sample {
        predicate: Option<&'a str>,
        columns: &'a str,
    },
    ExpressionProject(&'a str),
    Melt(&'a str),
    Explode {
        payload: &'a str,
        columns: Option<&'a str>,
    },
    Pivot(&'a str),
    RollingWindow(&'a str),
    Aggregate {
        predicate: Option<&'a str>,
        payload: &'a str,
    },
    SortRows {
        predicate: Option<&'a str>,
        columns: Option<&'a str>,
        payload: &'a str,
    },
}

impl PrimitiveInput<'_> {
    pub(crate) fn bind(self, uri: DatasetUri) -> Result<Request> {
        Ok(match self {
            Self::Count => Request::count_all(uri),
            Self::CountWhere(p) => Request::count_where(uri, parse_tiny_predicate(p)?),
            Self::Filter(p) => Request::filter(uri, parse_tiny_predicate(p)?),
            Self::Project(cols) => Request::project(uri, parse_projection_columns(cols)?),
            Self::FilterProject { predicate, columns } => Request::filter_and_project(
                uri,
                parse_tiny_predicate(predicate)?,
                parse_projection_columns(columns)?,
            ),
            Self::Distinct { predicate, columns } => Request::distinct_rows(
                uri,
                parse_projection_columns(columns)?,
                predicate.map(parse_tiny_predicate).transpose()?,
            ),
            Self::DropDuplicates {
                predicate,
                columns,
                keys,
            } => {
                let mut request = Request::drop_duplicate_rows(
                    uri,
                    parse_projection_columns(columns)?,
                    parse_projection_columns(keys)?,
                );
                request.predicate = predicate.map(parse_tiny_predicate).transpose()?;
                request
            }
            Self::DuplicateMask(cols) => {
                Request::duplicate_mask_rows(uri, parse_projection_columns(cols)?)
            }
            Self::Tail(cols) => Request::tail_rows(uri, parse_projection_columns(cols)?, 1),
            Self::Sample { predicate, columns } => Request::sample_rows(
                uri,
                parse_projection_columns(columns)?,
                predicate.map(parse_tiny_predicate).transpose()?,
                1,
                0,
            ),
            Self::ExpressionProject(json) => parse_expression_project_primitive_request(uri, json)?,
            Self::Melt(json) => parse_melt_primitive_request(uri, json)?,
            Self::Explode { payload, columns } => {
                parse_explode_primitive_request(Some(uri), payload, columns)?
            }
            Self::Pivot(json) => parse_pivot_primitive_request(uri, json)?,
            Self::RollingWindow(json) => parse_rolling_primitive_request(uri, json)?,
            Self::Aggregate { predicate, payload } => {
                let mut request = parse_simple_aggregate_primitive_request(uri, payload)?;
                if let Some(predicate) = predicate {
                    request.predicate = Some(parse_tiny_predicate(predicate)?);
                }
                request
            }
            Self::SortRows {
                predicate,
                columns,
                payload,
            } => parse_sort_rows_primitive_request(uri, payload, predicate, columns)?,
        })
    }
}

pub(crate) fn parse_vortex_primitive_request(uri: DatasetUri, argument: &str) -> Result<Request> {
    compact_input(argument)?.bind(uri)
}

fn compact_input(argument: &str) -> Result<PrimitiveInput<'_>> {
    use PrimitiveInput as Input;
    if argument == "count" {
        return Ok(Input::Count);
    }
    let (name, value) = argument.split_once(':').ok_or_else(invalid_primitive)?;
    Ok(match name {
        "count-where" => Input::CountWhere(value),
        "filter" => Input::Filter(value),
        "project" => Input::Project(value),
        "filter-project" | "filter-and-project" => {
            let (predicate, columns) = pair(value, "filter-project")?;
            Input::FilterProject { predicate, columns }
        }
        "distinct" => Input::Distinct {
            predicate: None,
            columns: value,
        },
        "distinct-filter-project" | "distinct-filter-and-project" => {
            let (predicate, columns) = pair(value, "distinct-filter-project")?;
            Input::Distinct {
                predicate: Some(predicate),
                columns,
            }
        }
        "drop-duplicates" | "drop_duplicates" | "drop-duplicate-rows" | "drop_duplicate_rows" => {
            let (columns, keys) = duplicate_columns(value)?;
            Input::DropDuplicates {
                predicate: None,
                columns,
                keys,
            }
        }
        "drop-duplicates-filter-project"
        | "drop-duplicates-filter-and-project"
        | "drop_duplicates_filter_project"
        | "drop_duplicate_rows_filter_project" => {
            let (predicate, columns, keys) = triple(value, "drop-duplicates-filter-project")?;
            Input::DropDuplicates {
                predicate: Some(predicate),
                columns,
                keys,
            }
        }
        "duplicate-mask" | "duplicate_mask" | "duplicated" => Input::DuplicateMask(value),
        "tail" => Input::Tail(value),
        "sample" => Input::Sample {
            predicate: None,
            columns: value,
        },
        "sample-filter-project" | "sample-filter-and-project" => {
            let (predicate, columns) = pair(value, "sample-filter-project")?;
            Input::Sample {
                predicate: Some(predicate),
                columns,
            }
        }
        "expression-project" | "expression_project" => Input::ExpressionProject(value),
        "melt" | "melt-rows" | "melt_rows" => Input::Melt(value),
        "explode" | "explode-rows" | "explode_rows" | "list-explode" | "list_explode" => {
            Input::Explode {
                payload: value,
                columns: None,
            }
        }
        "pivot" | "pivot-rows" | "pivot_rows" | "pivot-table" | "pivot_table" => {
            Input::Pivot(value)
        }
        "rolling" | "rolling-window" | "rolling_window" => Input::RollingWindow(value),
        "aggregate" | "simple-aggregate" | "simple_aggregate" | "scalar-aggregate"
        | "scalar_aggregate" => Input::Aggregate {
            predicate: None,
            payload: value,
        },
        "aggregate-filter"
        | "aggregate-where"
        | "simple-aggregate-filter"
        | "simple_aggregate_filter" => {
            let (predicate, payload) = pair(value, "aggregate-filter")?;
            Input::Aggregate {
                predicate: Some(predicate),
                payload,
            }
        }
        "sort-rows" | "sort_rows" | "order-rows" | "order_rows" | "sort" => Input::SortRows {
            predicate: None,
            columns: None,
            payload: value,
        },
        "sort-filter-project" | "sort-filter-and-project" => {
            let (predicate, columns, payload) = triple(value, "sort-filter-project")?;
            Input::SortRows {
                predicate: Some(predicate),
                columns: Some(columns),
                payload,
            }
        }
        _ => return Err(invalid_primitive()),
    })
}

fn duplicate_columns(value: &str) -> Result<(&str, &str)> {
    let (columns, keys) = value.split_once('|').ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "drop-duplicates requires <output-columns>|<key-columns>".into(),
        )
    })?;
    if columns.is_empty() || keys.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "drop-duplicates output and key column lists must not be empty".into(),
        ));
    }
    Ok((columns, keys))
}

fn pair<'a>(value: &'a str, label: &str) -> Result<(&'a str, &'a str)> {
    let Some((predicate, columns)) = value.split_once('|') else {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{label} requires <predicate>|<columns>"
        )));
    };
    if predicate.is_empty() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{label} predicate must not be empty"
        )));
    }
    if columns.is_empty() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{label} columns must not be empty"
        )));
    }
    Ok((predicate, columns))
}

fn triple<'a>(value: &'a str, label: &str) -> Result<(&'a str, &'a str, &'a str)> {
    let mut parts = value.splitn(3, '|');
    let predicate = parts.next().unwrap_or_default();
    let columns = parts.next().unwrap_or_default();
    let payload = parts.next().unwrap_or_default();
    if predicate.is_empty() || columns.is_empty() || payload.is_empty() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{label} requires <predicate>|<columns>|<payload>"
        )));
    }
    Ok((predicate, columns, payload))
}

fn invalid_primitive() -> ShardLoomError {
    ShardLoomError::InvalidOperation(
        "invalid primitive; expected count, count-where:<predicate>, project:<columns>, distinct:<columns>, drop-duplicates:<output-columns>|<key-columns>, tail:<columns>, sample:<columns>, expression-project:<json>, melt:<json>, explode:<json>, pivot:<json>, rolling:<json>, sort-rows:<json>, aggregate:<json>, aggregate-filter:<predicate>|<json>, filter:<predicate>, filter-project:<predicate>|<columns>, distinct-filter-project:<predicate>|<columns>, drop-duplicates-filter-project:<predicate>|<output-columns>|<key-columns>, sample-filter-project:<predicate>|<columns>, sort-filter-project:<predicate>|<columns>|<json>".to_string(),
    )
}

// Only legacy reports expose the compact spelling. It is intentionally
// never parsed back or used as a key for prepared operations.
#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
impl PrimitiveInput<'_> {
    pub(crate) fn report_argument(self) -> Result<String> {
        Ok(match self {
            Self::Count => "count".into(),
            Self::CountWhere(p) => format!("count-where:{p}"),
            Self::Filter(p) => format!("filter:{p}"),
            Self::Project(c) => format!("project:{c}"),
            Self::FilterProject { predicate, columns } => {
                format!("filter-project:{predicate}|{columns}")
            }
            Self::Distinct {
                predicate: None,
                columns,
            } => format!("distinct:{columns}"),
            Self::Distinct {
                predicate: Some(p),
                columns,
            } => format!("distinct-filter-project:{p}|{columns}"),
            Self::DropDuplicates {
                predicate: None,
                columns,
                keys,
            } => format!("drop-duplicates:{columns}|{keys}"),
            Self::DropDuplicates {
                predicate: Some(p),
                columns,
                keys,
            } => format!("drop-duplicates-filter-project:{p}|{columns}|{keys}"),
            Self::DuplicateMask(c) => format!("duplicate-mask:{c}"),
            Self::Tail(c) => format!("tail:{c}"),
            Self::Sample {
                predicate: None,
                columns,
            } => format!("sample:{columns}"),
            Self::Sample {
                predicate: Some(p),
                columns,
            } => format!("sample-filter-project:{p}|{columns}"),
            Self::ExpressionProject(json) => format!("expression-project:{json}"),
            Self::Melt(json) => format!("melt:{json}"),
            Self::Explode { payload, columns } => projected_argument("explode", payload, columns)?,
            Self::Pivot(json) => format!("pivot:{json}"),
            Self::RollingWindow(json) => format!("rolling:{json}"),
            Self::Aggregate {
                predicate: None,
                payload,
            } => format!("aggregate:{payload}"),
            Self::Aggregate {
                predicate: Some(p),
                payload,
            } => format!("aggregate-filter:{p}|{payload}"),
            Self::SortRows {
                predicate: None,
                columns,
                payload,
            } => projected_argument("sort-rows", payload, columns)?,
            Self::SortRows {
                predicate: Some(p),
                columns,
                payload,
            } => format!(
                "sort-filter-project:{p}|{}|{payload}",
                columns.unwrap_or("*")
            ),
        })
    }
}

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
fn projected_argument(name: &str, payload: &str, columns: Option<&str>) -> Result<String> {
    let Some(columns) = columns else {
        return Ok(format!("{name}:{payload}"));
    };
    let mut object = serde_json::from_str::<serde_json::Map<_, _>>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("{name} payload must be a JSON object: {error}"))
    })?;
    let fields = if name == "explode" {
        super::explode_output_fields(&object)
    } else {
        &["columns", "projection"]
    };
    if columns != "*" || !fields.iter().any(|key| object.contains_key(*key)) {
        object.insert(
            fields[0].to_owned(),
            serde_json::Value::String(columns.to_owned()),
        );
    }
    Ok(format!("{name}:{}", serde_json::Value::Object(object)))
}
