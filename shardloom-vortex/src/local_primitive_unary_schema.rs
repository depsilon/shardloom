//! Schema and ordinal binding happens once, including typed empty results.

use super::{
    DType, LocalVortexScanPlan, Nullability, Result, VortexQueryPrimitiveKind as Kind,
    VortexQueryPrimitiveRequest, expression, failed,
};

pub(super) struct Binding {
    pub(super) columns: Vec<String>,
    pub(super) output_columns: Vec<String>,
    pub(super) output_indices: Vec<usize>,
    pub(super) dedup_indices: Option<Vec<usize>>,
    pub(super) weight_index: Option<usize>,
    pub(super) fields: Vec<(String, DType)>,
    pub(super) expression: Option<expression::Plan>,
    pub(super) melt: Option<super::melt::Plan>,
    pub(super) explode: Option<super::explode::Plan>,
    pub(super) pivot: Option<super::pivot::Plan>,
}

pub(super) fn source_field(dtype: &DType, name: &str) -> Result<DType> {
    if dtype.is_struct() {
        super::super::completed_result::source_field(dtype, name)
    } else {
        Ok(dtype.clone())
    }
}

pub(super) fn predicate_types(
    predicate: &shardloom_core::PredicateExpr,
    dtype: &DType,
) -> Result<()> {
    if let Some(column) = predicate.column()
        && !matches!(
            source_field(dtype, column.as_str())?,
            DType::Bool(_) | DType::Utf8(_) | DType::Primitive(_, _)
        )
    {
        return Err(failed(
            "legacy unary predicates require primitive or UTF8 fields; use a typed native expression for binary, decimal or temporal predicates",
        ));
    }
    if let shardloom_core::PredicateExpr::And(children) = predicate {
        for child in children {
            predicate_types(child, dtype)?;
        }
    }
    Ok(())
}

/// Select the retained provider from schema before executing any rows. Existing
/// providers remain available only for schemas outside the retained contract.
pub(super) fn retained_source_admitted(
    request: &VortexQueryPrimitiveRequest,
    dtype: &DType,
    plan: &LocalVortexScanPlan,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<bool> {
    let all;
    let columns = if plan.projected_columns.is_empty() {
        all = super::super::local_field_names(dtype, request.kind)?;
        &all
    } else {
        &plan.projected_columns
    };
    if columns.is_empty() || columns.len() > 128 {
        return Ok(false);
    }
    if let Some(predicate) = &request.predicate {
        predicate_types(predicate, dtype)?;
    }
    for name in columns {
        if name.is_empty() || name.len() > 256 {
            return Ok(false);
        }
        let field = source_field(dtype, name)?;
        if request.kind == Kind::ExplodeRows {
            let projection = super::super::required_explode_projection(request)?;
            if projection
                .explode_columns()
                .iter()
                .any(|column| column.as_str() == name)
            {
                let (DType::List(element, _) | DType::FixedSizeList(element, _, _)) = &field else {
                    return Err(failed("explode requires a list or fixed-size-list source"));
                };
                let element = if let Some(name) = &projection.element_field {
                    source_field(element, name)?
                } else {
                    element.as_ref().clone()
                };
                if !crate::native_payload_schema::supported(&element, scope)? {
                    return Ok(false);
                }
                continue;
            }
        }
        if request.kind == Kind::ExplodeRows || super::super::native_payload::is_nested(&field) {
            if !crate::native_payload_schema::supported(&field, scope)? {
                return Ok(false);
            }
            continue;
        }
        if !crate::native_payload_schema::admitted_scalar(&field) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The input width and schema metadata are admitted before any selector
/// expands. Do not sample a batch or treat parser hints as its field list.
fn bind_field_selector(
    request: &mut VortexQueryPrimitiveRequest,
    selected: &[String],
) -> Result<()> {
    use crate::VortexExpressionRewrite::ForwardFillNull;
    use shardloom_core::ColumnRef;

    if !request.uses_unary_field_selector() {
        return Ok(());
    }
    if let Some(melt) = &mut request.melt_projection {
        let ids = melt
            .id_columns
            .iter()
            .map(ColumnRef::as_str)
            .collect::<std::collections::BTreeSet<_>>();
        melt.value_columns = selected
            .iter()
            .filter(|name| !ids.contains(name.as_str()))
            .map(|name| ColumnRef::new(name.clone()))
            .collect::<Result<_>>()?;
        if melt.is_empty() {
            return Err(failed("melt needs a value column outside its id columns"));
        }
    } else if let Some(projection) = &mut request.expression_projection
        && let [ForwardFillNull { limit, .. }] = projection.rewrites.as_slice()
    {
        if selected.iter().any(|name| name == "*") {
            return Err(failed(
                "a literal * field conflicts with all-field forward fill",
            ));
        }
        projection.rewrites = selected
            .iter()
            .map(|name| {
                Ok(ForwardFillNull {
                    target_column: ColumnRef::new(name.clone())?,
                    limit: *limit,
                })
            })
            .collect::<Result<_>>()?;
    }
    Ok(())
}

fn validate_input(request: &VortexQueryPrimitiveRequest, dtype: &DType) -> Result<()> {
    if let Some(predicate) = &request.predicate {
        predicate_types(predicate, dtype)?;
    }
    if let Some(name) = &request.sample_weight_column
        && !matches!(source_field(dtype, name.as_str())?, DType::Primitive(..))
    {
        return Err(failed(
            "sampling weights require an admitted primitive numeric field",
        ));
    }
    Ok(())
}

pub(super) fn bind(
    request: &mut VortexQueryPrimitiveRequest,
    dtype: &DType,
    plan: &mut LocalVortexScanPlan,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<Binding> {
    validate_input(request, dtype)?;
    // Admission borrowed the input names. Move them into the only owner
    // that needs them for execution, leaving the physical expressions intact.
    let columns = if plan.projected_columns.is_empty() {
        super::super::local_field_names(dtype, request.kind)?
    } else {
        std::mem::take(&mut plan.projected_columns)
    };
    let selected = match request.kind {
        Kind::DropDuplicateRows | Kind::SampleRows => plan.take_declared_outputs()?,
        _ => plan
            .output_columns
            .take()
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| columns.clone()),
    };
    bind_field_selector(request, &selected)?;
    let keys = (request.kind == Kind::DropDuplicateRows)
        .then(|| plan.take_duplicate_keys())
        .transpose()?;
    let position = |name: &str| {
        columns
            .iter()
            .position(|column| column == name)
            .ok_or_else(|| failed("required column is absent from native projection"))
    };
    let output_indices = selected
        .iter()
        .map(|name| position(name))
        .collect::<Result<Vec<_>>>()?;
    let dedup_indices = keys
        .as_ref()
        .filter(|keys| **keys != selected)
        .map(|keys| {
            keys.iter()
                .map(|name| position(name))
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?;
    validate_duplicate_keys(
        request.kind,
        dtype,
        keys.as_deref().unwrap_or(&selected),
        scope,
    )?;
    let weight_index = request
        .sample_weight_column
        .as_ref()
        .map(|name| position(name.as_str()))
        .transpose()?;
    let expression = if request.kind == Kind::ExpressionProjectRows {
        Some(expression::Plan::bind(
            request, dtype, &columns, &selected, scope,
        )?)
    } else {
        None
    };
    let melt = if request.kind == Kind::MeltRows {
        Some(super::melt::Plan::bind(request, dtype, &columns, scope)?)
    } else {
        None
    };
    let explode = if request.kind == Kind::ExplodeRows {
        Some(super::explode::Plan::bind(
            request, dtype, &columns, &selected,
        )?)
    } else {
        None
    };
    let pivot = if request.kind == Kind::PivotRows {
        Some(super::pivot::Plan::bind(request, dtype, &columns, scope)?)
    } else {
        None
    };
    let fields = if let Some(pivot) = &pivot {
        vec![pivot.index_field.clone()]
    } else if let Some(explode) = &explode {
        explode.fields.clone()
    } else if let Some(melt) = &melt {
        melt.fields.clone()
    } else if let Some(expression) = &expression {
        expression.fields.clone()
    } else {
        fixed_fields(request, dtype, selected)?
    };
    let output_columns = fields.iter().map(|(name, _)| name.clone()).collect();
    Ok(Binding {
        columns,
        output_columns,
        output_indices,
        dedup_indices,
        weight_index,
        fields,
        expression,
        melt,
        explode,
        pivot,
    })
}

fn validate_duplicate_keys(
    kind: Kind,
    dtype: &DType,
    keys: &[String],
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<()> {
    if matches!(
        kind,
        Kind::DistinctRows | Kind::DropDuplicateRows | Kind::DuplicateMaskRows
    ) {
        for name in keys {
            let field = source_field(dtype, name)?;
            super::super::native_payload::metadata_bytes(&field, scope)?;
            if crate::native_variant::contains(&field, scope)? {
                return Err(failed(
                    "Variant values are payload-only; duplicate keys require ordinary columns",
                ));
            }
        }
    }
    Ok(())
}

fn fixed_fields(
    request: &VortexQueryPrimitiveRequest,
    dtype: &DType,
    selected: Vec<String>,
) -> Result<Vec<(String, DType)>> {
    let columns = match request.kind {
        Kind::RollingWindowRows => rolling_columns(request, dtype, &selected)?,
        Kind::DuplicateMaskRows => vec!["duplicated".into()],
        _ => selected,
    };
    columns
        .into_iter()
        .map(|name| {
            let field = match request.kind {
                Kind::RollingWindowRows => super::rolling::dtype(
                    request,
                    &source_field(
                        dtype,
                        super::super::required_rolling_window(request)?
                            .source_column
                            .as_str(),
                    )?,
                )?,
                Kind::DuplicateMaskRows => DType::Bool(Nullability::NonNullable),
                _ => source_field(dtype, &name)?,
            };
            Ok((name, field))
        })
        .collect()
}

fn rolling_columns(
    request: &VortexQueryPrimitiveRequest,
    dtype: &DType,
    selected: &[String],
) -> Result<Vec<String>> {
    let rolling = super::super::required_rolling_window(request)?;
    if selected.len() != 1 || selected[0] != rolling.source_column.as_str() {
        return Err(failed("rolling requires its declared source column"));
    }
    let input = source_field(dtype, &selected[0])?;
    if rolling.aggregate != "count"
        && !matches!(input, DType::Primitive(..))
        && !matches!(input, DType::Decimal(decimal, _) if crate::native_payload_schema::admitted_decimal(decimal))
    {
        return Err(failed("rolling numeric aggregate requires numeric input"));
    }
    Ok(rolling.output_columns())
}
