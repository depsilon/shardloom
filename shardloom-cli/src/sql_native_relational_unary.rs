//! Bind frontend column spellings to the preceding relation's visible fields.

use super::{ColumnRef, Lowered, NativeResult, ProjectionRequest};
use shardloom_core::PredicateExpr;
use shardloom_vortex::{
    VortexExpressionRewrite as Rewrite, VortexQueryPrimitiveKind as Kind,
    VortexQueryPrimitiveRequest,
};

/// Check an output already present in both schemas. Row filtering and
/// in-place rewrites retain its name. A reshape can carry some fields
/// through while publishing fresh labels for others.
pub(crate) fn unary_preserves_name(request: &VortexQueryPrimitiveRequest, name: &str) -> bool {
    match request.kind {
        Kind::DistinctRows | Kind::DropDuplicateRows | Kind::TailRows | Kind::SampleRows => true,
        Kind::ExpressionProjectRows => request.expression_projection.as_ref().is_some_and(|projection| {
            !projection.rewrites.iter().any(|rewrite| {
                matches!(rewrite, Rewrite::RowNumber { target_column, .. } if target_column.as_str() == name)
            })
        }),
        Kind::MeltRows => request.melt_projection.as_ref().is_some_and(|melt| {
            name != melt.variable_column && name != melt.value_column
        }),
        Kind::ExplodeRows => request.explode_projection.as_ref().is_some_and(|explode| {
            explode.element_output_column.as_ref().or(explode.element_field.as_ref()).is_none_or(|output| output != name)
        }),
        _ => false,
    }
}

/// Static outputs for both typed and SQL unary declarations, after resolution.
/// The caller handles data-dependent pivots. An explicit projection does not
/// need the complete upstream schema.
pub(crate) fn unary_columns(
    request: &VortexQueryPrimitiveRequest,
    all: impl FnOnce() -> NativeResult<Vec<String>>,
) -> NativeResult<Vec<String>> {
    let selected = match &request.projection {
        ProjectionRequest::All => all()?,
        ProjectionRequest::Columns(columns) => columns
            .iter()
            .map(|column| column.as_str().to_owned())
            .collect(),
    };
    Ok(if let Some(melt) = &request.melt_projection {
        melt.output_columns()
    } else if let Some(rolling) = &request.rolling_window {
        rolling.output_columns()
    } else if let Some(rewrites) = &request.expression_projection {
        rewrites.output_columns(&selected)
    } else if let Some(explode) = &request.explode_projection {
        explode.output_columns(&selected)
    } else if request.kind == Kind::DuplicateMaskRows {
        vec!["duplicated".into()]
    } else {
        selected
    })
}

pub(super) fn resolve(
    request: &mut VortexQueryPrimitiveRequest,
    input: &Lowered,
) -> NativeResult<()> {
    projection(&mut request.projection, input)?;
    if let Some(keys) = &mut request.deduplicate_key_projection {
        projection(keys, input)?;
    }
    if let Some(weight) = &mut request.sample_weight_column {
        column(weight, input)?;
    }
    let selector = request.uses_unary_field_selector();
    if let Some(melt) = &mut request.melt_projection {
        for name in &mut melt.id_columns {
            column(name, input)?;
        }
        if !selector {
            for name in &mut melt.value_columns {
                column(name, input)?;
            }
        }
    }
    if let Some(rolling) = &mut request.rolling_window {
        column(&mut rolling.source_column, input)?;
    }
    if let Some(pivot) = &mut request.pivot_projection {
        column(&mut pivot.index_column, input)?;
        column(&mut pivot.pivot_column, input)?;
        column(&mut pivot.value_column, input)?;
    }
    if let Some(explode) = &mut request.explode_projection {
        column(&mut explode.column, input)?;
        for name in &mut explode.columns {
            column(name, input)?;
        }
    }
    // The all-fields selector binds to the exact same input schema as a
    // typed unary declaration, including fields produced by preceding stages.
    if !selector && let Some(expressions) = &mut request.expression_projection {
        for rewrite in &mut expressions.rewrites {
            match rewrite {
                Rewrite::RowNumber { .. } => {} // This declares an output name.
                Rewrite::MaskScalar {
                    target_column,
                    predicate: filter,
                    ..
                } => {
                    column(target_column, input)?;
                    predicate(filter, input)?;
                }
                Rewrite::ReplaceScalar { target_column, .. }
                | Rewrite::StringReplaceScalar { target_column, .. }
                | Rewrite::RegexReplaceScalar { target_column, .. }
                | Rewrite::NumericScalarArithmetic { target_column, .. }
                | Rewrite::ForwardFillNull { target_column, .. } => column(target_column, input)?,
            }
        }
    }
    Ok(())
}

fn projection(projection: &mut ProjectionRequest, input: &Lowered) -> NativeResult<()> {
    if let ProjectionRequest::Columns(columns) = projection {
        for name in columns {
            column(name, input)?;
        }
    }
    Ok(())
}

fn column(name: &mut ColumnRef, input: &Lowered) -> NativeResult<()> {
    *name = ColumnRef::new(input.resolve(name.as_str())?)?;
    Ok(())
}

fn predicate(value: &mut PredicateExpr, input: &Lowered) -> NativeResult<()> {
    match value {
        PredicateExpr::AlwaysTrue | PredicateExpr::AlwaysFalse => {}
        PredicateExpr::And(children) => {
            for child in children {
                predicate(child, input)?;
            }
        }
        PredicateExpr::IsNull { column: name }
        | PredicateExpr::IsNotNull { column: name }
        | PredicateExpr::Compare { column: name, .. }
        | PredicateExpr::StringContains { column: name, .. }
        | PredicateExpr::InList { column: name, .. } => column(name, input)?,
    }
    Ok(())
}
