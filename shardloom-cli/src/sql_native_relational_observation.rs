//! Position-preserving metrics are a typed stage over their existing parent.
//! Only the measure expressions cross the SQL spelling boundary.

use super::{
    AggregateFunction, ColumnRef, Expression, NativeResult, ParsedAggregateArgument as Arg, Plan,
    VortexSimpleAggregateMeasure, column, parameters, parse_aggregate_projection, scalar,
    unsupported_sql_error, validate_aliases, validate_sql_identifier,
};
use shardloom_vortex::relational_query::{
    VortexRelationalObservation, VortexRelationalPipeline, VortexRelationalStage,
};

pub(crate) fn observation_plan(name: &str, metrics: &[String]) -> NativeResult<Plan> {
    validate_sql_identifier(name)?;
    let raw = metrics.join(",");
    if raw.contains([':', '?', '$']) && !parameters::names(&raw)?.is_empty() {
        return Err(unsupported_sql_error(
            "observations do not admit scalar parameters",
        ));
    }
    let metrics = shardloom_plan::sql_binder::split_top_level_csv_slices(&raw)?
        .into_iter()
        .map(|item| {
            let metric = parse_aggregate_projection(item)?.ok_or_else(|| {
                unsupported_sql_error(
                    "observations require global aggregates over their declared input",
                )
            })?;
            if (metric.distinct && !matches!(metric.function, AggregateFunction::Count))
                || !matches!(
                    metric.function,
                    AggregateFunction::Count
                        | AggregateFunction::Sum
                        | AggregateFunction::Min
                        | AggregateFunction::Max
                )
            {
                return Err(unsupported_sql_error(
                    "observations support COUNT, COUNT(DISTINCT), SUM, MIN and MAX",
                ));
            }
            Ok(metric)
        })
        .collect::<NativeResult<Vec<_>>>()?;
    if metrics.is_empty() {
        return Err(unsupported_sql_error(
            "observation requires at least one aggregate",
        ));
    }
    // A private projection exists only when a metric needs an expression.
    // Its slots cannot shadow input columns or change the rows being observed.
    let computed = metrics.iter().any(|metric| {
        matches!(metric.argument, Arg::Computed { .. })
            || matches!(metric.filter, Some(Arg::Computed { .. }))
    });
    let mut projection = Vec::new();
    let mut measures = Vec::with_capacity(metrics.len());
    for metric in metrics {
        let guard = match &metric.filter {
            None => None,
            Some(Arg::Column(name)) => Some(column(name)?),
            Some(Arg::Computed { expression, .. }) => Some(expression.plain()?),
            Some(Arg::All) => {
                return Err(unsupported_sql_error(
                    "aggregate FILTER requires a Boolean predicate",
                ));
            }
        };
        let mut slot = |expression: Expression| -> NativeResult<ColumnRef> {
            let alias = format!("__sl_observation_{}", projection.len());
            projection.push((alias.clone(), expression));
            ColumnRef::new(alias)
        };
        let argument = match &metric.argument {
            Arg::All => None,
            Arg::Column(name) if !computed => Some(ColumnRef::new(name.clone())?),
            Arg::Column(name) => Some(slot(column(name)?)?),
            Arg::Computed { expression, .. } => Some(slot(scalar::guard_aggregate_argument(
                expression.plain()?,
                guard.as_ref(),
            )?)?),
        };
        let mut measure = VortexSimpleAggregateMeasure::new(
            metric.function.native_name(metric.distinct)?,
            argument,
            metric.output_name(),
        );
        measure.filter_column = match &metric.filter {
            Some(Arg::Column(name)) if !computed => Some(ColumnRef::new(name.clone())?),
            _ => guard.map(slot).transpose()?,
        };
        measure.decimal_output = metric.decimal_output;
        measures.push(measure);
    }
    validate_aliases(measures.iter().map(|measure| measure.alias.as_str()))?;
    Ok(Plan::Pipeline(Box::new(VortexRelationalPipeline {
        input: Plan::Input(0),
        stages: vec![VortexRelationalStage::Observe(
            VortexRelationalObservation {
                name: name.to_ascii_lowercase(),
                projection,
                measures,
            },
        )],
    })))
}
