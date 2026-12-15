//! Borrow the exact projection of an ordinary count or aggregate request.
//! Binding and spill admission still validate their own resource and effect rules.

use super::{
    PredicateExpr, ProjectionRequest, VortexDuplicateKeepPolicy, VortexQueryPrimitiveKind as Kind,
    VortexQueryPrimitiveRequest as Request,
};
use shardloom_core::StatValue;

/// The primitive constructors use a single operation payload. Match every field
/// so a new effect or payload cannot be ignored by a retained declaration.
pub(super) fn reduction_projection(request: &Request) -> Option<&ProjectionRequest> {
    let Request {
        kind,
        source_uri: Some(_),
        projection,
        predicate,
        source_order_limit,
        simple_aggregate,
        diagnostics: _,
        sample_seed: None,
        sample_fraction: None,
        sample_with_replacement: false,
        sample_weight_column: None,
        duplicate_keep: VortexDuplicateKeepPolicy::First,
        deduplicate_key_projection: None,
        expression_projection: None,
        melt_projection: None,
        explode_projection: None,
        pivot_projection: None,
        rolling_window: None,
        sort_rows: None,
        structured_projection: None,
    } = request
    else {
        return None;
    };
    let declared = match (kind, projection, simple_aggregate) {
        (Kind::CountAll, ProjectionRequest::All, None) => {
            predicate.is_none() && source_order_limit.is_none()
        }
        (Kind::CountWhere, ProjectionRequest::All, None) => {
            predicate.is_some() && source_order_limit.is_none()
        }
        (Kind::SimpleAggregate, ProjectionRequest::Columns(columns), Some(aggregate)) => {
            aggregate.projected_inputs().eq(columns)
        }
        _ => false,
    };
    (declared && predicate.as_ref().is_none_or(valid_literals)).then_some(projection)
}

/// NaN was never an admissible declaration under structural equality. Retain
/// that check without allocating a second predicate tree, including IN lists.
fn valid_literals(predicate: &PredicateExpr) -> bool {
    let valid = |value: &StatValue| !matches!(value, StatValue::Float64(v) if v.is_nan());
    match predicate {
        PredicateExpr::Compare { value, .. } => valid(value),
        PredicateExpr::InList { values, .. } => values.iter().all(valid),
        PredicateExpr::And(parts) => parts.iter().all(valid_literals),
        PredicateExpr::AlwaysTrue
        | PredicateExpr::AlwaysFalse
        | PredicateExpr::IsNull { .. }
        | PredicateExpr::IsNotNull { .. }
        | PredicateExpr::StringContains { .. } => true,
    }
}

/// Temporary writes require a bounded aggregate with no diagnostics at all.
pub(super) fn bounded_spill(request: &Request) -> bool {
    request.diagnostics.is_empty()
        && request.source_order_limit.is_some_and(|limit| limit != 0)
        && matches!(
            reduction_projection(request),
            Some(ProjectionRequest::Columns(_))
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        VortexAggregateExpression as Group, VortexSimpleAggregateMeasure as Measure,
        VortexSimpleAggregateRequest as Aggregate, relational_query::VortexRelationalOrderKey,
    };
    use shardloom_core::{ColumnRef, ComparisonOp, DatasetUri, Diagnostic, DiagnosticSeverity};

    fn column(name: &str) -> ColumnRef {
        ColumnRef::new(name).unwrap()
    }

    fn uri() -> DatasetUri {
        DatasetUri::new("file:///unopened/aggregate.vortex").unwrap()
    }

    fn count() -> Request {
        Request::simple_aggregate(
            uri(),
            Aggregate::new(vec![Measure::new("count", None, "rows".into())]),
        )
    }

    #[test]
    fn borrowed_inputs_keep_the_first_occurrence_through_all_measure_dependencies() {
        let order = |name| VortexRelationalOrderKey {
            column: column(name),
            descending: true,
            nulls: None,
        };
        let aggregate = Aggregate::grouped(
            vec![column("a"), column("b"), column("a")],
            vec![
                Measure::new("corr", Some(column("f")), "corr".into())
                    .with_secondary_column(column("g"))
                    .with_filter_column(column("h")),
                Measure::new("first", Some(column("f")), "first".into()).with_order_by(vec![
                    order("i"),
                    order("b"),
                    order("j"),
                    order("i"),
                ]),
                Measure::new("max", Some(column("k")), "max".into()),
            ],
        )
        .with_group_expressions(vec![
            Group::new("x".into(), column("c"), "coalesce").with_extra_columns(vec![
                column("b"),
                column("d"),
                column("e"),
            ]),
        ]);
        let expected = "abcdefghijk"
            .chars()
            .map(|c| column(&c.to_string()))
            .collect::<Vec<_>>();
        assert_eq!(aggregate.projected_columns(), expected);
        let mut request = Request::simple_aggregate(uri(), aggregate);
        let Some(ProjectionRequest::Columns(inputs)) = reduction_projection(&request) else {
            panic!("canonical aggregate")
        };
        let ProjectionRequest::Columns(declared) = &request.projection else {
            unreachable!()
        };
        assert!(std::ptr::eq(inputs, declared));
        let mut reversed = expected.clone();
        reversed.swap(0, 1);
        let mut duplicate = expected.clone();
        duplicate.push(column("k"));
        for names in [reversed, duplicate, expected[..10].to_vec()] {
            request.projection = ProjectionRequest::columns(names);
            assert!(reduction_projection(&request).is_none());
        }
    }

    #[test]
    fn borrowed_reductions_keep_diagnostics_limits_and_effect_admission_separate() {
        let mut filtered = Request::count_where(uri(), PredicateExpr::AlwaysTrue);
        let mut all = Request::count_all(uri());
        let mut aggregate = count();
        for request in [&mut all, &mut filtered, &mut aggregate] {
            assert!(reduction_projection(request).is_some());
            request.duplicate_keep = VortexDuplicateKeepPolicy::Last;
            assert!(reduction_projection(request).is_none());
            request.duplicate_keep = VortexDuplicateKeepPolicy::First;
            request.sample_seed = Some(7);
            assert!(reduction_projection(request).is_none());
            request.sample_seed = None;
            request.source_order_limit = Some(1);
            let simple = request.kind == Kind::SimpleAggregate;
            assert_eq!(reduction_projection(request).is_some(), simple);
            assert_eq!(bounded_spill(request), simple);
            let mut diagnostic = Diagnostic::no_fallback_execution("test");
            diagnostic.severity = DiagnosticSeverity::Warning;
            request.add_diagnostic(diagnostic);
            assert!(request.diagnostics_allow_execution());
            assert!(!bounded_spill(request));
            request.diagnostics[0].fallback.attempted = true;
            assert!(!request.diagnostics_allow_execution());
            request.diagnostics[0].fallback.attempted = false;
            for severity in [DiagnosticSeverity::Error, DiagnosticSeverity::Fatal] {
                request.diagnostics[0].severity = severity;
                assert!(!request.diagnostics_allow_execution());
            }
        }
        filtered.source_order_limit = None;
        all.source_order_limit = None;
        std::mem::swap(&mut filtered.predicate, &mut all.predicate);
        assert!(reduction_projection(&all).is_none());
        assert!(reduction_projection(&filtered).is_none());
        aggregate.projection = ProjectionRequest::All;
        assert!(reduction_projection(&aggregate).is_none());
    }

    #[test]
    fn borrowed_literals_preserve_constructor_equality_even_for_nested_nan() {
        for value in [0.0, -0.0, f64::NEG_INFINITY, f64::INFINITY, f64::NAN] {
            for literal in [
                PredicateExpr::Compare {
                    column: column("x"),
                    op: ComparisonOp::Gt,
                    value: StatValue::Float64(value),
                },
                PredicateExpr::InList {
                    column: column("x"),
                    values: vec![StatValue::Null, StatValue::Float64(value)],
                    negated: true,
                },
            ] {
                let predicate = PredicateExpr::And(vec![
                    PredicateExpr::AlwaysTrue,
                    PredicateExpr::And(vec![literal]),
                ]);
                let filtered = Request::count_where(uri(), predicate.clone());
                let mut aggregate = count().with_source_order_limit(2);
                aggregate.predicate = Some(predicate);
                for request in [filtered, aggregate] {
                    assert_eq!(
                        reduction_projection(&request).is_some(),
                        request == request.clone()
                    );
                    assert_eq!(
                        bounded_spill(&request),
                        request.kind == Kind::SimpleAggregate && !value.is_nan()
                    );
                }
            }
        }
    }
}
