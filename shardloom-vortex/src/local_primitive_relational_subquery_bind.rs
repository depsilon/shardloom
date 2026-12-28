//! Bind subquery arity, exact key domains, scalar dtype and selected evaluation.

use super::super::SubqueryRelation;
use super::source_demand::ProjectionScope;
use super::{
    Binder, DType, Node, NodeKind, Nullability, Result, failed, field, validate_key_pair,
    validate_name, validate_unique, validate_width,
};
use crate::{
    local_primitives::native_relational_subquery::{Kind, Spec},
    relational_query::{
        VortexRelationalJoinKey, VortexRelationalSubquery, VortexRelationalSubqueryKind,
    },
};
use std::collections::BTreeSet;

#[path = "local_primitive_relational_decorrelate.rs"]
mod decorrelate;

impl Binder<'_> {
    pub(super) fn subquery(
        &mut self,
        query: &VortexRelationalSubquery,
        depth: usize,
        parameterized: bool,
    ) -> Result<Node> {
        let columns = declared_keys(query, parameterized)?;
        self.charge_names(
            columns
                .iter()
                .chain(&query.correlation)
                .flat_map(|key| [key.left.as_str(), key.right.as_str()]),
        )?;
        self.charge(8192)?;
        let input = Box::new(self.bind(&query.input, depth + 1)?);
        let guard = query
            .evaluation_guard
            .as_ref()
            .map(|guard| self.expression(guard, &input.fields, 0))
            .transpose()?;
        if guard
            .as_ref()
            .is_some_and(|guard| !matches!(guard.dtype, DType::Bool(_)))
        {
            return Err(failed(
                "subquery evaluation guard requires a Boolean expression",
            ));
        }
        let mut relation = self.subquery_relation(query, depth, parameterized, &input.fields)?;
        let width = input
            .fields
            .len()
            .checked_add(1)
            .ok_or_else(|| failed("subquery width overflow"))?;
        validate_width(width)?;
        self.charge_names(
            input
                .fields
                .iter()
                .map(|(name, _)| name.as_str())
                .chain(std::iter::once(query.output_column.as_str())),
        )?;
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        for key in query.correlation.iter().chain(columns) {
            if let SubqueryRelation::Bound(relation) = &relation {
                bind_key(key, &input.fields, &relation.fields, self.schema_scope())?;
            } else {
                validate_name(key.left.as_str())?;
                validate_name(key.right.as_str())?;
                field(&input.fields, key.left.as_str())?;
            }
            left_keys.push(key.left.as_str().to_owned());
            right_keys.push(key.right.as_str().to_owned());
        }
        let (kind, dtype) = output_signature(&query.kind, &relation)?;
        let mut fields = input.fields.clone();
        fields.push((query.output_column.clone(), dtype));
        validate_unique(&fields)?;
        let mut spec = Spec {
            kind,
            guard,
            fields: fields.clone(),
            retained: None,
            left_keys,
            right_keys,
            correlation: query.correlation.len(),
            negated: query.negated,
        };
        let initialize_on_demand = parameterized;
        let parameterized =
            parameterized && !decorrelate::rewrite(self, &input, &mut relation, &mut spec)?;
        Ok(Node {
            fields,
            kind: NodeKind::Subquery {
                input,
                relation,
                spec: std::sync::Arc::new(spec),
                parameterized,
                initialize_on_demand,
            },
        })
    }

    /// Distinguish the fields the parent consumes from the values the
    /// subquery must still check before publishing its result.
    pub(super) fn narrow_subquery_inputs<'name>(
        &mut self,
        outer: &mut Node,
        inner: &mut Node,
        spec: &mut Spec,
        needed: impl IntoIterator<Item = &'name str>,
        scope: ProjectionScope,
    ) -> Result<()> {
        self.charge_named_fields(&spec.fields)?;
        let marker = spec
            .fields
            .last()
            .ok_or_else(|| failed("missing subquery result field"))?
            .clone();
        let visible: BTreeSet<_> = needed
            .into_iter()
            .filter(|name| *name != marker.0)
            .collect();
        let mut columns: BTreeSet<String> = visible
            .iter()
            .map(|name| (*name).to_owned())
            .chain(spec.left_keys.iter().cloned())
            .collect();
        if let Some(guard) = &spec.guard {
            guard.visit_columns(&mut |name| {
                columns.insert(name.to_owned());
                Ok(())
            })?;
        }
        if scope == ProjectionScope::Held {
            for (name, _) in &outer.fields {
                if !columns.contains(name) && !self.infallible_held_field(outer, name) {
                    columns.insert(name.clone());
                }
            }
        }
        // Scalar-only projections still need the outer row population.
        // Preserve one bound carrier through aliases, filters and limits.
        if columns.is_empty()
            && let Some((name, _)) = outer.fields.first()
        {
            columns.insert(name.clone());
        }
        self.narrow_source_demand(outer, columns.iter().map(String::as_str))?;
        if scope == ProjectionScope::Local {
            // A scalar has no right keys. Its one bound output, including
            // cardinality and expression errors, is always required.
            if matches!(spec.kind, Kind::In) {
                self.narrow_source_demand(inner, spec.right_keys.iter().map(String::as_str))?;
            }
            spec.fields.clone_from(&outer.fields);
            spec.fields.push(marker);
        } else {
            // A source can return the surviving fields in physical or sorted
            // order. Keep the original validation order even through aliases.
            let supplied: BTreeSet<_> =
                outer.fields.iter().map(|(name, _)| name.as_str()).collect();
            if columns.iter().any(|name| !supplied.contains(name.as_str())) {
                return Err(failed("subquery projection lost a required outer field"));
            }
            spec.fields
                .retain(|(name, _)| name == &marker.0 || supplied.contains(name.as_str()));
        }
        let mut retained = Vec::with_capacity(spec.fields.len());
        for (name, dtype) in &spec.fields[..spec.fields.len() - 1] {
            retained.push(
                visible.contains(name.as_str())
                    || !crate::native_payload_schema::supported(dtype, self.schema_scope())?,
            );
        }
        retained.push(true); // Always publish the bound subquery result.
        spec.retained = (!retained.iter().all(|&keep| keep)).then_some(retained);
        Ok(())
    }

    fn subquery_relation(
        &mut self,
        query: &VortexRelationalSubquery,
        depth: usize,
        parameterized: bool,
        input_fields: &[(String, DType)],
    ) -> Result<SubqueryRelation> {
        if let crate::relational_query::VortexRelationalPlan::DeferredSubquery(reference) =
            &query.relation
        {
            if !parameterized {
                return Err(failed("deferred relation requires per-parameter execution"));
            }
            return Ok(SubqueryRelation::Dynamic(self.take_deferred(reference)?));
        }
        let relation = if parameterized {
            self.charge_named_fields(input_fields)?;
            let previous = self.outer_fields.replace(input_fields.to_vec());
            let previous_binding = std::mem::replace(&mut self.parameterized_binding, true);
            let relation = self.bind(&query.relation, depth + 1);
            self.outer_fields = previous;
            self.parameterized_binding = previous_binding;
            relation?
        } else {
            self.bind(&query.relation, depth + 1)?
        };
        Ok(SubqueryRelation::Bound(Box::new(relation)))
    }
}

fn declared_keys(
    query: &VortexRelationalSubquery,
    parameterized: bool,
) -> Result<&[VortexRelationalJoinKey]> {
    validate_name(&query.output_column)?;
    if query.correlation.len() > 128 {
        return Err(failed("subquery correlation exceeds 128 keys"));
    }
    if parameterized && !query.correlation.is_empty() {
        return Err(failed(
            "parameterized correlation belongs in the inner tree before grouping and limit",
        ));
    }
    if matches!(query.kind, VortexRelationalSubqueryKind::Scalar)
        && (query.negated || !query.correlation.is_empty())
    {
        return Err(failed(
            "scalar subqueries require unnegated values and explicit parameterized correlation",
        ));
    }
    Ok(match &query.kind {
        VortexRelationalSubqueryKind::In { columns } => {
            validate_width(columns.len())?;
            columns.as_slice()
        }
        VortexRelationalSubqueryKind::Quantified { columns, .. } => std::slice::from_ref(columns),
        VortexRelationalSubqueryKind::Exists | VortexRelationalSubqueryKind::Scalar => &[],
    })
}

fn output_signature(
    kind: &VortexRelationalSubqueryKind,
    relation: &SubqueryRelation,
) -> Result<(Kind, DType)> {
    let kind = match kind {
        VortexRelationalSubqueryKind::Scalar => {
            let SubqueryRelation::Bound(relation) = relation else {
                return Err(failed(
                    "scalar subquery requires a statically bound output schema",
                ));
            };
            let [(column, dtype)] = relation.fields.as_slice() else {
                return Err(failed("scalar subquery requires exactly one output column"));
            };
            return Ok((
                Kind::Scalar {
                    column: column.clone(),
                },
                dtype.as_nullable(),
            ));
        }
        VortexRelationalSubqueryKind::In { .. } => Kind::In,
        VortexRelationalSubqueryKind::Exists => Kind::Exists,
        VortexRelationalSubqueryKind::Quantified {
            comparison,
            quantifier,
            ..
        } => Kind::Quantified {
            comparison: *comparison,
            quantifier: *quantifier,
        },
    };
    let nullable = if matches!(kind, Kind::Exists) {
        Nullability::NonNullable
    } else {
        Nullability::Nullable
    };
    Ok((kind, DType::Bool(nullable)))
}

pub(in crate::local_primitives::prepared_relational) fn validate_relation(
    spec: &Spec,
    left: &[(String, DType)],
    right: &[(String, DType)],
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<()> {
    for (left_name, right_name) in spec.left_keys.iter().zip(&spec.right_keys) {
        validate_key_pair(field(left, left_name)?, field(right, right_name)?, scope)?;
    }
    Ok(())
}

fn bind_key(
    key: &VortexRelationalJoinKey,
    left: &[(String, DType)],
    right: &[(String, DType)],
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<()> {
    validate_name(key.left.as_str())?;
    validate_name(key.right.as_str())?;
    validate_key_pair(
        field(left, key.left.as_str())?,
        field(right, key.right.as_str())?,
        scope,
    )
}
