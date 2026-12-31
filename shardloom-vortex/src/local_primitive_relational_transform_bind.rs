//! Schema-bound projection, predicates, ordering and output ranges.

use super::super::PipelineKind;
use super::super::transform::column_projection;
use super::{
    Binder, DType, Node, NodeKind, Result, failed, field, native_relational_sort, validate_key,
    validate_name, validate_payload, validate_unique, validate_width,
};
use crate::relational_query::{
    VortexRelationalFilter, VortexRelationalLimit, VortexRelationalProject, VortexRelationalSort,
};

impl Binder<'_> {
    pub(super) fn project(
        &mut self,
        project: &VortexRelationalProject,
        depth: usize,
    ) -> Result<Node> {
        let input = self.bind(&project.input, depth + 1)?;
        self.project_input(&project.expressions, input)
    }

    pub(super) fn project_input(
        &mut self,
        projected: &[(String, shardloom_core::Expression)],
        input: Node,
    ) -> Result<Node> {
        validate_width(projected.len())?;
        self.charge_names(projected.iter().map(|(name, _)| name.as_str()))?;
        let mut input = Box::new(input);
        let mut fields = Vec::new();
        let mut expressions = Vec::new();
        for (name, expression) in projected {
            validate_name(name)?;
            let mut expression = self.expression(expression, &input.fields, 0)?;
            // A wholly untyped NULL has no value domain to preserve. Give the
            // projected column a stable nullable boolean carrier, so downstream
            // validity reductions keep every NULL row without requiring a new
            // persistence type. Bind the entire expression before this coercion.
            if expression.dtype == DType::Null {
                use crate::local_primitives::native_relational_expression::{
                    Expression, Kind, PREPARATION_BYTES,
                };
                self.charge(PREPARATION_BYTES)?;
                expression = Expression::new(
                    DType::Bool(super::Nullability::Nullable),
                    Kind::Cast {
                        input: Box::new(expression),
                        tolerant: false,
                        temporal: None,
                    },
                );
            }
            validate_payload(&expression.dtype, self.schema_scope())?;
            self.charge(
                usize::try_from(crate::local_primitives::native_payload::metadata_bytes(
                    &expression.dtype,
                    self.schema_scope(),
                )?)
                .map_err(crate::local_primitives::vortex_error)?,
            )?;
            fields.push((name.clone(), expression.dtype.clone()));
            expressions.push(expression);
        }
        validate_unique(&fields)?;
        // Normalize only after every expression and payload has passed ordinary
        // binding. Identical names alone do not preserve types, order or NULL
        // carrier coercion, and a computed expression may still fail at runtime.
        if fields == input.fields
            && expressions
                .iter()
                .zip(&input.fields)
                .all(|(expression, (name, _))| {
                    matches!(
                        &expression.kind,
                        crate::local_primitives::native_relational_expression::Kind::Column(column)
                            if column == name
                    )
                })
        {
            return Ok(*input);
        }
        self.narrow_scan_projection(&mut input, &expressions)?;
        crate::local_primitives::native_relational_expression::Expression::bind_projection_reuse(
            &mut expressions,
        );
        Ok(Node {
            fields,
            kind: NodeKind::Project {
                input,
                expressions: expressions.into(),
            },
        })
    }

    pub(super) fn filter(&mut self, filter: &VortexRelationalFilter, depth: usize) -> Result<Node> {
        let input = self.bind(&filter.input, depth + 1)?;
        self.filter_input(&filter.predicate, input)
    }

    pub(super) fn filter_input(
        &mut self,
        expression: &shardloom_core::Expression,
        input: Node,
    ) -> Result<Node> {
        let mut input = Box::new(input);
        let metadata_before = self.metadata.bytes();
        let predicate = self.expression(expression, &input.fields, 0)?;
        let predicate_metadata = self.metadata.bytes() - metadata_before;
        if !matches!(predicate.dtype, DType::Bool(_) | DType::Null) {
            return Err(failed("filter predicate must produce a nullable boolean"));
        }
        self.charge_named_fields(&input.fields)?;
        if matches!(input.kind, NodeKind::Join { .. }) {
            let Some(remaining) =
                self.push_join_filter(&mut input, predicate, predicate_metadata)?
            else {
                return Ok(*input);
            };
            return Ok(Node {
                fields: input.fields.clone(),
                kind: NodeKind::Filter {
                    input,
                    predicate: remaining.into(),
                },
            });
        }
        let Some(predicate) = self.bind_scan_filter(&mut input, predicate, predicate_metadata)?
        else {
            return Ok(*input);
        };
        Ok(Node {
            fields: input.fields.clone(),
            kind: NodeKind::Filter {
                input,
                predicate: predicate.into(),
            },
        })
    }

    pub(super) fn sort(&mut self, sort: &VortexRelationalSort, depth: usize) -> Result<Node> {
        let input = self.bind(&sort.input, depth + 1)?;
        self.sort_input(&sort.keys, input)
    }

    pub(super) fn sort_input(
        &mut self,
        keys: &[crate::relational_query::VortexRelationalOrderKey],
        input: Node,
    ) -> Result<Node> {
        validate_width(keys.len())?;
        self.charge_names(keys.iter().map(|key| key.column.as_str()))?;
        self.charge_named_fields(&input.fields)?;
        for key in keys {
            validate_name(key.column.as_str())?;
            validate_key(
                field(&input.fields, key.column.as_str())?,
                self.schema_scope(),
            )?;
        }
        let mut input = Box::new(self.group_ordered_distinct(input)?);
        for key in keys {
            admit_count_partial(&mut input, key.column.as_str());
        }
        self.charge(
            input
                .fields
                .len()
                .checked_mul(size_of::<usize>())
                .ok_or_else(|| failed("ordering field policy capacity overflow"))?,
        )?;
        let mut unobserved_fields = Vec::with_capacity(input.fields.len());
        for (index, (name, _)) in input.fields.iter().enumerate() {
            if input.carries_unobserved(name) {
                unobserved_fields.push(index);
            }
        }
        let spec = native_relational_sort::Spec {
            copy_policy: crate::local_primitives::native_payload::CopyPolicy::ValidateValues,
            unobserved_fields,
            fields: input.fields.clone(),
            keys: keys.to_vec(),
            names: keys
                .iter()
                .map(|key| key.column.as_str().to_owned())
                .collect(),
        };
        Ok(Node {
            fields: input.fields.clone(),
            kind: NodeKind::Sort {
                input,
                spec,
                output_prefix: None,
            },
        })
    }

    pub(super) fn limit(&mut self, limit: &VortexRelationalLimit, depth: usize) -> Result<Node> {
        let input = self.bind(&limit.input, depth + 1)?;
        self.limit_input(limit.offset, limit.count, input)
    }

    pub(super) fn limit_input(&mut self, offset: usize, count: usize, input: Node) -> Result<Node> {
        let prefix = offset
            .checked_add(count)
            .ok_or_else(|| failed("output range overflow"))?;
        self.bound_limits = true;
        let mut input = Box::new(input);
        cap_ordering_prefix(self, &mut input, if count == 0 { 0 } else { prefix })?;
        if count != 0 {
            cap_rolling_prefix(&mut input, prefix)?;
        }
        self.charge_named_fields(&input.fields)?;
        Ok(Node {
            fields: input.fields.clone(),
            kind: NodeKind::Limit {
                input,
                offset,
                count,
            },
        })
    }
}

fn projection_source<'a>(
    fields: &[(String, DType)],
    expressions: &'a [crate::local_primitives::native_relational_expression::Expression],
    name: &str,
) -> Option<&'a str> {
    use crate::local_primitives::native_relational_expression::Kind;
    let index = fields.iter().position(|(field, _)| field == name)?;
    match &expressions.get(index)?.kind {
        Kind::Column(source) => Some(source),
        _ => None,
    }
}

/// Bind every ordered consumer through the same pure column projections.
/// A computed expression or a cardinality-changing stage must observe all rows.
fn ordered_producer<'a>(
    mut node: &'a mut Node,
    mut name: &'a str,
) -> Option<(&'a mut Node, &'a str)> {
    loop {
        if matches!(
            &node.kind,
            NodeKind::Aggregate {
                expansion: None,
                ..
            } | NodeKind::Window { .. }
        ) {
            return Some((node, name));
        }
        node = match &mut node.kind {
            NodeKind::Project { input, expressions } if column_projection(expressions) => {
                name = projection_source(&node.fields, expressions, name)?;
                input
            }
            NodeKind::Pipeline { input, stages } => {
                for stage in stages.iter().rev() {
                    let PipelineKind::Project(expressions) = &stage.kind else {
                        return None;
                    };
                    if !column_projection(expressions) {
                        return None;
                    }
                    name = projection_source(&stage.fields, expressions, name)?;
                }
                input
            }
            _ => return None,
        };
    }
}

fn admit_count_partial(node: &mut Node, name: &str) {
    // A total order containing the sole group key hides partial construction's
    // insertion order. This proof is independent of final output demand.
    if let Some((producer, source)) = ordered_producer(node, name)
        && let NodeKind::Aggregate {
            input,
            spec,
            count_partial,
            ..
        } = &mut producer.kind
        && spec.admits_count_partial(&input.fields)
        && spec.group_names[0] == source
    {
        *count_partial = true;
    }
}

fn bind_completed_prefix(
    binder: &mut Binder<'_>,
    input: &mut Node,
    sort: &native_relational_sort::Spec,
    limit: usize,
) -> Result<()> {
    use crate::local_primitives::native_relational_order::{CompletedPrefix, OrderColumn};
    if limit == 0 || !sort.permits_streaming_prefix(limit) || sort.keys.is_empty() {
        return Ok(());
    }
    let first = sort.keys[0].column.as_str();
    let Some((producer, source)) = ordered_producer(input, first) else {
        return Ok(());
    };
    let by_total = matches!(&producer.kind, NodeKind::Aggregate { spec, .. }
        if producer.fields.iter().position(|(name, _)| name == source)
            .is_some_and(|slot| spec.admits_total_prefix(slot)));
    let key_bound = match &producer.kind {
        NodeKind::Aggregate { .. } if by_total => false,
        NodeKind::Aggregate { spec, .. } if spec.admits_group_prefix() => false,
        NodeKind::Aggregate { input, spec, .. }
            if spec.admits_key_bound() && super::super::source_path::bounded_by_scan(input) =>
        {
            true
        }
        NodeKind::Window { spec, .. } if spec.admits_window_prefix() => false,
        _ => return Ok(()),
    };
    // A missing null placement is observable even on a losing row. Key
    // bounds and completed totals recheck actual presence before omission.
    if !key_bound
        && !by_total
        && sort.keys.iter().any(|key| {
            key.nulls.is_none()
                && sort
                    .fields
                    .iter()
                    .any(|(name, dtype)| name == key.column.as_str() && dtype.is_nullable())
        })
    {
        return Ok(());
    }
    let Some(mut order) =
        super::ReservedVec::try_with_capacity(&binder.shared_memory_pool(), sort.keys.len())?
    else {
        return Ok(());
    };
    for key in &sort.keys {
        let Some((producer, source)) = ordered_producer(input, key.column.as_str()) else {
            return Ok(());
        };
        let Some(slot) = producer.fields.iter().position(|(name, _)| name == source) else {
            return Ok(());
        };
        order.values.push(OrderColumn {
            slot,
            descending: key.descending,
            nulls: key.nulls,
        });
    }
    if let Some((producer, _)) = ordered_producer(input, first) {
        if key_bound
            && !matches!(&producer.kind, NodeKind::Aggregate { spec, .. }
            if spec.orders_all_keys(&order.values))
        {
            return Ok(());
        }
        let bound = Some(CompletedPrefix {
            limit,
            order: std::sync::Arc::new(order),
        });
        match &mut producer.kind {
            NodeKind::Aggregate { spec, .. } => spec.prefix = bound,
            NodeKind::Window { spec, .. } => {
                std::sync::Arc::get_mut(spec)
                    .ok_or_else(|| failed("window order changed after binding"))?
                    .prefix = bound;
            }
            _ => unreachable!("only a completed producer receives an ordering bound"),
        }
    }
    Ok(())
}

fn cap_ordering_prefix(binder: &mut Binder<'_>, mut node: &mut Node, rows: usize) -> Result<()> {
    // Bound column selections only rename, duplicate, reorder or remove fields.
    // Sorting still validates the complete incoming payload before retaining
    // its prefix. Computed projections and all other stages remain observation
    // barriers, including ranges that have their own input-domain semantics.
    loop {
        match &mut node.kind {
            NodeKind::Sort {
                input,
                spec,
                output_prefix,
            } => {
                *output_prefix = Some(rows);
                return bind_completed_prefix(binder, input, spec, rows);
            }
            NodeKind::Project { input, expressions } if column_projection(expressions) => {
                node = input;
            }
            NodeKind::Pipeline { input, stages }
                if stages.iter().all(|stage| {
                    matches!(&stage.kind, PipelineKind::Project(expressions)
                        if column_projection(expressions))
                }) =>
            {
                node = input;
            }
            _ => return Ok(()),
        }
    }
}

fn cap_rolling_prefix(mut node: &mut Node, mut rows: usize) -> Result<()> {
    // Binding has already validated every expression and range. Projections
    // preserve order and cardinality; ranges contribute their skipped prefix.
    // Stop at every other operator, especially filters and sorting, whose
    // output prefix need not be a prefix of their input.
    loop {
        node = match &mut node.kind {
            NodeKind::Project { input, .. } => input,
            NodeKind::Limit {
                input,
                offset,
                count,
            } if *count != 0 => {
                rows = offset
                    .checked_add(rows.min(*count))
                    .ok_or_else(|| failed("output range overflow"))?;
                input
            }
            NodeKind::Pipeline { input, stages } => {
                for stage in stages.iter().rev() {
                    match &stage.kind {
                        PipelineKind::Project(_) => {}
                        PipelineKind::Limit { offset, count } if *count != 0 => {
                            rows = offset
                                .checked_add(rows.min(*count))
                                .ok_or_else(|| failed("output range overflow"))?;
                        }
                        _ => return Ok(()),
                    }
                }
                input
            }
            NodeKind::Unary { operation, .. } => {
                operation.cap_rolling_output(rows);
                return Ok(());
            }
            _ => return Ok(()),
        };
    }
}
