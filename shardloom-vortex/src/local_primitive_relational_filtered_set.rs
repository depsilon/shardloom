//! A whole input and its filtered subset share one grouping operation.
//!
//! Group every left key, including NULLs, in first-occurrence order. A
//! filtered count then records membership in the subset. Applying the
//! predicate before grouping would both lose EXCEPT rows and change the
//! position of keys whose first occurrence did not qualify. UNION DISTINCT
//! keeps all keys. COUNT over UNION ALL needs both multiplicities, so
//! count every eligible row once and filtered occurrences a second time.

use super::super::{PipelineKind, ScanSource, batch_input::Usage};
use super::{Binder, DType, Node, NodeKind, Result, SetKind, SourceIndex, failed, names_bytes};
use crate::{
    local_primitives::{
        completed_result::source_field, native_relational_aggregate as aggregate,
        native_relational_expression::Kind,
    },
    query_primitive::VortexSimpleAggregateMeasure,
    relational_query::{
        VortexRelationalAggregate, VortexRelationalFilter, VortexRelationalPlan as Plan,
        VortexRelationalProject, VortexRelationalScan,
    },
};
use shardloom_core::{
    ColumnRef, ComparisonOp, DatasetUri, ExprId, Expression, ExpressionKind, PredicateExpr,
    ScalarValue, StatValue,
};
use shardloom_plan::ProjectionRequest;
use vortex::array::dtype::PType;

// These columns are private to the rewritten relation. Decline a collision
// instead of changing any visible name or relying on an escaping convention.
const MATCH: &str = "__shardloom_set_match";
const COUNT: &str = "__shardloom_set_count";
const EXTRA: &str = "__shardloom_set_extra";

impl Binder<'_> {
    pub(super) fn share_filtered_set(&mut self, root: &mut Node) -> Result<()> {
        if !self.retained.values.is_empty() || !self.deferred.values.is_empty() {
            return Ok(());
        }
        let Some(consumer) = complete_aggregate(root) else {
            return Ok(());
        };
        let NodeKind::Aggregate {
            input: set, spec, ..
        } = &mut consumer.kind
        else {
            return Ok(());
        };
        let Some(pair) = Pair::prove(set) else {
            return Ok(());
        };
        if pair.kind == SetKind::UnionAll && !can_count_union(spec, set) {
            return Ok(());
        }
        let dtype = self.source_dtype(pair.source);
        let selector = source_field(dtype, pair.column.as_str())?;
        if !matches!(
            (&selector, pair.literal),
            (DType::Primitive(PType::I64, _), StatValue::Int64(_))
                | (DType::Primitive(PType::U64, _), StatValue::UInt64(_))
        ) || dtype.is_nullable()
        {
            return Ok(());
        }
        let Some((rows, single)) = self.held_rows(pair.source)? else {
            return Ok(());
        };
        // INTERSECT can replace a tiny right index with all left keys,
        // so only fixed-width keys qualify. EXCEPT already interns the
        // union of the right keys and the surviving left keys. Estimate
        // the additional per-group state as if every row were distinct.
        // UNION DISTINCT already keeps every key. UNION ALL is admitted
        // only when the consumer itself counts rows by these groups.
        // Variable bytes remain charged by RowSet and output as usual.
        let capacity = self.session.memory().snapshot();
        let headroom = capacity.limit_bytes.saturating_sub(capacity.reserved_bytes);
        let bytes = rows.saturating_mul(256 + 16 * set.fields.len() as u64);
        if rows == 0 || bytes.saturating_add(self.metadata.bytes()) > headroom / 2 {
            return Ok(());
        }
        let all = pair.kind == SetKind::UnionAll;
        let outputs = if all { consumer.fields.as_slice() } else { &[] };
        let names = names_bytes(
            set.fields
                .iter()
                .map(|(name, _)| name.as_str())
                .chain([pair.uri.as_str(), pair.column.as_str(), COUNT, MATCH])
                .chain(all.then_some(EXTRA))
                .chain(outputs.iter().map(|(name, _)| name.as_str())),
        )?;
        let scratch = u64::try_from(names)
            .map_err(super::vortex_error)?
            .saturating_mul(4);
        if scratch > headroom / 8 {
            return Ok(());
        }
        let _scratch = self.session.reserve_input_scratch(scratch)?;
        let plan = if all {
            pair.counted_union(&set.fields, spec)?
        } else {
            pair.grouped(&set.fields)?
        };
        let replacement = self.bind(&plan, 1)?;
        let target = if all { consumer } else { set.as_mut() };
        if replacement.fields != target.fields {
            return Err(failed("filtered set grouping changed its bound fields"));
        }
        if let Some((index, usage)) = single {
            self.batch_sources.values[index].usage = usage;
        }
        *target = replacement;
        Ok(())
    }

    fn held_rows(&mut self, source: SourceIndex) -> Result<Option<HeldRows>> {
        Ok(match source {
            SourceIndex::File(index) => Some((self.sources.values[index].file().row_count(), None)),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            SourceIndex::Batch(index) => {
                let input = &mut self.batch_sources.values[index];
                let (Some(local), Some(usage)) = (&mut input.local, input.usage.shared_read())
                else {
                    return Ok(None);
                };
                local
                    .hold_complete_extent(self.session, &self.cancellation)?
                    .map(|rows| (rows, Some((index, usage))))
            }
            _ => None,
        })
    }
}

type HeldRows = (u64, Option<(usize, Usage)>);

/// Replacing a streaming set with a blocking reduction is safe only below
/// an existing full consumer. No joins, nested branches, retained definitions,
/// correlated input, applications or intervening prefixes can cross this proof.
fn complete_aggregate(mut node: &mut Node) -> Option<&mut Node> {
    loop {
        match node.kind {
            NodeKind::Aggregate {
                expansion: None, ..
            } => return Some(node),
            NodeKind::Limit { ref mut input, .. }
            | NodeKind::Sort { ref mut input, .. }
            | NodeKind::Filter { ref mut input, .. }
            | NodeKind::Project { ref mut input, .. } => node = input,
            NodeKind::Pipeline {
                ref mut input,
                ref stages,
            } if stages.iter().all(|stage| {
                matches!(
                    stage.kind,
                    PipelineKind::Limit { .. } | PipelineKind::Project(_) | PipelineKind::Filter(_)
                )
            }) =>
            {
                node = input;
            }
            _ => return None,
        }
    }
}

// UNION ALL has observable multiplicities. Only a complete COUNT can
// fold the second branch into a filtered count. Require every original
// field to be consumed, including a nullable argument and all group keys.
fn can_count_union(spec: &aggregate::Program, set: &Node) -> bool {
    let [measure] = spec.measures.as_slice() else {
        return false;
    };
    measure.function == aggregate::Function::Count
        && measure.filter_column.is_none()
        && spec.prefix.is_none()
        && spec.fields.len() == spec.group_names.len() + 1
        && spec
            .fields
            .iter()
            .zip(spec.group_names.iter())
            .all(|((output, _), input)| output == input)
        && set.fields.iter().all(|(name, _)| {
            spec.group_names.contains(name) || measure.column.as_ref() == Some(name)
        })
}

struct Pair<'a> {
    source: SourceIndex,
    uri: &'a DatasetUri,
    column: &'a ColumnRef,
    op: ComparisonOp,
    literal: &'a StatValue,
    kind: SetKind,
}

impl<'a> Pair<'a> {
    fn prove(node: &'a Node) -> Option<Self> {
        let NodeKind::Set {
            left, right, kind, ..
        } = &node.kind
        else {
            return None;
        };
        if node.fields != left.fields
            || node.fields != right.fields
            || node.fields.iter().any(|(name, dtype)| {
                name.trim().is_empty()
                    || matches!(name.as_str(), MATCH | COUNT | EXTRA)
                    || match dtype {
                        DType::Primitive(ptype, _) => !ptype.is_int(),
                        DType::Utf8(_) | DType::Binary(_) => *kind == SetKind::Intersect,
                        _ => true,
                    }
            })
        {
            return None;
        }
        let (source, uri, None) = scan(left)? else {
            return None;
        };
        let (other, other_uri, Some(PredicateExpr::Compare { column, op, value })) = scan(right)?
        else {
            return None;
        };
        (source == other && uri == other_uri).then_some(Self {
            source,
            uri,
            column,
            op: *op,
            literal: value,
            kind: *kind,
        })
    }

    fn marked_input(&self, fields: &[(String, DType)]) -> Result<(Plan, Vec<ColumnRef>)> {
        let keys = fields
            .iter()
            .map(|(name, _)| ColumnRef::new(name))
            .collect::<Result<Vec<_>>>()?;
        let mut columns = keys.clone();
        if !columns.contains(self.column) {
            columns.push(self.column.clone());
        }
        let scan = Plan::Scan(VortexRelationalScan {
            source_uri: self.uri.clone(),
            projection: ProjectionRequest::Columns(columns),
            predicate: None,
        });
        let mut expressions = project_keys(&keys)?;
        let value = match self.literal {
            StatValue::Int64(v) => ScalarValue::Int64(*v),
            StatValue::UInt64(v) => ScalarValue::UInt64(*v),
            _ => return Err(failed("filtered set requires a bound integer literal")),
        };
        expressions.push((
            MATCH.to_owned(),
            compare(self.column.clone(), self.op, value)?,
        ));
        let input = Plan::Project(Box::new(VortexRelationalProject {
            input: scan,
            expressions,
        }));
        Ok((input, keys))
    }

    fn counted_union(&self, fields: &[(String, DType)], spec: &aggregate::Program) -> Result<Plan> {
        let (input, _) = self.marked_input(fields)?;
        let argument = spec.measures[0]
            .column
            .as_deref()
            .map(ColumnRef::new)
            .transpose()?;
        let groups = spec
            .group_names
            .iter()
            .map(ColumnRef::new)
            .collect::<Result<Vec<_>>>()?;
        let mut expressions = project_keys(&groups)?;
        let total = Expression::new(
            ExprId::new("union_count")?,
            ExpressionKind::Binary {
                left: Box::new(identity(COUNT)?),
                op: shardloom_core::BinaryOp::Add,
                right: Box::new(identity(EXTRA)?),
            },
        );
        expressions.push((spec.fields[groups.len()].0.clone(), total));
        let measures = vec![
            VortexSimpleAggregateMeasure::new("count", argument.clone(), COUNT.to_owned()),
            VortexSimpleAggregateMeasure::new("count", argument, EXTRA.to_owned())
                .with_filter_column(ColumnRef::new(MATCH)?),
        ];
        let input = Plan::Aggregate(Box::new(VortexRelationalAggregate {
            input,
            group_by: groups,
            grouping_sets: None,
            measures,
        }));
        Ok(Plan::Project(Box::new(VortexRelationalProject {
            input,
            expressions,
        })))
    }

    fn grouped(&self, fields: &[(String, DType)]) -> Result<Plan> {
        let (input, keys) = self.marked_input(fields)?;
        // The left side already contains the entire subset. Grouping on
        // its complete key needs no per-group measure. The computed
        // predicate stays in the input projection for validation, even
        // when the predicate column is absent from the output.
        let keep = match self.kind {
            SetKind::UnionDistinct => {
                return Ok(Plan::Aggregate(Box::new(VortexRelationalAggregate {
                    input,
                    group_by: keys,
                    grouping_sets: None,
                    measures: vec![],
                })));
            }
            SetKind::Intersect => ComparisonOp::Gt,
            SetKind::Except => ComparisonOp::Eq,
            SetKind::UnionAll => unreachable!("UNION ALL requires a counting consumer"),
        };
        let expressions = project_keys(&keys)?;
        let measure = VortexSimpleAggregateMeasure::new("count", None, COUNT.to_owned())
            .with_filter_column(ColumnRef::new(MATCH)?);
        let input = Plan::Aggregate(Box::new(VortexRelationalAggregate {
            input,
            group_by: keys,
            grouping_sets: None,
            measures: vec![measure],
        }));
        let input = Plan::Filter(Box::new(VortexRelationalFilter {
            input,
            predicate: compare(ColumnRef::new(COUNT)?, keep, ScalarValue::UInt64(0))?,
        }));
        Ok(Plan::Project(Box::new(VortexRelationalProject {
            input,
            expressions,
        })))
    }
}

fn identity(name: &str) -> Result<Expression> {
    Ok(Expression::column(
        ExprId::new(name)?,
        ColumnRef::new(name)?,
    ))
}

fn project_keys(keys: &[ColumnRef]) -> Result<Vec<(String, Expression)>> {
    keys.iter()
        .map(|key| Ok((key.as_str().to_owned(), identity(key.as_str())?)))
        .collect()
}

fn compare(column: ColumnRef, op: ComparisonOp, literal: ScalarValue) -> Result<Expression> {
    Ok(Expression::new(
        ExprId::new("set_compare")?,
        ExpressionKind::Compare {
            left: Box::new(Expression::column(ExprId::new("set_column")?, column)),
            op,
            right: Box::new(Expression::literal(ExprId::new("set_literal")?, literal)),
        },
    ))
}

// Identical output labels are insufficient. Every intervening field must
// still be its own physical column, with no casts or computed losers.
fn scan(mut node: &Node) -> Option<(SourceIndex, &DatasetUri, Option<&PredicateExpr>)> {
    let keys = &node.fields;
    let direct = |fields: &[(String, DType)], expressions: &super::super::BoundExpressions| {
        fields.len() == expressions.len()
            && fields.iter().zip(expressions.iter()).all(
                |((name, _), value)| matches!(&value.kind, Kind::Column(column) if name == column),
            )
    };
    loop {
        match &node.kind {
            NodeKind::Project { input, expressions } if direct(&node.fields, expressions) => node = input,
            NodeKind::Pipeline { input, stages } if stages.iter().all(|stage| {
                matches!(&stage.kind, PipelineKind::Project(exprs) if direct(&stage.fields, exprs))
            }) => node = input,
            NodeKind::Scan { source, source_uri, predicate, plan, columns, residual: None, .. }
                if plan.source_order_limit.is_none() && plan.source_order_offset == 0
                    && plan.embedded_derived_column_rewrites.is_empty()
                    && plan.pushdown_predicate == *predicate && plan.residual_predicate.is_none()
                    && plan.filter.is_some() == predicate.is_some() => {
                // Preserve every field the original owner still owes. A
                // low-credit projection can retain additional columns.
                if columns.iter().any(|name| {
                    !keys.iter().any(|(key, _)| key == name)
                        && !matches!(predicate, Some(PredicateExpr::Compare {column, ..}) if column.as_str() == name)
                }) {
                    return None;
                }
                let index = match source {
                    ScanSource::File(index) => SourceIndex::File(*index),
                    ScanSource::Batch { index, .. } => SourceIndex::Batch(*index),
                    _ => return None,
                };
                return Some((index, source_uri, predicate.as_ref()));
            }
            _ => return None,
        }
    }
}
