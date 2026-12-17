//! A whole input and its filtered subset share one grouping operation.
//!
//! Group every left key, including NULLs, in first-occurrence order. A
//! filtered count then records membership in the subset. Applying the
//! predicate before grouping would both lose EXCEPT rows and change the
//! position of keys whose first occurrence did not qualify.

use super::super::{PipelineKind, ScanSource, batch_input::Usage};
use super::{Binder, DType, Node, NodeKind, Result, SetKind, SourceIndex, failed, names_bytes};
use crate::{
    local_primitives::{completed_result::source_field, native_relational_expression::Kind},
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

impl Binder<'_> {
    pub(super) fn share_filtered_set(&mut self, root: &mut Node) -> Result<()> {
        if !self.retained.values.is_empty() || !self.deferred.values.is_empty() {
            return Ok(());
        }
        let Some(set) = complete_set(root) else {
            return Ok(());
        };
        let Some(pair) = Pair::prove(set) else {
            return Ok(());
        };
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
        let Some((rows, single)) = self.held_rows(pair.source) else {
            return Ok(());
        };
        // INTERSECT can replace a tiny right index with all left keys,
        // so only fixed-width keys qualify. EXCEPT already interns the
        // union of the right keys and the surviving left keys. Estimate
        // the additional per-group state as if every row were distinct.
        // Variable bytes remain charged by RowSet and output as usual.
        let capacity = self.session.memory().snapshot();
        let headroom = capacity.limit_bytes.saturating_sub(capacity.reserved_bytes);
        let bytes = rows.saturating_mul(256 + 16 * set.fields.len() as u64);
        if rows == 0 || bytes.saturating_add(self.metadata.bytes()) > headroom / 2 {
            return Ok(());
        }
        let names = names_bytes(set.fields.iter().map(|(name, _)| name.as_str()).chain([
            pair.uri.as_str(),
            pair.column.as_str(),
            COUNT,
            MATCH,
        ]))?;
        let _scratch = self.session.reserve_input_scratch(
            u64::try_from(names)
                .map_err(super::vortex_error)?
                .saturating_mul(4),
        )?;
        let replacement = self.bind(&pair.grouped(&set.fields)?, 1)?;
        if replacement.fields != set.fields {
            return Err(failed("filtered set grouping changed its bound fields"));
        }
        if let Some((index, usage)) = single {
            self.batch_sources.values[index].usage = usage;
        }
        *set = replacement;
        Ok(())
    }

    fn held_rows(&self, source: SourceIndex) -> Option<(u64, Option<(usize, Usage)>)> {
        match source {
            SourceIndex::File(index) => Some((self.sources.values[index].file().row_count(), None)),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            SourceIndex::Batch(index) => {
                let input = &self.batch_sources.values[index];
                let local = input.local.as_ref()?;
                Some((
                    local.total_selected_rows(),
                    Some((index, input.usage.shared_read()?)),
                ))
            }
            _ => None,
        }
    }
}

/// Replacing a streaming set with a blocking reduction is safe only below
/// an existing full consumer. No joins, nested branches, retained definitions,
/// correlated input, applications or intervening prefixes can cross this proof.
fn complete_set(mut node: &mut Node) -> Option<&mut Node> {
    loop {
        match &mut node.kind {
            NodeKind::Aggregate {
                input,
                expansion: None,
                ..
            } => {
                return matches!(input.kind, NodeKind::Set { .. }).then_some(input);
            }
            NodeKind::Limit { input, .. }
            | NodeKind::Sort { input, .. }
            | NodeKind::Filter { input, .. }
            | NodeKind::Project { input, .. } => node = input,
            NodeKind::Pipeline { input, stages }
                if stages.iter().all(|stage| {
                    matches!(
                        stage.kind,
                        PipelineKind::Limit { .. }
                            | PipelineKind::Project(_)
                            | PipelineKind::Filter(_)
                    )
                }) =>
            {
                node = input;
            }
            _ => return None,
        }
    }
}

struct Pair<'a> {
    source: SourceIndex,
    uri: &'a DatasetUri,
    column: &'a ColumnRef,
    op: ComparisonOp,
    literal: &'a StatValue,
    keep: ComparisonOp,
}

impl<'a> Pair<'a> {
    fn prove(node: &'a Node) -> Option<Self> {
        let NodeKind::Set {
            left, right, kind, ..
        } = &node.kind
        else {
            return None;
        };
        let keep = match kind {
            SetKind::Intersect => ComparisonOp::Gt,
            SetKind::Except => ComparisonOp::Eq,
            _ => return None,
        };
        if node.fields != left.fields
            || node.fields != right.fields
            || node.fields.iter().any(|(name, dtype)| {
                name.trim().is_empty()
                    || matches!(name.as_str(), MATCH | COUNT)
                    || match dtype {
                        DType::Primitive(ptype, _) => !ptype.is_int(),
                        DType::Utf8(_) | DType::Binary(_) => *kind != SetKind::Except,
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
            keep,
        })
    }

    fn grouped(&self, fields: &[(String, DType)]) -> Result<Plan> {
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
        let key_columns = keys
            .iter()
            .map(|key| {
                Ok((
                    key.as_str().to_owned(),
                    Expression::column(ExprId::new(key.as_str())?, key.clone()),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut expressions = key_columns.clone();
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
            predicate: compare(ColumnRef::new(COUNT)?, self.keep, ScalarValue::UInt64(0))?,
        }));
        Ok(Plan::Project(Box::new(VortexRelationalProject {
            input,
            expressions: key_columns,
        })))
    }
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
