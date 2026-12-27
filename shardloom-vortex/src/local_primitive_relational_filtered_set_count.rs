//! A complete scalar COUNT can combine two fully validated scans of the
//! same key. Bind both predicates on the original values. The aggregate
//! owns membership across batches and range boundaries.

use super::{
    Binder, ColumnRef, DType, DatasetUri, ExprId, Expression, ExpressionKind, Node, NodeKind, Plan,
    PredicateExpr, ProjectionRequest, Result, ScalarValue, SetKind, SourceIndex, StatValue,
    VortexRelationalScan, aggregate, compare, failed, identity, names_bytes, scan,
};
use crate::local_primitives::prepared_relational::provider;
use shardloom_core::{BinaryOp, UnaryOp};
use vortex::array::dtype::PType;

struct Branches<'a> {
    source: SourceIndex,
    uri: &'a DatasetUri,
    key: &'a str,
    ptype: PType,
    left: &'a PredicateExpr,
    right: &'a PredicateExpr,
    kind: SetKind,
    count_null: bool,
}

impl Binder<'_> {
    pub(super) fn count_filtered_branches(&mut self, consumer: &mut Node) -> Result<()> {
        let Some(pair) = Branches::prove(consumer) else {
            return Ok(());
        };
        let dtype = self.source_dtype(pair.source);
        if dtype.is_nullable() || !admitted(pair.left, dtype) || !admitted(pair.right, dtype) {
            return Ok(());
        }
        let Some((rows, single)) = self.shared_extent(pair.source)? else {
            return Ok(());
        };
        let capacity = self.session.memory().snapshot();
        let headroom = capacity.limit_bytes.saturating_sub(capacity.reserved_bytes);
        // At most one new word per row. Allow for the old table, growing
        // table and other range summaries before replacing the two scans.
        let state = if pair.kind == SetKind::UnionAll {
            0
        } else {
            rows.saturating_mul(256)
        };
        if rows > u64::MAX / 2
            || state.saturating_add(self.metadata.bytes()) > headroom - headroom / 4
        {
            return Ok(());
        }
        let names = names_bytes(
            [pair.key, pair.uri.as_str()].into_iter().chain(
                [pair.left, pair.right]
                    .into_iter()
                    .flat_map(terms)
                    .filter_map(PredicateExpr::column)
                    .map(ColumnRef::as_str),
            ),
        )?;
        let scratch = u64::try_from(names)
            .map_err(super::super::vortex_error)?
            .saturating_mul(4);
        if scratch > headroom / 8 {
            return Ok(());
        }
        let _scratch = self.session.reserve_input_scratch(scratch)?;
        let mut columns = vec![ColumnRef::new(pair.key)?];
        let left = condition(terms(pair.left), &mut columns)?;
        let right = condition(terms(pair.right), &mut columns)?;
        let source = self.bind(
            &Plan::Scan(VortexRelationalScan {
                source_uri: pair.uri.clone(),
                projection: ProjectionRequest::Columns(columns),
                predicate: None,
            }),
            1,
        )?;
        let left = self.expression(&left, &source.fields, 1)?;
        let right = self.expression(&right, &source.fields, 1)?;
        self.charge_name(pair.key)?;
        self.charge(std::mem::size_of::<aggregate::SetCount>())?;
        let count = aggregate::SetCount {
            key: pair.key.to_owned(),
            ptype: pair.ptype,
            kind: pair.kind,
            count_null: pair.count_null,
            left,
            right,
        };
        let NodeKind::Aggregate {
            input,
            spec,
            #[cfg(feature = "vortex-write")]
            spill_set,
            ..
        } = &mut consumer.kind
        else {
            return Err(failed("set count requires an aggregate"));
        };
        #[cfg(feature = "vortex-write")]
        {
            use super::super::SpillSet;
            self.charge(std::mem::size_of::<SpillSet>())?;
            *spill_set = Some(Box::new(SpillSet {
                input: std::mem::replace(input, Box::new(source)),
                replay: single.map(|(index, _)| (index, self.batch_sources.values[index].usage)),
            }));
        }
        #[cfg(not(feature = "vortex-write"))]
        {
            **input = source;
        }
        if let Some((index, usage)) = single {
            self.batch_sources.values[index].usage = usage;
        }
        spec.bind_set_count(count);
        Ok(())
    }
}

fn terms(predicate: &PredicateExpr) -> &[PredicateExpr] {
    match predicate {
        PredicateExpr::And(children) => children,
        leaf => std::slice::from_ref(leaf),
    }
}

fn admitted(predicate: &PredicateExpr, dtype: &DType) -> bool {
    // Keep the replacement bounded and infallible. In particular no
    // short-circuited cast, offset, or float validation can move here.
    let clauses = terms(predicate);
    (1..=8).contains(&clauses.len())
        && clauses.iter().all(|term| {
            matches!(
                term,
                PredicateExpr::Compare {
                    value: StatValue::Int64(_) | StatValue::UInt64(_),
                    ..
                } | PredicateExpr::IsNull { .. }
                    | PredicateExpr::IsNotNull { .. }
            ) && provider::predicate_preserves_typed_semantics(term, dtype)
                && term.column().is_some_and(|c| {
                    matches!(
                        dtype.as_struct_fields_opt().and_then(|fields| fields.field(c.as_str())),
                        Some(DType::Primitive(p, _)) if p.is_int()
                    )
                })
        })
}

impl<'a> Branches<'a> {
    fn prove(consumer: &'a Node) -> Option<Self> {
        let NodeKind::Aggregate {
            input: set,
            spec,
            expansion: None,
            ..
        } = &consumer.kind
        else {
            return None;
        };
        let NodeKind::Set {
            left, right, kind, ..
        } = &set.kind
        else {
            return None;
        };
        let [(key, DType::Primitive(ptype, _))] = set.fields.as_slice() else {
            return None;
        };
        let [measure] = spec.measures.as_slice() else {
            return None;
        };
        if !ptype.is_int()
            || key.trim().is_empty()
            || set.fields != left.fields
            || set.fields != right.fields
            || !spec.group_names.is_empty()
            || !spec.groups.is_empty()
            || spec.prefix.is_some()
            || measure.function != aggregate::Function::Count
            || measure.filter_column.is_some()
            || measure.column.as_ref().is_some_and(|c| c != key)
            || spec.fields.len() != 1
        {
            return None;
        }
        let (source, uri, Some(left)) = scan(left)? else {
            return None;
        };
        let (other, other_uri, Some(right)) = scan(right)? else {
            return None;
        };
        (source == other && uri == other_uri).then_some(Self {
            source,
            uri,
            key,
            left,
            right,
            kind: *kind,
            count_null: measure.column.is_none(),
            ptype: *ptype,
        })
    }
}

fn binary(left: Expression, op: BinaryOp, right: Expression) -> Result<Expression> {
    Ok(Expression::new(
        ExprId::new("set_binary")?,
        ExpressionKind::Binary {
            left: Box::new(left),
            op,
            right: Box::new(right),
        },
    ))
}

fn unary(column: &str, op: UnaryOp) -> Result<Expression> {
    Ok(Expression::new(
        ExprId::new("set_null")?,
        ExpressionKind::Unary {
            op,
            expr: Box::new(identity(column)?),
        },
    ))
}

fn condition(clauses: &[PredicateExpr], columns: &mut Vec<ColumnRef>) -> Result<Expression> {
    if clauses.is_empty() {
        return Err(failed("empty set filter"));
    }
    if let [leaf] = clauses {
        let column = leaf
            .column()
            .ok_or_else(|| failed("set filter has no column"))?;
        if !columns.contains(column) {
            columns.push(column.clone());
        }
        return match leaf {
            PredicateExpr::Compare {
                op,
                value: StatValue::Int64(v),
                ..
            } => compare(column.clone(), *op, ScalarValue::Int64(*v)),
            PredicateExpr::Compare {
                op,
                value: StatValue::UInt64(v),
                ..
            } => compare(column.clone(), *op, ScalarValue::UInt64(*v)),
            PredicateExpr::IsNull { .. } => unary(column.as_str(), UnaryOp::IsNull),
            PredicateExpr::IsNotNull { .. } => unary(column.as_str(), UnaryOp::IsNotNull),
            _ => Err(failed("invalid set filter term")),
        };
    }
    let (left, right) = clauses.split_at(clauses.len() / 2);
    binary(
        condition(left, columns)?,
        BinaryOp::And,
        condition(right, columns)?,
    )
}
