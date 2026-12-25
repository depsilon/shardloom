//! Lexical columns for declared inputs. Readers can use partial suggestions
//! after checking the bound demand. Removing fields before binding requires
//! a complete walk with explicit columns for every use of that input.

use super::super::ProjectionHint;
use super::{
    BTreeSet, CanonicalPlan, LogicalExpr, LogicalProjectionItem, LogicalRelation, LogicalSortKey,
    extract_ordinal_literal,
};

fn observe(columns: &mut BTreeSet<String>, value: &LogicalExpr) -> Option<()> {
    match value {
        LogicalExpr::Column { name, .. } => {
            columns.insert(name.clone());
        }
        // COUNT(*) consumes rows. Other wildcard expressions can inspect
        // every field (e.g. COLUMNS(*) or NUM_NONNULLS(*) in a predicate).
        LogicalExpr::Function {
            name,
            args,
            filter,
            order_by,
            over: None,
            distinct: false,
        } if count_rows(name, args) => {
            for expr in filter
                .iter()
                .map(AsRef::as_ref)
                .chain(order_by.iter().map(|key| &key.expr))
            {
                observe(columns, expr)?;
            }
        }
        LogicalExpr::Wildcard { .. } => return None,
        value if value.subquery().is_some() => return None,
        value => value
            .try_for_each_child(|child| observe(columns, child).ok_or(()))
            .ok()?,
    }
    Some(())
}

fn count_rows(name: &str, args: &[LogicalExpr]) -> bool {
    name.eq_ignore_ascii_case("count")
        && matches!(args, [LogicalExpr::Wildcard { qualifier: None }])
}

fn observe_measure(
    columns: &mut BTreeSet<String>,
    measure: &shardloom_plan::sql_binder::LogicalAggregateSpec,
) -> Option<()> {
    if measure.distinct || !count_rows(&measure.name, &measure.args) {
        for argument in &measure.args {
            observe(columns, argument)?;
        }
    }
    for expression in measure
        .filter
        .iter()
        .chain(measure.order_by.iter().map(|key| &key.expr))
    {
        observe(columns, expression)?;
    }
    Some(())
}

fn project(
    hint: &mut ProjectionHint,
    items: &[LogicalProjectionItem],
    distinct: bool,
    keys: &[LogicalSortKey],
    complete: &mut bool,
) -> Option<()> {
    // A sole unqualified star passes through the child's columns. It
    // cannot supply names itself. DISTINCT needs the entire row identity.
    if matches!(items, [LogicalProjectionItem::Wildcard { qualifier: None }]) {
        *complete = false;
        if distinct {
            hint.columns = None;
        }
        if let Some(names) = &mut hint.columns {
            for key in keys {
                observe(names, &key.expr)?;
            }
        }
        return Some(());
    }
    let mut names = BTreeSet::new();
    for item in items {
        let LogicalProjectionItem::Expr { expr, .. } = item else {
            return None;
        };
        observe(&mut names, expr)?;
    }
    // ORDER BY can read a field missing from SELECT. A bare output
    // alias, however, already has all of its inputs in the projection.
    for key in keys {
        if let LogicalExpr::Column {
            qualifier: None,
            name,
        } = &key.expr
            && items.iter().any(|item| {
                matches!(
                    item, LogicalProjectionItem::Expr { alias: Some(alias), .. } if alias == name
                )
            })
        {
            continue;
        }
        observe(&mut names, &key.expr)?;
    }
    hint.columns = Some(names);
    Some(())
}

impl CanonicalPlan {
    /// Follow each branch to its original lexical binding. Names on an
    /// unbound join are a superset. The declared header will intersect them,
    /// and the physical reader must prove it covers the actual bound demand.
    /// Returns false when names alone cannot establish complete coverage.
    pub(in super::super) fn suggest_projection(
        &self,
        hint: ProjectionHint,
        bindings: &super::SourceBindings,
        mut source: impl FnMut(super::ParsedRelationLeaf, ProjectionHint),
        mut input: impl FnMut(usize, ProjectionHint),
    ) -> bool {
        let mut complete = true;
        let mut pending = vec![(&self.root, hint)];
        while let Some((start, mut hint)) = pending.pop() {
            let Some(branch) = Self::suggest_chain(start, &mut hint, &mut complete) else {
                complete = false;
                continue;
            };
            match branch {
                LogicalRelation::Source {
                    reference,
                    quoted_path,
                    ..
                } => {
                    let resolved = super::Target::<usize>::resolve(
                        reference,
                        *quoted_path,
                        &super::BTreeMap::new(),
                        &bindings.names,
                    );
                    match resolved {
                        Ok(super::Target::Leaf(leaf)) => source(leaf, hint),
                        Ok(super::Target::Input(slot)) => input(slot, hint),
                        _ => complete = false,
                    }
                }
                LogicalRelation::Join {
                    left,
                    right,
                    on,
                    match_condition,
                    ..
                } => {
                    if let Some(names) = &mut hint.columns {
                        for condition in on.iter().chain(match_condition) {
                            complete &= observe(names, condition).is_some();
                        }
                    } else {
                        complete = false;
                    }
                    pending.push((right.as_ref(), hint.clone()));
                    pending.push((left.as_ref(), hint));
                }
                LogicalRelation::SetOperation { left, right, .. } => {
                    pending.push((right.as_ref(), hint.whole_row()));
                    pending.push((left.as_ref(), hint.whole_row()));
                }
                _ => unreachable!("projection chain stops only at inputs and branches"),
            }
        }
        complete
    }

    fn suggest_chain<'a>(
        mut rel: &'a LogicalRelation,
        hint: &mut ProjectionHint,
        complete: &mut bool,
    ) -> Option<&'a LogicalRelation> {
        loop {
            rel = match rel {
                LogicalRelation::Source { .. }
                | LogicalRelation::Join { .. }
                | LogicalRelation::SetOperation { .. } => return Some(rel),
                LogicalRelation::Subquery { input, columns, .. } => {
                    *complete &= columns.is_empty();
                    input
                }
                LogicalRelation::Filter { input, predicate } => {
                    if let Some(names) = &mut hint.columns {
                        observe(names, predicate)?;
                    } else {
                        *complete = false;
                    }
                    input
                }
                LogicalRelation::Project {
                    input,
                    items,
                    distinct,
                } => {
                    project(hint, items, *distinct, &[], complete)?;
                    input
                }
                LogicalRelation::Aggregate {
                    input,
                    group_by,
                    aggregates,
                    having,
                    grouping_sets,
                } => {
                    let mut names = BTreeSet::new();
                    hint.consumes_input();
                    *complete &= grouping_sets.is_none();
                    if let Some(predicate) = having {
                        observe(&mut names, predicate)?;
                    }
                    for item in group_by {
                        observe(&mut names, item)?;
                    }
                    for measure in aggregates {
                        observe_measure(&mut names, measure)?;
                    }
                    hint.columns = Some(names);
                    input
                }
                LogicalRelation::Window { input, windows } => {
                    // The projection visits arguments and inline OVER clauses.
                    // Named specifications also live on the input relation.
                    if let Some(names) = &mut hint.columns {
                        for (_, spec) in windows {
                            for key in spec
                                .partition_by
                                .iter()
                                .chain(spec.order_by.iter().map(|k| &k.expr))
                            {
                                observe(names, key)?;
                            }
                        }
                    } else {
                        *complete = false;
                    }
                    input
                }
                LogicalRelation::Limit {
                    input,
                    limit: Some(limit @ LogicalExpr::Literal(_)),
                    offset,
                } => {
                    *complete &= matches!(offset, None | Some(LogicalExpr::Literal(_)));
                    hint.limit(usize::try_from(extract_ordinal_literal(limit)?).ok()?)?;
                    input
                }
                LogicalRelation::Sort { input, keys } => {
                    if !keys.is_empty() {
                        hint.consumes_input();
                    }
                    if let LogicalRelation::Project {
                        input,
                        items,
                        distinct,
                    } = input.as_ref()
                    {
                        project(hint, items, *distinct, keys, complete)?;
                        input
                    } else {
                        if let Some(names) = &mut hint.columns {
                            for key in keys {
                                observe(names, &key.expr)?;
                            }
                        } else {
                            *complete = false;
                        }
                        input
                    }
                }
                _ => return None,
            };
        }
    }
}
