//! Lexical column suggestions for declared delimited inputs. This never
//! binds a source, changes a plan, or decides which inputs may go unread.

use super::super::ProjectionHint;
use super::{
    BTreeSet, CanonicalPlan, LogicalExpr, LogicalProjectionItem, LogicalRelation, LogicalSortKey,
    extract_ordinal_literal,
};

fn observe(columns: &mut BTreeSet<String>, value: &LogicalExpr) {
    if let LogicalExpr::Column { name, .. } = value {
        columns.insert(name.clone());
    }
    value.for_each_child(|child| observe(columns, child));
}

fn project(
    hint: &mut ProjectionHint,
    items: &[LogicalProjectionItem],
    distinct: bool,
    keys: &[LogicalSortKey],
) -> Option<()> {
    // A sole unqualified star passes through the child's columns. It
    // cannot supply names itself. DISTINCT needs the entire row identity.
    if matches!(items, [LogicalProjectionItem::Wildcard { qualifier: None }]) {
        if distinct {
            hint.columns = None;
        }
        if let Some(names) = &mut hint.columns {
            for key in keys {
                observe(names, &key.expr);
            }
        }
        return Some(());
    }
    let mut names = BTreeSet::new();
    for item in items {
        let LogicalProjectionItem::Expr { expr, .. } = item else {
            return None;
        };
        observe(&mut names, expr);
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
        observe(&mut names, &key.expr);
    }
    hint.columns = Some(names);
    Some(())
}

impl CanonicalPlan {
    /// Follow each branch to its original lexical binding. Names on an
    /// unbound join are a superset. The declared header will intersect them,
    /// and the physical reader must prove it covers the actual bound demand.
    pub(in super::super) fn suggest_projection(
        &self,
        hint: ProjectionHint,
        bindings: &super::SourceBindings,
        mut source: impl FnMut(super::ParsedRelationLeaf, ProjectionHint),
        mut input: impl FnMut(usize, ProjectionHint),
    ) {
        let mut pending = vec![(&self.root, hint)];
        while let Some((start, mut hint)) = pending.pop() {
            let Some(branch) = Self::suggest_chain(start, &mut hint) else {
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
                        _ => {}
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
                            observe(names, condition);
                        }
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
    }

    fn suggest_chain<'a>(
        mut rel: &'a LogicalRelation,
        hint: &mut ProjectionHint,
    ) -> Option<&'a LogicalRelation> {
        loop {
            rel = match rel {
                LogicalRelation::Source { .. }
                | LogicalRelation::Join { .. }
                | LogicalRelation::SetOperation { .. } => return Some(rel),
                LogicalRelation::Subquery { input, .. } => input,
                LogicalRelation::Filter { input, predicate } => {
                    if let Some(names) = &mut hint.columns {
                        observe(names, predicate);
                    }
                    input
                }
                LogicalRelation::Project {
                    input,
                    items,
                    distinct,
                } => {
                    project(hint, items, *distinct, &[])?;
                    input
                }
                LogicalRelation::Aggregate {
                    input,
                    group_by,
                    aggregates,
                    ..
                } => {
                    let mut names = BTreeSet::new();
                    hint.consumes_input();
                    for item in group_by {
                        observe(&mut names, item);
                    }
                    for measure in aggregates {
                        for item in measure
                            .args
                            .iter()
                            .chain(&measure.filter)
                            .chain(measure.order_by.iter().map(|key| &key.expr))
                        {
                            observe(&mut names, item);
                        }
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
                                observe(names, key);
                            }
                        }
                    }
                    input
                }
                LogicalRelation::Limit {
                    input,
                    limit: Some(limit @ LogicalExpr::Literal(_)),
                    ..
                } => {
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
                        project(hint, items, *distinct, keys)?;
                        input
                    } else {
                        if let Some(names) = &mut hint.columns {
                            for key in keys {
                                observe(names, &key.expr);
                            }
                        }
                        input
                    }
                }
                _ => return None,
            };
        }
    }
}
