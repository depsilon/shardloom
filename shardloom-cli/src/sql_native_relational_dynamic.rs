//! Data-dependent SQL lowering remains syntax/schema work; the native binder
//! owns every row, sparse pivot state and downstream execution.

use super::{ParsedPredicate, ParsedRelationQuery, ParsedRelationSource, ParsedSqlLocalSource};

#[derive(Clone)]
pub(super) struct Declaration {
    pub(super) sources: std::sync::Arc<super::ResolvedSources>,
    pub(super) bytes: usize,
}

pub(super) fn required(query: &ParsedRelationQuery) -> bool {
    super::visit::Node::Query(query).dynamic()
}

pub(super) fn source_required(
    source: &ParsedRelationSource,
    inputs: &super::BoundRelations,
) -> bool {
    super::visit::Node::Source(source).dynamic_bound(inputs)
}

pub(super) fn select_required(
    parsed: &ParsedSqlLocalSource,
    inputs: &super::BoundRelations,
) -> bool {
    super::visit::Node::Select(parsed).dynamic_bound(inputs)
}

pub(super) fn predicate_required(
    predicate: &ParsedPredicate,
    inputs: &super::BoundRelations,
) -> bool {
    super::visit::Node::Predicate(predicate).dynamic_bound(inputs)
}
