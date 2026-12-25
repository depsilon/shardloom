//! Data-dependent SQL lowering remains syntax/schema work; the native binder
//! owns every row, sparse pivot state and downstream execution.

use super::{ParsedPredicate, ParsedRelationQuery, ParsedRelationSource, ParsedSqlLocalSource};

pub(super) type SourceNames =
    std::collections::BTreeMap<super::ParsedRelationLeaf, super::ParsedRelationLeaf>;

#[derive(Clone)]
pub(super) struct Declaration {
    pub(super) sources: std::sync::Arc<super::ResolvedSources>,
    pub(super) source_names: Option<std::sync::Arc<SourceNames>>,
    pub(super) bytes: usize,
}

impl Declaration {
    pub(super) fn source(
        &self,
        leaf: &super::ParsedRelationLeaf,
    ) -> Option<&super::ResolvedSource> {
        let physical = self
            .source_names
            .as_ref()
            .and_then(|names| names.get(leaf))
            .unwrap_or(leaf);
        self.sources.get(physical)
    }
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
