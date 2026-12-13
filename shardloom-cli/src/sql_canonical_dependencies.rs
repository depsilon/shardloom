//! Lexical dependencies for source replay and pre-intake schema checks.
//! One edge per reference. Never expand a shared definition into a tree.

use super::{NativeResult, ParsedRelationLeaf, make_relation_leaf, unsupported_sql_error};
use crate::sql_local_source_runtime::native_relational::BoundRelations;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(in super::super) struct Requirements {
    retained: BTreeSet<usize>,
    scalar: BTreeSet<usize>,
}

impl Requirements {
    pub(in super::super) fn validate(&self, inputs: &BoundRelations) -> NativeResult<()> {
        if self
            .retained
            .iter()
            .any(|index| inputs[index].dynamic || inputs[index].outer)
        {
            return Err(unsupported_sql_error(
                "retained definitions require static parameter-independent schemas",
            ));
        }
        if self.scalar.iter().any(|index| inputs[index].dynamic) {
            return Err(unsupported_sql_error(
                "scalar subquery requires a statically bound output schema; dynamic pivot is not admitted",
            ));
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Summary {
    pub(super) sources: BTreeMap<ParsedRelationLeaf, u8>,
    pub(super) input_uses: BTreeMap<usize, usize>,
    pub(super) requirements: Requirements,
}

enum Target {
    Definition(usize),
    Input(usize),
    Leaf(ParsedRelationLeaf),
}

#[derive(Default)]
pub(super) struct Scope {
    edges: Vec<(Target, bool)>,
    retained: bool,
    scalar: bool,
    uses: usize,
}

#[derive(Default)]
pub(super) struct Graph {
    current: Scope,
    definitions: Vec<Scope>,
}

impl Graph {
    pub(super) fn begin(&mut self) -> Scope {
        std::mem::take(&mut self.current)
    }

    pub(super) fn define(&mut self, parent: Scope, retained: bool) -> usize {
        let mut definition = std::mem::replace(&mut self.current, parent);
        definition.retained = retained;
        let index = self.definitions.len();
        self.definitions.push(definition);
        index
    }

    pub(super) fn source(
        &mut self,
        name: &str,
        quoted: bool,
        ctes: &BTreeMap<String, usize>,
        inputs: &BTreeMap<String, usize>,
        scalar: bool,
    ) -> NativeResult<()> {
        let key = name.to_ascii_lowercase();
        let target = if !quoted && let Some(&index) = ctes.get(&key) {
            Target::Definition(index)
        } else if !quoted && let Some(&index) = inputs.get(&key) {
            Target::Input(index)
        } else {
            Target::Leaf(make_relation_leaf(name, quoted)?)
        };
        self.current.edges.push((target, scalar));
        Ok(())
    }

    pub(super) fn leaf(&mut self, leaf: ParsedRelationLeaf, scalar: bool) {
        self.current.edges.push((Target::Leaf(leaf), scalar));
    }

    pub(super) fn finish(mut self) -> NativeResult<Summary> {
        let mut result = Summary::default();
        self.definitions.push(self.current);
        // A definition only names a previously completed scope. Count logical
        // consumers even for retained results. The physical owner decides reuse.
        while let Some(scope) = self.definitions.pop() {
            // Lowering also validates definitions with no consumer.
            let uses = scope.uses.max(1);
            for (target, scalar) in scope.edges {
                let count = match target {
                    Target::Definition(index) => {
                        let prior = &mut self.definitions[index];
                        prior.retained |= scope.retained;
                        prior.scalar |= scalar || scope.scalar;
                        &mut prior.uses
                    }
                    Target::Input(index) => {
                        if scope.retained {
                            result.requirements.retained.insert(index);
                        }
                        if scalar || scope.scalar {
                            result.requirements.scalar.insert(index);
                        }
                        result.input_uses.entry(index).or_default()
                    }
                    Target::Leaf(leaf) => {
                        let count = result.sources.entry(leaf).or_default();
                        *count = if *count > 0 || uses > 1 { 2 } else { 1 };
                        continue;
                    }
                };
                *count = count
                    .checked_add(uses)
                    .ok_or_else(|| unsupported_sql_error("SQL relation multiplicity overflow"))?;
            }
        }
        Ok(result)
    }
}
