//! Bind direct typed consumers in the same visible namespace as SQL.

use super::{
    Aggregate, BTreeSet, ColumnRef, Lowered, NativeResult, Plan, Project, column, map_columns,
    pruning::aggregate_inputs, validate_aliases,
};

impl Lowered {
    /// Resolve a typed consumer against the visible parent before the
    /// declaration is spliced into the plan and demand pruning sees its keys.
    /// A projection publishes its own names, so only the direct edge owns
    /// these qualifiers. No source or schema lookup is needed here.
    pub(crate) fn resolve_typed_stage(&self, stage: &mut Plan) -> NativeResult<()> {
        if let Plan::Aggregate(node) = stage {
            validate_aliases(node.output_columns())?;
        }
        if self.implicit_names.is_empty() && !self.columns.iter().any(|name| name.contains('.')) {
            return Ok(());
        }
        match stage {
            Plan::Aggregate(node) => self.resolve_aggregate_input(node)?,
            Plan::Unary(node) => super::unary::resolve(&mut node.request, self)?,
            Plan::Project(node) => {
                for (_, value) in &mut node.expressions {
                    map_columns(value, &mut |name| self.resolve(name))?;
                }
            }
            Plan::Filter(node) => {
                map_columns(&mut node.predicate, &mut |name| self.resolve(name))?;
            }
            Plan::Sort(node) => {
                for key in &mut node.keys {
                    key.column = ColumnRef::new(self.resolve(key.column.as_str())?)?;
                }
            }
            Plan::Pipeline(node) => {
                if let [
                    shardloom_vortex::relational_query::VortexRelationalStage::Observe(metrics),
                ] = node.stages.as_mut_slice()
                {
                    if metrics.projection.is_empty() {
                        for measure in &mut metrics.measures {
                            for field in [&mut measure.column, &mut measure.filter_column]
                                .into_iter()
                                .flatten()
                            {
                                *field = ColumnRef::new(self.resolve(field.as_str())?)?;
                            }
                        }
                    } else {
                        for (_, value) in &mut metrics.projection {
                            map_columns(value, &mut |name| self.resolve(name))?;
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn resolve_aggregate_input(&self, node: &mut Aggregate) -> NativeResult<()> {
        // Resolve the declared keys before backward demand reaches the join.
        // Keep the original names as the aggregate's input scope: changing
        // group_by in place would also rename output keys and grouping sets.
        let mut seen = BTreeSet::new();
        let mut bindings = Vec::new();
        let mut renamed = false;
        for field in aggregate_inputs(node) {
            let name = field.as_str();
            if seen.insert(name) {
                let resolved = self.resolve(name)?;
                renamed |= name != resolved;
                bindings.push((name, resolved));
            }
        }
        if renamed {
            let expressions = bindings
                .into_iter()
                .map(|(name, resolved)| Ok((name.to_owned(), column(&resolved)?)))
                .collect::<NativeResult<_>>()?;
            let input = std::mem::replace(&mut node.input, Plan::Input(usize::MAX));
            node.input = Plan::Project(Box::new(Project { input, expressions }));
        }
        Ok(())
    }
}
