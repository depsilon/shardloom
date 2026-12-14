//! Column visibility inside the canonical SQL binder. The formatted label
//! on a result is separate from the name still visible to an enclosing query.
//! A dotted file column or an explicit alias never implies a shorter name.
use super::{BTreeMap, Lowered, NativeResult, Plan, ShardLoomError, unsupported_sql_error};

#[derive(Clone)]
pub(super) struct ScopeColumn {
    pub(super) internal: String,
    pub(super) qualifier: Option<String>,
    pub(super) output: String,
    pub(super) implicit_name: Option<String>,
}

impl ScopeColumn {
    pub(super) fn named(name: &str) -> Self {
        Self {
            internal: name.to_owned(),
            qualifier: None,
            output: name.to_owned(),
            implicit_name: None,
        }
    }

    /// An explicit output always wins. Only an automatically qualified
    /// projection can supply a short name. Never guess between two matches.
    pub(super) fn lookup<'a>(
        entries: &'a [Self],
        qualifier: Option<&str>,
        name: &str,
    ) -> NativeResult<Option<&'a Self>> {
        let mut exact = None;
        let mut short = None;
        let mut ambiguous = false;
        let label = || qualifier.map_or_else(|| name.to_owned(), |q| format!("{q}.{name}"));
        let conflict = || {
            unsupported_sql_error(&format!(
                "column {:?} is ambiguous; qualify it with a source alias",
                label()
            ))
        };
        for entry in entries {
            if qualifier.is_some_and(|q| entry.qualifier.as_deref() != Some(q)) {
                continue;
            }
            if entry.output == name {
                if exact.replace(entry).is_some() {
                    return Err(conflict());
                }
            } else if entry.implicit_name.as_deref() == Some(name) && short.replace(entry).is_some()
            {
                ambiguous = true;
            }
        }
        if exact.is_some() {
            return Ok(exact);
        }
        if ambiguous {
            return Err(conflict());
        }
        if short.is_some() {
            return Ok(short);
        }
        if qualifier.is_some() {
            let literal = label();
            let mut matches = entries.iter().filter(|entry| entry.output == literal);
            let found = matches.next();
            if matches.next().is_some() {
                return Err(conflict());
            }
            return Ok(found);
        }
        Ok(None)
    }
}

#[derive(Clone)]
pub(super) struct ScopedRelation {
    pub(super) plan: Plan,
    pub(super) entries: Vec<ScopeColumn>,
}

impl ScopedRelation {
    pub(super) fn from_lowered(input: Lowered, qualifier: Option<&str>) -> Self {
        let Lowered {
            plan,
            columns,
            mut implicit_names,
            ..
        } = input;
        let qualifier = qualifier.map(str::to_owned);
        let entries = columns
            .into_iter()
            .map(|name| ScopeColumn {
                internal: name.clone(),
                qualifier: qualifier.clone(),
                implicit_name: implicit_names.remove(&name),
                output: name,
            })
            .collect();
        Self { plan, entries }
    }

    pub(super) fn with_qualifier(mut self, qualifier: Option<&str>) -> Self {
        let qualifier = qualifier.map(str::to_owned);
        for entry in &mut self.entries {
            entry.qualifier.clone_from(&qualifier);
        }
        self
    }

    pub(super) fn resolve(&self, qualifier: Option<&str>, name: &str) -> NativeResult<String> {
        if let Some(entry) = ScopeColumn::lookup(&self.entries, qualifier, name)? {
            return Ok(entry.internal.clone());
        }
        match qualifier {
            Some(q) => Err(ShardLoomError::missing_input_column(&format!("{q}.{name}"))),
            None => Err(ShardLoomError::missing_input_column(name)),
        }
    }

    pub(super) fn into_lowered(self) -> Lowered {
        let mut qualifiers = BTreeMap::new();
        for entry in &self.entries {
            if let Some(q) = &entry.qualifier {
                qualifiers.insert(format!("{q}.{}", entry.output), entry.internal.clone());
            }
        }
        let mut implicit_names = BTreeMap::new();
        let columns = self
            .entries
            .into_iter()
            .map(|entry| {
                if let Some(leaf) = entry.implicit_name {
                    implicit_names.insert(entry.output.clone(), leaf);
                }
                entry.output
            })
            .collect();
        Lowered {
            plan: self.plan,
            columns,
            implicit_names,
            qualifiers,
        }
    }
}
