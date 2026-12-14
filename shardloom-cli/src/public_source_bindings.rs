//! Inert source contracts shared by CLI, embedded and prepared requests.
use super::{
    PublicWorkflowRouteRequest, ShardLoomError, normalize_input_format, sql_local_source_runtime,
};
use serde::de::{Deserializer, Error as _, MapAccess, Visitor};
use shardloom_vortex::relational_query::{
    NATIVE_SOURCE_LIMIT, NATIVE_SOURCE_URI_BYTES, is_memory_source_uri,
};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
};

pub(super) type SourceBindings = Arc<BTreeMap<String, PublicSourceBinding>>;

impl PublicWorkflowRouteRequest {
    /// Clones used for route identity share even a large inline input. Only
    /// the adapter rebinding a source may change its copy of the declaration.
    pub(super) fn source_bindings_mut(&mut self) -> &mut BTreeMap<String, PublicSourceBinding> {
        Arc::make_mut(&mut self.source_bindings)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PublicSourceBinding {
    pub(super) input_format: String,
    pub(super) source_schema: Option<String>,
    pub(super) memory_input: Option<crate::native_memory_input::MemoryInput>,
    #[serde(default)]
    pub(super) table_snapshot: Option<PublicTableSnapshot>,
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl PublicSourceBinding {
    pub(super) fn streams_batches(&self) -> bool {
        matches!(
            self.memory_input,
            Some(crate::native_memory_input::MemoryInput::Batches {
                streaming: true,
                ..
            })
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PublicTableSnapshot {
    pub(super) snapshot_id: Option<i64>,
    pub(super) version: Option<u64>,
    pub(super) instant: Option<String>,
}

impl PublicTableSnapshot {
    pub(super) fn to_selection(&self) -> shardloom_core::input::LocalTableSelection {
        shardloom_core::input::LocalTableSelection {
            snapshot_id: self.snapshot_id,
            version: self.version,
            instant: self.instant.clone(),
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn from_selection(selection: &shardloom_core::input::LocalTableSelection) -> Self {
        Self {
            snapshot_id: selection.snapshot_id,
            version: selection.version,
            instant: selection.instant.clone(),
        }
    }
}

struct BindingMap;

impl<'de> Visitor<'de> for BindingMap {
    type Value = BTreeMap<String, PublicSourceBinding>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a mapping of source URIs to declarations")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut bindings = BTreeMap::new();
        while let Some(uri) = map.next_key::<String>()? {
            // Reject an excess or duplicate source before decoding its rows.
            if bindings.len() == NATIVE_SOURCE_LIMIT {
                return Err(A::Error::custom("declarations exceed 128 sources"));
            }
            if uri.trim().is_empty() || uri.len() > NATIVE_SOURCE_URI_BYTES {
                return Err(A::Error::custom("source URI must contain 1..=16384 bytes"));
            }
            let Entry::Vacant(slot) = bindings.entry(uri) else {
                return Err(A::Error::custom(
                    "source reference is declared more than once",
                ));
            };
            slot.insert(map.next_value()?);
        }
        Ok(bindings)
    }
}

pub(super) fn parse_public_source_bindings(raw: &str) -> Result<SourceBindings, ShardLoomError> {
    let invalid = |message: &str| {
        ShardLoomError::InvalidOperation(format!(
            "source bindings: {message}; no fallback execution was attempted"
        ))
    };
    if raw.len() > 8 * 1024 * 1024 {
        return Err(invalid("source declarations and inline input exceed 8 MiB"));
    }
    let mut decoder = serde_json::Deserializer::from_str(raw);
    let mut bindings = decoder
        .deserialize_map(BindingMap)
        .map_err(|error| invalid(&error.to_string()))?;
    decoder.end().map_err(|error| invalid(&error.to_string()))?;
    if raw.len() > 256 * 1024
        && bindings
            .values()
            .all(|binding| binding.memory_input.is_none())
    {
        return Err(invalid("file declarations exceed 256 KiB"));
    }
    for (uri, binding) in &mut bindings {
        binding.input_format = normalize_input_format(&binding.input_format)?;
        if let Some(snapshot) = &binding.table_snapshot {
            if !matches!(binding.input_format.as_str(), "iceberg" | "delta" | "hudi") {
                return Err(invalid(
                    "table_snapshot requires an Iceberg, Delta, or Hudi source",
                ));
            }
            snapshot
                .to_selection()
                .validate_for(&binding.input_format)?;
        } else if matches!(binding.input_format.as_str(), "iceberg" | "delta" | "hudi") {
            shardloom_core::input::LocalTableSelection::default()
                .validate_for(&binding.input_format)?;
        }
        if matches!(binding.input_format.as_str(), "iceberg" | "delta" | "hudi")
            && (binding.source_schema.is_some() || binding.memory_input.is_some())
        {
            return Err(invalid(
                "table sources cannot declare source_schema or memory_input",
            ));
        }
        if binding.input_format == "memory" {
            if !is_memory_source_uri(uri) || binding.source_schema.is_some() {
                return Err(invalid(
                    "memory inputs require a memory URI and their own typed declaration",
                ));
            }
            binding
                .memory_input
                .as_ref()
                .ok_or_else(|| invalid("memory input declaration is absent"))?
                .validate()?;
        } else if binding.memory_input.is_some() {
            return Err(invalid(
                "inline memory input cannot be attached to a file source",
            ));
        }
        if let Some(schema) = &binding.source_schema {
            if binding.input_format == "vortex" {
                return Err(invalid(
                    "native Vortex retains its authoritative schema; source schema hints require compatibility input",
                ));
            }
            sql_local_source_runtime::parse_vortex_ingest_schema_hints(schema)?;
        }
    }
    Ok(Arc::new(bindings))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_and_excess_sources_fail_before_decoding_another_body() {
        let duplicate = r#"{"memory://a":{"input_format":"vortex"},"memory://\u0061":false}"#;
        let error = parse_public_source_bindings(duplicate).unwrap_err();
        assert!(error.to_string().contains("declared more than once"));
        let mut declarations = (0..128)
            .map(|i| format!(r#""source-{i}":{{"input_format":"vortex"}}"#))
            .collect::<Vec<_>>();
        let render = |sources: &[String]| format!("{{{}}}", sources.join(","));
        let valid = render(&declarations);
        assert_eq!(parse_public_source_bindings(&valid).unwrap().len(), 128);
        assert!(parse_public_source_bindings(&format!("{valid} null")).is_err());
        declarations.push(r#""extra":false"#.into());
        let error = parse_public_source_bindings(&render(&declarations)).unwrap_err();
        assert!(error.to_string().contains("exceed 128 sources"));
    }

    #[test]
    fn ownership_is_shared_until_rebinding() {
        let mut original = PublicWorkflowRouteRequest::new("python".into());
        original.source_bindings = parse_public_source_bindings(
            r#"{"memory://rows":{"input_format":"memory","memory_input":{"kind":"range","start":0,"end":3,"step":1,"column":"v"}}}"#,
        ).unwrap();
        let mut rebound = original.clone();
        assert!(Arc::ptr_eq(
            &original.source_bindings,
            &rebound.source_bindings
        ));
        rebound.source_bindings_mut().clear();
        assert!(rebound.source_bindings.is_empty());
        assert_eq!(original.source_bindings.len(), 1);
    }
}
