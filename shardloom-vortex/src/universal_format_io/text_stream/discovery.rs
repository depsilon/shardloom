//! One stable name binding for schema discovery and subsequent text readers.

use super::{
    DataType, Field, HashMap, MemoryLease, Result, ScalarValue, Schema, SchemaRef,
    TextFieldCoercion, TextTypePolicy, failed, record, record_charge,
};
use crate::universal_format_io::{primitive_arrow_dtype, validate_flat_columns};
use std::{collections::HashSet, sync::Arc};

#[derive(Default)]
struct ObservedField {
    name: String,
    dtype: Option<DataType>,
    declared: bool,
    present: usize,
    null: bool,
    occurrence: record::Occurrence,
}

impl ObservedField {
    fn observe(&mut self, value: &ScalarValue, policy: Option<TextTypePolicy>) -> Result<()> {
        self.present += 1;
        if matches!(value, ScalarValue::Null) {
            self.null = true;
        } else if !self.declared {
            let dtype = primitive_arrow_dtype(&self.name, value, "text source")?;
            self.merge_type(dtype, policy)?;
        }
        Ok(())
    }

    fn merge_type(&mut self, dtype: DataType, policy: Option<TextTypePolicy>) -> Result<()> {
        self.dtype = Some(match self.dtype.as_ref() {
            Some(previous) if previous != &dtype => {
                let policy = policy.ok_or_else(|| {
                    failed(format!(
                        "column '{}' changes type during schema discovery",
                        self.name
                    ))
                })?;
                (policy.merge)(previous, &dtype)?
            }
            _ => dtype,
        });
        Ok(())
    }
}

/// The observations needed after the bounded source profile is full. A
/// declared non-null cell needs no owned payload. Inferred types still merge
/// over every row and each position must be reported exactly once in order.
pub struct TextObservation<'a> {
    fields: std::slice::IterMut<'a, ObservedField>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(super) capture: Option<&'a mut super::projection::PageBuilder>,
    policy: Option<TextTypePolicy>,
}

impl TextObservation<'_> {
    fn next_field(&mut self) -> Result<&mut ObservedField> {
        self.fields.next().ok_or_else(discovery_width_error)
    }

    /// Record a cell whose declared codec has already checked the payload.
    /// # Errors
    /// Rejects excess fields or an undeclared type.
    #[inline]
    pub fn declared(&mut self, null: bool) -> Result<()> {
        let field = self.next_field()?;
        if !field.declared {
            return Err(failed("text field requires type inference"));
        }
        field.present += 1;
        field.null |= null;
        Ok(())
    }

    /// Observe declared UTF-8 while the adapter still borrows the source
    /// record. The adapter owns quoting, escapes and null recognition.
    /// A requested column can append immediately to its credited page.
    ///
    /// # Errors
    /// Rejects excess fields or a column that needs type inference.
    pub fn declared_text(&mut self, value: Option<&str>) -> Result<()> {
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        if let Some(capture) = &mut self.capture {
            capture.observe_text(self.fields.len(), value);
        }
        self.declared(value.is_none())
    }

    /// Whether this field can also supply a checked, declared scalar to
    /// the held reader. Reporting only nullability declines the handoff.
    #[must_use]
    #[inline]
    pub fn requests_value(&self) -> bool {
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        if let Some(cells) = &self.capture {
            return cells.requested(self.fields.len());
        }
        false
    }

    /// Observe a checked inferred value or a requested declared scalar.
    /// # Errors
    /// Rejects excess fields or a type the source cannot merge.
    pub fn inferred(&mut self, value: &ScalarValue) -> Result<()> {
        let policy = self.policy;
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        if let Some(cells) = &mut self.capture {
            cells.observe(self.fields.len(), value);
        }
        self.next_field()?.observe(value, policy)
    }

    /// Record an inferred, non-null text cell without copying its bytes.
    /// # Errors
    /// Rejects excess fields or a type the source cannot merge.
    pub fn text(&mut self) -> Result<()> {
        let policy = self.policy;
        let field = self.next_field()?;
        field.present += 1;
        if !field.declared {
            field.merge_type(DataType::Utf8, policy)?;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<()> {
        if self.fields.len() == 0 {
            Ok(())
        } else {
            Err(discovery_width_error())
        }
    }
}

fn discovery_width_error() -> shardloom_core::ShardLoomError {
    failed("text discovery width differs from the bound header")
}

pub(super) struct Discovery<'a> {
    declared: Option<&'a Schema>,
    hints: HashSet<&'a str>,
    _hint_credit: MemoryLease,
    ordinals: HashMap<String, usize>,
    fields: Vec<ObservedField>,
    metadata: MemoryLease,
}

// Declared columns have no cross-page type decisions. Reuse the ordinary
// observer and omit names, maps and schema copies from each worker.
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
pub(super) struct DeclaredPage(Vec<ObservedField>);

#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
impl DeclaredPage {
    pub(super) fn bytes(width: usize) -> u64 {
        width.saturating_mul(size_of::<ObservedField>()) as u64
    }

    pub(super) fn new(width: usize) -> Self {
        Self(
            (0..width)
                .map(|_| ObservedField {
                    declared: true,
                    ..ObservedField::default()
                })
                .collect(),
        )
    }

    pub(super) fn positions(&mut self) -> TextObservation<'_> {
        TextObservation {
            fields: self.0.iter_mut(),
            capture: None,
            policy: None,
        }
    }

    pub(super) fn merge(self, discovery: &mut Discovery<'_>) {
        for (target, page) in discovery.fields.iter_mut().zip(self.0) {
            target.present += page.present;
            target.null |= page.null;
        }
    }
}

pub(super) struct Discovered {
    pub(super) schema: SchemaRef,
    pub(super) ordinals: HashMap<String, usize>,
    pub(super) metadata: MemoryLease,
}

impl<'a> Discovery<'a> {
    pub(super) fn new(
        declared: Option<&'a Schema>,
        seeds: &[String],
        metadata: MemoryLease,
    ) -> Result<Self> {
        // Only membership is needed while reading. Install declared types
        // once at the end, preserving declaration order and missing errors.
        let count = declared.map_or(0, |schema| schema.fields().len());
        let credit = metadata.pool().reserve(
            (count as u64)
                .checked_mul(128)
                .ok_or_else(|| failed("text hint capacity overflow"))?,
        )?;
        let mut hints = HashSet::new();
        hints.try_reserve(count).map_err(failed)?;
        if let Some(schema) = declared {
            hints.extend(schema.fields().iter().map(|field| field.name().as_str()));
        }
        let mut state = Self {
            declared,
            hints,
            _hint_credit: credit,
            ordinals: HashMap::new(),
            fields: Vec::new(),
            metadata,
        };
        for name in seeds {
            state.bind(name, true)?;
        }
        Ok(state)
    }

    fn bind(&mut self, name: &str, seeded: bool) -> Result<usize> {
        let bytes = record_charge(name.len(), 16)?;
        self.metadata.resize(
            self.metadata
                .bytes()
                .checked_add(bytes)
                .and_then(|total| total.checked_add(1024))
                .ok_or_else(|| failed("text schema capacity overflow"))?,
        )?;
        let index = self.fields.len();
        let key = name.to_owned();
        if !seeded {
            // The adapter has already admitted the header.
            validate_flat_columns(std::slice::from_ref(&key), "text source")?;
        }
        if self.ordinals.insert(key, index).is_some() {
            return Err(failed("text source has duplicate column names"));
        }
        self.fields.push(ObservedField {
            name: name.to_owned(),
            declared: self.hints.contains(name),
            dtype: None,
            present: 0,
            null: false,
            occurrence: record::Occurrence::default(),
        });
        Ok(index)
    }

    pub(super) fn resolve(
        &mut self,
        fields: Vec<(String, ScalarValue)>,
        coerce: Option<&TextFieldCoercion>,
        row: usize,
    ) -> Result<Vec<(String, ScalarValue)>> {
        record::decode(fields, coerce, |name, next| {
            let &index = self.ordinals.get(name)?;
            Some(self.fields[index].occurrence.position(row, next))
        })
    }

    pub(super) fn observe(
        &mut self,
        fields: &[(String, ScalarValue)],
        policy: Option<TextTypePolicy>,
    ) -> Result<()> {
        for (name, value) in fields {
            let index = match self.ordinals.get(name) {
                Some(&index) => index,
                None => self.bind(name, false)?,
            };
            self.fields[index].observe(value, policy)?;
        }
        Ok(())
    }

    pub(super) fn positions(&mut self, policy: Option<TextTypePolicy>) -> TextObservation<'_> {
        TextObservation {
            fields: self.fields.iter_mut(),
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            capture: None,
            policy,
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(super) fn declared_width(&self) -> Option<usize> {
        self.fields
            .iter()
            .all(|field| field.declared)
            .then_some(self.fields.len())
    }

    pub(super) fn observe_positions(
        &mut self,
        values: &[ScalarValue],
        policy: Option<TextTypePolicy>,
    ) -> Result<()> {
        if values.len() != self.fields.len() {
            return Err(discovery_width_error());
        }
        for (field, value) in self.fields.iter_mut().zip(values) {
            field.observe(value, policy)?;
        }
        Ok(())
    }

    pub(super) fn finish(mut self, rows: usize) -> Result<Discovered> {
        if self.fields.is_empty() {
            return Err(failed(
                "text source must include at least one object row and field",
            ));
        }
        if let Some(declared) = self.declared {
            for hint in declared.fields() {
                let index = self.ordinals.get(hint.name()).ok_or_else(|| {
                    failed(format!("declared column '{}' is absent", hint.name()))
                })?;
                self.fields[*index].dtype = Some(hint.data_type().clone());
            }
        }
        let schema = Schema::new(
            self.fields
                .into_iter()
                .map(|field| {
                    Field::new(
                        field.name,
                        field.dtype.unwrap_or(DataType::Utf8),
                        rows == 0 || field.null || field.present != rows,
                    )
                })
                .collect::<Vec<_>>(),
        );
        Ok(Discovered {
            schema: Arc::new(schema),
            ordinals: self.ordinals,
            metadata: self.metadata,
        })
    }
}
