//! Existing scalar syntax/coercion bound to incremental native source ownership.

use super::delimited::short_digits;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use super::parse_vortex_ingest_schema_hints;
use super::{
    BoundTextColumn, coerce_schema_declared_json_scalar, delimited, json_record, parse_csv_scalar,
    parse_schema_declared_text_scalar, schema_declared_text_arrow_dtype, split_delimited_record,
    strip_utf8_bom_from_first_header_cell, unsupported_sql_error, validate_sql_identifier,
};
use arrow_schema::{DataType, Field, Schema};
use shardloom_core::{LogicalDType, Result, ScalarValue};
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{Budgeted, LiveMemoryPool, MemoryLease},
};
#[cfg(all(feature = "vortex-local-primitives", unix))]
use shardloom_vortex::universal_format_io::demanded::LocalColumnarSource;
#[cfg(any(test, not(all(feature = "vortex-local-primitives", unix))))]
use shardloom_vortex::universal_format_io::text_stream::TextFraming;
use shardloom_vortex::universal_format_io::text_stream::{
    TextDiscovery, TextFieldCoercion, TextObservation, TextRecordAdapter, TextRecords, TextSource,
    TextTypePolicy,
};
use std::{collections::HashMap, path::Path, sync::Arc};

#[path = "delimited_calendar.rs"]
mod calendar;

#[cfg(test)]
thread_local! {
    static SCALAR_OBSERVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "text_projection_tests.rs"]
mod projection_tests;

const CONTEXT: &str = "native demanded text source";

struct Hints {
    values: Vec<(String, LogicalDType)>,
    codecs: Vec<BoundTextColumn>,
    positions: HashMap<String, usize>,
    _metadata: MemoryLease,
}

impl Hints {
    fn parsed(hints: &[(String, LogicalDType)], memory: &LiveMemoryPool) -> Result<Arc<Self>> {
        let bytes = hints.iter().try_fold(4096_u64, |sum, (name, _)| {
            sum.checked_add(name.len() as u64 * 32 + 4096)
                .ok_or_else(|| unsupported_sql_error("text hint metadata overflow"))
        })?;
        let metadata = memory.reserve(bytes)?;
        Self::bind(hints.to_vec(), metadata)
    }

    fn bind(values: Vec<(String, LogicalDType)>, mut metadata: MemoryLease) -> Result<Arc<Self>> {
        // This index is shared by all files. A delimited file binds its own
        // physical header once. JSON keys can appear in any order on each row.
        let bytes = values.iter().try_fold(metadata.bytes(), |sum, (name, _)| {
            sum.checked_add(name.len() as u64 + 128)
                .ok_or_else(|| unsupported_sql_error("text hint metadata overflow"))
        })?;
        metadata.resize(bytes)?;
        let mut positions = HashMap::new();
        positions
            .try_reserve(values.len())
            .map_err(|_| unsupported_sql_error("text hint capacity overflow"))?;
        let mut codecs = Vec::with_capacity(values.len());
        for (index, (name, dtype)) in values.iter().enumerate() {
            positions.entry(name.clone()).or_insert(index);
            codecs.push(BoundTextColumn::bind(dtype, metadata.pool())?);
        }
        Ok(Arc::new(Self {
            values,
            codecs,
            positions,
            _metadata: metadata,
        }))
    }

    fn coerce_json(&self, name: &str, value: ScalarValue) -> Result<ScalarValue> {
        if matches!(value, ScalarValue::Null) {
            return Ok(value);
        }
        let Some(&index) = self.positions.get(name) else {
            return Ok(value);
        };
        coerce_schema_declared_json_scalar(
            value,
            &self.values[index].1,
            name,
            CONTEXT,
            self.codecs[index].temporal(),
        )
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn admit(
    path: &Path,
    format: &str,
    schema: Option<&str>,
    fingerprint: bool,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    projection: Option<&(
        shardloom_vortex::resident_session::ResidentVortexSession,
        Option<std::collections::BTreeSet<String>>,
    )>,
) -> Result<Arc<LocalColumnarSource>> {
    cancellation.check()?;
    let metadata = memory.reserve(schema.map_or(4096, |s| s.len() as u64 * 32 + 4096))?;
    let values = schema
        .map(parse_vortex_ingest_schema_hints)
        .transpose()?
        .unwrap_or_default();
    let hints = Hints::bind(values, metadata)?;
    LocalColumnarSource::admit_text_discovery(
        path,
        format,
        fingerprint,
        memory,
        cancellation,
        |input| {
            let input = if let Some((session, names)) = projection {
                let input = input.with_declared_workers(session);
                match names {
                    Some(names) => {
                        // A join can mention both schemas. Do not turn a failed
                        // name match into a request for cardinality alone.
                        let local: std::collections::BTreeSet<_> = names
                            .iter()
                            .filter(|name| hints.positions.contains_key(*name))
                            .cloned()
                            .collect();
                        if names.is_empty() || !local.is_empty() {
                            input.with_projection_hint(session, &local)
                        } else {
                            input
                        }
                    }
                    None => input,
                }
            } else {
                input
            };
            bind_discovery(input, format, &hints, None, memory, cancellation)
        },
    )
}

#[cfg(not(all(feature = "vortex-local-primitives", unix)))]
pub(super) fn prepare_single(
    path: &Path,
    format: &str,
    hints: &[(String, LogicalDType)],
    max_rows: Option<usize>,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Arc<TextSource>> {
    let hints = Hints::parsed(hints, memory)?;
    prepare(path, format, &hints, max_rows, memory, cancellation)
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[allow(clippy::too_many_arguments)]
pub(super) fn admit_parsed(
    path: &Path,
    format: &str,
    hints: &[(String, LogicalDType)],
    max_rows: Option<usize>,
    fingerprint: bool,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Arc<LocalColumnarSource>> {
    let hints = Hints::parsed(hints, memory)?;
    LocalColumnarSource::admit_text_discovery(
        path,
        format,
        fingerprint,
        memory,
        cancellation,
        |input| bind_discovery(input, format, &hints, max_rows, memory, cancellation),
    )
}

#[cfg(any(test, not(all(feature = "vortex-local-primitives", unix))))]
fn prepare(
    path: &Path,
    format: &str,
    hints: &Arc<Hints>,
    max_rows: Option<usize>,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Arc<TextSource>> {
    let input = TextDiscovery::open(path, TextFraming::for_format(format)?, memory, cancellation)?;
    bind_discovery(input, format, hints, max_rows, memory, cancellation)
}

fn bind_discovery(
    mut input: TextDiscovery,
    format: &str,
    hints: &Arc<Hints>,
    max_rows: Option<usize>,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Arc<TextSource>> {
    let delimiter = match format {
        "csv" => Some(','),
        "tsv" => Some('\t'),
        _ => None,
    };
    let mut header = if let Some(delimiter) = delimiter {
        let record = input.header()?;
        let _parse = memory.reserve(record.value().len() as u64 * 32 + 4096)?;
        let mut header = split_delimited_record(
            std::str::from_utf8(record.value())
                .map_err(|e| unsupported_sql_error(&e.to_string()))?
                .trim_start_matches('\u{feff}')
                .trim_end_matches(['\r', '\n']),
            delimiter,
        )?;
        strip_utf8_bom_from_first_header_cell(&mut header);
        for name in &header {
            validate_sql_identifier(name)?;
        }
        header
    } else {
        Vec::new()
    };
    if delimiter.is_none()
        && hints.values.iter().any(|(_, dtype)| {
            *dtype == LogicalDType::List
                || shardloom_core::expression::decimal128_dtype_parts(dtype).is_some()
        })
    {
        return Err(unsupported_sql_error(
            "exact decimal and list schema hints require delimited input",
        ));
    }
    let declared = if hints.values.is_empty() {
        None
    } else {
        Some(Arc::new(Schema::new(
            hints
                .values
                .iter()
                .map(|(name, dtype)| {
                    schema_declared_text_arrow_dtype(dtype, name, CONTEXT)
                        .map(|dtype| Field::new(name, dtype, true))
                })
                .collect::<Result<Vec<_>>>()?,
        )))
    };
    if delimiter.is_none() && !hints.values.is_empty() {
        header = hints.values.iter().map(|(name, _)| name.clone()).collect();
    }
    let policy = (format != "json").then_some(TextTypePolicy {
        merge: merge_types,
        coerce: coerce_inferred,
    });
    let decoder = Arc::new(RecordDecoder::bind(
        delimiter,
        header,
        Arc::clone(hints),
        memory,
    )?);
    if let Some(delimiter) = decoder.delimiter {
        let observer = Arc::clone(&decoder);
        input = input.with_positional_observer(Arc::new(move |record, row, token| {
            observer.observe_delimited(record, delimiter, row, token)
        }));
    }
    let adapter = decoder.adapter(cancellation);
    input.admit(
        adapter,
        declared.as_deref(),
        max_rows,
        &decoder.header,
        policy,
    )
}

// Schema discovery and projected replay share the same framing, hints and
// codecs. Only replay knows the final column type and which fields are needed.
struct RecordDecoder {
    delimiter: Option<char>,
    header: Vec<String>,
    hints: Arc<Hints>,
    delimited_hints: Option<Budgeted<Vec<Option<usize>>>>,
}

impl RecordDecoder {
    fn bind(
        delimiter: Option<char>,
        header: Vec<String>,
        hints: Arc<Hints>,
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        let delimited_hints = if delimiter.is_some() && !hints.values.is_empty() {
            let bytes = (header.len() as u64)
                .checked_mul(std::mem::size_of::<Option<usize>>() as u64)
                .ok_or_else(|| unsupported_sql_error("text header capacity overflow"))?;
            let credit = memory.reserve(bytes)?;
            let slots = header
                .iter()
                .map(|name| hints.positions.get(name).copied())
                .collect();
            Some(Budgeted::new(slots, credit))
        } else {
            None
        };
        Ok(Self {
            delimiter,
            header,
            hints,
            delimited_hints,
        })
    }

    fn adapter(self: &Arc<Self>, cancellation: &CancellationToken) -> TextRecords {
        let replay = Arc::clone(self);
        if let Some(delimiter) = self.delimiter {
            TextRecords::Positional(Arc::new(move |record, row, token| {
                replay.decode_delimited(
                    record,
                    delimiter,
                    row.map(|row| delimited::Projection {
                        schema: row.source_schema,
                        indices: row.indices,
                        order: row.source_order,
                    }),
                    token,
                )
            }))
        } else {
            let discovery = Arc::clone(self);
            let token = cancellation.clone();
            let coerce_field = if self.hints.values.is_empty() {
                None
            } else {
                let hints = Arc::clone(&self.hints);
                Some(
                    Arc::new(move |name: &str, value| hints.coerce_json(name, value))
                        as TextFieldCoercion,
                )
            };
            TextRecords::Named(TextRecordAdapter {
                discover: Arc::new(move |record| discovery.decode_json(record, |_| true, &token)),
                replay: Some(Arc::new(move |record, row| {
                    replay.decode_json(record, |key| row.requests(key), row.cancellation)
                })),
                coerce_field,
            })
        }
    }

    fn hint(&self, source: usize) -> Option<usize> {
        self.delimited_hints
            .as_ref()
            .and_then(|slots| slots.value()[source])
    }

    fn observe_delimited(
        &self,
        record: &str,
        delimiter: char,
        row: &mut TextObservation<'_>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        delimited::observe(
            record.trim_end_matches(['\r', '\n']),
            delimiter,
            self.header.len(),
            cancellation,
            |source, span| {
                let Some(index) = self.hint(source) else {
                    // Escaped quotes cannot form a numeric, boolean or null
                    // token. All other cells use the normal inference grammar.
                    let value = delimited::inner(span);
                    if value.contains('"') {
                        return row.text();
                    }
                    return match super::csv_non_text_scalar(value) {
                        None => row.text(),
                        Some(value) => row.inferred(&value),
                    };
                };
                let name = &self.header[source];
                let declared = &self.hints.values[index].1;
                if row.requests_value() {
                    let raw = delimited::unescape(span);
                    if *declared == LogicalDType::Utf8 {
                        return row.declared_text(declared_text(&raw, span.starts_with('"')));
                    }
                    let value = self.delimited_value(
                        source,
                        &raw,
                        span.starts_with('"'),
                        None,
                        cancellation,
                    )?;
                    return row.inferred(&value);
                }
                let raw = delimited::inner(span);
                let null = match declared {
                    LogicalDType::Utf8 => declared_text(raw, span.starts_with('"')).is_none(),
                    _ if raw.is_empty() => true,
                    LogicalDType::Int64
                        if short_digits(raw.strip_prefix('-').unwrap_or(raw), 18) =>
                    {
                        false
                    }
                    LogicalDType::UInt64 if unsigned_digits(raw) => false,
                    LogicalDType::Float64 if plain_number(raw, 38, 38) => false,
                    LogicalDType::Extension(_)
                        if matches!(
                            self.hints.codecs[index],
                            BoundTextColumn::Decimal { precision, scale }
                                if plain_number(raw, usize::from(precision.saturating_sub(scale)), usize::from(scale))
                        ) =>
                    {
                        false
                    }
                    LogicalDType::Boolean if matches!(raw, "true" | "false") => false,
                    LogicalDType::Date32 if calendar::date(raw.as_bytes()) => false,
                    LogicalDType::TimestampMicros if calendar::utc_micros(raw.as_bytes()) => false,
                    LogicalDType::Binary => super::csv_null_token(raw.trim()),
                    LogicalDType::List => json_record::check_integer_list(
                        &delimited::unescape(span),
                        name,
                        cancellation,
                        None,
                    )?,
                    _ => matches!(
                        self.declared_scalar(index, name, &delimited::unescape(span))?,
                        ScalarValue::Null
                    ),
                };
                row.declared(null)
            },
        )
    }

    fn declared_scalar(&self, index: usize, name: &str, raw: &str) -> Result<ScalarValue> {
        #[cfg(test)]
        SCALAR_OBSERVATIONS.set(SCALAR_OBSERVATIONS.get() + 1);
        parse_schema_declared_text_scalar(
            raw,
            &self.hints.values[index].1,
            name,
            CONTEXT,
            &self.hints.codecs[index],
        )
    }

    fn decode_delimited(
        &self,
        record: &str,
        delimiter: char,
        projection: Option<delimited::Projection<'_>>,
        cancellation: &CancellationToken,
    ) -> Result<Vec<ScalarValue>> {
        delimited::decode(
            record.trim_end_matches(['\r', '\n']),
            delimiter,
            self.header.len(),
            projection,
            cancellation,
            |index, raw, quoted| {
                let dtype =
                    projection.and_then(|p| p.schema.fields().get(index).map(|f| f.data_type()));
                self.delimited_value(index, raw, quoted, dtype, cancellation)
            },
        )
    }

    fn decode_json(
        &self,
        record: &str,
        requested: impl Fn(&str) -> bool,
        cancellation: &CancellationToken,
    ) -> Result<Vec<(String, ScalarValue)>> {
        if !self.hints.values.is_empty() && record.trim() == "{}" {
            return Ok(Vec::new());
        }
        json_record::parse(
            record.trim_start_matches('\u{feff}'),
            requested,
            Some(cancellation),
        )
    }

    fn delimited_value(
        &self,
        source: usize,
        raw: &str,
        quoted: bool,
        dtype: Option<&DataType>,
        cancellation: &CancellationToken,
    ) -> Result<ScalarValue> {
        let name = &self.header[source];
        if let Some(index) = self.hint(source) {
            let declared = &self.hints.values[index].1;
            if *declared == LogicalDType::Utf8 {
                #[cfg(test)]
                SCALAR_OBSERVATIONS.set(SCALAR_OBSERVATIONS.get() + 1);
                return Ok(declared_text(raw, quoted)
                    .map_or(ScalarValue::Null, |s| ScalarValue::Utf8(s.to_owned())));
            }
            if *declared == LogicalDType::List {
                return json_record::integer_list(raw, name, cancellation);
            }
            self.declared_scalar(index, name, raw)
        } else if matches!(dtype, Some(DataType::Utf8)) {
            // A mixed column resolved to text. Re-parsing individual tokens as
            // numbers would round decimals and erase leading zeros in keys.
            parse_schema_declared_text_scalar(
                raw,
                &LogicalDType::Utf8,
                name,
                CONTEXT,
                &BoundTextColumn::Plain,
            )
        } else {
            Ok(parse_csv_scalar(raw))
        }
    }
}

// The token stays borrowed unless its doubled quotes need unescaping.
// Declared UTF-8 alone keeps quoted empty strings and quoted NULL as data.
fn declared_text(raw: &str, quoted: bool) -> Option<&str> {
    (quoted || !super::csv_null_token(raw.trim())).then_some(raw)
}

// Simple decimal tokens prove a non-null cell without computing a value.
// Count every digit, including leading zeroes. At most precision - scale
// whole digits and scale fractional digits fit the declared decimal.
// A float with at most 38 digits on either side is always finite.
// The value codec still handles plus signs, exponents, unusual padding,
// ambiguous widths and every invalid token.
fn plain_number(raw: &str, whole: usize, fraction: usize) -> bool {
    let body = raw.strip_prefix('-').unwrap_or(raw);
    if body.len() > whole + fraction + 1 {
        return false;
    }
    match body.split_once('.') {
        Some((left, right)) => short_digits(left, whole) && short_digits(right, fraction),
        None => short_digits(body, whole),
    }
}

fn unsigned_digits(raw: &str) -> bool {
    const LIMIT: &[u8; 20] = b"18446744073709551615";
    short_digits(raw, LIMIT.len())
        && (raw.len() < LIMIT.len() || raw.as_bytes() <= LIMIT.as_slice())
}

// Keep the established CSV/JSONL promotion policy. Whole JSON retains strict
// homogeneous inference; explicit schema hints retain their exact typed codec.
#[allow(clippy::unnecessary_wraps)] // Shared policy callbacks may reject a type merge.
fn merge_types(left: &DataType, right: &DataType) -> Result<DataType> {
    let numeric = |dtype: &DataType| {
        matches!(
            dtype,
            DataType::Int64 | DataType::UInt64 | DataType::Float64
        )
    };
    Ok(if left == right {
        left.clone()
    } else if numeric(left) && numeric(right) {
        DataType::Float64
    } else {
        DataType::Utf8
    })
}

fn coerce_inferred(value: ScalarValue, dtype: &DataType, name: &str) -> Result<ScalarValue> {
    match dtype {
        DataType::Float64 => {
            // An integer is exact in f64 when its nonzero significant bit span
            // fits the 53-bit significand, including powers above 2^53.
            let exact_integer = |magnitude: u64| {
                (64 - magnitude.leading_zeros()).saturating_sub(53) <= magnitude.trailing_zeros()
            };
            let exact = match &value {
                ScalarValue::Int64(value) => exact_integer(value.unsigned_abs()),
                ScalarValue::UInt64(value) => exact_integer(*value),
                _ => true,
            };
            if !exact {
                return Err(unsupported_sql_error(&format!(
                    "column '{name}' inferred numeric promotion would lose integer precision; declare an exact source schema"
                )));
            }
            coerce_schema_declared_json_scalar(value, &LogicalDType::Float64, name, CONTEXT, None)
        }
        DataType::Utf8 => {
            coerce_schema_declared_json_scalar(value, &LogicalDType::Utf8, name, CONTEXT, None)
        }
        _ => Ok(value),
    }
}
