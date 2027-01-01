use std::collections::{BTreeMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type, UInt64Type};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema};
use parquet::basic::Encoding;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::statistics::Statistics;
use shardloom_core::ScalarValue;

/// Maximum number of rows inspected from the first batch / admitted source
/// prefix when building content-driven column profiles.
pub const MAX_PROFILE_SAMPLE_ROWS: usize = 1024;

/// Maximum number of distinct FNV-1a hashes tracked per column while
/// estimating sample cardinality so profiling memory stays strictly bounded.
const MAX_DISTINCT_HASH_SAMPLE: usize = 256;

/// Inclusive Unix epoch-seconds window (2001-09-09T01:46:40Z ..=
/// 2100-01-01T00:00:00Z) used to recognize integer timestamp-seconds columns
/// without relying on column names.
const EPOCH_SECONDS_MIN: i64 = 1_000_000_000;
const EPOCH_SECONDS_MAX: i64 = 4_102_444_800;

/// Minimum non-empty UTF-8 byte length that triggers varied/long UTF-8 derived
/// indexing even when sampled lengths happen to match.
const LONG_UTF8_BYTE_THRESHOLD: usize = 16;

/// Bounded value evidence. A sampled hash is a hint, never a uniqueness
/// proof. A saturated table reports only a lower bound within the prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CardinalityEvidence {
    Unknown,
    Sampled {
        non_null_rows: usize,
        distinct_hashes: usize,
    },
    Saturated {
        non_null_rows: usize,
        minimum_distinct: usize,
    },
}

impl CardinalityEvidence {
    #[must_use]
    pub fn suggests_high_cardinality(self) -> bool {
        let (rows, lower_bound) = match self {
            Self::Unknown => return false,
            Self::Sampled {
                non_null_rows,
                distinct_hashes,
            } => (non_null_rows, distinct_hashes),
            Self::Saturated {
                non_null_rows,
                minimum_distinct,
            } => (non_null_rows, minimum_distinct),
        };
        rows >= 2 && lower_bound > rows / 2
    }

    #[must_use]
    pub fn sampled_ratio(self) -> Option<f64> {
        let Self::Sampled {
            non_null_rows,
            distinct_hashes,
        } = self
        else {
            return None;
        };
        (non_null_rows != 0).then(|| {
            f64::from(u32::try_from(distinct_hashes).unwrap_or(u32::MAX))
                / f64::from(u32::try_from(non_null_rows).unwrap_or(u32::MAX))
        })
    }
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq)]
pub struct FirstBatchColumnProfile {
    pub name: String,
    pub arrow_dtype: DataType,
    pub row_count: usize,
    pub null_count: usize,
    pub non_null_count: usize,
    pub min_byte_len: Option<usize>,
    pub max_byte_len: Option<usize>,
    pub looks_like_url: bool,
    pub has_varied_or_long_utf8: bool,
    pub is_native_timestamp: bool,
    pub looks_like_timestamp_text: bool,
    pub looks_like_epoch_seconds: bool,
    /// Number of hash slots actually filled. Consult cardinality before using it.
    pub distinct_count_sample: usize,
    pub cardinality: CardinalityEvidence,
    pub dictionary_candidate: bool,
    pub parquet_dictionary_encoded: bool,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct FirstBatchProfile {
    pub sample_rows: usize,
    pub columns: Vec<FirstBatchColumnProfile>,
}

impl FirstBatchProfile {
    #[must_use]
    pub fn column(&self, name: &str) -> Option<&FirstBatchColumnProfile> {
        self.columns.iter().find(|column| column.name == name)
    }

    #[must_use]
    pub fn from_record_batch(batch: &RecordBatch) -> Self {
        let mut builder = FirstBatchProfileBuilder::new(batch.schema_ref().as_ref());
        builder.observe_record_batch(batch);
        builder.finish()
    }

    #[must_use]
    pub fn from_scalar_rows(schema: &Schema, rows: &[Vec<Option<ScalarValue>>]) -> Self {
        let mut builder = FirstBatchProfileBuilder::new(schema);
        for row in rows.iter().take(MAX_PROFILE_SAMPLE_ROWS) {
            builder.observe_scalar_row(row);
        }
        builder.finish()
    }

    #[must_use]
    pub fn from_named_scalar_rows(schema: &Schema, rows: &[Vec<(String, ScalarValue)>]) -> Self {
        let mut builder = DynamicFirstBatchProfileBuilder::new();
        for row in rows.iter().take(MAX_PROFILE_SAMPLE_ROWS) {
            builder.observe_named_row(row);
        }
        builder.finish(schema)
    }

    #[must_use]
    pub fn from_parquet_metadata(schema: &Schema, metadata: Option<&ParquetMetaData>) -> Self {
        let Some(metadata) = metadata else {
            return Self::empty_for_schema(schema, 0);
        };
        let total_rows = usize::try_from(metadata.file_metadata().num_rows()).unwrap_or(0);
        let mut acc = ParquetMetadataProfileAccumulator::default();
        for rg_idx in 0..metadata.num_row_groups() {
            let rg = metadata.row_group(rg_idx);
            let rg_rows = usize::try_from(rg.num_rows()).unwrap_or(0);
            for col_idx in 0..rg.num_columns() {
                acc.observe_column_chunk(schema, rg.column(col_idx), rg_rows);
            }
        }
        acc.finish(schema, total_rows)
    }

    fn empty_for_schema(schema: &Schema, row_count: usize) -> Self {
        let columns = schema
            .fields()
            .iter()
            .map(|field| {
                let dtype = field.data_type().clone();
                let is_native_timestamp = matches!(dtype, DataType::Timestamp(_, _));
                FirstBatchColumnProfile {
                    name: field.name().clone(),
                    arrow_dtype: dtype,
                    row_count,
                    null_count: 0,
                    non_null_count: 0,
                    min_byte_len: None,
                    max_byte_len: None,
                    looks_like_url: false,
                    has_varied_or_long_utf8: false,
                    is_native_timestamp,
                    looks_like_timestamp_text: false,
                    looks_like_epoch_seconds: false,
                    distinct_count_sample: 0,
                    cardinality: CardinalityEvidence::Unknown,
                    dictionary_candidate: false,
                    parquet_dictionary_encoded: false,
                }
            })
            .collect();
        Self {
            sample_rows: 0,
            columns,
        }
    }
}

#[derive(Default)]
struct ParquetMetadataProfileAccumulator {
    dict: BTreeMap<String, bool>,
    url: BTreeMap<String, bool>,
    min_len: BTreeMap<String, usize>,
    max_len: BTreeMap<String, usize>,
    varied_or_long: BTreeMap<String, bool>,
    ts_text_ok: BTreeMap<String, bool>,
    epoch_ok: BTreeMap<String, bool>,
    null_count: BTreeMap<String, usize>,
    observed_non_null_rows: BTreeMap<String, usize>,
}

impl ParquetMetadataProfileAccumulator {
    fn observe_column_chunk(&mut self, schema: &Schema, col: &ColumnChunkMetaData, rg_rows: usize) {
        let path_parts = col.column_path().parts();
        if path_parts.len() != 1 {
            return;
        }
        let name = &path_parts[0];
        let field_dtype = schema
            .field_with_name(name)
            .ok()
            .map(arrow_schema::Field::data_type);
        if col.encodings().any(|encoding| {
            matches!(
                encoding,
                Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
            )
        }) {
            self.dict.insert(name.clone(), true);
        }
        let Some(stats) = col.statistics() else {
            if matches!(
                field_dtype,
                Some(DataType::Int32 | DataType::Int64 | DataType::UInt32 | DataType::UInt64)
            ) {
                self.epoch_ok.insert(name.clone(), false);
            }
            return;
        };
        let chunk_nulls = stats
            .null_count_opt()
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0);
        let chunk_non_nulls = rg_rows.saturating_sub(chunk_nulls);
        *self.null_count.entry(name.clone()).or_insert(0) += chunk_nulls;
        *self.observed_non_null_rows.entry(name.clone()).or_insert(0) += chunk_non_nulls;
        if chunk_non_nulls == 0 && rg_rows > 0 {
            return;
        }
        self.observe_statistics(name, field_dtype, stats);
    }

    fn observe_statistics(
        &mut self,
        name: &str,
        field_dtype: Option<&DataType>,
        stats: &Statistics,
    ) {
        match (stats, field_dtype) {
            (Statistics::Int64(s), Some(DataType::Int64)) => {
                let valid = s
                    .min_opt()
                    .zip(s.max_opt())
                    .is_some_and(|(&min_v, &max_v)| {
                        (EPOCH_SECONDS_MIN..=EPOCH_SECONDS_MAX).contains(&min_v)
                            && (EPOCH_SECONDS_MIN..=EPOCH_SECONDS_MAX).contains(&max_v)
                    });
                let entry = self.epoch_ok.entry(name.to_owned()).or_insert(true);
                *entry &= valid;
            }
            (Statistics::Int64(s), Some(DataType::UInt64)) => {
                let valid = s
                    .min_opt()
                    .zip(s.max_opt())
                    .is_some_and(|(&min_v, &max_v)| {
                        let min_u = u64::from_ne_bytes(min_v.to_ne_bytes());
                        let max_u = u64::from_ne_bytes(max_v.to_ne_bytes());
                        u64::try_from(EPOCH_SECONDS_MIN)
                            .ok()
                            .zip(u64::try_from(EPOCH_SECONDS_MAX).ok())
                            .is_some_and(|(lo, hi)| {
                                (lo..=hi).contains(&min_u) && (lo..=hi).contains(&max_u)
                            })
                    });
                let entry = self.epoch_ok.entry(name.to_owned()).or_insert(true);
                *entry &= valid;
            }
            (Statistics::Int32(s), Some(DataType::Int32)) => {
                let valid = s
                    .min_opt()
                    .zip(s.max_opt())
                    .is_some_and(|(&min_v, &max_v)| {
                        (EPOCH_SECONDS_MIN..=EPOCH_SECONDS_MAX).contains(&i64::from(min_v))
                            && (EPOCH_SECONDS_MIN..=EPOCH_SECONDS_MAX).contains(&i64::from(max_v))
                    });
                let entry = self.epoch_ok.entry(name.to_owned()).or_insert(true);
                *entry &= valid;
            }
            (Statistics::Int32(s), Some(DataType::UInt32)) => {
                let valid = s
                    .min_opt()
                    .zip(s.max_opt())
                    .is_some_and(|(&min_v, &max_v)| {
                        let min_u = i64::from(u32::from_ne_bytes(min_v.to_ne_bytes()));
                        let max_u = i64::from(u32::from_ne_bytes(max_v.to_ne_bytes()));
                        (EPOCH_SECONDS_MIN..=EPOCH_SECONDS_MAX).contains(&min_u)
                            && (EPOCH_SECONDS_MIN..=EPOCH_SECONDS_MAX).contains(&max_u)
                    });
                let entry = self.epoch_ok.entry(name.to_owned()).or_insert(true);
                *entry &= valid;
            }
            (Statistics::ByteArray(s), Some(dtype)) if is_utf8_or_dict_utf8(dtype) => {
                let min_s = s.min_opt().and_then(|v| std::str::from_utf8(v.data()).ok());
                let max_s = s.max_opt().and_then(|v| std::str::from_utf8(v.data()).ok());
                if min_s.is_some_and(looks_like_url_str) || max_s.is_some_and(looks_like_url_str) {
                    self.url.insert(name.to_owned(), true);
                    self.varied_or_long.insert(name.to_owned(), true);
                }
                for sample in [min_s, max_s].into_iter().flatten() {
                    let len = sample.len();
                    self.min_len
                        .entry(name.to_owned())
                        .and_modify(|prev| *prev = (*prev).min(len))
                        .or_insert(len);
                    self.max_len
                        .entry(name.to_owned())
                        .and_modify(|prev| *prev = (*prev).max(len))
                        .or_insert(len);
                    if len >= LONG_UTF8_BYTE_THRESHOLD {
                        self.varied_or_long.insert(name.to_owned(), true);
                    }
                }
                if let (Some(a), Some(b)) = (min_s, max_s) {
                    if a.len().abs_diff(b.len()) >= 4 {
                        self.varied_or_long.insert(name.to_owned(), true);
                    }
                    let ts_valid = super::parse_timestamp_minute(a).is_some()
                        && super::parse_timestamp_minute(b).is_some();
                    let entry = self.ts_text_ok.entry(name.to_owned()).or_insert(true);
                    *entry &= ts_valid;
                }
            }
            _ => {}
        }
    }

    fn finish(self, schema: &Schema, total_rows: usize) -> FirstBatchProfile {
        let columns = schema
            .fields()
            .iter()
            .map(|field| {
                let name = field.name().clone();
                let dtype = field.data_type().clone();
                let is_native_timestamp = matches!(dtype, DataType::Timestamp(_, _));
                let null_count = self.null_count.get(&name).copied().unwrap_or(0);
                let non_null_count = self
                    .observed_non_null_rows
                    .get(&name)
                    .copied()
                    .unwrap_or_else(|| total_rows.saturating_sub(null_count));
                let looks_like_url = self.url.get(&name).copied().unwrap_or(false);
                let min_byte_len = self.min_len.get(&name).copied();
                let max_byte_len = self.max_len.get(&name).copied();
                let has_varied_or_long_utf8 =
                    self.varied_or_long.get(&name).copied().unwrap_or(false)
                        || looks_like_url
                        || max_byte_len
                            .zip(min_byte_len)
                            .is_some_and(|(max_l, min_l)| max_l.saturating_sub(min_l) >= 4)
                        || max_byte_len.is_some_and(|m| m >= LONG_UTF8_BYTE_THRESHOLD);
                let looks_like_timestamp_text =
                    non_null_count > 0 && self.ts_text_ok.get(&name).copied().unwrap_or(false);
                let looks_like_epoch_seconds =
                    non_null_count > 0 && self.epoch_ok.get(&name).copied().unwrap_or(false);
                let parquet_dictionary_encoded = self.dict.get(&name).copied().unwrap_or(false);
                FirstBatchColumnProfile {
                    name,
                    arrow_dtype: dtype,
                    row_count: total_rows,
                    null_count,
                    non_null_count,
                    min_byte_len,
                    max_byte_len,
                    looks_like_url,
                    has_varied_or_long_utf8,
                    is_native_timestamp,
                    looks_like_timestamp_text,
                    looks_like_epoch_seconds,
                    distinct_count_sample: 0,
                    cardinality: CardinalityEvidence::Unknown,
                    dictionary_candidate: parquet_dictionary_encoded,
                    parquet_dictionary_encoded,
                }
            })
            .collect();

        FirstBatchProfile {
            sample_rows: total_rows.min(MAX_PROFILE_SAMPLE_ROWS),
            columns,
        }
    }
}

pub struct FirstBatchProfileBuilder {
    sample_rows: usize,
    columns: Vec<ColumnAccumulator>,
}

/// Incremental profiler keyed by column name for text sources (`CSV`, `JSONL`,
/// `JSON`) where the full schema is still being discovered during the single
/// admission pass.
#[derive(Default)]
pub struct DynamicFirstBatchProfileBuilder {
    sample_rows: usize,
    columns: BTreeMap<String, ColumnAccumulator>,
}

impl DynamicFirstBatchProfileBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe_named_row(&mut self, values: &[(String, ScalarValue)]) {
        self.observe_fields(values.iter().map(|(name, value)| (name, value)));
    }

    pub(super) fn observe_fields<'a>(
        &mut self,
        values: impl IntoIterator<Item = (&'a String, &'a ScalarValue)>,
    ) {
        if self.sample_rows >= MAX_PROFILE_SAMPLE_ROWS {
            return;
        }
        self.sample_rows += 1;
        for (name, value) in values {
            if let Some(acc) = self.columns.get_mut(name) {
                acc.observe_scalar_value(value);
            } else {
                let mut acc = ColumnAccumulator::new(name.clone(), DataType::Null);
                acc.observe_scalar_value(value);
                self.columns.insert(name.clone(), acc);
            }
        }
    }

    #[must_use]
    pub fn finish(mut self, schema: &Schema) -> FirstBatchProfile {
        let columns = schema
            .fields()
            .iter()
            .map(|field| {
                let mut profile = self
                    .columns
                    .remove(field.name())
                    .unwrap_or_else(|| {
                        ColumnAccumulator::new(field.name().clone(), field.data_type().clone())
                    })
                    .finish();
                let null_shortfall = self.sample_rows.saturating_sub(profile.row_count);
                profile.row_count = self.sample_rows;
                profile.null_count = profile.null_count.saturating_add(null_shortfall);
                profile.arrow_dtype = field.data_type().clone();
                profile.is_native_timestamp =
                    matches!(profile.arrow_dtype, DataType::Timestamp(_, _));
                profile
            })
            .collect();
        FirstBatchProfile {
            sample_rows: self.sample_rows,
            columns,
        }
    }
}

struct ColumnAccumulator {
    name: String,
    dtype: DataType,
    row_count: usize,
    null_count: usize,
    non_null_count: usize,
    min_byte_len: Option<usize>,
    max_byte_len: Option<usize>,
    url_hits: usize,
    timestamp_hits: usize,
    timestamp_failures: usize,
    epoch_hits: usize,
    epoch_failures: usize,
    distinct_hashes: HashSet<u64>,
    distinct_saturated: bool,
    unknown_values: bool,
}

impl ColumnAccumulator {
    fn new(name: String, dtype: DataType) -> Self {
        Self {
            name,
            dtype,
            row_count: 0,
            null_count: 0,
            non_null_count: 0,
            min_byte_len: None,
            max_byte_len: None,
            url_hits: 0,
            timestamp_hits: 0,
            timestamp_failures: 0,
            epoch_hits: 0,
            epoch_failures: 0,
            distinct_hashes: HashSet::new(),
            distinct_saturated: false,
            unknown_values: false,
        }
    }

    fn record_hash(&mut self, bytes: &[u8]) {
        if self.distinct_saturated || self.unknown_values {
            return;
        }
        let hash = fnv1a64(bytes);
        if self.distinct_hashes.len() == MAX_DISTINCT_HASH_SAMPLE {
            self.distinct_saturated = !self.distinct_hashes.contains(&hash);
        } else {
            self.distinct_hashes.insert(hash);
        }
    }

    fn observe_unknown(&mut self) {
        self.row_count += 1;
        self.non_null_count += 1;
        self.unknown_values = true;
    }

    fn observe_null(&mut self) {
        self.row_count += 1;
        self.null_count += 1;
    }

    fn observe_utf8(&mut self, value: &str) {
        self.row_count += 1;
        self.non_null_count += 1;
        let len = value.len();
        self.min_byte_len = Some(self.min_byte_len.map_or(len, |prev| prev.min(len)));
        self.max_byte_len = Some(self.max_byte_len.map_or(len, |prev| prev.max(len)));
        self.record_hash(value.as_bytes());
        if looks_like_url_str(value) {
            self.url_hits += 1;
        }
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            if super::parse_timestamp_minute(trimmed).is_some() {
                self.timestamp_hits += 1;
            } else {
                self.timestamp_failures += 1;
            }
        }
    }

    fn observe_signed_int(&mut self, value: i64) {
        self.row_count += 1;
        self.non_null_count += 1;
        self.record_hash(&value.to_le_bytes());
        if (EPOCH_SECONDS_MIN..=EPOCH_SECONDS_MAX).contains(&value) {
            self.epoch_hits += 1;
        } else {
            self.epoch_failures += 1;
        }
    }

    fn observe_unsigned_int(&mut self, value: u64) {
        self.row_count += 1;
        self.non_null_count += 1;
        self.record_hash(&value.to_le_bytes());
        if u64::try_from(EPOCH_SECONDS_MIN)
            .ok()
            .zip(u64::try_from(EPOCH_SECONDS_MAX).ok())
            .is_some_and(|(lo, hi)| (lo..=hi).contains(&value))
        {
            self.epoch_hits += 1;
        } else {
            self.epoch_failures += 1;
        }
    }

    fn observe_other_non_null(&mut self, bytes: &[u8]) {
        self.row_count += 1;
        self.non_null_count += 1;
        self.record_hash(bytes);
    }

    fn observe_scalar_value(&mut self, value: &ScalarValue) {
        match value {
            ScalarValue::Null => self.observe_null(),
            ScalarValue::Utf8(s) => self.observe_utf8(s),
            ScalarValue::Int64(v) => self.observe_signed_int(*v),
            ScalarValue::UInt64(v) => self.observe_unsigned_int(*v),
            ScalarValue::TimestampMicros(v) => {
                self.observe_other_non_null(&v.to_le_bytes());
            }
            ScalarValue::Boolean(b) => self.observe_other_non_null(&[u8::from(*b)]),
            ScalarValue::Float64(f) => self.observe_other_non_null(&f.to_le_bytes()),
            ScalarValue::Binary(b) => self.observe_other_non_null(b),
            ScalarValue::Decimal128 { value, .. } => {
                self.observe_other_non_null(&value.to_le_bytes());
            }
            ScalarValue::Date32(value) => self.observe_other_non_null(&value.to_le_bytes()),
            ScalarValue::Temporal(value) => {
                self.observe_other_non_null(&value.value().to_le_bytes());
            }
            ScalarValue::List(_) | ScalarValue::Struct(_) => self.observe_unknown(),
        }
    }

    fn finish(self) -> FirstBatchColumnProfile {
        let is_native_timestamp = matches!(self.dtype, DataType::Timestamp(_, _));
        let looks_like_url = self.url_hits > 0;
        let has_varied_or_long_utf8 = self.non_null_count > 0
            && (looks_like_url
                || self
                    .max_byte_len
                    .is_some_and(|m| m >= LONG_UTF8_BYTE_THRESHOLD)
                || self
                    .max_byte_len
                    .zip(self.min_byte_len)
                    .is_some_and(|(max_l, min_l)| max_l.saturating_sub(min_l) >= 4));
        let looks_like_timestamp_text = self.timestamp_hits > 0 && self.timestamp_failures == 0;
        let looks_like_epoch_seconds = self.epoch_hits > 0 && self.epoch_failures == 0;
        let distinct_count_sample = self.distinct_hashes.len();
        let cardinality = if self.unknown_values || self.row_count == 0 {
            CardinalityEvidence::Unknown
        } else if self.distinct_saturated {
            CardinalityEvidence::Saturated {
                non_null_rows: self.non_null_count,
                minimum_distinct: distinct_count_sample + 1,
            }
        } else {
            CardinalityEvidence::Sampled {
                non_null_rows: self.non_null_count,
                distinct_hashes: distinct_count_sample,
            }
        };
        let dictionary_candidate = self.non_null_count >= 2
            && distinct_count_sample <= 128
            && cardinality
                .sampled_ratio()
                .is_some_and(|ratio| ratio <= 0.5);

        FirstBatchColumnProfile {
            name: self.name,
            arrow_dtype: self.dtype,
            row_count: self.row_count,
            null_count: self.null_count,
            non_null_count: self.non_null_count,
            min_byte_len: self.min_byte_len,
            max_byte_len: self.max_byte_len,
            looks_like_url,
            has_varied_or_long_utf8,
            is_native_timestamp,
            looks_like_timestamp_text,
            looks_like_epoch_seconds,
            distinct_count_sample,
            cardinality,
            dictionary_candidate,
            parquet_dictionary_encoded: false,
        }
    }
}

impl FirstBatchProfileBuilder {
    #[must_use]
    pub fn new(schema: &Schema) -> Self {
        let columns = schema
            .fields()
            .iter()
            .map(|field| ColumnAccumulator::new(field.name().clone(), field.data_type().clone()))
            .collect();
        Self {
            sample_rows: 0,
            columns,
        }
    }

    #[must_use]
    pub fn is_full(&self) -> bool {
        self.sample_rows >= MAX_PROFILE_SAMPLE_ROWS
    }

    #[must_use]
    pub fn sample_rows(&self) -> usize {
        self.sample_rows
    }

    pub fn observe_scalar_row(&mut self, values: &[Option<ScalarValue>]) {
        if self.is_full() {
            return;
        }
        self.sample_rows += 1;
        for (acc, value) in self.columns.iter_mut().zip(values.iter()) {
            match value {
                None => acc.observe_null(),
                Some(scalar) => acc.observe_scalar_value(scalar),
            }
        }
    }

    pub fn observe_record_batch(&mut self, batch: &RecordBatch) {
        if self.is_full() || batch.num_rows() == 0 {
            return;
        }
        let take = batch
            .num_rows()
            .min(MAX_PROFILE_SAMPLE_ROWS - self.sample_rows);
        self.sample_rows += take;
        for (acc, col) in self.columns.iter_mut().zip(batch.columns().iter()) {
            observe_arrow_array(acc, col, take);
        }
    }

    #[must_use]
    pub fn finish(self) -> FirstBatchProfile {
        FirstBatchProfile {
            sample_rows: self.sample_rows,
            columns: self
                .columns
                .into_iter()
                .map(ColumnAccumulator::finish)
                .collect(),
        }
    }
}

fn observe_arrow_array(acc: &mut ColumnAccumulator, array: &ArrayRef, take: usize) {
    // Bind to the original values for each dictionary generation. Only
    // referenced, valid keys count. Never allocate a decoded column.
    let array = array.as_ref();
    arrow_array::downcast_dictionary_array! {
        array => {
            observe_values(acc, array.values().as_ref(), array.keys_iter().take(take));
        }
        _ => observe_values(acc, array, (0..take).map(Some)),
    }
}

fn observe_values(
    acc: &mut ColumnAccumulator,
    values: &dyn Array,
    rows: impl Iterator<Item = Option<usize>>,
) {
    use arrow_array::types::{
        Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type, Float16Type,
        Float32Type, Float64Type, Int8Type, Int16Type, TimestampMicrosecondType,
        TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type,
        UInt16Type,
    };
    use arrow_schema::TimeUnit;

    // A physical key can select a NULL dictionary value. In either case
    // preserve its logical position but do not count a distinct value.
    macro_rules! visit {
        ($array:expr, |$v:ident| $observe:expr) => {{
            let typed = $array;
            for row in rows {
                match row {
                    None => acc.observe_null(),
                    Some(row) if row >= typed.len() => acc.observe_unknown(),
                    Some(row) if typed.is_null(row) => acc.observe_null(),
                    Some(row) => {
                        let $v = typed.value(row);
                        $observe;
                    }
                }
            }
        }};
    }
    macro_rules! coefficient {
        ($ty:ty) => {
            visit!(values.as_primitive::<$ty>(), |v| acc
                .observe_other_non_null(&v.to_le_bytes()))
        };
    }
    macro_rules! signed {
        ($ty:ty) => {
            visit!(values.as_primitive::<$ty>(), |v| acc
                .observe_signed_int(i64::from(v)))
        };
    }
    macro_rules! unsigned {
        ($ty:ty) => {
            visit!(values.as_primitive::<$ty>(), |v| acc
                .observe_unsigned_int(u64::from(v)))
        };
    }
    match values.data_type() {
        DataType::Utf8 => visit!(values.as_string::<i32>(), |v| acc.observe_utf8(v)),
        DataType::LargeUtf8 => visit!(values.as_string::<i64>(), |v| acc.observe_utf8(v)),
        DataType::Utf8View => visit!(values.as_string_view(), |v| acc.observe_utf8(v)),
        DataType::Binary => visit!(values.as_binary::<i32>(), |v| acc.observe_other_non_null(v)),
        DataType::LargeBinary => {
            visit!(values.as_binary::<i64>(), |v| acc.observe_other_non_null(v));
        }
        DataType::BinaryView => visit!(values.as_binary_view(), |v| acc.observe_other_non_null(v)),
        DataType::FixedSizeBinary(_) => visit!(values.as_fixed_size_binary(), |v| acc
            .observe_other_non_null(v)),
        DataType::Boolean => visit!(values.as_boolean(), |v| acc
            .observe_other_non_null(&[u8::from(v)])),
        DataType::Int8 => signed!(Int8Type),
        DataType::Int16 => signed!(Int16Type),
        DataType::Int32 => signed!(Int32Type),
        DataType::Int64 => visit!(values.as_primitive::<Int64Type>(), |v| acc
            .observe_signed_int(v)),
        DataType::UInt8 => unsigned!(UInt8Type),
        DataType::UInt16 => unsigned!(UInt16Type),
        DataType::UInt32 => unsigned!(UInt32Type),
        DataType::UInt64 => visit!(values.as_primitive::<UInt64Type>(), |v| acc
            .observe_unsigned_int(v)),
        DataType::Float16 => coefficient!(Float16Type),
        DataType::Float32 => coefficient!(Float32Type),
        DataType::Float64 => coefficient!(Float64Type),
        DataType::Date32 => coefficient!(Date32Type),
        DataType::Date64 => coefficient!(Date64Type),
        DataType::Timestamp(TimeUnit::Second, _) => coefficient!(TimestampSecondType),
        DataType::Timestamp(TimeUnit::Millisecond, _) => coefficient!(TimestampMillisecondType),
        DataType::Timestamp(TimeUnit::Microsecond, _) => coefficient!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => coefficient!(TimestampNanosecondType),
        DataType::Decimal32(_, _) => coefficient!(Decimal32Type),
        DataType::Decimal64(_, _) => coefficient!(Decimal64Type),
        DataType::Decimal128(_, _) => coefficient!(Decimal128Type),
        DataType::Null => {
            for _ in rows {
                acc.observe_null();
            }
        }
        _ => {
            for row in rows {
                if row.is_none_or(|i| i < values.len() && values.is_null(i)) {
                    acc.observe_null();
                } else {
                    acc.observe_unknown();
                }
            }
        }
    }
}

fn is_utf8_like(dtype: &DataType) -> bool {
    matches!(
        dtype,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_utf8_or_dict_utf8(dtype: &DataType) -> bool {
    match dtype {
        DataType::Dictionary(_, value) => is_utf8_like(value),
        _ => is_utf8_like(dtype),
    }
}

pub(crate) fn looks_like_url_str(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return false;
    }
    let Some(pos) = trimmed.find("://") else {
        return false;
    };
    let (scheme, rest) = trimmed.split_at(pos);
    let after = &rest[3..];
    if after.is_empty() {
        return false;
    }
    matches!(
        scheme.to_ascii_lowercase().as_str(),
        "http" | "https" | "ftp" | "ws" | "wss"
    )
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray, TimestampSecondArray, UInt64Array};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use shardloom_core::ScalarValue;

    use super::{FirstBatchProfile, MAX_PROFILE_SAMPLE_ROWS};

    fn decimal_sample(
        values: impl IntoIterator<Item = Option<i128>>,
        precision: u8,
        scale: i8,
    ) -> super::FirstBatchColumnProfile {
        let array = arrow_array::Decimal128Array::from_iter(values)
            .with_precision_and_scale(precision, scale)
            .unwrap();
        let batch =
            RecordBatch::try_from_iter([("value", Arc::new(array) as arrow_array::ArrayRef)])
                .unwrap();
        FirstBatchProfile::from_record_batch(&batch)
            .columns
            .remove(0)
    }

    #[test]
    fn repeated_decimal_coefficients_do_not_acquire_row_identities() {
        let repeated = decimal_sample(std::iter::repeat_n(Some(-417), 512), 15, 2);
        assert_eq!(repeated.distinct_count_sample, 1);
        assert!(repeated.dictionary_candidate);
        let varied = decimal_sample((0..1536).map(|i| Some(i % 11 - 5)), 18, 5);
        assert_eq!(varied.row_count, MAX_PROFILE_SAMPLE_ROWS);
        assert_eq!(varied.distinct_count_sample, 11);
        assert!(varied.dictionary_candidate);
    }

    #[test]
    fn hash_budget_distinguishes_a_full_table_from_saturation_and_unknowns() {
        use super::CardinalityEvidence::{Sampled, Saturated, Unknown};
        let empty = decimal_sample([], 18, 2);
        assert_eq!(empty.cardinality, Unknown);
        assert_eq!((empty.row_count, empty.non_null_count), (0, 0));
        assert!(!empty.dictionary_candidate);
        let all_null = decimal_sample([None; 32], 7, 0);
        assert_eq!(
            all_null.cardinality,
            Sampled {
                non_null_rows: 0,
                distinct_hashes: 0
            }
        );
        assert_eq!(all_null.cardinality.sampled_ratio(), None);
        assert_eq!(all_null.null_count, 32);
        assert!(!all_null.dictionary_candidate);
        let full = decimal_sample((0..1024).map(|i| Some(i % 256)), 10, 3);
        assert_eq!(
            full.cardinality,
            Sampled {
                non_null_rows: 1024,
                distinct_hashes: 256
            }
        );
        assert_eq!(full.cardinality.sampled_ratio(), Some(0.25));
        let overflow = decimal_sample((0..1536).map(Some), 10, 3);
        assert_eq!(
            overflow.cardinality,
            Saturated {
                non_null_rows: 1024,
                minimum_distinct: 257
            }
        );
        assert_eq!(overflow.cardinality.sampled_ratio(), None);
        assert!(!overflow.dictionary_candidate);
        assert!(!overflow.cardinality.suggests_high_cardinality());
        let short = decimal_sample((0..385).map(Some), 10, 3);
        assert!(short.cardinality.suggests_high_cardinality());
        assert!(!Unknown.suggests_high_cardinality());
        let values = arrow_array::ListArray::from_iter_primitive::<
            arrow_array::types::Int32Type,
            _,
            _,
        >([Some(vec![Some(2)]), None, Some(vec![Some(2)])]);
        let batch =
            RecordBatch::try_from_iter([("items", Arc::new(values) as arrow_array::ArrayRef)])
                .unwrap();
        let profile = FirstBatchProfile::from_record_batch(&batch);
        let col = &profile.columns[0];
        assert_eq!(
            (col.row_count, col.null_count, col.non_null_count),
            (3, 1, 2)
        );
        assert_eq!(col.cardinality, Unknown);
        assert!(!col.dictionary_candidate);
        assert_eq!(
            FirstBatchProfile::from_parquet_metadata(batch.schema_ref(), None).columns[0]
                .cardinality,
            Unknown
        );
    }

    #[test]
    fn decimal_profile_preserves_slices_high_bits_and_dictionary_generations() {
        use super::CardinalityEvidence::Sampled;
        use arrow_array::{ArrayRef, Decimal128Array, DictionaryArray, Int8Array};
        let big = (1_i128 << 79) + 5;
        let new_values = |values: Vec<Option<i128>>| {
            Decimal128Array::from(values)
                .with_precision_and_scale(31, 9)
                .unwrap()
        };
        let values = new_values(vec![
            Some(8),
            Some(big),
            Some(5),
            None,
            Some(-big),
            Some(big),
            Some(9),
        ]);
        let batch =
            RecordBatch::try_from_iter([("v", Arc::new(values.slice(1, 5)) as ArrayRef)]).unwrap();
        let profile = FirstBatchProfile::from_record_batch(&batch);
        let col = &profile.columns[0];
        assert_eq!((col.non_null_count, col.null_count), (4, 1));
        assert_eq!(
            col.cardinality,
            Sampled {
                non_null_rows: 4,
                distinct_hashes: 3
            }
        );
        assert_eq!(col.arrow_dtype, DataType::Decimal128(31, 9));
        let dict = |first| {
            let keys = Int8Array::from(vec![
                Some(3),
                Some(0),
                Some(1),
                None,
                Some(2),
                Some(0),
                Some(3),
            ]);
            let values = new_values(vec![Some(first), Some(first), None, Some(27)]);
            let dict = DictionaryArray::try_new(keys, Arc::new(values)).unwrap();
            RecordBatch::try_from_iter([("v", Arc::new(dict.slice(1, 5)) as ArrayRef)]).unwrap()
        };
        let one = dict(-big);
        let mut builder = super::FirstBatchProfileBuilder::new(one.schema_ref());
        builder.observe_record_batch(&one);
        builder.observe_record_batch(&dict(big));
        let col = builder.finish().columns.remove(0);
        assert_eq!(
            col.cardinality,
            Sampled {
                non_null_rows: 6,
                distinct_hashes: 2
            }
        );
        assert_eq!(col.null_count, 4);
        assert!(col.dictionary_candidate);

        let scalar = |value| {
            Some(ScalarValue::Decimal128 {
                value,
                precision: 31,
                scale: 9,
            })
        };
        let scalar = FirstBatchProfile::from_scalar_rows(
            batch.schema_ref(),
            &[
                vec![scalar(big)],
                vec![None],
                vec![scalar(5)],
                vec![scalar(-big)],
                vec![scalar(big)],
            ],
        );
        assert_eq!(scalar, profile);
    }

    #[test]
    fn primitive_evidence_is_value_based_and_respects_nulls() {
        let batch = RecordBatch::try_from_iter([
            (
                "flag",
                Arc::new(arrow_array::BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(true),
                    Some(false),
                ])) as arrow_array::ArrayRef,
            ),
            (
                "bytes",
                Arc::new(arrow_array::BinaryArray::from(vec![
                    Some(&b"foo"[..]),
                    None,
                    Some(&b"foo"[..]),
                    Some(&b"bar"[..]),
                ])),
            ),
            (
                "days",
                Arc::new(arrow_array::Date32Array::from(vec![
                    Some(5),
                    None,
                    Some(-3),
                    Some(5),
                ])),
            ),
            (
                "short",
                Arc::new(arrow_array::Int16Array::from(vec![
                    Some(-8),
                    None,
                    Some(11),
                    Some(-8),
                ])),
            ),
        ])
        .unwrap();
        let profile = FirstBatchProfile::from_record_batch(&batch);
        for column in &profile.columns {
            assert_eq!((column.distinct_count_sample, column.null_count), (2, 1));
        }
    }

    #[test]
    fn first_batch_profile_detects_urls_timestamps_epoch_seconds_and_dict_candidates() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("col_a", DataType::Utf8, true),
            Field::new("col_b", DataType::Utf8, true),
            Field::new("col_c", DataType::Utf8, true),
            Field::new("col_d", DataType::Int64, true),
            Field::new("col_e", DataType::UInt64, true),
            Field::new("col_f", DataType::Timestamp(TimeUnit::Second, None), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("https://example.com/one"),
                    Some("https://example.com/one"),
                    None,
                    Some("http://docs.rs/arrow/index.html"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("2024-05-01T12:34:56Z"),
                    Some("2024-05-01T12:35:00Z"),
                    None,
                    Some("2024-05-01 12:36:10"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("abc"),
                    Some("def"),
                    Some("ghi"),
                    Some("jkl"),
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(1_700_000_040),
                    Some(1_700_000_100),
                    None,
                    Some(1_700_000_160),
                ])),
                Arc::new(UInt64Array::from(vec![
                    Some(1),
                    Some(200),
                    Some(42),
                    Some(99_999_999_999),
                ])),
                Arc::new(TimestampSecondArray::from(vec![
                    Some(10),
                    None,
                    Some(20),
                    Some(30),
                ])),
            ],
        )
        .expect("record batch");

        let profile = FirstBatchProfile::from_record_batch(&batch);
        assert_eq!(profile.sample_rows, 4);

        let col_a = profile.column("col_a").expect("col_a");
        assert!(col_a.looks_like_url);
        assert!(col_a.has_varied_or_long_utf8);
        assert!(!col_a.looks_like_timestamp_text);

        let col_b = profile.column("col_b").expect("col_b");
        assert!(!col_b.looks_like_url);
        assert!(col_b.looks_like_timestamp_text);
        assert!(col_b.has_varied_or_long_utf8);

        let col_c = profile.column("col_c").expect("col_c");
        assert!(!col_c.looks_like_url);
        assert!(!col_c.has_varied_or_long_utf8);
        assert!(!col_c.looks_like_timestamp_text);
        assert!(!col_c.dictionary_candidate);

        let col_d = profile.column("col_d").expect("col_d");
        assert!(col_d.looks_like_epoch_seconds);

        let col_e = profile.column("col_e").expect("col_e");
        assert!(!col_e.looks_like_epoch_seconds);

        let col_f = profile.column("col_f").expect("col_f");
        assert!(col_f.is_native_timestamp);
    }

    #[test]
    fn misnamed_clickbench_columns_without_matching_content_are_not_flagged() {
        let schema = Schema::new(vec![
            Field::new("URL", DataType::Utf8, false),
            Field::new("EventTime", DataType::Int64, false),
            Field::new("Referer", DataType::Utf8, false),
        ]);
        let rows = vec![
            vec![
                Some(ScalarValue::Utf8("blue".to_string())),
                Some(ScalarValue::Int64(42)),
                Some(ScalarValue::Utf8("cyan".to_string())),
            ],
            vec![
                Some(ScalarValue::Utf8("pink".to_string())),
                Some(ScalarValue::Int64(99)),
                Some(ScalarValue::Utf8("gold".to_string())),
            ],
        ];
        let profile = FirstBatchProfile::from_scalar_rows(&schema, &rows);
        assert!(!profile.column("URL").unwrap().looks_like_url);
        assert!(!profile.column("URL").unwrap().has_varied_or_long_utf8);
        assert!(
            !profile
                .column("EventTime")
                .unwrap()
                .looks_like_epoch_seconds
        );
        assert!(!profile.column("Referer").unwrap().looks_like_url);
    }

    #[test]
    fn scalar_rows_profile_caps_sample_at_max_rows_and_tracks_dictionary_candidate() {
        let schema = Schema::new(vec![Field::new("tag", DataType::Utf8, false)]);
        let rows: Vec<Vec<Option<ScalarValue>>> = (0..MAX_PROFILE_SAMPLE_ROWS + 50)
            .map(|i| vec![Some(ScalarValue::Utf8(format!("k{}", i % 3)))])
            .collect();
        let profile = FirstBatchProfile::from_scalar_rows(&schema, &rows);
        assert_eq!(profile.sample_rows, MAX_PROFILE_SAMPLE_ROWS);
        let tag = profile.column("tag").unwrap();
        assert_eq!(tag.distinct_count_sample, 3);
        assert!(tag.dictionary_candidate);
    }

    #[test]
    fn parquet_metadata_profile_handles_plain_and_dictionary_utf8_schemas() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("landing_link", DataType::Utf8, true),
            Field::new("observed_at", DataType::Int64, false),
            Field::new("short_code", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("https://docs.rs/vortex"),
                    Some("https://docs.rs/arrow"),
                    Some("https://docs.rs/vortex"),
                ])),
                Arc::new(Int64Array::from(vec![
                    1_700_000_040,
                    1_700_000_100,
                    1_700_000_160,
                ])),
                Arc::new(StringArray::from(vec!["aa", "bb", "cc"])),
            ],
        )
        .expect("parquet batch");
        let mut bytes = Vec::new();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_dictionary_enabled(true)
            .build();
        {
            let mut writer =
                ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), Some(props)).expect("writer");
            writer.write(&batch).expect("write");
            writer.close().expect("close");
        }
        let reader_builder =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).expect("reader");
        let meta = reader_builder.metadata();

        let plain_profile = FirstBatchProfile::from_parquet_metadata(&schema, Some(meta));
        let landing = plain_profile.column("landing_link").expect("landing_link");
        assert!(landing.looks_like_url);
        assert!(landing.has_varied_or_long_utf8);
        assert!(landing.parquet_dictionary_encoded);
        assert!(
            plain_profile
                .column("observed_at")
                .unwrap()
                .looks_like_epoch_seconds
        );
        assert!(!plain_profile.column("short_code").unwrap().looks_like_url);

        let dict_schema = Schema::new(vec![
            Field::new(
                "landing_link",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("observed_at", DataType::Int64, false),
            Field::new("short_code", DataType::Utf8, false),
        ]);
        let dict_profile = FirstBatchProfile::from_parquet_metadata(&dict_schema, Some(meta));
        let landing_dict = dict_profile.column("landing_link").expect("landing_dict");
        assert!(landing_dict.looks_like_url);
        assert!(landing_dict.has_varied_or_long_utf8);
        assert!(landing_dict.parquet_dictionary_encoded);
    }
}
