//! Shared definitions of the admitted native scalar function family.
//! SQL intake, native type/null binding, kernel selection and discovery use
//! this table. It describes existing providers; it is not an evaluator.

use super::NullBehavior;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScalarTypeRule {
    StableBucket,
    NumericLog1p,
    Utf8Tokens,
    ListLength,
    NumericAbs,
    NumericRound,
    FloatClassify,
    DecimalOutput,
    VectorDimension,
    TensorShape,
    VectorValues,
    VectorElement,
    VectorSlice,
    VectorReduction,
    VectorNormalize,
    VectorQuantizeInt8,
    VectorDequantizeInt8,
    Spatial,
    VariantGet,
    VariantIsNull,
    Utf8,
    Utf8Offsets,
    Utf8Length,
    Utf8Predicate,
    ByteLength,
    BinaryDecode,
    EpochMinute,
    EpochTruncate,
    DateField,
    TimestampField,
    DateOffset,
    TimestampOffset,
    DateDifference,
    TimestampDifference,
    Temporal,
    JsonText,
    TimestampParse,
    Coalesce,
    NullIf,
    Conditional,
    PrimitiveRefererCase,
    PrimitiveHaving,
}

impl ScalarTypeRule {
    #[must_use]
    pub const fn contract(self) -> &'static str {
        match self {
            Self::StableBucket => {
                "flat native key, positive Int64 literal count, UTF8 literal seed -> Int64"
            }
            Self::NumericLog1p => {
                "integer in the exact Float64 domain or floating point -> Float64"
            }
            Self::Utf8Tokens => "UTF8 -> list of non-null UTF8 runs",
            Self::ListLength => "list or fixed-size list -> UInt64",
            Self::NumericAbs => {
                "numeric -> checked promoted numeric; decimal precision/scale retained"
            }
            Self::NumericRound => "numeric -> checked promoted numeric; decimal scale becomes zero",
            Self::FloatClassify => {
                "F16/F32/F64 -> Boolean classification of original valid bits; NULL propagates under either float policy"
            }
            Self::DecimalOutput => {
                "decimal or integer operands and literal precision/scale/rounding -> Decimal128; one exact-ratio rounding step and checked final precision"
            }
            Self::VectorDimension => {
                "F16/F32/F64 List/FixedSizeList, embedding, sparse or quantized vector -> UInt64 dimension; no implicit flattening, densification or dequantization"
            }
            Self::TensorShape => {
                "fixed/variable tensor and optional literal logical/physical layout -> FixedSizeList<UInt64, rank>; shape validation without component observation"
            }
            Self::VectorValues => {
                "F16/F32/F64 List/FixedSizeList or embedding -> original native list storage, explicitly removing embedding metadata"
            }
            Self::VectorElement => {
                "F16/F32/F64 dense vector and integer index -> nullable original component; zero-based and negative indexing, bit-preserving carriage"
            }
            Self::VectorSlice => {
                "F16/F32/F64 dense vector and integer start/optional end -> original-width List; clamped negative bounds, inclusive start/exclusive end, bit-preserving carriage"
            }
            Self::VectorReduction => {
                "F16/F32/F64 dense vectors -> Float64; exact dot/norm/L2 rounding, bounded-error cosine, explicit embedding-space compatibility, component NULL propagation"
            }
            Self::VectorNormalize => {
                "F16/F32/F64 dense vector -> same list kind/width with nonnull Float64 components and nullable parent; bounded-error normalization without embedding metadata"
            }
            Self::VectorQuantizeInt8 => {
                "Dense floating list -> nullable quantized_vector with per-vector Int8 codes, Float32 scale and Int8 zero point"
            }
            Self::VectorDequantizeInt8 => {
                "Per-vector affine Int8 codes and Float32 scale -> nullable list of nonnull Float64 components"
            }
            Self::Spatial => {
                "2D GeoArrow Point/LineString/Polygon on native coordinates; explicit planar/CRS admission, null/empty distinction and exact predicate decisions"
            }
            Self::VariantGet => {
                "Variant and literal path -> nullable Variant; TRY_VARIANT_GET additionally requires a literal admitted target type and returns NULL on failed conversion"
            }
            Self::VariantIsNull => {
                "Variant -> nonnull Boolean; true only for a present Variant null, false for SQL NULL"
            }
            Self::Utf8 => "UTF8 arguments -> UTF8",
            Self::Utf8Offsets => "UTF8, integer offsets/lengths -> UTF8; Unicode code points",
            Self::Utf8Length => "UTF8 -> Int64 Unicode code-point count",
            Self::Utf8Predicate => "UTF8 arguments -> Boolean",
            Self::ByteLength => "UTF8 or binary -> Int64 byte count",
            Self::BinaryDecode => "UTF8 -> binary; malformed encoded input is an error",
            Self::EpochMinute => "integer epoch seconds or timestamp text -> integer minute",
            Self::EpochTruncate => {
                "integer epoch seconds or timestamp text -> minute-truncated value of that family"
            }
            Self::DateField | Self::DateDifference => {
                "Date32 (or explicitly parsed ISO text) -> Int64"
            }
            Self::TimestampField | Self::TimestampDifference => {
                "naive TimestampMicros (or explicitly parsed ISO text) -> Int64"
            }
            Self::DateOffset => "Date32 and integer days -> Date32 with checked overflow",
            Self::TimestampOffset => {
                "naive TimestampMicros and integer seconds -> TimestampMicros with checked overflow"
            }
            Self::Temporal => {
                "typed temporal operands and literal calendar policies -> exact metadata-preserving result; pinned timezone rules, checked precision and overflow"
            }
            Self::JsonText => {
                "UTF8 JSON and literal path -> nullable UTF8 JSON text, preserving string quotes and JSON null; missing path -> SQL null"
            }
            Self::TimestampParse => "UTF8 and literal format -> naive TimestampMicros",
            Self::Coalesce => "compatible selected operands -> shared native common type",
            Self::NullIf => "comparable selected operands -> first operand type",
            Self::Conditional => {
                "Boolean condition and compatible branches -> shared native common branch type"
            }
            Self::PrimitiveRefererCase => {
                "UTF8, integer, integer -> UTF8; preserve the declared primitive CASE contract"
            }
            Self::PrimitiveHaving => {
                "scalar, literal comparison, literal value -> Boolean; preserve primitive HAVING value ordering"
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScalarNullRule {
    Propagate,
    AlwaysNullable,
    AllNullable,
    Branches,
    RequiredControlValues,
    OrderedNull,
    NullIsKey,
    NullIsFalse,
}

impl ScalarNullRule {
    #[must_use]
    pub const fn contract(self) -> &'static str {
        match self {
            Self::Propagate => "null input produces null; nullable if any input is nullable",
            Self::AlwaysNullable => "may produce null even with non-null inputs",
            Self::AllNullable => "first non-null value; nullable only if all inputs are nullable",
            Self::Branches => {
                "TRUE selects first branch; FALSE/NULL selects second; branch nullability"
            }
            Self::RequiredControlValues => {
                "NULL controls or a selected NULL text value are errors; successful results are nonnull"
            }
            Self::OrderedNull => "NULL sorts below nonnull values; the result is nonnull",
            Self::NullIsKey => "NULL is one reproducible key and returns a non-null bucket",
            Self::NullIsFalse => "SQL NULL produces false; the result is nonnull",
        }
    }
    #[must_use]
    pub const fn behavior(self) -> NullBehavior {
        match self {
            Self::Propagate => NullBehavior::NullPropagating,
            _ => NullBehavior::NullAware,
        }
    }
}

#[derive(Debug)]
pub struct ScalarDefinition {
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    pub min_args: usize,
    pub max_args: usize,
    pub type_rule: ScalarTypeRule,
    pub null_rule: ScalarNullRule,
    pub family: &'static str,
    pub reference_supported: bool,
    pub summary: &'static str,
}

impl ScalarDefinition {
    #[must_use]
    pub fn accepts_arity(&self, count: usize) -> bool {
        (self.min_args..=self.max_args).contains(&count)
    }

    /// Return the same canonical requirement at binding and evaluation.
    /// Successful calls do not construct diagnostic text.
    #[must_use]
    pub fn arity_error(&self, count: usize) -> Option<String> {
        if self.accepts_arity(count) {
            return None;
        }
        let name = self.name;
        Some(match (self.min_args, self.max_args) {
            (0, 0) => format!("function '{name}' takes no arguments, got {count}"),
            (1, 1) => format!("function '{name}' requires 1 argument, got {count}"),
            (min, max) if min == max => {
                format!("function '{name}' requires {min} arguments, got {count}")
            }
            (min, max) => {
                format!("function '{name}' requires {min} through {max} arguments, got {count}")
            }
        })
    }
}

macro_rules! definitions {
    ($visibility:vis $catalog:ident, $(($name:literal, [$($alias:literal),*], $min:literal, $max:literal, $types:ident, $nulls:ident, $family:literal, $reference:literal, $summary:literal)),* $(,)?) => {
        $visibility const $catalog: &[ScalarDefinition] = &[$(ScalarDefinition {
            name: $name, aliases: &[$($alias),*], min_args: $min, max_args: $max,
            type_rule: ScalarTypeRule::$types, null_rule: ScalarNullRule::$nulls,
            family: $family, reference_supported: $reference, summary: $summary,
        }),*];
    };
}

definitions!(
    PRIMITIVE_SCALARS,
    (
        "primitive_aggregate_having",
        [],
        3,
        3,
        PrimitiveHaving,
        OrderedNull,
        "primitive_aggregate_having",
        false,
        "Apply the existing primitive aggregate HAVING comparison, including NULL and mixed value-family ordering."
    ),
    (
        "case_search_adv_zero_referer_else_empty",
        [],
        3,
        3,
        PrimitiveRefererCase,
        RequiredControlValues,
        "primitive_conditional_projection",
        false,
        "Preserve the native primitive CASE: return referer when both integer controls are zero, otherwise empty text; required NULL values are errors."
    ),
);

definitions!(
    pub SCALARS,
    (
        "list_length",
        [],
        1,
        1,
        ListLength,
        Propagate,
        "list",
        false,
        "Return the number of elements, counting null elements and preserving a null parent."
    ),
    (
        "log1p",
        [],
        1,
        1,
        NumericLog1p,
        Propagate,
        "numeric",
        false,
        "Return the natural logarithm of one plus the input under the session float policy."
    ),
    (
        "alnum_tokens",
        [],
        1,
        1,
        Utf8Tokens,
        Propagate,
        "string_transform",
        false,
        "Split text into maximal ASCII letter or digit runs, preserving case, order and repetitions."
    ),
    (
        "stable_bucket",
        [],
        3,
        3,
        StableBucket,
        NullIsKey,
        "partition",
        false,
        "Map a typed group key and seed to a reproducible bucket from zero through count minus one. Use only for partitioning."
    ),
    ("st_point", [], 2, 2, Spatial, Propagate, "spatial", false,
        "Construct a 2D Point from exactly representable numeric x/y coordinates; two NaNs encode empty and other nonfinite coordinates fail."),
    ("st_emptypoint", [], 0, 0, Spatial, Propagate, "spatial", false,
        "Construct a nonnull empty 2D Point with unknown CRS and planar interpretation."),
    ("st_x", [], 1, 1, Spatial, AlwaysNullable, "spatial", false,
        "Read a Point x coordinate; null or empty Points return NULL."),
    ("st_y", [], 1, 1, Spatial, AlwaysNullable, "spatial", false,
        "Read a Point y coordinate; null or empty Points return NULL."),
    ("st_isempty", [], 1, 1, Spatial, Propagate, "spatial", false,
        "Distinguish an empty geometry from SQL NULL."),
    ("st_npoints", [], 1, 1, Spatial, Propagate, "spatial", false,
        "Count stored 2D vertices, including polygon ring closing vertices; empty geometries have zero vertices."),
    ("st_xmin", [], 1, 1, Spatial, AlwaysNullable, "spatial", false,
        "Return the minimum planar x coordinate; null or empty geometries return NULL."),
    ("st_ymin", [], 1, 1, Spatial, AlwaysNullable, "spatial", false,
        "Return the minimum planar y coordinate; null or empty geometries return NULL."),
    ("st_xmax", [], 1, 1, Spatial, AlwaysNullable, "spatial", false,
        "Return the maximum planar x coordinate; null or empty geometries return NULL."),
    ("st_ymax", [], 1, 1, Spatial, AlwaysNullable, "spatial", false,
        "Return the maximum planar y coordinate; null or empty geometries return NULL."),
    ("st_distance", [], 2, 2, Spatial, AlwaysNullable, "spatial", false,
        "Round exact Cartesian Point-to-Point distance once; matching coordinate metadata required, null/empty return NULL."),
    ("st_dwithin", [], 3, 3, Spatial, Propagate, "spatial", false,
        "Compare exact squared Point distance to a finite nonnegative radius; empty is false and SQL NULL propagates."),
    ("st_length", [], 1, 1, Spatial, Propagate, "spatial", false,
        "Sum rounded Cartesian LineString segment distances with an exact accumulator; empty is zero."),
    ("st_contains", [], 2, 2, Spatial, Propagate, "spatial", false,
        "Test a planar Polygon against a Point after simple-ring/disjoint-hole validation; boundaries and empty geometries are false."),
    ("st_covers", [], 2, 2, Spatial, Propagate, "spatial", false,
        "Test a planar Polygon against a Point including its boundary; simple-ring/disjoint-hole validation and matching metadata are required."),
    (
        "variant_get",
        [],
        2,
        2,
        VariantGet,
        AlwaysNullable,
        "variant_path",
        false,
        "Extract a native Variant field or zero-based index path; missing paths produce SQL NULL and present Variant null remains distinct."
    ),
    (
        "try_variant_get",
        [],
        3,
        3,
        VariantGet,
        AlwaysNullable,
        "variant_path",
        false,
        "Extract a native Variant path as a literal target type; missing paths and failed conversions produce SQL NULL."
    ),
    (
        "is_variant_null",
        [],
        1,
        1,
        VariantIsNull,
        NullIsFalse,
        "variant_null",
        false,
        "Test for a present Variant null; SQL NULL and other values produce false."
    ),
    (
        "is_nan",
        [],
        1,
        1,
        FloatClassify,
        Propagate,
        "float_classification",
        true,
        "Whether a floating value is NaN; distinct from NULL."
    ),
    (
        "is_infinite",
        [],
        1,
        1,
        FloatClassify,
        Propagate,
        "float_classification",
        true,
        "Whether a floating value is positive or negative infinity."
    ),
    (
        "is_finite",
        [],
        1,
        1,
        FloatClassify,
        Propagate,
        "float_classification",
        true,
        "Whether a floating value is finite, including signed zeros and subnormals."
    ),
    (
        "signbit",
        [],
        1,
        1,
        FloatClassify,
        Propagate,
        "float_classification",
        true,
        "Whether the original floating sign bit is set, including zero and NaN."
    ),
    (
        "decimal_rescale",
        [],
        4,
        4,
        DecimalOutput,
        Propagate,
        "decimal_output",
        true,
        "Rescale an exact decimal or integer to an explicit decimal output domain."
    ),
    (
        "decimal_add",
        [],
        5,
        5,
        DecimalOutput,
        Propagate,
        "decimal_output",
        true,
        "Add exact decimal or integer operands and round once to the explicit output domain."
    ),
    (
        "decimal_subtract",
        [],
        5,
        5,
        DecimalOutput,
        Propagate,
        "decimal_output",
        true,
        "Subtract exact decimal or integer operands and round once to the explicit output domain."
    ),
    (
        "decimal_multiply",
        [],
        5,
        5,
        DecimalOutput,
        Propagate,
        "decimal_output",
        true,
        "Multiply exact decimal or integer operands and round once to the explicit output domain."
    ),
    (
        "decimal_divide",
        [],
        5,
        5,
        DecimalOutput,
        Propagate,
        "decimal_output",
        true,
        "Divide exact decimal or integer operands and round once to the explicit output domain."
    ),
    (
        "vector_dimension",
        [],
        1,
        1,
        VectorDimension,
        Propagate,
        "vector",
        false,
        "Read the declared or selected vector dimension without reconstructing sparse or quantized values."
    ),
    (
        "tensor_shape",
        [],
        1,
        2,
        TensorShape,
        Propagate,
        "tensor",
        false,
        "Return logical tensor dimensions by default, or physical dimensions with a literal layout control."
    ),
    (
        "vector_values",
        [],
        1,
        1,
        VectorValues,
        Propagate,
        "vector",
        false,
        "Expose dense list storage while explicitly removing embedding identity."
    ),
    (
        "vector_element",
        [],
        2,
        2,
        VectorElement,
        AlwaysNullable,
        "vector",
        false,
        "Select an original-width component; null or out-of-range indices return NULL."
    ),
    (
        "vector_slice",
        [],
        2,
        3,
        VectorSlice,
        Propagate,
        "vector",
        false,
        "Select a clamped component interval into a plain List, preserving bits and component nulls."
    ),
    (
        "vector_dot",
        [],
        2,
        2,
        VectorReduction,
        AlwaysNullable,
        "vector",
        false,
        "Sum exact finite component products and round once to nearest-even Float64."
    ),
    (
        "vector_l2_distance",
        [],
        2,
        2,
        VectorReduction,
        AlwaysNullable,
        "vector",
        false,
        "Round the exact Euclidean distance once to nearest-even Float64."
    ),
    (
        "vector_cosine_similarity",
        [],
        2,
        2,
        VectorReduction,
        AlwaysNullable,
        "vector",
        false,
        "Compute cosine from exact reductions with a 5u relative plus half-min-subnormal absolute error bound; zero norms return NULL."
    ),
    (
        "vector_norm",
        [],
        1,
        1,
        VectorReduction,
        AlwaysNullable,
        "vector",
        false,
        "Round the exact Euclidean norm once to nearest-even Float64."
    ),
    (
        "vector_normalize",
        [],
        1,
        1,
        VectorNormalize,
        AlwaysNullable,
        "vector",
        false,
        "Normalize with a 3u relative plus half-min-subnormal absolute component error bound; zero norms return NULL."
    ),
    (
        "vector_quantize_int8",
        [],
        1,
        1,
        VectorQuantizeInt8,
        AlwaysNullable,
        "vector",
        false,
        "Encode a derived per-vector affine value using a range that includes zero. A missing component makes the vector null."
    ),
    (
        "vector_dequantize_int8",
        [],
        1,
        1,
        VectorDequantizeInt8,
        AlwaysNullable,
        "vector",
        false,
        "Reconstruct (code - zero_point) * scale in Float64. A missing code makes the vector null."
    ),
    (
        "temporal_extract",
        [],
        2,
        2,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Extract a literal calendar field from a typed date, time or timestamp."
    ),
    (
        "temporal_trunc",
        [],
        2,
        3,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Truncate a typed date, time or timestamp to a literal calendar boundary."
    ),
    (
        "temporal_bucket",
        [],
        3,
        6,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Label an anchored half-open temporal bucket with exact elapsed or explicit calendar spacing."
    ),
    (
        "calendar_add_days",
        [],
        2,
        3,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Add local calendar days with an explicit optional gap/fold policy."
    ),
    (
        "calendar_add_months",
        [],
        2,
        4,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Add calendar months with explicit optional month-end and gap/fold policies."
    ),
    (
        "temporal_add_duration",
        [],
        2,
        2,
        Temporal,
        Propagate,
        "temporal_arithmetic",
        false,
        "Add a typed fixed duration exactly, retaining the left operand's unit."
    ),
    (
        "temporal_sub_duration",
        [],
        2,
        2,
        Temporal,
        Propagate,
        "temporal_arithmetic",
        false,
        "Subtract a typed fixed duration exactly, retaining the left operand's unit."
    ),
    (
        "timestamp_difference",
        [],
        2,
        2,
        Temporal,
        Propagate,
        "temporal_arithmetic",
        false,
        "Subtract timestamps with identical metadata to produce a typed duration."
    ),
    (
        "timestamp_assign_timezone",
        [],
        2,
        3,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Resolve naive civil ticks in a declared timezone, rejecting ambiguity by default."
    ),
    (
        "timestamp_convert_timezone",
        [],
        2,
        2,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Change an instant's presentation timezone without changing its ticks."
    ),
    (
        "timestamp_remove_timezone",
        [],
        1,
        1,
        Temporal,
        Propagate,
        "temporal_calendar",
        false,
        "Remove a timezone while preserving the instant's local civil fields."
    ),
    (
        "abs",
        ["numeric_abs"],
        1,
        1,
        NumericAbs,
        Propagate,
        "numeric_abs",
        true,
        "Checked absolute value."
    ),
    (
        "floor",
        ["numeric_floor"],
        1,
        1,
        NumericRound,
        Propagate,
        "numeric_rounding",
        true,
        "Round toward negative infinity."
    ),
    (
        "ceil",
        ["ceiling", "numeric_ceil"],
        1,
        1,
        NumericRound,
        Propagate,
        "numeric_rounding",
        true,
        "Round toward positive infinity."
    ),
    (
        "round",
        ["numeric_round"],
        1,
        1,
        NumericRound,
        Propagate,
        "numeric_rounding",
        true,
        "Round to an integer; halfway values away from zero."
    ),
    (
        "lower",
        ["utf8_lower"],
        1,
        1,
        Utf8,
        Propagate,
        "string_transform",
        true,
        "Unicode lowercase."
    ),
    (
        "upper",
        ["utf8_upper"],
        1,
        1,
        Utf8,
        Propagate,
        "string_transform",
        true,
        "Unicode uppercase."
    ),
    (
        "trim",
        ["utf8_trim"],
        1,
        1,
        Utf8,
        Propagate,
        "string_transform",
        true,
        "Trim Unicode whitespace."
    ),
    (
        "length",
        ["utf8_length"],
        1,
        1,
        Utf8Length,
        Propagate,
        "string_length",
        true,
        "Count Unicode code points."
    ),
    (
        "starts_with",
        ["utf8_starts_with"],
        2,
        2,
        Utf8Predicate,
        Propagate,
        "string_predicate",
        true,
        "Exact UTF8 prefix comparison."
    ),
    (
        "ends_with",
        ["utf8_ends_with"],
        2,
        2,
        Utf8Predicate,
        Propagate,
        "string_predicate",
        true,
        "Exact UTF8 suffix comparison."
    ),
    (
        "contains",
        ["utf8_contains"],
        2,
        2,
        Utf8Predicate,
        Propagate,
        "string_predicate",
        true,
        "Exact UTF8 substring comparison."
    ),
    (
        "regex_match",
        ["utf8_regex_match", "rlike", "regexp", "regexp_like"],
        2,
        2,
        Utf8Predicate,
        Propagate,
        "string_predicate",
        true,
        "Match a bounded literal Rust-regex pattern."
    ),
    (
        "concat",
        ["utf8_concat"],
        2,
        128,
        Utf8,
        Propagate,
        "string_function",
        true,
        "Concatenate UTF8 values; null propagates."
    ),
    (
        "substr",
        ["substring", "utf8_substr", "utf8_substring"],
        3,
        3,
        Utf8Offsets,
        Propagate,
        "string_function",
        true,
        "Substring with native SQL start/length semantics."
    ),
    (
        "left",
        ["utf8_left"],
        2,
        2,
        Utf8Offsets,
        Propagate,
        "string_function",
        true,
        "Take a UTF8 prefix by code-point length."
    ),
    (
        "right",
        ["utf8_right"],
        2,
        2,
        Utf8Offsets,
        Propagate,
        "string_function",
        true,
        "Take a UTF8 suffix by code-point length."
    ),
    (
        "replace",
        ["utf8_replace"],
        3,
        3,
        Utf8,
        Propagate,
        "string_function",
        true,
        "Replace exact substrings."
    ),
    (
        "byte_length",
        ["binary_byte_length", "octet_length"],
        1,
        1,
        ByteLength,
        Propagate,
        "binary_byte_length",
        true,
        "Count UTF8/binary bytes."
    ),
    (
        "unhex",
        ["binary_unhex"],
        1,
        1,
        BinaryDecode,
        Propagate,
        "binary_function",
        true,
        "Decode hexadecimal text."
    ),
    (
        "from_base64",
        ["binary_from_base64"],
        1,
        1,
        BinaryDecode,
        Propagate,
        "binary_function",
        true,
        "Decode Base64 text."
    ),
    (
        "url_domain",
        [],
        1,
        1,
        Utf8,
        Propagate,
        "function",
        false,
        "Extract a URL domain using the admitted native contract."
    ),
    (
        "regex_domain",
        ["regex_replace_domain"],
        1,
        1,
        Utf8,
        Propagate,
        "function",
        false,
        "Apply the fixed HTTP(S) domain capture."
    ),
    (
        "regexp_replace",
        ["regex_replace"],
        3,
        3,
        Utf8,
        Propagate,
        "function",
        false,
        "Only the fixed HTTP(S) domain pattern and capture are admitted."
    ),
    (
        "extract_minute",
        ["minute"],
        1,
        1,
        EpochMinute,
        Propagate,
        "function",
        false,
        "Extract minute from epoch seconds or timestamp text."
    ),
    (
        "date_trunc_minute",
        ["truncate_minute"],
        1,
        1,
        EpochTruncate,
        Propagate,
        "function",
        false,
        "Truncate epoch seconds or timestamp text to a minute."
    ),
    (
        "date_year",
        ["year"],
        1,
        1,
        DateField,
        Propagate,
        "date_extract",
        true,
        "Extract Date32 calendar year."
    ),
    (
        "date_month",
        ["month"],
        1,
        1,
        DateField,
        Propagate,
        "date_extract",
        true,
        "Extract Date32 calendar month."
    ),
    (
        "date_day",
        ["day"],
        1,
        1,
        DateField,
        Propagate,
        "date_extract",
        true,
        "Extract Date32 day of month."
    ),
    (
        "timestamp_year",
        [],
        1,
        1,
        TimestampField,
        Propagate,
        "timestamp_extract",
        true,
        "Extract naive microsecond timestamp year."
    ),
    (
        "timestamp_month",
        [],
        1,
        1,
        TimestampField,
        Propagate,
        "timestamp_extract",
        true,
        "Extract naive microsecond timestamp month."
    ),
    (
        "timestamp_day",
        [],
        1,
        1,
        TimestampField,
        Propagate,
        "timestamp_extract",
        true,
        "Extract naive microsecond timestamp day."
    ),
    (
        "timestamp_hour",
        [],
        1,
        1,
        TimestampField,
        Propagate,
        "timestamp_extract",
        true,
        "Extract naive microsecond timestamp hour."
    ),
    (
        "timestamp_minute",
        [],
        1,
        1,
        TimestampField,
        Propagate,
        "timestamp_extract",
        true,
        "Extract naive microsecond timestamp minute."
    ),
    (
        "timestamp_second",
        [],
        1,
        1,
        TimestampField,
        Propagate,
        "timestamp_extract",
        true,
        "Extract naive microsecond timestamp second."
    ),
    (
        "date_add_days",
        [],
        2,
        2,
        DateOffset,
        Propagate,
        "date_arithmetic",
        true,
        "Add whole days with checked overflow."
    ),
    (
        "date_sub_days",
        [],
        2,
        2,
        DateOffset,
        Propagate,
        "date_arithmetic",
        true,
        "Subtract whole days with checked overflow."
    ),
    (
        "timestamp_add_seconds",
        [],
        2,
        2,
        TimestampOffset,
        Propagate,
        "timestamp_arithmetic",
        true,
        "Add seconds while preserving timestamp microseconds."
    ),
    (
        "timestamp_sub_seconds",
        [],
        2,
        2,
        TimestampOffset,
        Propagate,
        "timestamp_arithmetic",
        true,
        "Subtract seconds while preserving timestamp microseconds."
    ),
    (
        "date_diff_days",
        [],
        2,
        2,
        DateDifference,
        Propagate,
        "temporal_difference",
        true,
        "Subtract Date32 values in days."
    ),
    (
        "timestamp_diff_seconds",
        [],
        2,
        2,
        TimestampDifference,
        Propagate,
        "temporal_difference",
        true,
        "Subtract timestamps and truncate whole seconds toward zero."
    ),
    (
        "coalesce",
        [],
        1,
        128,
        Coalesce,
        AllNullable,
        "null_coalesce",
        true,
        "Select the first non-null compatible value."
    ),
    (
        "nullif",
        [],
        2,
        2,
        NullIf,
        AlwaysNullable,
        "nullif_projection",
        true,
        "Return null when comparable values are equal."
    ),
    (
        "case_when",
        [],
        3,
        3,
        Conditional,
        Branches,
        "conditional_projection",
        true,
        "Select a compatible branch with SQL three-valued condition semantics."
    ),
    (
        "json_extract",
        [],
        2,
        2,
        JsonText,
        AlwaysNullable,
        "function",
        false,
        "Extract an admitted JSON scalar path; absent paths yield SQL null."
    ),
    (
        "strptime",
        [],
        2,
        2,
        TimestampParse,
        Propagate,
        "function",
        false,
        "Parse an admitted literal timestamp format; malformed values fail."
    ),
    (
        "try_strptime",
        [],
        2,
        2,
        TimestampParse,
        AlwaysNullable,
        "function",
        false,
        "Parse an admitted literal timestamp format; malformed values yield null."
    ),
);

#[must_use]
pub fn scalar(name: &str) -> Option<&'static ScalarDefinition> {
    let name = name.trim();
    SCALARS.iter().find(|definition| {
        definition.name.eq_ignore_ascii_case(name)
            || definition
                .aliases
                .iter()
                .any(|alias| alias.eq_ignore_ascii_case(name))
    })
}

/// Compatibility kernels used while lowering existing primitive declarations.
/// These are separate from the public SQL/DataFrame function catalog.
#[doc(hidden)]
#[must_use]
pub fn primitive_scalar(name: &str) -> Option<&'static ScalarDefinition> {
    PRIMITIVE_SCALARS
        .iter()
        .find(|definition| definition.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scalar_arity_explains_exact_and_ranged_requirements() {
        for (name, count, message) in [
            (
                "st_emptypoint",
                1,
                "function 'st_emptypoint' takes no arguments, got 1",
            ),
            ("lower", 2, "function 'lower' requires 1 argument, got 2"),
            (
                "date_diff_days",
                1,
                "function 'date_diff_days' requires 2 arguments, got 1",
            ),
            (
                "utf8_concat",
                129,
                "function 'concat' requires 2 through 128 arguments, got 129",
            ),
        ] {
            let definition = scalar(name).unwrap();
            assert_eq!(definition.arity_error(count).as_deref(), Some(message));
            assert!(definition.arity_error(definition.min_args).is_none());
            assert!(definition.arity_error(definition.max_args).is_none());
        }
    }

    #[test]
    fn definitions_have_unique_names_bounded_arities_and_stable_aliases() {
        let mut names = std::collections::BTreeSet::new();
        for definition in SCALARS {
            assert!(definition.min_args <= definition.max_args && definition.max_args <= 128);
            for name in std::iter::once(&definition.name).chain(definition.aliases) {
                assert!(
                    names.insert(name.to_ascii_lowercase()),
                    "duplicate function alias {name}"
                );
                assert_eq!(
                    scalar(&name.to_ascii_uppercase()).unwrap().name,
                    definition.name
                );
            }
        }
        assert!(scalar("external_evaluator").is_none());
        let empty_point = scalar("st_emptypoint").unwrap();
        assert_eq!((empty_point.min_args, empty_point.max_args), (0, 0));
    }

    #[test]
    fn primitive_compatibility_kernels_do_not_expand_public_function_discovery() {
        for name in [
            "primitive_aggregate_having",
            "case_search_adv_zero_referer_else_empty",
        ] {
            let definition = primitive_scalar(name).unwrap();
            assert_eq!(definition.min_args, 3);
            assert_eq!(definition.max_args, 3);
            assert!(!definition.reference_supported);
            assert!(scalar(name).is_none());
        }
        assert!(primitive_scalar("external_evaluator").is_none());
    }
}
