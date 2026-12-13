//! Public operation names and their admitted native primitive families.
//! Keep spellings for diagnostics and reports separate from binding.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PublicVortexPrimitive {
    Count,
    CountWhere,
    Filter,
    Project,
    FilterProject,
    Distinct,
    DropDuplicates,
    DuplicateMask,
    Tail,
    Sample,
    ExpressionProject,
    Melt,
    Explode,
    Pivot,
    RollingWindow,
    Aggregate,
    SortRows,
}

impl PublicVortexPrimitive {
    pub(super) fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "count" | "count_all" => Some(Self::Count),
            "count_where" | "count-where" | "filter_count" | "filtered_count" => {
                Some(Self::CountWhere)
            }
            "filter" | "filter_predicate" => Some(Self::Filter),
            "project" | "project_columns" => Some(Self::Project),
            "filter_project" | "filter-project" | "filter_and_project" => Some(Self::FilterProject),
            "distinct" | "distinct_rows" | "unique" => Some(Self::Distinct),
            "drop_duplicates"
            | "drop-duplicates"
            | "drop_duplicate_rows"
            | "drop-duplicate-rows"
            | "deduplicate"
            | "dedup" => Some(Self::DropDuplicates),
            "duplicate_mask" | "duplicate-mask" | "duplicate_mask_rows" | "duplicated" => {
                Some(Self::DuplicateMask)
            }
            "tail" | "tail_rows" | "source_order_tail" => Some(Self::Tail),
            "sample" | "sample_rows" | "deterministic_sample" => Some(Self::Sample),
            "expression_project"
            | "expression-project"
            | "expression_project_rows"
            | "mask"
            | "replace" => Some(Self::ExpressionProject),
            "melt" | "melt_rows" | "melt-rows" | "unpivot" => Some(Self::Melt),
            "explode" | "explode_rows" | "explode-rows" | "list_explode" | "list-explode" => {
                Some(Self::Explode)
            }
            "pivot" | "pivot_rows" | "pivot-rows" | "pivot_table" | "pivot-table" => {
                Some(Self::Pivot)
            }
            "rolling" | "rolling_window" | "rolling-window" | "rolling_rows" | "rolling-rows"
            | "rolling_sum" | "rolling-sum" | "rolling_mean" | "rolling-mean" | "rolling_count"
            | "rolling-count" => Some(Self::RollingWindow),
            "aggregate" | "aggregation" | "simple_aggregate" | "simple-aggregate"
            | "scalar_aggregate" | "scalar-aggregate" => Some(Self::Aggregate),
            "sort" | "sort_rows" | "sort-rows" | "order_by" | "order-rows" | "order_rows" => {
                Some(Self::SortRows)
            }
            _ => None,
        }
    }

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::CountWhere => "count_where",
            Self::Filter => "filter",
            Self::Project => "project",
            Self::FilterProject => "filter_project",
            Self::Distinct => "distinct",
            Self::DropDuplicates => "drop_duplicates",
            Self::DuplicateMask => "duplicate_mask",
            Self::Tail => "tail",
            Self::Sample => "sample",
            Self::ExpressionProject => "expression_project",
            Self::Melt => "melt",
            Self::Explode => "explode",
            Self::Pivot => "pivot",
            Self::RollingWindow => "rolling_window",
            Self::Aggregate => "aggregate",
            Self::SortRows => "sort_rows",
        }
    }

    pub(super) const fn route_id(self) -> &'static str {
        match self {
            Self::Count => "native_vortex_count_all",
            Self::CountWhere => "native_vortex_count_where",
            Self::Filter => "native_vortex_filter",
            Self::Project => "native_vortex_project",
            Self::FilterProject => "native_vortex_filter_project",
            Self::Distinct => "native_vortex_distinct",
            Self::DropDuplicates => "native_vortex_drop_duplicates",
            Self::DuplicateMask => "native_vortex_duplicate_mask",
            Self::Tail => "native_vortex_tail",
            Self::Sample => "native_vortex_sample",
            Self::ExpressionProject => "native_vortex_expression_project",
            Self::Melt => "native_vortex_melt",
            Self::Explode => "native_vortex_explode",
            Self::Pivot => "native_vortex_pivot",
            Self::RollingWindow => "native_vortex_rolling_window",
            Self::Aggregate => "native_vortex_aggregate",
            Self::SortRows => "native_vortex_sort_rows",
        }
    }

    pub(super) const fn resolved_internal_command(self) -> &'static str {
        match self {
            Self::CountWhere => "vortex-count-where",
            Self::Filter => "vortex-filter",
            Self::Project => "vortex-project",
            Self::FilterProject => "vortex-filter-project",
            Self::Count
            | Self::Distinct
            | Self::DropDuplicates
            | Self::DuplicateMask
            | Self::Tail
            | Self::Sample
            | Self::ExpressionProject
            | Self::Melt
            | Self::Explode
            | Self::Pivot
            | Self::RollingWindow
            | Self::Aggregate
            | Self::SortRows => "vortex-run",
        }
    }

    pub(super) const fn requires_predicate(self) -> bool {
        matches!(self, Self::CountWhere | Self::Filter | Self::FilterProject)
    }

    pub(super) const fn requires_columns(self) -> bool {
        matches!(
            self,
            Self::Project | Self::FilterProject | Self::DuplicateMask | Self::Explode
        )
    }

    pub(super) const fn allows_source_order_limit(self) -> bool {
        matches!(
            self,
            Self::Filter
                | Self::Project
                | Self::FilterProject
                | Self::Distinct
                | Self::DropDuplicates
                | Self::DuplicateMask
                | Self::Tail
                | Self::Sample
                | Self::ExpressionProject
                | Self::Melt
                | Self::Explode
                | Self::Pivot
                | Self::RollingWindow
                | Self::Aggregate
                | Self::SortRows
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NativeVortexOperationFamily {
    Count,
    FilterProjectLimit,
    Aggregate,
    Join,
    TopN,
    Cast,
    Contains,
    Distinct,
    DuplicateMask,
    Sample,
    ExpressionProject,
    Melt,
    Explode,
    Pivot,
    RollingWindow,
    Profile,
    Sink,
    GeneralQuery,
}

impl NativeVortexOperationFamily {
    pub(super) fn parse(value: &str) -> Option<Self> {
        let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
        match normalized.as_str() {
            "count" | "count_where" | "filter_count" | "primitive_count" => Some(Self::Count),
            "filter"
            | "project"
            | "filter_project"
            | "filter_project_limit"
            | "filter_project_limit_collect"
            | "primitive_filter_project" => Some(Self::FilterProjectLimit),
            "aggregate"
            | "aggregation"
            | "group_by"
            | "grouped_count_sum"
            | "null_heavy_aggregate" => Some(Self::Aggregate),
            "join" | "hash_join" | "join_state" | "multi_input_join" => Some(Self::Join),
            "top_n" | "topn" | "global_top_n" | "nlargest" | "nsmallest" | "tail" | "tail_rows" => {
                Some(Self::TopN)
            }
            "cast" | "try_cast" | "trycast" => Some(Self::Cast),
            "contains" | "substring_contains" | "string_contains" => Some(Self::Contains),
            "distinct" | "unique" => Some(Self::Distinct),
            "deduplicate" | "dedup" | "drop_duplicates" | "drop_duplicate_rows" => {
                Some(Self::Distinct)
            }
            "duplicate_mask" | "duplicate_mask_rows" | "duplicated" => Some(Self::DuplicateMask),
            "sample" | "sampling" | "sample_rows" | "deterministic_sample" => Some(Self::Sample),
            "expression_project"
            | "expression_project_rows"
            | "mask"
            | "replace"
            | "conditional_rewrite"
            | "value_rewrite" => Some(Self::ExpressionProject),
            "melt" | "melt_rows" | "reshape" | "unpivot" => Some(Self::Melt),
            "explode" | "explode_rows" | "list_explode" | "nested_expansion" => Some(Self::Explode),
            "pivot" | "pivot_rows" | "pivot_table" | "pivot_wide_reshape" => Some(Self::Pivot),
            "rolling" | "rolling_window" | "rolling_rows" | "rolling_sum" | "rolling_mean"
            | "rolling_count" | "window" => Some(Self::RollingWindow),
            "profile" | "schema_profile" | "bounded_profile" => Some(Self::Profile),
            "sink" | "write" | "write_vortex" | "write_json" | "write_jsonl" | "write_csv"
            | "write_parquet" | "write_arrow_ipc" => Some(Self::Sink),
            "query" | "general" | "general_query" | "unshaped_query" => Some(Self::GeneralQuery),
            _ => None,
        }
    }

    pub(super) const fn from_primitive(primitive: PublicVortexPrimitive) -> Self {
        match primitive {
            PublicVortexPrimitive::Count | PublicVortexPrimitive::CountWhere => Self::Count,
            PublicVortexPrimitive::Filter
            | PublicVortexPrimitive::Project
            | PublicVortexPrimitive::FilterProject => Self::FilterProjectLimit,
            PublicVortexPrimitive::Distinct | PublicVortexPrimitive::DropDuplicates => {
                Self::Distinct
            }
            PublicVortexPrimitive::DuplicateMask => Self::DuplicateMask,
            PublicVortexPrimitive::Tail | PublicVortexPrimitive::SortRows => Self::TopN,
            PublicVortexPrimitive::Sample => Self::Sample,
            PublicVortexPrimitive::ExpressionProject => Self::ExpressionProject,
            PublicVortexPrimitive::Melt => Self::Melt,
            PublicVortexPrimitive::Explode => Self::Explode,
            PublicVortexPrimitive::Pivot => Self::Pivot,
            PublicVortexPrimitive::RollingWindow => Self::RollingWindow,
            PublicVortexPrimitive::Aggregate => Self::Aggregate,
        }
    }

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::FilterProjectLimit => "filter_project_limit",
            Self::Aggregate => "aggregate",
            Self::Join => "join",
            Self::TopN => "top_n",
            Self::Cast => "cast",
            Self::Contains => "contains",
            Self::Distinct => "distinct",
            Self::DuplicateMask => "duplicate_mask",
            Self::Sample => "sample",
            Self::ExpressionProject => "expression_project",
            Self::Melt => "melt",
            Self::Explode => "explode",
            Self::Pivot => "pivot",
            Self::RollingWindow => "rolling_window",
            Self::Profile => "profile",
            Self::Sink => "sink",
            Self::GeneralQuery => "general_query",
        }
    }

    pub(super) const fn allows_primitive(self, primitive: PublicVortexPrimitive) -> bool {
        matches!(
            (self, primitive),
            (
                Self::Count,
                PublicVortexPrimitive::Count | PublicVortexPrimitive::CountWhere
            ) | (
                Self::FilterProjectLimit,
                PublicVortexPrimitive::Filter
                    | PublicVortexPrimitive::Project
                    | PublicVortexPrimitive::FilterProject
            ) | (
                Self::Distinct,
                PublicVortexPrimitive::Distinct | PublicVortexPrimitive::DropDuplicates
            ) | (Self::DuplicateMask, PublicVortexPrimitive::DuplicateMask)
                | (
                    Self::TopN,
                    PublicVortexPrimitive::Tail | PublicVortexPrimitive::SortRows
                )
                | (Self::Sample, PublicVortexPrimitive::Sample)
                | (
                    Self::ExpressionProject,
                    PublicVortexPrimitive::ExpressionProject
                )
                | (Self::Melt, PublicVortexPrimitive::Melt)
                | (Self::Explode, PublicVortexPrimitive::Explode)
                | (Self::Pivot, PublicVortexPrimitive::Pivot)
                | (Self::RollingWindow, PublicVortexPrimitive::RollingWindow)
                | (Self::Aggregate, PublicVortexPrimitive::Aggregate)
        )
    }

    pub(super) const fn blocker_id(self) -> &'static str {
        match self {
            Self::Aggregate => "py-vortex-route-unify-1.native_vortex_aggregate_route_missing",
            Self::Join => "py-vortex-route-unify-1.native_vortex_join_state_missing",
            Self::TopN => "py-vortex-route-unify-1.native_vortex_top_n_route_missing",
            Self::Cast => "py-vortex-route-unify-1.native_vortex_cast_route_missing",
            Self::Contains => "py-vortex-route-unify-1.native_vortex_contains_route_missing",
            Self::Distinct => "py-vortex-route-unify-1.native_vortex_distinct_route_missing",
            Self::DuplicateMask => {
                "py-vortex-route-unify-1.native_vortex_duplicate_mask_route_missing"
            }
            Self::Sample => "py-vortex-route-unify-1.native_vortex_sample_route_missing",
            Self::ExpressionProject => {
                "py-vortex-route-unify-1.native_vortex_expression_project_route_missing"
            }
            Self::Melt => "py-vortex-route-unify-1.native_vortex_melt_route_missing",
            Self::Explode => "py-vortex-route-unify-1.native_vortex_explode_route_missing",
            Self::Pivot => "py-vortex-route-unify-1.native_vortex_pivot_route_missing",
            Self::RollingWindow => {
                "py-vortex-route-unify-1.native_vortex_rolling_window_route_missing"
            }
            Self::Profile => "py-vortex-route-unify-1.native_vortex_profile_route_missing",
            Self::Sink => "py-vortex-route-unify-1.native_vortex_sink_contract_missing",
            Self::Count | Self::FilterProjectLimit | Self::GeneralQuery => {
                "py-vortex-route-unify-1.native_vortex_general_route_missing"
            }
        }
    }

    pub(super) const fn blocker_reason(self) -> &'static str {
        match self {
            Self::Aggregate => "native Vortex aggregate user route is not admitted yet",
            Self::Join => "native Vortex multi-input join state is not admitted yet",
            Self::TopN => "native Vortex global top-N user route is not admitted yet",
            Self::Cast => "native Vortex cast/try-cast user route is not admitted yet",
            Self::Contains => "native Vortex substring contains user route is not admitted yet",
            Self::Distinct => "native Vortex row-level distinct/dedup route is not admitted yet",
            Self::DuplicateMask => "native Vortex duplicate-mask route is not admitted yet",
            Self::Sample => "native Vortex deterministic sample route is not admitted yet",
            Self::ExpressionProject => {
                "native Vortex expression projection route is not admitted yet"
            }
            Self::Melt => "native Vortex scoped melt route is not admitted yet",
            Self::Explode => {
                "native Vortex scoped explode route requires an admitted single-column list primitive payload"
            }
            Self::Pivot => {
                "native Vortex scoped pivot route requires an admitted single-index/single-column/single-value primitive payload"
            }
            Self::RollingWindow => "native Vortex scoped rolling-window route is not admitted yet",
            Self::Profile => "native Vortex bounded profile/statistics route is not admitted yet",
            Self::Sink => "native Vortex typed sink contract is not admitted yet",
            Self::Count | Self::FilterProjectLimit | Self::GeneralQuery => {
                "native Vortex user route requires an admitted primitive payload or promoted operator route"
            }
        }
    }

    pub(super) const fn required_evidence(self) -> &'static str {
        match self {
            Self::Count | Self::FilterProjectLimit => {
                "native_vortex_input;public_facade;operator_result;decode_materialization_boundary;fallback_disabled"
            }
            Self::Aggregate => {
                "python_expression_lowering;native_vortex_group_state;decoded_reference_correctness;route_certificate"
            }
            Self::Join => {
                "multi_input_binding;native_vortex_build_probe_state;decoded_reference_correctness;route_certificate"
            }
            Self::TopN => {
                "native_vortex_ordering_semantics;bounded_result_contract;decoded_reference_correctness;route_certificate"
            }
            Self::Cast => {
                "native_vortex_cast_semantics;fail_closed_diagnostics;decoded_reference_correctness;route_certificate"
            }
            Self::Contains => {
                "native_vortex_string_contains_kernel;utf8_semantics;decoded_reference_correctness;route_certificate"
            }
            Self::Distinct => {
                "native_vortex_distinct_state;null_equality_semantics;bounded_result_contract;decoded_reference_correctness;route_certificate"
            }
            Self::DuplicateMask => {
                "native_vortex_duplicate_mask_state;keep_policy_semantics;bounded_result_contract;decoded_reference_correctness;route_certificate"
            }
            Self::Sample => {
                "native_vortex_sample_scan;deterministic_seed_policy;bounded_result_contract;decoded_reference_correctness;route_certificate"
            }
            Self::ExpressionProject => {
                "native_vortex_expression_projection;typed_scalar_rewrite;decode_materialization_boundary;decoded_reference_correctness;route_certificate"
            }
            Self::Melt => {
                "native_vortex_melt;typed_melt_projection;heterogeneous_scalar_value_representation;decode_materialization_boundary;decoded_reference_correctness;route_certificate"
            }
            Self::Explode => {
                "native_vortex_explode;typed_list_projection;list_element_scalar_contract;decode_materialization_boundary;decoded_reference_correctness;route_certificate"
            }
            Self::Pivot => {
                "native_vortex_pivot;single_index_column;single_pivot_column;single_value_column;wide_reshape_state;decode_materialization_boundary;decoded_reference_correctness;route_certificate"
            }
            Self::RollingWindow => {
                "native_vortex_rolling_window;source_order_window_state;sum_mean_count_semantics;decode_materialization_boundary;decoded_reference_correctness;route_certificate"
            }
            Self::Profile => {
                "metadata_first_profile;vortex_statistics_or_bounded_decode_contract;schema_correctness;route_certificate"
            }
            Self::Sink => {
                "typed_sink_contract;native_vortex_output_or_compatibility_sink_evidence;decode_materialization_boundary;route_certificate"
            }
            Self::GeneralQuery => {
                "declared_operation_family;native_vortex_operator_route;decoded_reference_correctness;route_certificate"
            }
        }
    }

    pub(super) const fn next_action(self) -> &'static str {
        match self {
            Self::Count | Self::FilterProjectLimit => {
                "pass the supported --vortex-primitive payload for this operation family"
            }
            Self::Aggregate => {
                "implement and certify native Vortex grouped count/sum route before admitting this family"
            }
            Self::Join => {
                "implement and certify native Vortex multi-input build/probe state before admitting this family"
            }
            Self::TopN => {
                "implement and certify native Vortex global top-N route before admitting this family"
            }
            Self::Cast => {
                "implement and certify native Vortex cast/try-cast semantics before admitting this family"
            }
            Self::Contains => {
                "implement and certify native Vortex substring contains kernel before admitting this family"
            }
            Self::Distinct => {
                "implement and certify native Vortex row-level distinct/dedup state before admitting this family"
            }
            Self::DuplicateMask => {
                "route duplicated(keep='first'|'last'|False) through the admitted native Vortex duplicate-mask primitive with declared subset columns"
            }
            Self::Sample => {
                "route deterministic sample through the admitted native Vortex sample primitive with a bounded sample size and seed"
            }
            Self::ExpressionProject => {
                "route scoped mask/replace through the admitted native Vortex expression-project primitive with a typed rewrite payload"
            }
            Self::Melt => {
                "route scoped melt through the admitted native Vortex melt primitive with explicit id/value columns"
            }
            Self::Explode => {
                "route scoped explode through the admitted native Vortex explode primitive with one declared list column"
            }
            Self::Pivot => {
                "route scoped pivot/pivot_table through the admitted native Vortex pivot primitive with one index, one pivot, and one value column"
            }
            Self::RollingWindow => {
                "route scoped rolling-window sum/mean/count through the admitted native Vortex rolling-window primitive with explicit source/order/window payload"
            }
            Self::Profile => {
                "implement and certify metadata-first Vortex profile/statistics route before admitting this family"
            }
            Self::Sink => {
                "implement and certify typed native Vortex sink contract before admitting this family"
            }
            Self::GeneralQuery => {
                "declare an operation family and route only admitted native Vortex primitive or promoted operator families"
            }
        }
    }
}
