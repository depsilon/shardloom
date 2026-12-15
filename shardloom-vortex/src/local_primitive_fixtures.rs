//! Fixture evidence follows the file opened by the caller. The build
//! checkout is never an implicit input directory.

use super::{
    ComparisonOp, CorrectnessFixture, CorrectnessValidationPlan, DatasetUri, ExpectedOutcome,
    PredicateExpr, ProjectionRequest, StatValue, VortexLocalPrimitiveExecutionReport,
    VortexLocalPrimitiveExecutionStatus, VortexQueryPrimitiveKind, VortexQueryPrimitiveRequest,
};
use shardloom_core::UriScheme;
use std::path::{Path, PathBuf};

const FIXTURES: &str = "shardloom-vortex/tests/fixtures";

/// Cargo invokes tests in an immediate package directory. Do not search
/// other ancestors or consult the checkout that compiled the caller.
fn active_workspace(cwd: &Path) -> Option<&Path> {
    if !cwd.join("Cargo.toml").is_file() {
        return None;
    }
    let root = if cwd.join("shardloom-vortex/Cargo.toml").is_file() {
        cwd
    } else if cwd.file_name()?.to_str()?.starts_with("shardloom-") {
        cwd.parent()?
    } else {
        return None;
    };
    (root.join("Cargo.toml").is_file()
        && root.join("shardloom-vortex/Cargo.toml").is_file()
        && root.join("shardloom-core/Cargo.toml").is_file())
    .then_some(root)
}

fn declared_fixture(
    relative: &Path,
    accepts: impl Fn(&CorrectnessFixture) -> bool,
) -> Option<CorrectnessFixture> {
    if relative.parent()? != Path::new(FIXTURES) {
        return None;
    }
    CorrectnessValidationPlan::default_foundation_plan()
        .fixtures
        .into_iter()
        .find(|fixture| {
            fixture.source_ref.as_deref().map(Path::new) == Some(relative) && accepts(fixture)
        })
}

/// Honor the workspace-relative spelling in the correctness catalog,
/// including its Windows separators. A literal path, even a dangling
/// symlink, always takes precedence over the catalog.
fn workspace_fixture(path: &Path) -> Option<PathBuf> {
    let normalized = path.to_str()?.replace('\\', "/");
    let relative = Path::new(&normalized);
    let relative = relative.strip_prefix(".").unwrap_or(relative);
    if relative.parent()? != Path::new(FIXTURES)
        || path.symlink_metadata().err()?.kind() != std::io::ErrorKind::NotFound
    {
        return None;
    }
    let cwd = std::env::current_dir().ok()?;
    let root = active_workspace(&cwd)?;
    declared_fixture(relative, |_| true)?;
    Some(root.join(relative))
}

pub(super) fn local_path(uri: &DatasetUri) -> Option<PathBuf> {
    let path = match uri.scheme() {
        UriScheme::LocalPath => Path::new(uri.as_str()),
        UriScheme::File => Path::new(uri.as_str().strip_prefix("file://")?),
        UriScheme::S3 | UriScheme::Gcs | UriScheme::Adls | UriScheme::Other => return None,
    };
    if path.is_relative()
        && let Some(fixture) = workspace_fixture(path)
    {
        return Some(fixture);
    }
    Some(path.to_path_buf())
}

fn registered_fixture(
    target: &DatasetUri,
    accepts: impl Fn(&CorrectnessFixture) -> bool,
) -> Option<CorrectnessFixture> {
    // Resolve the same input as the reader. A same-name copy or a
    // symlink out of the active checkout cannot supply evidence.
    let path = local_path(target)?.canonicalize().ok()?;
    if !path.parent()?.ends_with(FIXTURES) {
        return None;
    }
    let cwd = std::env::current_dir().ok()?;
    let root = active_workspace(&cwd)?.canonicalize().ok()?;
    declared_fixture(path.strip_prefix(root).ok()?, accepts)
}

/// Find a declared count expectation for the actual local fixture.
/// Ordinary user files and copied fixtures carry no such expectation.
#[must_use]
pub fn local_encoded_count_correctness_fixture_for_target(
    target_uri: &DatasetUri,
) -> Option<CorrectnessFixture> {
    registered_fixture(target_uri, |fixture| {
        matches!(fixture.expected, ExpectedOutcome::EncodedCount { .. })
    })
}

fn local_foundation_fixture_for_target(
    target_uri: &DatasetUri,
    fixture_id: &str,
) -> Option<CorrectnessFixture> {
    registered_fixture(target_uri, |fixture| fixture.id.as_str() == fixture_id)
}

/// Finds the checked-in correctness fixture that exactly matches a local
/// primitive request/report pair.
///
/// This intentionally returns `None` for copied/non-fixture local `.vortex`
/// targets. Those paths can execute and emit Native I/O evidence, but they
/// remain uncertified until CG-5 fixture/reference coverage is widened.
#[must_use]
pub fn local_primitive_correctness_fixture_for_request(
    request: &VortexQueryPrimitiveRequest,
    report: &VortexLocalPrimitiveExecutionReport,
) -> Option<CorrectnessFixture> {
    if request.kind != report.primitive_kind
        || report.status != VortexLocalPrimitiveExecutionStatus::Executed
        || report.has_errors()
    {
        return None;
    }
    match request.kind {
        VortexQueryPrimitiveKind::CountAll => request
            .source_uri
            .as_ref()
            .and_then(local_encoded_count_correctness_fixture_for_target),
        VortexQueryPrimitiveKind::CountWhere => local_primitive_fixture_if(
            request,
            local_struct_value_gte_three_predicate(request)
                && local_struct_no_source_order_limit(request),
            "vortex-local-count-where-struct-five",
        ),
        VortexQueryPrimitiveKind::ProjectColumns => local_primitive_fixture_if(
            request,
            local_struct_metric_projection(request) && local_struct_no_source_order_limit(request),
            "vortex-local-project-struct-five",
        ),
        VortexQueryPrimitiveKind::FilterPredicate => local_primitive_fixture_if(
            request,
            local_struct_value_gte_three_predicate(request)
                && local_struct_no_source_order_limit(request),
            "vortex-local-filter-struct-five",
        ),
        VortexQueryPrimitiveKind::FilterAndProject => {
            if local_struct_value_gte_three_predicate(request)
                && local_struct_metric_projection(request)
                && local_struct_source_order_limit(request, 2)
            {
                local_primitive_fixture_if(
                    request,
                    true,
                    "vortex-local-filter-project-limit-struct-five",
                )
            } else {
                local_primitive_fixture_if(
                    request,
                    local_struct_value_gte_three_predicate(request)
                        && local_struct_metric_projection(request)
                        && local_struct_no_source_order_limit(request),
                    "vortex-local-filter-project-struct-five",
                )
            }
        }
        VortexQueryPrimitiveKind::DistinctRows
        | VortexQueryPrimitiveKind::DropDuplicateRows
        | VortexQueryPrimitiveKind::DuplicateMaskRows
        | VortexQueryPrimitiveKind::TailRows
        | VortexQueryPrimitiveKind::SampleRows
        | VortexQueryPrimitiveKind::ExpressionProjectRows
        | VortexQueryPrimitiveKind::MeltRows
        | VortexQueryPrimitiveKind::ExplodeRows
        | VortexQueryPrimitiveKind::PivotRows
        | VortexQueryPrimitiveKind::RollingWindowRows
        | VortexQueryPrimitiveKind::SimpleAggregate
        | VortexQueryPrimitiveKind::SortRows
        | VortexQueryPrimitiveKind::Unsupported => None,
    }
}

fn local_primitive_fixture_if(
    request: &VortexQueryPrimitiveRequest,
    matches_fixture_shape: bool,
    fixture_id: &str,
) -> Option<CorrectnessFixture> {
    matches_fixture_shape
        .then_some(request.source_uri.as_ref())
        .flatten()
        .and_then(|source_uri| local_foundation_fixture_for_target(source_uri, fixture_id))
}

fn local_struct_value_gte_three_predicate(request: &VortexQueryPrimitiveRequest) -> bool {
    matches!(
        request.predicate.as_ref(),
        Some(PredicateExpr::Compare {
            column,
            op: ComparisonOp::GtEq,
            value: StatValue::Int64(3)
        }) if column.as_str() == "value"
    )
}

fn local_struct_metric_projection(request: &VortexQueryPrimitiveRequest) -> bool {
    matches!(
        &request.projection,
        ProjectionRequest::Columns(columns)
            if columns.len() == 1 && columns[0].as_str() == "metric"
    )
}

fn local_struct_source_order_limit(request: &VortexQueryPrimitiveRequest, limit: usize) -> bool {
    request.source_order_limit == Some(limit)
}

fn local_struct_no_source_order_limit(request: &VortexQueryPrimitiveRequest) -> bool {
    request.source_order_limit.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_fixture_evidence_uses_the_same_local_file_for_each_spelling() {
        let name = "local_primitive_struct_five.vortex";
        let expected = crate::test_vortex_fixture(name).canonicalize().unwrap();
        for spelling in [
            format!("{FIXTURES}/{name}"),
            format!(r".\shardloom-vortex\tests\fixtures\{name}"),
            format!("tests/fixtures/{name}"),
            format!("file://{}", expected.display()),
            expected.display().to_string(),
        ] {
            let uri = DatasetUri::new(&spelling).unwrap();
            assert_eq!(local_path(&uri).unwrap().canonicalize().unwrap(), expected);
            assert_eq!(
                local_encoded_count_correctness_fixture_for_target(&uri)
                    .expect("declared fixture")
                    .id
                    .as_str(),
                "vortex-local-count-all-struct-five"
            );
        }
    }

    #[test]
    fn inputs_outside_the_catalog_are_never_rebased() {
        for spelling in [
            "Cargo.lock",
            "shardloom-core/Cargo.toml",
            "shardloom-vortex/tests/fixtures/README.md",
            "shardloom-vortex/tests/fixtures/../fixtures/local_primitive_struct_five.vortex",
            "shardloom-vortex/tests/fixtures/local_primitive_struct_five.vortex?copy",
            "some-dir/local_primitive_struct_five.vortex",
        ] {
            let uri = DatasetUri::new(spelling).unwrap();
            assert_eq!(local_path(&uri).unwrap(), Path::new(spelling));
            assert!(local_encoded_count_correctness_fixture_for_target(&uri).is_none());
        }
        for scheme in ["s3", "gs", "abfs", "https"] {
            let uri = DatasetUri::new(format!(
                "{scheme}://{FIXTURES}/local_primitive_struct_five.vortex"
            ))
            .unwrap();
            assert!(local_path(&uri).is_none());
            assert!(local_encoded_count_correctness_fixture_for_target(&uri).is_none());
        }
    }
}
