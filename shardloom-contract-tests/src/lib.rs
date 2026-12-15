//! Cross-crate invariant and contract tests for ShardLoom.

/// Locate the workspace being checked even if Cargo reuses this test binary
/// from a shared target directory.
#[must_use]
pub fn workspace_root() -> std::path::PathBuf {
    std::env::current_dir()
        .expect("Cargo package directory")
        .parent()
        .expect("contract test package under the workspace root")
        .to_path_buf()
}
