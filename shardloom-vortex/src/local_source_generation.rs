//! Metadata evidence for consumers of local files, without payload reads.
//! Reuse the prepared artifact's ordered generation representation. A sink
//! must pass both the membership check and physical alias checks.
use super::{
    CancellationToken, LiveMemoryPool, LocalDataset, Path, Result, Sha256, SourceIdentity, error,
};
use sha2::Digest as _;
use std::os::unix::fs::MetadataExt as _;

/// A digest of the listed paths and their observed file generations.
/// The order is significant, including a manifest before its data files.
/// This is a freshness check, not a lock or a content digest.
pub struct LocalSourceGeneration<'a> {
    destination: Option<&'a Path>,
    hash: Sha256,
    output: Option<(u64, u64)>,
}

impl<'a> LocalSourceGeneration<'a> {
    /// Begin a bounded metadata visit. An optional destination is inspected
    /// for aliases without opening it for writing.
    /// # Errors
    /// Fails if destination metadata cannot be checked.
    pub fn new(destination: Option<&'a Path>) -> Result<Self> {
        let output = match destination.map(std::fs::metadata).transpose() {
            Ok(meta) => meta.map(|value| (value.dev(), value.ino())),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(err) => return Err(error(err)),
        };
        Ok(Self {
            destination,
            hash: Sha256::new(),
            output,
        })
    }

    fn record(&mut self, identity: &SourceIdentity) -> Result<()> {
        if self.output == Some((identity.generation.device, identity.generation.inode)) {
            return Err(error("source and output must be different files"));
        }
        let item = identity.preparation_binding()?.to_string();
        self.hash
            .update(u64::try_from(item.len()).map_err(error)?.to_le_bytes());
        self.hash.update(item.as_bytes());
        identity.validate()
    }

    /// Append one member to the ordered evidence. The file is released
    /// before the next capture, regardless of the number of members.
    /// # Errors
    /// Refuses changed, missing, non-file and aliased paths.
    pub fn file(&mut self, path: &Path) -> Result<()> {
        if !path.is_file() {
            return Err(error("generation tracking requires a regular file"));
        }
        self.record(&SourceIdentity::capture(path)?)
    }

    fn collection(&mut self, files: &LocalDataset, cancellation: &CancellationToken) -> Result<()> {
        if let Some(manifest) = files.manifest_identity() {
            self.record(&manifest)?;
        }
        for file in &files.files {
            cancellation.check()?;
            self.file(&file.path)?;
        }
        files.validate(cancellation)
    }

    /// Visit a compatibility file, directory, glob or manifest selected by the
    /// normal local input adapter. Return whether membership needs rechecking.
    /// # Errors
    /// Propagates admission, cancellation, generation or destination errors.
    pub fn dataset(
        &mut self,
        path: &Path,
        format: &str,
        pool: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        let files = LocalDataset::admit(path, format, pool, cancellation)?;
        if let Some(output) = self.destination {
            files.validate_destination(output)?;
        }
        self.collection(&files, cancellation)?;
        Ok(!files.is_single_file())
    }

    pub(super) fn prepared(files: &LocalDataset, token: &CancellationToken) -> Result<[u8; 32]> {
        let mut state = Self::new(None)?;
        state.collection(files, token)?;
        Ok(state.finish())
    }

    /// Complete the ordered metadata digest.
    #[must_use]
    pub fn finish(self) -> [u8; 32] {
        self.hash.finalize().into()
    }
}

#[test]
fn generation_matches_preparation_and_rejects_aliases_before_use() {
    use std::fmt::Write as _;
    let dir = std::env::temp_dir().join(format!(
        "shardloom-source-generation-{}",
        std::process::id()
    ));
    std::fs::create_dir(&dir).unwrap();
    let source = dir.join("source.parquet");
    let alias = dir.join("hardlink");
    // Intentionally not a valid Parquet payload. No reader should be opened.
    std::fs::write(&source, b"metadata only").unwrap();
    std::fs::hard_link(&source, &alias).unwrap();
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancellation = CancellationToken::default();
    let mut captured = LocalSourceGeneration::new(None).unwrap();
    assert!(
        !captured
            .dataset(&source, "parquet", &memory, &cancellation)
            .unwrap()
    );
    let mut actual = String::new();
    for byte in captured.finish() {
        write!(actual, "{byte:02x}").unwrap();
    }
    let binding = super::local_preparation_binding(&source, "parquet", "metadata_only").unwrap();
    let json: serde_json::Value = serde_json::from_str(&binding).unwrap();
    assert_eq!(json["generations_sha256"], actual);
    let mut state = LocalSourceGeneration::new(Some(&alias)).unwrap();
    assert!(
        state
            .file(&source)
            .unwrap_err()
            .to_string()
            .contains("different files")
    );
    let tight = LiveMemoryPool::new(1).unwrap();
    let mut state = LocalSourceGeneration::new(None).unwrap();
    let denied = state
        .dataset(&source, "parquet", &tight, &cancellation)
        .unwrap_err();
    assert_eq!(
        denied.to_diagnostic().code,
        shardloom_core::DiagnosticCode::ResourceBudgetExceeded
    );
    cancellation.cancel();
    let cancelled = state
        .dataset(&source, "parquet", &memory, &cancellation)
        .unwrap_err();
    assert_eq!(
        cancelled.to_diagnostic().code,
        shardloom_core::DiagnosticCode::Cancelled
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(tight.snapshot().reserved_bytes, 0);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn generation_rejects_non_utf8_preparation_paths_before_access() {
    use std::os::unix::ffi::OsStrExt as _;
    let invalid = Path::new(std::ffi::OsStr::from_bytes(b"source-\xff.parquet"));
    let err = super::local_preparation_binding(invalid, "parquet", "metadata_only").unwrap_err();
    assert!(err.message().contains("UTF-8"), "{err}");
}
