//! Held local file generations shared by native readers and compatibility intake.

use std::{
    fs::{File, Metadata},
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::SystemTime,
};

use shardloom_core::{Result, ShardLoomError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileGeneration {
    pub(crate) len: u64,
    modified: SystemTime,
    pub(crate) device: u64,
    pub(crate) inode: u64,
    changed: (i64, i64),
}

impl FileGeneration {
    #[cfg(unix)]
    pub(crate) fn read(metadata: &Metadata) -> Result<Self> {
        use std::os::unix::fs::MetadataExt as _;
        Ok(Self {
            len: metadata.len(),
            modified: metadata.modified().map_err(identity_error)?,
            device: metadata.dev(),
            inode: metadata.ino(),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        })
    }

    #[cfg(not(unix))]
    pub(crate) fn read(_: &Metadata) -> Result<Self> {
        Err(identity_error(
            "resident file generation identity is not supported on this platform",
        ))
    }
}

/// A pathname held to one generation. A second name for a cached file can
/// change independently. Its invalidation must not poison the original name.
#[derive(Debug)]
pub(crate) struct GenerationPath {
    pub(crate) path: PathBuf,
    invalidated: AtomicBool,
}

impl GenerationPath {
    #[cfg(any(
        unix,
        feature = "vortex-local-primitives",
        feature = "universal-format-io"
    ))]
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path,
            invalidated: AtomicBool::new(false),
        }
    }

    pub(crate) fn validate(&self, expected: &FileGeneration, held: Option<&File>) -> Result<()> {
        if self.invalidated.load(Ordering::Acquire) {
            return Err(identity_error(
                "prepared source generation invalidated; prepare the source again",
            ));
        }
        let result = (|| {
            let path =
                FileGeneration::read(&std::fs::metadata(&self.path).map_err(identity_error)?)?;
            let handle = held
                .map(|file| FileGeneration::read(&file.metadata().map_err(identity_error)?))
                .transpose()?;
            if path != *expected
                || handle
                    .as_ref()
                    .is_some_and(|generation| generation != expected)
            {
                return Err(identity_error(
                    "prepared source changed; prepare the source again",
                ));
            }
            Ok(())
        })();
        if result.is_err() {
            self.invalidated.store(true, Ordering::Release);
        }
        result
    }
}

/// Opaque held generation of a local source file.
///
/// Adapters retain this identity through EOF and output publication. Validation
/// compares the path and held descriptor's device, inode, length, modification
/// and change timestamps; it is not a content hash or a filesystem snapshot.
/// Strong local generation admission is currently available on Unix only.
#[derive(Debug)]
pub struct SourceIdentity {
    origin: GenerationPath,
    pub(crate) file: File,
    pub(crate) generation: FileGeneration,
}

impl SourceIdentity {
    /// Bind an explicit external byte-range descriptor to this captured local
    /// generation. This is metadata identity, not a content checksum.
    #[cfg(all(
        any(feature = "native-binary-objects", feature = "vortex-local-primitives"),
        unix
    ))]
    pub(crate) fn generation_fingerprint(&self) -> [u8; 32] {
        use sha2::{Digest as _, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"shardloom.local-file-generation.v1\0");
        hash.update(self.generation.device.to_le_bytes());
        hash.update(self.generation.inode.to_le_bytes());
        hash.update(self.generation.len.to_le_bytes());
        let modified = match self
            .generation
            .modified
            .duration_since(SystemTime::UNIX_EPOCH)
        {
            Ok(value) => i128::try_from(value.as_nanos()).expect("system time fits i128"),
            Err(value) => {
                -i128::try_from(value.duration().as_nanos()).expect("system time fits i128")
            }
        };
        hash.update(modified.to_le_bytes());
        hash.update(self.generation.changed.0.to_le_bytes());
        hash.update(self.generation.changed.1.to_le_bytes());
        hash.finalize().into()
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn generation_fingerprint_hex(&self) -> String {
        use std::fmt::Write as _;
        let mut encoded = String::with_capacity(64);
        for byte in self.generation_fingerprint() {
            write!(encoded, "{byte:02x}").expect("writing to a String is infallible");
        }
        encoded
    }

    #[cfg(any(
        feature = "universal-format-io",
        all(feature = "vortex-local-primitives", unix)
    ))]
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.origin.path
    }

    #[cfg(any(
        feature = "universal-format-io",
        all(feature = "vortex-local-primitives", unix)
    ))]
    #[cfg(feature = "vortex-local-primitives")]
    pub(crate) fn same_generation(&self, other: &Self) -> bool {
        self.origin.path == other.origin.path && self.generation == other.generation
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn matches_generation(&self, expected: &FileGeneration) -> bool {
        &self.generation == expected
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(crate) fn preparation_binding(&self) -> Result<serde_json::Value> {
        self.validate()?;
        let modified = match self
            .generation
            .modified
            .duration_since(SystemTime::UNIX_EPOCH)
        {
            Ok(duration) => format!("+{}:{}", duration.as_secs(), duration.subsec_nanos()),
            Err(error) => format!(
                "-{}:{}",
                error.duration().as_secs(),
                error.duration().subsec_nanos()
            ),
        };
        Ok(
            serde_json::json!({"path":self.origin.path,"size":self.generation.len,
            "modified":modified,"device":self.generation.device,"inode":self.generation.inode,
            "changed":self.generation.changed}),
        )
    }
    /// Capture a generation for a native path that must reopen the source.
    #[cfg(any(
        unix,
        feature = "vortex-local-primitives",
        feature = "universal-format-io"
    ))]
    pub(crate) fn capture(path: &std::path::Path) -> Result<Self> {
        let path = std::path::absolute(path).map_err(identity_error)?;
        let file = File::open(&path).map_err(identity_error)?;
        let metadata = file.metadata().map_err(identity_error)?;
        if !metadata.is_file() {
            return Err(identity_error("source must be a regular file"));
        }
        let identity = Self {
            origin: GenerationPath::new(path),
            file,
            generation: FileGeneration::read(&metadata)?,
        };
        identity.validate()?;
        Ok(identity)
    }

    /// Reject a changed generation, including all later uses after invalidation.
    ///
    /// # Errors
    /// Returns an error if the held file or current path changed, disappeared,
    /// became unreadable, or was previously invalidated.
    pub fn validate(&self) -> Result<()> {
        self.origin.validate(&self.generation, Some(&self.file))
    }

    /// Open an independent cursor only after matching it to the held generation.
    #[cfg(feature = "universal-format-io")]
    pub(crate) fn open_checked(&self) -> Result<File> {
        self.validate()?;
        let result = (|| {
            let file = File::open(&self.origin.path).map_err(identity_error)?;
            if FileGeneration::read(&file.metadata().map_err(identity_error)?)? != self.generation {
                return Err(identity_error(
                    "prepared source changed while opening a reader; prepare the source again",
                ));
            }
            self.validate()?;
            Ok(file)
        })();
        if result.is_err() {
            self.origin.invalidated.store(true, Ordering::Release);
        }
        result
    }
}

fn identity_error(error: impl std::fmt::Display) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!("{error}; no fallback execution was attempted"))
}
