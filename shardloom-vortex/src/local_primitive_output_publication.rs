//! One local publication owner for Vortex files, compatibility outputs and fanout.
//! A link creates the final name atomically. Metadata checks bind the observed
//! generation to the receipt and cannot exclude a later independent writer.

use super::{
    Result, identity, prepare_output_target, sink_error, temporary_output_path, vortex_error,
};
use crate::source_identity::FileGeneration;
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    fs,
    io::{Read as _, Seek as _, SeekFrom},
    os::unix::fs::{MetadataExt as _, OpenOptionsExt as _},
    path::{Path, PathBuf},
};

/// The writer owns the staged bytes until all execution evidence is ready.
/// A report leaves this boundary only after its exact file is published.
pub(in crate::local_primitives) struct PendingOutput<T> {
    pub(in crate::local_primitives) owner: OwnedOutput,
    pub(in crate::local_primitives) result: T,
}

impl<T> PendingOutput<T> {
    pub(in crate::local_primitives) fn publish(mut self) -> Result<T> {
        #[cfg(all(test, feature = "vortex-write"))]
        let started = super::overlap_timing::clock();
        self.owner.commit()?;
        #[cfg(all(test, feature = "vortex-write"))]
        super::overlap_timing::record("publication", started);
        Ok(self.result)
    }
}

pub(crate) struct OwnedOutput {
    target: PathBuf,
    pub(crate) temporary: PathBuf,
    pub(crate) file: fs::File,
    identity: (u64, u64),
    // Capture before checksumming or adopting a completed payload. Replace
    // only the ctime affected by our own link/unlink during publication.
    verified: Option<FileGeneration>,
    staging_parent: (u64, u64),
    parent: (u64, u64),
    committed: bool,
}
impl OwnedOutput {
    /// Path-only callbacks hand over an already closed file. The built-in
    /// writers always pass the original open handle and checksum instead.
    pub(in crate::local_primitives) fn from_completed_staging(temporary: &Path) -> Result<Self> {
        let parent = parent_identity(temporary)?;
        let verified = regular_generation(temporary)?;
        let file = fs::File::open(temporary).map_err(vortex_error)?;
        if held_generation(&file)? != verified {
            return Err(sink_error(
                "completed output identity changed during adoption",
            ));
        }
        Ok(Self {
            target: temporary.to_path_buf(),
            temporary: temporary.to_path_buf(),
            file,
            identity: (verified.device, verified.inode),
            verified: Some(verified),
            staging_parent: parent,
            parent,
            committed: false,
        })
    }

    /// Move a private writer's destination to its planned final name without
    /// publishing or reopening a payload in between.
    pub(in crate::local_primitives) fn bind_destination(
        &mut self,
        staged: &Path,
        target: &Path,
        parent: (u64, u64),
    ) -> Result<()> {
        if self.committed || self.target != staged || self.parent != parent_identity(staged)? {
            return Err(sink_error("staged output is not owned by this destination"));
        }
        self.target = target.to_path_buf();
        self.parent = parent;
        Ok(())
    }

    pub(crate) fn new(target: &Path, allow_overwrite: bool) -> Result<Self> {
        Self::new_with_after_preflight(target, allow_overwrite, || Ok(()))
    }

    pub(super) fn new_with_after_preflight(
        target: &Path,
        allow_overwrite: bool,
        after_preflight: impl FnOnce() -> Result<()>,
    ) -> Result<Self> {
        let temporary = temporary_output_path(target)?;
        // POSIX rename cannot compare an expected destination generation as
        // part of replacement. A preceding stat or an advisory lock would not
        // protect another writer's output. Admit only atomic create-if-absent,
        // even when the caller permits overwrite; never redirect to a weaker
        // publication path. Check here so the shared preflight does not suggest
        // enabling allow_overwrite for a capability this sink cannot provide.
        match fs::symlink_metadata(target) {
            Ok(_) => {
                return Err(sink_error(
                    "atomic generation-conditional replacement is unavailable for an existing destination; choose a new output path",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(vortex_error(error)),
        }
        prepare_output_target(target, &temporary, allow_overwrite)?;
        let parent = parent_identity(target)?;
        after_preflight()?;
        if parent_identity(target)? != parent {
            return Err(sink_error(
                "output parent directory identity changed before staging",
            ));
        }
        let file = fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)
            .map_err(vortex_error)?;
        let metadata = file.metadata().map_err(vortex_error)?;
        let owned_identity = (metadata.dev(), metadata.ino());
        Ok(Self {
            target: target.to_path_buf(),
            temporary,
            file,
            identity: owned_identity,
            verified: None,
            staging_parent: parent,
            parent,
            committed: false,
        })
    }

    pub(crate) fn checksum(&mut self) -> Result<String> {
        self.checksum_for(held_generation(&self.file)?)
    }

    /// Pin the same file across format-specific readback and checksumming.
    #[cfg(any(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn before_readback(&self) -> Result<FileGeneration> {
        let generation = held_generation(&self.file)?;
        if regular_generation(&self.temporary)? != generation {
            return Err(sink_error(
                "native output generation changed before readback",
            ));
        }
        Ok(generation)
    }

    pub(in crate::local_primitives) fn checksum_for(
        &mut self,
        verified: FileGeneration,
    ) -> Result<String> {
        self.verified = None;
        self.file.rewind().map_err(vortex_error)?;
        let mut digest = Sha256::new();
        // Covered by the operation's existing 128 KiB metadata/scratch lease.
        let mut block = vec![0_u8; 64 * 1024].into_boxed_slice();
        loop {
            let count = self.file.read(&mut block).map_err(vortex_error)?;
            if count == 0 {
                break;
            }
            digest.update(&block[..count]);
        }
        self.file.seek(SeekFrom::End(0)).map_err(vortex_error)?;
        let mut encoded = String::with_capacity(64);
        for byte in digest.finalize() {
            write!(&mut encoded, "{byte:02x}").expect("writing digest hex cannot fail");
        }
        if held_generation(&self.file)? != verified {
            return Err(sink_error(
                "output generation changed during readback or checksum",
            ));
        }
        self.verified = Some(verified);
        Ok(encoded)
    }

    fn validate_staging(&self) -> Result<&FileGeneration> {
        let expected = self
            .verified
            .as_ref()
            .ok_or_else(|| sink_error("unverified native output cannot be published"))?;
        let staged = regular_generation(&self.temporary)?;
        if (staged.device, staged.inode) != self.identity {
            return Err(sink_error("native output temporary identity changed"));
        }
        if staged != *expected || held_generation(&self.file)? != *expected {
            return Err(sink_error(
                "native output generation changed before publication",
            ));
        }
        if parent_identity(&self.target)? != self.parent
            || (self.staging_parent != self.parent
                && parent_identity(&self.temporary)? != self.staging_parent)
        {
            return Err(sink_error(
                "output parent directory identity changed before publication",
            ));
        }
        Ok(expected)
    }

    /// Reject an already visible conflict across the whole fanout before
    /// creating its first name. The atomic link still decides a later race.
    pub(in crate::local_primitives) fn check_ready(&self) -> Result<()> {
        self.validate_staging()?;
        match fs::symlink_metadata(&self.target) {
            Ok(_) => Err(sink_error("output destination appeared before publication")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(vortex_error(e)),
        }
    }

    pub(crate) fn commit(&mut self) -> Result<()> {
        self.commit_with_unlink(|path| fs::remove_file(path))
    }

    pub(super) fn commit_with_unlink(
        &mut self,
        unlink_temporary: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<()> {
        let verified = self.validate_staging()?;
        fs::hard_link(&self.temporary, &self.target).map_err(vortex_error)?;
        // Link creation changes ctime. Recheck ownership before removing
        // the temporary name. Never remove a replacement or roll back a
        // published destination, even when its identity has changed.
        if identity(&self.temporary).ok() != Some(self.identity) {
            return Err(self.unconfirmed("temporary identity changed after publication"));
        }
        if let Err(error) = unlink_temporary(&self.temporary) {
            // The complete file was published. Do not attempt a stat-then-unlink
            // rollback: that would have the same destination race as overwrite.
            // Drop still attempts cleanup of our staging file, but never removes
            // the destination. Report the partial commit for explicit recovery.
            return Err(sink_error(&format!(
                "output was published at {} but temporary unlink failed ({error}); destination preserved; inspect the output before retrying with a new path",
                self.target.display()
            )));
        }
        let published = held_generation(&self.file).map_err(|e| self.unconfirmed(e))?;
        if !verified.same_data_after_link(&published) {
            return Err(self.unconfirmed("verified output generation changed"));
        }
        self.verified = Some(published);
        self.committed = true;
        self.validate_published()
    }

    /// Used after parent sync and at the end of a multi-target handoff.
    pub(crate) fn validate_published(&self) -> Result<()> {
        let current = regular_generation(&self.target).map_err(|e| self.unconfirmed(e))?;
        if !self.committed
            || self.verified.as_ref() != Some(&current)
            || held_generation(&self.file).map_err(|e| self.unconfirmed(e))? != current
            || parent_identity(&self.target).map_err(|e| self.unconfirmed(e))? != self.parent
        {
            return Err(self.unconfirmed("published output generation changed"));
        }
        Ok(())
    }

    fn unconfirmed(&self, reason: impl std::fmt::Display) -> super::ShardLoomError {
        sink_error(&format!(
            "output was published at {} but its generation is unconfirmed ({reason}); inspect the destination before retrying",
            self.target.display()
        ))
    }
}

impl Drop for OwnedOutput {
    fn drop(&mut self) {
        if !self.committed
            && parent_identity(&self.temporary).ok() == Some(self.staging_parent)
            && identity(&self.temporary).is_ok_and(|identity| identity == self.identity)
        {
            let _ = fs::remove_file(&self.temporary);
        }
    }
}

fn regular_generation(path: &Path) -> Result<FileGeneration> {
    let metadata = fs::symlink_metadata(path).map_err(vortex_error)?;
    if !metadata.is_file() {
        return Err(sink_error("native output requires regular files"));
    }
    if metadata.nlink() != 1 {
        return Err(sink_error(
            "native output requires a single link to the owned file",
        ));
    }
    FileGeneration::read(&metadata)
}

fn held_generation(file: &fs::File) -> Result<FileGeneration> {
    FileGeneration::read(&file.metadata().map_err(vortex_error)?)
}

pub(in crate::local_primitives) fn parent_identity(target: &Path) -> Result<(u64, u64)> {
    let path = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let metadata = fs::symlink_metadata(path).map_err(vortex_error)?;
    if !metadata.is_dir() {
        return Err(sink_error("output parent is not a directory"));
    }
    Ok((metadata.dev(), metadata.ino()))
}
