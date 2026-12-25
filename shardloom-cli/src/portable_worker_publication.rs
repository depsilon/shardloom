//! Local publication and retention. A stable file outside each disposable
//! entry orders publishers, lease acquisition and reclamation across workers.

use super::{
    ArtifactKind, DurableArtifactLease, DurableArtifactStore, Result, STREAM_CHUNK_BYTES,
    TEMP_NONCE, hex_digest, store_error,
};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest as _, Sha256};
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{LiveMemoryPool, MemoryLease},
};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Write},
    os::unix::fs::MetadataExt as _,
    path::{Path, PathBuf},
    sync::atomic::Ordering,
    time::Duration,
};

pub(super) fn exists(path: &Path) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_symlink() => Err(store_error("durable path contains a symlink")),
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(store_error(&format!("cannot inspect durable path: {e}"))),
    }
}

pub(super) fn open_regular(path: &Path) -> Result<(File, u64)> {
    let meta = path.symlink_metadata().map_err(|err| {
        store_error(&format!(
            "cannot stat input/artifact '{}': {err}",
            path.display()
        ))
    })?;
    if !meta.is_file() {
        return Err(store_error(&format!(
            "expected regular file at '{}'",
            path.display()
        )));
    }
    let file = File::open(path)
        .map_err(|err| store_error(&format!("cannot open '{}': {err}", path.display())))?;
    let opened = file
        .metadata()
        .map_err(|err| store_error(&format!("cannot inspect open file: {err}")))?;
    if !opened.is_file()
        || opened.len() != meta.len()
        || opened.dev() != meta.dev()
        || opened.ino() != meta.ino()
    {
        return Err(store_error("file changed during open"));
    }
    Ok((file, opened.len()))
}

pub(super) fn stream(
    path: &Path,
    cancel: &CancellationToken,
    memory: Option<&LiveMemoryPool>,
    mut output: impl Write,
) -> Result<(String, u64)> {
    cancel.check()?;
    let (mut file, len) = open_regular(path)?;
    let capacity = len.clamp(1, STREAM_CHUNK_BYTES as u64);
    let _lease = memory.map(|pool| pool.reserve(capacity)).transpose()?;
    let mut buffer =
        vec![0; usize::try_from(capacity).map_err(|_| store_error("stream buffer size overflow"))?];
    let mut hasher = Sha256::new();
    let mut remaining = len;
    loop {
        cancel.check()?;
        let n = file
            .read(&mut buffer)
            .map_err(|err| store_error(&format!("cannot read file: {err}")))?;
        if n == 0 {
            break;
        }
        remaining = remaining
            .checked_sub(n as u64)
            .ok_or_else(|| store_error("file grew during validation"))?;
        hasher.update(&buffer[..n]);
        output
            .write_all(&buffer[..n])
            .map_err(|err| store_error(&format!("cannot stage file: {err}")))?;
    }
    if remaining != 0 {
        return Err(store_error("file shrank during validation"));
    }
    Ok((hex_digest(&hasher.finalize()), len))
}

fn sync(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|err| store_error(&format!("cannot synchronize publication directory: {err}")))
}

fn lock(file: &File, cancel: &CancellationToken) -> Result<()> {
    loop {
        cancel.check()?;
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(1)),
            Err(TryLockError::Error(e)) => {
                return Err(store_error(&format!("cannot lock durable entry: {e}")));
            }
        }
    }
}

/// Called under the namespace fence. A live owner can drop its marker at
/// any point, but a replacement cannot open the same name until we finish.
fn expired(path: &Path) -> Result<Option<bool>> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_file() && meta.len() == 0 && meta.nlink() == 1 => {}
        Ok(_) => return Err(store_error("invalid owner marker")),
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(store_error(&format!("cannot inspect owner marker: {err}"))),
    }
    let file = match OpenOptions::new().write(true).open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(store_error(&format!("cannot inspect lease: {err}"))),
    };
    match file.try_lock() {
        Err(TryLockError::WouldBlock) => Ok(Some(false)),
        Err(TryLockError::Error(err)) => {
            Err(store_error(&format!("cannot inspect lease lock: {err}")))
        }
        Ok(()) => match fs::remove_file(path) {
            Ok(()) => Ok(Some(true)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(store_error(&format!("cannot remove expired owner: {err}"))),
        },
    }
}

pub(super) struct Entry<'a> {
    store: &'a DurableArtifactStore,
    kind: ArtifactKind,
    pub(super) path: PathBuf,
    owners: PathBuf,
    _guard: File,
}

impl DurableArtifactStore {
    pub(super) fn reserve(&self, bytes: u64) -> Result<Option<MemoryLease>> {
        self.memory.as_ref().map(|p| p.reserve(bytes)).transpose()
    }

    pub(in super::super) fn hash_file(&self, path: &Path) -> Result<(String, u64)> {
        stream(path, &self.cancel, self.memory.as_ref(), io::sink())
    }

    pub(super) fn ensure_dir(&self, segments: &[&str]) -> Result<PathBuf> {
        self.cancel.check()?;
        fs::create_dir_all(&self.root)
            .map_err(|e| store_error(&format!("cannot create durable root: {e}")))?;
        let mut dir = self.root.clone();
        for part in segments {
            dir.push(part);
            match fs::create_dir(&dir) {
                Ok(()) => {}
                Err(e)
                    if e.kind() == io::ErrorKind::AlreadyExists
                        && exists(&dir)?
                        && dir.is_dir() => {}
                Err(e) => return Err(store_error(&format!("cannot create store directory: {e}"))),
            }
        }
        Ok(dir)
    }

    /// Hold the namespace fence until the marker is locked. When an old
    /// process exits, its descriptor releases the lock even on abrupt exit.
    pub(super) fn claim(&self, lease_path: PathBuf) -> Result<(DurableArtifactLease, bool)> {
        self.cancel.check()?;
        let abandoned = match expired(&lease_path)? {
            Some(false) => return Err(store_error("owner already active")),
            Some(true) => true,
            None => false,
        };
        let file = File::create_new(&lease_path)
            .map_err(|e| store_error(&format!("cannot acquire owner lease: {e}")))?;
        let lease = DurableArtifactLease { lease_path, file };
        lock(&lease.file, &self.cancel)?;
        Ok((lease, abandoned))
    }

    // Claims, publication and reclamation share a bounded set of
    // stable lock files, including on hosts with case-insensitive paths.
    pub(super) fn fence(&self, namespace: &str, id: &str) -> Result<File> {
        let locks = self.ensure_dir(&["locks", namespace])?;
        let bucket = Sha256::digest(id.to_ascii_lowercase().as_bytes())[0];
        let path = locks.join(format!("{bucket:02x}.lock"));
        if exists(&path)? && !path.is_file() {
            return Err(store_error("invalid publication lock"));
        }
        let guard = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|e| store_error(&format!("cannot open publication lock: {e}")))?;
        lock(&guard, &self.cancel)?;
        Ok(guard)
    }

    pub(super) fn entry(&self, kind: ArtifactKind, id: &str) -> Result<Entry<'_>> {
        super::validate_safe_id("artifact or request ID", id)?;
        let guard = self.fence(kind.dir_name(), id)?;
        let parent = self.root.join(kind.dir_name());
        exists(&parent)?;
        let path = parent.join(id);
        let owners_root = self.root.join("owners");
        exists(&owners_root)?;
        exists(&owners_root.join(kind.dir_name()))?;
        let owners = owners_root.join(kind.dir_name()).join(id);
        exists(&path)?;
        exists(&owners)?;
        Ok(Entry {
            store: self,
            kind,
            path,
            owners,
            _guard: guard,
        })
    }

    pub(super) fn read_manifest<T: DeserializeOwned>(&self, path: &Path) -> Result<T> {
        self.cancel.check()?;
        let (file, len) = open_regular(path)?;
        check_manifest_size(len)?;
        // Reserve JSON and its owned descriptors together. The public readback
        // handle is transferred to the caller after parsing.
        let _lease = self.reserve(len * 4)?;
        let mut bytes =
            vec![0; usize::try_from(len).map_err(|_| store_error("manifest length overflow"))?];
        read_exact_file(file, &mut bytes)?;
        let (seal, size) = open_regular(&path.with_extension("sha256"))?;
        let mut digest = [0; 32];
        if size != digest.len() as u64 {
            return Err(store_error("invalid durable manifest checksum length"));
        }
        read_exact_file(seal, &mut digest)?;
        if Sha256::digest(&bytes).as_slice() != digest {
            return Err(store_error("corrupted durable manifest checksum"));
        }
        self.cancel.check()?;
        serde_json::from_slice(&bytes)
            .map_err(|err| store_error(&format!("malformed durable manifest: {err}")))
    }
}

fn read_exact_file(mut file: File, bytes: &mut [u8]) -> Result<()> {
    let mut extra = [0];
    let trailing = file
        .read_exact(bytes)
        .and_then(|()| file.read(&mut extra))
        .map_err(|e| store_error(&format!("cannot read durable metadata: {e}")))?;
    if trailing != 0 {
        return Err(store_error("durable metadata grew during read"));
    }
    Ok(())
}

fn check_manifest_size(bytes: u64) -> Result<()> {
    if bytes == 0 || bytes > crate::object_store_runtime::MAX_OBJECT_STORE_COMMIT_MANIFEST_BYTES {
        return Err(store_error(
            "durable manifest outside the commit metadata budget",
        ));
    }
    Ok(())
}

/// Keep the checksum in the same atomic publication as the manifest. This
/// detects local storage damage, including valid JSON with an altered count.
/// The host still owns authorization and the containing directory.
struct ManifestWriter {
    file: File,
    hasher: Sha256,
    bytes: u64,
}

impl Write for ManifestWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.bytes.saturating_add(bytes.len() as u64);
        if len > crate::object_store_runtime::MAX_OBJECT_STORE_COMMIT_MANIFEST_BYTES {
            return Err(io::Error::other(
                "durable manifest exceeds the commit metadata budget",
            ));
        }
        self.file.write_all(bytes)?;
        self.hasher.update(bytes);
        self.bytes = len;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

fn write_manifest(store: &DurableArtifactStore, dir: &Path, value: &impl Serialize) -> Result<()> {
    let _lease = store.reserve(4096)?;
    let mut writer = ManifestWriter {
        file: File::create_new(dir.join("manifest.json"))
            .map_err(|e| store_error(&format!("cannot stage manifest: {e}")))?,
        hasher: Sha256::new(),
        bytes: 0,
    };
    let mut json = io::BufWriter::with_capacity(4096, &mut writer);
    serde_json::to_writer(&mut json, value)
        .map_err(|e| store_error(&format!("cannot encode manifest: {e}")))?;
    json.flush()
        .map_err(|e| store_error(&format!("cannot flush manifest: {e}")))?;
    drop(json);
    check_manifest_size(writer.bytes)?;
    writer
        .file
        .sync_all()
        .map_err(|e| store_error(&format!("cannot synchronize manifest: {e}")))?;
    let mut seal = File::create_new(dir.join("manifest.sha256"))
        .map_err(|e| store_error(&format!("cannot stage manifest checksum: {e}")))?;
    seal.write_all(&writer.hasher.finalize())
        .and_then(|()| seal.sync_all())
        .map_err(|e| store_error(&format!("cannot publish manifest checksum: {e}")))
}

struct Staging(PathBuf);
impl Drop for Staging {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Entry<'_> {
    fn id(&self) -> Result<&str> {
        self.path
            .file_name()
            .and_then(|p| p.to_str())
            .ok_or_else(|| store_error("missing artifact id"))
    }

    pub(super) fn present(&self) -> Result<bool> {
        if !exists(&self.path)? {
            return Ok(false);
        }
        if !self.path.is_dir() || !exists(&self.path.join("manifest.json"))? {
            return Err(store_error("incomplete durable entry has no manifest"));
        }
        Ok(true)
    }

    /// Install all bytes and the manifest in a single rename. The final name
    /// is never used as a scratch path or unlinked by a losing publisher.
    pub(super) fn publish<T: Serialize>(
        &self,
        source: &Path,
        relative: &Path,
        manifest: impl FnOnce(String, u64) -> T,
    ) -> Result<T> {
        if self.present()? {
            return Err(store_error("entry already published"));
        }
        let parent = self.store.ensure_dir(&[self.kind.dir_name()])?;
        // The fence excludes other publishers of this ID. A staging path
        // left here can only belong to a previous interrupted publication.
        let path = parent.join(format!(".staging-{}", self.id()?));
        if exists(&path)? {
            fs::remove_dir_all(&path).map_err(|e| {
                store_error(&format!("cannot clear abandoned staging directory: {e}"))
            })?;
        }
        fs::create_dir(&path)
            .map_err(|e| store_error(&format!("cannot create staging directory: {e}")))?;
        let staging = Staging(path);
        let output = staging.0.join(relative);
        let dir = output
            .parent()
            .ok_or_else(|| store_error("missing artifact directory"))?;
        if dir != staging.0 {
            fs::create_dir(dir)
                .map_err(|e| store_error(&format!("cannot create artifact directory: {e}")))?;
        }
        let mut file = File::create_new(&output)
            .map_err(|e| store_error(&format!("cannot stage artifact: {e}")))?;
        let (hash, size) = stream(
            source,
            &self.store.cancel,
            self.store.memory.as_ref(),
            &mut file,
        )?;
        file.sync_all()
            .map_err(|e| store_error(&format!("cannot synchronize artifact: {e}")))?;
        drop(file);
        if dir != staging.0 {
            sync(dir)?;
        }
        let value = manifest(hash, size);
        write_manifest(self.store, &staging.0, &value)?;
        sync(&staging.0)?;
        self.store.cancel.check()?;
        fs::rename(&staging.0, &self.path)
            .map_err(|e| store_error(&format!("cannot publish entry: {e}")))?;
        sync(&parent)?;
        Ok(value)
    }

    pub(super) fn pin(&self, owner: Option<&str>) -> Result<DurableArtifactLease> {
        if !self.present()? {
            return Err(store_error("cannot lease an absent artifact"));
        }
        let id = self.id()?;
        self.store
            .ensure_dir(&["owners", self.kind.dir_name(), id])?;
        let name = owner.map_or_else(
            || {
                format!(
                    ".worker-{}-{}",
                    std::process::id(),
                    TEMP_NONCE.fetch_add(1, Ordering::Relaxed)
                )
            },
            str::to_owned,
        );
        let lease_path = self.owners.join(format!("{name}.lease"));
        self.store.claim(lease_path).map(|(lease, _)| lease)
    }

    /// Require an exact manifest owner before touching retention. This also
    /// rejects aliases on a case-insensitive volume and older marker formats.
    pub(super) fn validate_key(&self) -> Result<()> {
        let id = self.id()?;
        match self.kind {
            ArtifactKind::Prepared => {
                let manifest: super::DurablePreparedSourceManifest =
                    self.store.read_manifest(&self.path.join("manifest.json"))?;
                if manifest.schema_version != super::DURABLE_PREPARED_SOURCE_SCHEMA_VERSION
                    || manifest.artifact_id != id
                    || manifest.identity.artifact_id()? != id
                    || manifest.artifact_rel_path != format!("prepared/{id}/data.vortex")
                {
                    return Err(store_error(
                        "prepared entry belongs to a different identity",
                    ));
                }
            }
            ArtifactKind::Committed => {
                self.store.result_manifest(&self.path, id)?;
            }
        }
        Ok(())
    }

    fn owner_count(&self) -> Result<usize> {
        if !exists(&self.owners)? {
            return Ok(0);
        }
        let mut active = 0;
        let entries = fs::read_dir(&self.owners)
            .map_err(|err| store_error(&format!("cannot list owner leases: {err}")))?;
        for entry in entries {
            self.store.cancel.check()?;
            let path = entry
                .map_err(|err| store_error(&format!("lease entry error: {err}")))?
                .path();
            if path.extension().is_none_or(|ext| ext != "lease") {
                return Err(store_error("unrecognized owner marker"));
            }
            if expired(&path)? == Some(false) {
                active += 1;
            }
        }
        Ok(active)
    }

    pub(super) fn reclaim(&self) -> Result<super::ReclaimOutcome> {
        if !self.present()? {
            return Ok(super::ReclaimOutcome::Absent);
        }
        self.validate_key()?;
        let owner_count = self.owner_count()?;
        if owner_count > 0 {
            return Ok(super::ReclaimOutcome::ProtectedByRetainedOwners { owner_count });
        }
        self.store.cancel.check()?;
        fs::remove_dir_all(&self.path)
            .map_err(|err| store_error(&format!("cannot reclaim durable entry: {err}")))?;
        let _ = fs::remove_dir(&self.owners);
        Ok(super::ReclaimOutcome::Reclaimed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_dir::TestDir;
    use shardloom_core::ShardLoomError;

    struct CancellingSink {
        token: CancellationToken,
        bytes: usize,
    }

    impl Write for CancellingSink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.bytes += bytes.len();
            self.token.cancel();
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn publishing_checks_cancellation_between_chunks_and_releases_the_buffer() {
        let ws = TestDir::new("publish-cancel");
        let path = ws.join("many");
        fs::write(&path, vec![1; STREAM_CHUNK_BYTES * 3]).unwrap();
        let pool = LiveMemoryPool::new(STREAM_CHUNK_BYTES as u64).unwrap();
        let token = CancellationToken::default();
        let mut sink = CancellingSink {
            token: token.clone(),
            bytes: 0,
        };
        assert!(matches!(
            stream(&path, &token, Some(&pool), &mut sink),
            Err(ShardLoomError::Cancelled(_))
        ));
        assert_eq!(sink.bytes, STREAM_CHUNK_BYTES);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn a_waiting_publisher_observes_the_earliest_deadline_without_disturbing_the_owner() {
        let ws = TestDir::new("locked-publication");
        let root = ws.join("store");
        let store = DurableArtifactStore::new(root.clone());
        let owner = store.entry(ArtifactKind::Committed, "request").unwrap();
        let token = CancellationToken::default()
            .with_deadline(std::time::Instant::now() + Duration::from_millis(50));
        let peer = DurableArtifactStore::for_worker(
            root.clone(),
            LiveMemoryPool::new(65_536).unwrap(),
            token,
        );
        assert!(matches!(
            peer.reclaim_committed("request"),
            Err(ShardLoomError::Timeout(_))
        ));
        assert!(!owner.present().unwrap());
        drop(owner);
        assert_eq!(
            store.reclaim_committed("request").unwrap(),
            super::super::ReclaimOutcome::Absent
        );
        assert!(!root.join("committed").exists());
    }
}
