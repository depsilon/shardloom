//! Own the entire fixture tree, including sidecars created by child processes.

use std::{
    fs,
    io::ErrorKind,
    ops::Deref,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[must_use]
pub struct TestDir(PathBuf);

impl TestDir {
    pub fn new(label: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let temp = std::env::temp_dir();
        let pid = std::process::id();
        loop {
            let seq = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = temp.join(format!("shardloom-{label}-{pid}-{seq}"));
            // Only own a directory we created. A prior process may have used this PID.
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => panic!("could not create {} ({error})", path.display()),
            }
        }
    }
}

impl Deref for TestDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TestDir {
    fn as_ref(&self) -> &Path {
        self
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            // Preserve the original failure during unwinding.
            assert!(
                std::thread::panicking(),
                "could not clean up {} ({error})",
                self.display()
            );
        }
    }
}
