//! TLS configurations that reload when their certificate, key, or CA files change.
//!
//! Each new connection asks for the current configuration. At most once per [`CHECK_INTERVAL`]
//! that call compares the files' metadata with the loaded version on a blocking thread, and
//! builds the configuration again after a change. A rebuilt configuration starts with an empty session cache, so a session
//! of the previous files cannot resume. A load that fails, such as a key that does not match its
//! certificate or a file that the process cannot read, keeps the previous configuration. It logs
//! an error once, and later checks retry it. Open connections keep the identity of their handshake.

use anyhow::Result;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// The shortest time between two checks of the files.
pub(super) const CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The metadata that identifies one version of a file.
type Stamp = Option<(SystemTime, u64, u64)>;

fn stamp(path: &Path) -> Stamp {
    let metadata = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&metadata);
    #[cfg(not(unix))]
    let inode = 0;
    Some((metadata.modified().ok()?, metadata.len(), inode))
}

type Load<T> = Box<dyn Fn() -> Result<T> + Send + Sync>;

/// A value built from `paths` that follows their changes.
pub struct Watched<T>(Arc<Inner<T>>);

struct Inner<T> {
    paths: Vec<PathBuf>,
    load: Load<T>,
    state: Mutex<State<T>>,
}

struct State<T> {
    checked: Instant,
    /// A thread checks the files now.
    checking: bool,
    /// The stamps of the loaded value.
    loaded: Vec<Stamp>,
    /// The stamps of the last failed load, which logged its error.
    failed: Option<Vec<Stamp>>,
    value: Arc<T>,
}

impl<T: Send + Sync + 'static> Watched<T> {
    pub(super) fn open(
        paths: Vec<PathBuf>,
        load: impl Fn() -> Result<T> + Send + Sync + 'static,
    ) -> Result<Self> {
        let loaded = paths.iter().map(|p| stamp(p)).collect();
        let value = Arc::new(load()?);
        Ok(Self(Arc::new(Inner {
            paths,
            load: Box::new(load),
            state: Mutex::new(State {
                checked: Instant::now(),
                checking: false,
                loaded,
                failed: None,
                value,
            }),
        })))
    }

    /// The value of the current files. When a check is due, the caller waits for it on a
    /// blocking thread, so that slow file access cannot hold up a runtime worker. Calls during
    /// another caller's check take the last good value.
    pub async fn current(&self) -> Arc<T> {
        let due = {
            let mut state = self.0.lock();
            let due = !state.checking && state.checked.elapsed() >= CHECK_INTERVAL;
            state.checking |= due;
            due
        };
        if due {
            let inner = self.0.clone();
            // The check resets `checking` itself, also when this caller goes away.
            let _ = tokio::task::spawn_blocking(move || inner.check()).await;
        }
        self.0.lock().value.clone()
    }

    /// The last good value, without a check.
    pub(crate) fn last(&self) -> Arc<T> {
        self.0.lock().value.clone()
    }
}

#[cfg(test)]
impl<T: Send + Sync + 'static> Watched<T> {
    /// Make the next call check the files.
    pub(crate) fn expire(&self) {
        self.0.lock().checked = Instant::now() - CHECK_INTERVAL;
    }
}

impl<T> Inner<T> {
    fn lock(&self) -> std::sync::MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn check(&self) {
        let stamps: Vec<_> = self.paths.iter().map(|p| stamp(p)).collect();
        // Retry a failed load also with the same stamps: a change of the file mode or owner
        // does not change them.
        let due = {
            let state = self.lock();
            stamps != state.loaded || state.failed.is_some()
        };
        let loaded = due.then(|| (self.load)());
        let mut state = self.lock();
        state.checking = false;
        state.checked = Instant::now();
        match loaded {
            None => (),
            Some(Ok(value)) => {
                state.value = Arc::new(value);
                state.loaded = stamps;
                state.failed = None;
                tracing::info!(files = ?self.paths, "reloaded TLS files");
            }
            Some(Err(error)) => {
                if state.failed.as_ref() != Some(&stamps) {
                    tracing::error!(
                        files = ?self.paths,
                        error = format!("{error:#}"),
                        "cannot reload TLS files; keeping the previous version"
                    );
                }
                state.failed = Some(stamps);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn reloads_after_a_change_and_retries_a_failed_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        std::fs::write(&path, "1").unwrap();
        // A load fails while `broken` is set, as for a file that the process cannot read.
        let broken = Arc::new(AtomicBool::new(false));
        let watched = {
            let (path, broken) = (path.clone(), broken.clone());
            Watched::open(vec![path.clone()], move || {
                anyhow::ensure!(!broken.load(Ordering::SeqCst), "unreadable");
                Ok(std::fs::read_to_string(&path)?)
            })
            .unwrap()
        };
        assert_eq!(*watched.current().await, "1");

        // A change is seen only after the check interval.
        std::fs::write(&path, "22").unwrap();
        assert_eq!(*watched.current().await, "1");
        watched.expire();
        assert_eq!(*watched.current().await, "22");

        // A failed load keeps the value. Fixing the cause without a change of the file reloads it.
        std::fs::write(&path, "333").unwrap();
        broken.store(true, Ordering::SeqCst);
        watched.expire();
        assert_eq!(*watched.current().await, "22");
        watched.expire();
        assert_eq!(*watched.current().await, "22");
        broken.store(false, Ordering::SeqCst);
        watched.expire();
        assert_eq!(*watched.current().await, "333");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_slow_load_does_not_hold_up_callers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        std::fs::write(&path, "1").unwrap();
        let watched = {
            let path = path.clone();
            Watched::open(vec![path.clone()], move || {
                let value = std::fs::read_to_string(&path)?;
                if value != "1" {
                    std::thread::sleep(Duration::from_millis(500));
                }
                Ok(value)
            })
            .unwrap()
        };
        let watched = Arc::new(watched);
        std::fs::write(&path, "2").unwrap();
        watched.expire();
        // The check runs off the only runtime worker: a timer keeps firing while it loads.
        let reload = tokio::spawn({
            let watched = watched.clone();
            async move { watched.current().await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let started = Instant::now();
        // A call during the check takes the last good value at once.
        assert_eq!(*watched.current().await, "1");
        let mut ticks = 0;
        while !reload.is_finished() {
            tokio::time::sleep(Duration::from_millis(10)).await;
            ticks += 1;
        }
        assert!(ticks >= 10, "{ticks} ticks in {:?}", started.elapsed());
        assert_eq!(*reload.await.unwrap(), "2");
    }
}
