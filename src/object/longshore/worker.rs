//! Run one longshore `S3` state machine on a dedicated I/O thread.
//!
//! Callers send requests over a channel and wake the backend with its `Wake` handle.
//! Linux uses `io_uring` when the kernel and memory-lock limit allow it, and falls back to
//! `PosixIo` (`epoll`). macOS uses `PosixIo` (`kqueue`).

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::thread::JoinHandle;

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use longshore::io::{Token, Wake};
use longshore::store::creds::Credentials;
use longshore::store::report::Report;
use longshore::store::s3::{Fatal, SubmitError};

mod command;
mod complete;
mod driver;
mod runtime;

pub(super) use command::Command;

const MS: u64 = 1_000_000;
const SEC: u64 = 1_000 * MS;

/// Keep-alive HTTP/1.1 connections per store.
const CONNECTIONS: u32 = 8;
/// Body buffers lent to in-flight transfers.
const BUFFERS: u32 = 6;
/// Bytes per body buffer. Fits `object_store::buffered::BufWriter`'s default 10 MiB part.
pub(super) const BUFFER_SIZE: usize = 10 * 1024 * 1024;
/// Maximum concurrent S3 slots inside one worker.
const REQUESTS_MAX: u32 = 64;
/// Small buffer size for HTTP heads and DNS packets.
const SMALL_BUFFER_SIZE: u32 = 8192;
/// Single-attempt HTTP request timeout.
const REQUEST_TIMEOUT_NS: u64 = 10 * SEC;
/// Total attempts per operation, including the first.
pub(super) const ATTEMPTS_MAX: u32 = 3;
/// Per-operation retry window for exact operations.
const OPERATION_DEADLINE_NS: u64 = 15 * SEC;
/// Initial slow-down backoff.
const BACKOFF_NS: u64 = 200 * MS;
/// Maximum slow-down backoff.
const BACKOFF_MAX_NS: u64 = 2 * SEC;
/// Periodic timer tick for timeouts and retries.
const HEARTBEAT_NS: u64 = 50 * MS;

const HTTP_TOKEN_BASE: u64 = 1 << 40;
const DNS_TOKEN_BASE: u64 = 3 << 40;
const WAKE_TOKEN: Token = Token::new(7 << 40);
const TIMER_TOKEN: Token = Token::new((7 << 40) + 1);

/// Validated connection settings for one S3 endpoint.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct Settings {
    pub host_header: String,
    pub dns_host: Option<String>,
    pub fixed_addr: Option<SocketAddr>,
    pub port: u16,
    pub tls: bool,
    pub bucket_in_path: String,
    pub region: String,
    pub credentials: Credentials,
}

/// Captured response headers from `S3::said_head`.
#[derive(Clone, Debug, Default)]
pub(super) struct ResponseHeaders {
    pub pairs: Vec<(String, String)>,
}

impl ResponseHeaders {
    pub(super) fn get(&self, name: &str) -> Option<&str> {
        self.pairs
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// Result of an exact `put_with`, `head_with`, or `get_with` call.
#[derive(Debug)]
pub(super) struct ExactResponse {
    pub report: Report,
    pub headers: ResponseHeaders,
    pub body: Bytes,
}

/// Result of a multipart completion.
#[derive(Debug)]
pub(super) struct CompleteResponse {
    pub etag: Option<String>,
    pub version: Option<String>,
}

/// One failed key reported by S3 `DeleteObjects`.
#[derive(Debug)]
pub(super) struct EraseFailure {
    pub key: String,
    pub code: String,
}

/// Error returned by the worker before or during an S3 operation.
#[derive(Debug)]
pub(super) enum WorkerError {
    Submit(SubmitError),
    Fatal(Fatal),
    Status { status: u16, code: Option<String> },
    Malformed(String),
    Closed,
}

impl std::fmt::Display for WorkerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Submit(err) => write!(f, "request rejected by longshore: {err:?}"),
            Self::Fatal(err) => write!(f, "{err}"),
            Self::Status {
                status,
                code: Some(code),
            } => write!(f, "store returned HTTP {status} ({code})"),
            Self::Status { status, code: None } => write!(f, "store returned HTTP {status}"),
            Self::Malformed(msg) => f.write_str(msg),
            Self::Closed => f.write_str("longshore worker closed"),
        }
    }
}

impl std::error::Error for WorkerError {}

/// Shareable handle to the dedicated longshore I/O thread.
pub(super) struct WorkerHandle {
    tx: Option<Sender<Command>>,
    waker: Arc<dyn Wake>,
    alive: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for WorkerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerHandle").finish_non_exhaustive()
    }
}

impl WorkerHandle {
    /// Return a live worker for `settings`, reusing one already running in this process.
    ///
    /// Multiple stores for the same bucket, endpoint, and credentials share one I/O backend,
    /// connection pool, and buffer pool. When the last store drops, the worker exits.
    pub(super) fn shared(settings: Settings) -> Result<Arc<Self>> {
        static WORKERS: LazyLock<Mutex<HashMap<Settings, Weak<WorkerHandle>>>> =
            LazyLock::new(Mutex::default);
        let mut workers = WORKERS.lock().unwrap_or_else(|poison| poison.into_inner());
        workers.retain(|_, handle| {
            handle
                .upgrade()
                .is_some_and(|worker| worker.alive.load(Ordering::Acquire))
        });
        if let Some(worker) = workers.get(&settings).and_then(Weak::upgrade) {
            if worker.alive.load(Ordering::Acquire) {
                return Ok(worker);
            }
        }
        let worker = Arc::new(Self::spawn(settings.clone())?);
        workers.insert(settings, Arc::downgrade(&worker));
        Ok(worker)
    }

    pub(super) fn spawn(settings: Settings) -> Result<Self> {
        let nameservers = if settings.fixed_addr.is_none() {
            runtime::read_nameservers()?
        } else {
            Vec::new()
        };
        let (tx, rx) = mpsc::channel();
        let (ready_tx, ready_rx) = mpsc::channel::<Result<Arc<dyn Wake>>>();
        let alive = Arc::new(AtomicBool::new(true));
        let thread_alive = Arc::clone(&alive);
        let join = std::thread::Builder::new()
            .name("longshore-s3-io".to_owned())
            .spawn(move || {
                runtime::run_thread(settings, nameservers, rx, ready_tx);
                thread_alive.store(false, Ordering::Release);
            })
            .context("cannot spawn longshore I/O thread")?;
        let waker = ready_rx
            .recv()
            .map_err(|_| anyhow!("longshore I/O thread exited during startup"))??;
        Ok(Self {
            tx: Some(tx),
            waker,
            alive,
            join: Some(join),
        })
    }

    pub(super) fn send(&self, command: Command) -> Result<(), WorkerError> {
        let Some(tx) = &self.tx else {
            return Err(WorkerError::Closed);
        };
        tx.send(command).map_err(|_| WorkerError::Closed)?;
        self.waker.wake();
        Ok(())
    }
}

impl Drop for WorkerHandle {
    fn drop(&mut self) {
        self.tx.take();
        self.waker.wake();
        if let Some(join) = self.join.take() {
            // Avoid deadlocking if a caller drops the handle on the I/O thread itself.
            if std::thread::current().id() != join.thread().id() {
                let _ = join.join();
            }
        }
    }
}

/// Resolve an endpoint host that may be an IP literal, `[ipv6]`, or `localhost`.
pub(super) fn parse_fixed_addr(raw_host: &str, port: u16) -> Option<SocketAddr> {
    let trimmed = raw_host
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(raw_host);
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Some(SocketAddr::new(ip, port));
    }
    if raw_host.eq_ignore_ascii_case("localhost") {
        return Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port));
    }
    None
}
