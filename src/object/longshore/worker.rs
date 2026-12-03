//! Run one longshore `S3` state machine on a dedicated I/O thread.
//!
//! Callers send requests over a channel and wake the backend with its `Wake` handle.
//! Linux uses `io_uring` when the kernel and memory-lock limit allow it, and falls back to
//! `PosixIo` (`epoll`). macOS uses `PosixIo` (`kqueue`).

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::thread::JoinHandle;

use anyhow::{anyhow, ensure, Context, Result};
use bytes::Bytes;
use longshore::client::TlsProvider;
use longshore::dns::{Config as DnsConfig, Family, Resolver};
use longshore::http::client::ClientConfig;
use longshore::io::posix::PosixIo;
#[cfg(target_os = "linux")]
use longshore::io::uring::UringIo;
use longshore::io::{BufId, Completions, Io, Limits, Op, Sock, Token, Wake};
use longshore::store::creds::Credentials;
use longshore::store::erase::{self, Failures};
use longshore::store::list::unescape;
use longshore::store::multipart::{self, Part, UploadId};
use longshore::store::options::Options;
use longshore::store::report::{Expect, Limit, Put, Report};
use longshore::store::s3::{
    Checksum, Config as S3Config, Endpoint, Fatal, Outcome, Said, SubmitError, Vendor, S3,
};
use longshore::tls::handshake::ClientSetup;
use tokio::sync::oneshot;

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
    pub bucket_in_path: Option<String>,
    pub region: String,
    pub credentials: Credentials,
}

/// Captured response headers from `S3::said_head`.
#[derive(Clone, Debug, Default)]
pub(super) struct ResponseHeaders {
    pub pairs: Vec<(String, String)>,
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

/// Operations dispatched from Tokio tasks to the longshore I/O thread.
pub(super) enum Command {
    Put {
        key: String,
        body: Bytes,
        put: Put,
        headers: Options,
        reply: oneshot::Sender<Result<ExactResponse, WorkerError>>,
    },
    Head {
        key: String,
        expect: Expect,
        headers: Options,
        reply: oneshot::Sender<Result<ExactResponse, WorkerError>>,
    },
    Get {
        key: String,
        range: Option<(u64, u64)>,
        expect: Expect,
        headers: Options,
        reply: oneshot::Sender<Result<ExactResponse, WorkerError>>,
    },
    List {
        prefix: String,
        start_after: Option<String>,
        continuation: Option<String>,
        delimiter: Option<String>,
        max_keys: u16,
        reply: oneshot::Sender<Result<Bytes, WorkerError>>,
    },
    Erase {
        key: String,
        reply: oneshot::Sender<Result<(), WorkerError>>,
    },
    EraseMany {
        keys: Vec<String>,
        reply: oneshot::Sender<Result<Vec<EraseFailure>, WorkerError>>,
    },
    Copy {
        from: String,
        to: String,
        headers: Options,
        reply: oneshot::Sender<Result<bool, WorkerError>>,
    },
    MultipartBegin {
        key: String,
        headers: Options,
        reply: oneshot::Sender<Result<UploadId, WorkerError>>,
    },
    MultipartPart {
        key: String,
        upload: UploadId,
        number: u32,
        body: Bytes,
        reply: oneshot::Sender<Result<Part, WorkerError>>,
    },
    MultipartComplete {
        key: String,
        upload: UploadId,
        parts: Vec<Part>,
        headers: Options,
        reply: oneshot::Sender<Result<CompleteResponse, WorkerError>>,
    },
    MultipartAbort {
        key: String,
        upload: UploadId,
        reply: oneshot::Sender<Result<(), WorkerError>>,
    },
}

impl Command {
    fn buffers_needed(&self) -> usize {
        match self {
            Self::Put { .. }
            | Self::Get { .. }
            | Self::List { .. }
            | Self::MultipartPart { .. }
            | Self::MultipartComplete { .. } => 1,
            Self::EraseMany { .. } => 2,
            Self::Head { .. }
            | Self::Erase { .. }
            | Self::Copy { .. }
            | Self::MultipartBegin { .. }
            | Self::MultipartAbort { .. } => 0,
        }
    }

    fn is_cancelled(&self) -> bool {
        match self {
            Self::Put { reply, .. } => reply.is_closed(),
            Self::Head { reply, .. } => reply.is_closed(),
            Self::Get { reply, .. } => reply.is_closed(),
            Self::List { reply, .. } => reply.is_closed(),
            Self::Erase { reply, .. } => reply.is_closed(),
            Self::EraseMany { reply, .. } => reply.is_closed(),
            Self::Copy { reply, .. } => reply.is_closed(),
            Self::MultipartBegin { reply, .. } => reply.is_closed(),
            Self::MultipartPart { reply, .. } => reply.is_closed(),
            Self::MultipartComplete { reply, .. } => reply.is_closed(),
            Self::MultipartAbort { reply, .. } => reply.is_closed(),
        }
    }

    fn fail(self, error: WorkerError) {
        match self {
            Self::Put { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Head { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Get { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::List { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Erase { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::EraseMany { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Copy { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::MultipartBegin { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::MultipartPart { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::MultipartComplete { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::MultipartAbort { reply, .. } => {
                let _ = reply.send(Err(error));
            }
        }
    }
}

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
            read_nameservers()?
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
                run_thread(settings, nameservers, rx, ready_tx);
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

/// Read up to two DNS nameservers from `/etc/resolv.conf`.
fn read_nameservers() -> Result<Vec<SocketAddr>> {
    let conf = std::fs::read_to_string("/etc/resolv.conf").unwrap_or_default();
    let servers: Vec<SocketAddr> = longshore::dns::codec::parse_resolv_conf(&conf)
        .into_iter()
        .take(2)
        .map(|ip| SocketAddr::new(ip, 53))
        .collect();
    ensure!(
        !servers.is_empty(),
        "no DNS nameserver found in /etc/resolv.conf"
    );
    Ok(servers)
}

fn build_limits(tls: bool) -> (Limits, u32) {
    let tls_buffers = if tls { 2 * CONNECTIONS } else { 0 };
    let limits = Limits::BASE
        .with_sockets_max(CONNECTIONS + 2)
        .with_buffers(tls_buffers + BUFFERS)
        .with_buffer_size(BUFFER_SIZE as u32)
        .with_small_buffers(CONNECTIONS + 3)
        .with_small_buffer_size(SMALL_BUFFER_SIZE)
        .with_ops_max(CONNECTIONS * 3 + 4 + 2);
    (limits, tls_buffers)
}

fn build_s3(settings: &Settings, nameservers: Vec<SocketAddr>, limits: Limits) -> Result<S3> {
    let endpoint = match settings.fixed_addr {
        Some(addr) => Endpoint::Fixed(addr),
        None => {
            let dns_host = settings
                .dns_host
                .clone()
                .context("missing DNS host for unresolved endpoint")?;
            let family = match nameservers.first().map(SocketAddr::ip) {
                Some(IpAddr::V6(_)) => Family::V6,
                _ => Family::V4,
            };
            let resolver = Resolver::new(
                DnsConfig::new(
                    nameservers,
                    vec![dns_host],
                    [Sock::new(CONNECTIONS), Sock::new(CONNECTIONS + 1)],
                    [limits.small(CONNECTIONS), limits.small(CONNECTIONS + 1)],
                    limits.small(CONNECTIONS + 2),
                    DNS_TOKEN_BASE,
                )
                .with_family(family)
                .with_refresh_ns(30 * SEC)
                .with_timeout_ns(2 * SEC),
            )
            .map_err(|err| anyhow!("cannot build longshore DNS resolver: {err}"))?;
            Endpoint::Resolved(resolver)
        }
    };
    let http = ClientConfig::builder(
        CONNECTIONS,
        0,
        limits.small(0).get(),
        limits.buffer_size(),
        HTTP_TOKEN_BASE,
    )
    .head_max(SMALL_BUFFER_SIZE)
    .request_timeout_ns(REQUEST_TIMEOUT_NS)
    .build()
    .map_err(|err| anyhow!("cannot build longshore HTTP config: {err}"))?;
    let mut config = S3Config::new(
        Vendor::S3,
        settings.host_header.clone(),
        settings.region.clone(),
        settings.credentials,
        http,
        endpoint,
    )
    .with_bucket_in_path(settings.bucket_in_path.clone())
    .with_port(settings.port)
    .with_requests_max(REQUESTS_MAX)
    .with_attempts_max(ATTEMPTS_MAX)
    .with_backoff_ns(BACKOFF_NS)
    .with_backoff_max_ns(BACKOFF_MAX_NS)
    .with_head_capture(SMALL_BUFFER_SIZE);
    if settings.tls {
        let provider =
            TlsProvider::preferred().context("longshore built without a TLS provider feature")?;
        let setup = ClientSetup::with_public_roots_using(provider.into(), false)
            .map_err(|err| anyhow!("cannot build longshore TLS config: {err:?}"))?;
        config = config.with_tls(Some((setup, 0)));
    }
    Ok(S3::new(config))
}

fn run_thread(
    settings: Settings,
    nameservers: Vec<SocketAddr>,
    rx: Receiver<Command>,
    ready: Sender<Result<Arc<dyn Wake>>>,
) {
    let (limits, tls_buffers) = build_limits(settings.tls);
    #[cfg(target_os = "linux")]
    {
        match UringIo::new(limits) {
            Ok(io) => {
                run_loop(io, settings, nameservers, limits, tls_buffers, rx, ready);
                return;
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "longshore io_uring setup failed; falling back to portable POSIX backend"
                );
            }
        }
    }
    match PosixIo::new(limits) {
        Ok(io) => run_loop(io, settings, nameservers, limits, tls_buffers, rx, ready),
        Err(err) => {
            let _ = ready.send(Err(anyhow!("longshore I/O backend setup failed: {err}")));
        }
    }
}

enum InFlightKind {
    Put {
        reply: oneshot::Sender<Result<ExactResponse, WorkerError>>,
    },
    Head {
        reply: oneshot::Sender<Result<ExactResponse, WorkerError>>,
    },
    Get {
        buf: BufId,
        reply: oneshot::Sender<Result<ExactResponse, WorkerError>>,
    },
    List {
        buf: BufId,
        reply: oneshot::Sender<Result<Bytes, WorkerError>>,
    },
    Erase {
        reply: oneshot::Sender<Result<(), WorkerError>>,
    },
    EraseMany {
        response_buf: BufId,
        reply: oneshot::Sender<Result<Vec<EraseFailure>, WorkerError>>,
    },
    Copy {
        reply: oneshot::Sender<Result<bool, WorkerError>>,
    },
    MultipartBegin {
        reply: oneshot::Sender<Result<UploadId, WorkerError>>,
    },
    MultipartPart {
        number: u32,
        reply: oneshot::Sender<Result<Part, WorkerError>>,
    },
    MultipartComplete {
        reply: oneshot::Sender<Result<CompleteResponse, WorkerError>>,
    },
    MultipartAbort {
        reply: oneshot::Sender<Result<(), WorkerError>>,
    },
}

struct InFlight {
    bufs: Vec<BufId>,
    kind: InFlightKind,
}

struct Driver {
    s3: S3,
    free_bufs: Vec<BufId>,
    pending: VecDeque<Command>,
    in_flight: HashMap<u64, InFlight>,
    next_token: u64,
    closed: bool,
}

fn run_loop<IO: Io>(
    mut io: IO,
    settings: Settings,
    nameservers: Vec<SocketAddr>,
    limits: Limits,
    tls_buffers: u32,
    rx: Receiver<Command>,
    ready: Sender<Result<Arc<dyn Wake>>>,
) {
    let s3 = match build_s3(&settings, nameservers, limits) {
        Ok(s3) => s3,
        Err(err) => {
            let _ = ready.send(Err(err));
            return;
        }
    };
    let Some(waker) = io.waker() else {
        let _ = ready.send(Err(anyhow!("longshore I/O backend has no waker")));
        return;
    };
    let mut driver = Driver {
        s3,
        free_bufs: (0..BUFFERS)
            .map(|offset| BufId::new(tls_buffers + offset))
            .collect(),
        pending: VecDeque::new(),
        in_flight: HashMap::new(),
        next_token: 1,
        closed: false,
    };
    driver.s3.start(&mut io);
    if io.submit(WAKE_TOKEN, Op::AwaitWake).is_err()
        || io
            .submit(
                TIMER_TOKEN,
                Op::Timeout {
                    nanos: HEARTBEAT_NS,
                },
            )
            .is_err()
    {
        let _ = ready.send(Err(anyhow!("cannot arm longshore wakeup or timer")));
        return;
    }
    if ready.send(Ok(waker)).is_err() {
        return;
    }

    let mut completions = Completions::new(64);
    loop {
        driver.drain_commands(&rx);
        driver.dispatch_pending(&mut io);
        driver.collect_done(&mut io);
        if driver.closed && driver.pending.is_empty() && driver.in_flight.is_empty() {
            break;
        }
        if io.tick(true, &mut completions).is_err() {
            driver.fail_all();
            break;
        }
        while let Some(c) = completions.pop() {
            if c.token() == WAKE_TOKEN {
                let _ = io.submit(WAKE_TOKEN, Op::AwaitWake);
            } else if c.token() == TIMER_TOKEN {
                driver.s3.tick(&mut io);
                let _ = io.submit(
                    TIMER_TOKEN,
                    Op::Timeout {
                        nanos: HEARTBEAT_NS,
                    },
                );
            } else {
                let _ = driver.s3.on_completion(&mut io, c);
            }
        }
    }
}

impl Driver {
    fn drain_commands(&mut self, rx: &Receiver<Command>) {
        if self.closed {
            return;
        }
        loop {
            match rx.try_recv() {
                Ok(cmd) => self.pending.push_back(cmd),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    self.closed = true;
                    break;
                }
            }
        }
    }

    fn dispatch_pending<IO: Io>(&mut self, io: &mut IO) {
        let mut skipped = 0;
        while skipped < self.pending.len() {
            if self.in_flight.len() >= REQUESTS_MAX as usize {
                break;
            }
            let Some(cmd) = self.pending.pop_front() else {
                break;
            };
            if cmd.is_cancelled() {
                continue;
            }
            let needed = cmd.buffers_needed();
            if self.free_bufs.len() < needed {
                self.pending.push_back(cmd);
                skipped += 1;
                continue;
            }
            let mut bufs = Vec::with_capacity(needed);
            for _ in 0..needed {
                if let Some(buf) = self.free_bufs.pop() {
                    bufs.push(buf);
                }
            }
            if let Err(returned_bufs) = self.submit_command(io, cmd, bufs) {
                self.free_bufs.extend(returned_bufs);
            }
        }
    }

    fn submit_command<IO: Io>(
        &mut self,
        io: &mut IO,
        cmd: Command,
        bufs: Vec<BufId>,
    ) -> std::result::Result<(), Vec<BufId>> {
        let token = self.next_token;
        self.next_token = self.next_token.wrapping_add(1).max(1);
        let limit = Limit::new(
            ATTEMPTS_MAX,
            Some(io.now_ns().saturating_add(OPERATION_DEADLINE_NS)),
        );
        match cmd {
            Command::Put {
                key,
                body,
                put,
                headers,
                reply,
            } => {
                let buf = bufs[0];
                if body.len() > BUFFER_SIZE {
                    let _ = reply.send(Err(WorkerError::Malformed(format!(
                        "PUT body ({} bytes) exceeds buffer size ({BUFFER_SIZE})",
                        body.len()
                    ))));
                    return Err(bufs);
                }
                io.buf(buf)[..body.len()].copy_from_slice(&body);
                if let Err(err) = self.s3.put_with(
                    io,
                    token,
                    &key,
                    buf,
                    body.len() as u32,
                    &put,
                    &headers,
                    limit,
                ) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::Put { reply },
                    },
                );
            }
            Command::Head {
                key,
                expect,
                headers,
                reply,
            } => {
                if let Err(err) = self.s3.head_with(io, token, &key, &expect, &headers, limit) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::Head { reply },
                    },
                );
            }
            Command::Get {
                key,
                range,
                expect,
                headers,
                reply,
            } => {
                let buf = bufs[0];
                if let Err(err) = self
                    .s3
                    .get_with(io, token, &key, range, &expect, buf, &headers, limit)
                {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::Get { buf, reply },
                    },
                );
            }
            Command::List {
                prefix,
                start_after,
                continuation,
                delimiter,
                max_keys,
                reply,
            } => {
                let buf = bufs[0];
                let result = match continuation.as_deref() {
                    Some(cont) => self.s3.list_continue(
                        io,
                        token,
                        &prefix,
                        cont,
                        max_keys,
                        delimiter.as_deref(),
                        buf,
                    ),
                    None => self.s3.list_with(
                        io,
                        token,
                        &prefix,
                        start_after.as_deref(),
                        max_keys,
                        delimiter.as_deref(),
                        buf,
                    ),
                };
                if let Err(err) = result {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::List { buf, reply },
                    },
                );
            }
            Command::Erase { key, reply } => {
                if let Err(err) = self.s3.erase(io, token, &key) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::Erase { reply },
                    },
                );
            }
            Command::EraseMany { keys, reply } => {
                let manifest_buf = bufs[0];
                let response_buf = bufs[1];
                let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
                let Some(len) = erase::write_manifest(io.buf(manifest_buf), &key_refs) else {
                    let _ = reply.send(Err(WorkerError::Malformed(
                        "delete manifest does not fit in buffer or has invalid keys".to_owned(),
                    )));
                    return Err(bufs);
                };
                if let Err(err) =
                    self.s3
                        .erase_many(io, token, manifest_buf, len as u32, response_buf)
                {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::EraseMany {
                            response_buf,
                            reply,
                        },
                    },
                );
            }
            Command::Copy {
                from,
                to,
                headers,
                reply,
            } => {
                if let Err(err) = self.s3.copy_with(io, token, &from, &to, &headers) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::Copy { reply },
                    },
                );
            }
            Command::MultipartBegin {
                key,
                headers,
                reply,
            } => {
                if let Err(err) = self
                    .s3
                    .multipart_begin_with(io, token, &key, false, &headers)
                {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::MultipartBegin { reply },
                    },
                );
            }
            Command::MultipartPart {
                key,
                upload,
                number,
                body,
                reply,
            } => {
                let buf = bufs[0];
                if body.len() > BUFFER_SIZE {
                    let _ = reply.send(Err(WorkerError::Malformed(format!(
                        "multipart part ({} bytes) exceeds buffer size ({BUFFER_SIZE})",
                        body.len()
                    ))));
                    return Err(bufs);
                }
                io.buf(buf)[..body.len()].copy_from_slice(&body);
                if let Err(err) = self.s3.multipart_store_part(
                    io,
                    token,
                    &key,
                    &upload,
                    number,
                    buf,
                    body.len() as u32,
                    Checksum::None,
                ) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::MultipartPart { number, reply },
                    },
                );
            }
            Command::MultipartComplete {
                key,
                upload,
                parts,
                headers,
                reply,
            } => {
                let buf = bufs[0];
                let Some(len) = multipart::write_manifest(io.buf(buf), &parts) else {
                    let _ = reply.send(Err(WorkerError::Malformed(
                        "multipart completion manifest does not fit in buffer".to_owned(),
                    )));
                    return Err(bufs);
                };
                if let Err(err) = self.s3.multipart_complete_with(
                    io, token, &key, &upload, buf, len as u32, None, &headers,
                ) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::MultipartComplete { reply },
                    },
                );
            }
            Command::MultipartAbort { key, upload, reply } => {
                if let Err(err) = self.s3.multipart_abort(io, token, &key, &upload) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.in_flight.insert(
                    token,
                    InFlight {
                        bufs,
                        kind: InFlightKind::MultipartAbort { reply },
                    },
                );
            }
        }
        Ok(())
    }

    fn collect_done<IO: Io>(&mut self, io: &mut IO) {
        while let Some(done) = self.s3.poll() {
            let said = self.s3.said();
            let headers = capture_headers(self.s3.said_head());
            let Some(flight) = self.in_flight.remove(&done.token()) else {
                continue;
            };
            self.finish_flight(io, flight.kind, done.outcome(), said, headers);
            self.free_bufs.extend(flight.bufs);
        }
    }

    fn finish_flight<IO: Io>(
        &self,
        io: &mut IO,
        kind: InFlightKind,
        outcome: Outcome,
        said: Said,
        headers: ResponseHeaders,
    ) {
        match kind {
            InFlightKind::Put { reply } | InFlightKind::Head { reply } => {
                let result = match outcome {
                    Outcome::Report(report) => Ok(ExactResponse {
                        report,
                        headers,
                        body: Bytes::new(),
                    }),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::Get { buf, reply } => {
                let result = match outcome {
                    Outcome::Report(report) => {
                        let body = match report.end() {
                            longshore::store::report::End::Answered(answer)
                                if matches!(answer.status(), 200 | 206) =>
                            {
                                let len = answer.body_len() as usize;
                                Bytes::copy_from_slice(&io.buf(buf)[..len])
                            }
                            _ => Bytes::new(),
                        };
                        Ok(ExactResponse {
                            report,
                            headers,
                            body,
                        })
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 GET outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::List { buf, reply } => {
                let result = match outcome {
                    Outcome::Listed { len } => {
                        Ok(Bytes::copy_from_slice(&io.buf(buf)[..len as usize]))
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 LIST outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::Erase { reply } => {
                let result = match outcome {
                    Outcome::Erased | Outcome::NotFound => Ok(()),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 DELETE outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::EraseMany {
                response_buf,
                reply,
            } => {
                let result = match outcome {
                    Outcome::ErasedMany { len } => {
                        parse_erase_failures(&io.buf(response_buf)[..len as usize])
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 batch DELETE outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::Copy { reply } => {
                let result = match outcome {
                    Outcome::Copied => Ok(true),
                    Outcome::NotFound => Ok(false),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 COPY outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartBegin { reply } => {
                let result = match outcome {
                    Outcome::Begun { upload } => Ok(upload),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart begin outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartPart { number, reply } => {
                let result = match outcome {
                    Outcome::PartStored { tag, checksum } => Ok(Part::new(
                        number,
                        tag,
                        checksum.map(longshore::checksum::crc64_header_value),
                    )),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart part outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartComplete { reply } => {
                let result = match outcome {
                    Outcome::Stored => {
                        let etag = said
                            .etag()
                            .and_then(|tag| {
                                std::str::from_utf8(tag.as_bytes()).ok().map(str::to_owned)
                            })
                            .or_else(|| headers.get("etag").map(str::to_owned));
                        let version = headers.get("x-amz-version-id").map(str::to_owned);
                        Ok(CompleteResponse { etag, version })
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart complete outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartAbort { reply } => {
                let result = match outcome {
                    Outcome::Aborted => Ok(()),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart abort outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
        }
    }

    fn fail_all(&mut self) {
        while let Some(cmd) = self.pending.pop_front() {
            cmd.fail(WorkerError::Closed);
        }
        for (_, flight) in self.in_flight.drain() {
            match flight.kind {
                InFlightKind::Put { reply } | InFlightKind::Head { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::Get { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::List { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::Erase { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::EraseMany { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::Copy { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartBegin { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartPart { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartComplete { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartAbort { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
            }
        }
    }
}

fn fatal_error(fatal: Fatal, said: Said) -> WorkerError {
    match fatal {
        Fatal::Status(status) => WorkerError::Status {
            status,
            code: said
                .code()
                .and_then(|code| std::str::from_utf8(code.as_bytes()).ok().map(str::to_owned)),
        },
        other => WorkerError::Fatal(other),
    }
}

fn capture_headers(head: longshore::store::s3::SaidHead<'_>) -> ResponseHeaders {
    let mut pairs = Vec::new();
    for (name, value) in head.headers() {
        let Ok(name) = std::str::from_utf8(name) else {
            continue;
        };
        let Ok(value) = std::str::from_utf8(value) else {
            continue;
        };
        pairs.push((name.to_ascii_lowercase(), value.to_owned()));
    }
    ResponseHeaders { pairs }
}

impl ResponseHeaders {
    pub(super) fn get(&self, name: &str) -> Option<&str> {
        self.pairs
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

fn parse_erase_failures(xml: &[u8]) -> Result<Vec<EraseFailure>, WorkerError> {
    let parsed = Failures::parse(xml)
        .map_err(|err| WorkerError::Malformed(format!("invalid batch delete XML: {err:?}")))?;
    let mut out = Vec::new();
    for item in parsed {
        let failure = item.map_err(|err| {
            WorkerError::Malformed(format!("invalid batch delete entry: {err:?}"))
        })?;
        let mut decoded = vec![0u8; failure.key_raw().len()];
        let n = unescape(failure.key_raw(), &mut decoded)
            .ok_or_else(|| WorkerError::Malformed("cannot unescape batch delete key".to_owned()))?;
        let key = String::from_utf8(decoded[..n].to_vec()).map_err(|_| {
            WorkerError::Malformed("batch delete key is not valid UTF-8".to_owned())
        })?;
        let code = String::from_utf8_lossy(failure.code()).into_owned();
        out.push(EraseFailure { key, code });
    }
    Ok(out)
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
