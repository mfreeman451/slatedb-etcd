//! Dedicated `longshore::tcp::Net` transport for hot peer Raft frame streams.
//!
//! One background I/O thread per member drives both the inbound Raft TCP listener and outbound
//! Raft connections over `UringIo` on Linux (with `PosixIo` fallback) and `PosixIo` on macOS.
//! Snapshots, gRPC forwarding, and HTTP diagnostics continue to use the peer HTTP/gRPC listener.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{anyhow, ensure, Context, Result};
use longshore::io::posix::PosixIo;
#[cfg(target_os = "linux")]
use longshore::io::uring::UringIo;
use longshore::io::{Completions, Io, Limits, Op, Token, Wake};
use longshore::tcp::{
    Config as TcpConfig, Conn, ConnOpts, Event as TcpEvent, Framing, HeaderFraming,
    KernelTransport, ListenConfig, Net, Rx, SendError, Sizes, Tls as TcpTls,
};
use raft::eraftpb::MessageType;
use tokio::sync::{mpsc as tokio_mpsc, oneshot};

use crate::api::Refusals;
use crate::node::Event as NodeEvent;
use crate::peer::{decode_message, process_id, Identity, FRAME_LIMIT, WINDOW};
use crate::tls::{LongshorePeerTls, Watched};

const MS: u64 = 1_000_000;
const SEC: u64 = 1_000 * MS;

/// Maximum wire frame length, including the 4-byte length prefix.
const MAX_WIRE_FRAME: u32 = 64 * 1024;
/// Maximum payload bytes in one frame chunk (`MAX_WIRE_FRAME - 4 len - 1 kind - 8 seq`).
const MAX_CHUNK: usize = (MAX_WIRE_FRAME as usize) - 4 - 1 - 8;

/// Maximum outbound and inbound peer TCP connections per member.
const MAX_CONNECTS: u32 = 16;
const MAX_ACCEPTS: u32 = 16;

const KIND_HELLO: u8 = 1;
const KIND_HELLO_OK: u8 = 2;
const KIND_FRAME: u8 = 3;
const KIND_FRAME_CHUNK: u8 = 4;
const KIND_FRAME_END: u8 = 5;
const KIND_RECEIPT: u8 = 6;
const PROTOCOL_VERSION: u8 = 1;

const TCP_TOKEN_BASE: u64 = 1 << 40;
const WAKE_TOKEN: Token = Token::new(7 << 40);
const TIMER_TOKEN: Token = Token::new((7 << 40) + 1);
const POLL_MAX_NS: u64 = 50 * MS;
const CONNECT_TIMEOUT_NS: u64 = 2 * SEC;

/// Admission checker shared with the HTTP/gRPC peer endpoints.
#[derive(Clone)]
pub(crate) struct PeerAdmit {
    pub identity: Identity,
    pub refusals: Arc<Refusals>,
}

impl PeerAdmit {
    fn admit(&self, cluster: Option<&str>, store: Option<&str>) -> Result<(), &'static str> {
        match self.identity.admits(cluster, store) {
            Ok(()) => Ok(()),
            Err(crate::peer::Mismatch::Cluster) => Err("peer cluster does not match"),
            Err(crate::peer::Mismatch::Store) => {
                self.refusals.record(&self.identity, store);
                Err("peer shared store does not match")
            }
        }
    }
}

struct HubWake {
    tx: tokio_mpsc::UnboundedSender<HubCmd>,
    waker: Arc<dyn Wake>,
    asleep: Arc<AtomicBool>,
}

impl HubWake {
    fn wake(&self) {
        if self.asleep.swap(false, Ordering::SeqCst) {
            self.waker.wake();
        }
    }

    fn send(&self, cmd: HubCmd) {
        if self.tx.send(cmd).is_ok() {
            self.wake();
        }
    }
}

/// Zero-allocation receipt handle sent with [`NodeEvent::PeerTcpFrame`].
///
/// The Raft node calls [`TcpAck::accept`] or [`TcpAck::reject`] synchronously after stepping the
/// message. Dropping an unfinished handle closes the inbound peer stream.
pub struct TcpAck {
    conn: Conn,
    sequence: u64,
    hub: Arc<HubWake>,
    done: bool,
}

impl TcpAck {
    pub(crate) fn accept(mut self) {
        self.done = true;
        self.hub.send(HubCmd::SendReceipt {
            conn: self.conn,
            sequence: self.sequence,
        });
    }

    pub(crate) fn reject(mut self) {
        self.done = true;
        self.hub.send(HubCmd::Close(self.conn));
    }
}

impl Drop for TcpAck {
    fn drop(&mut self) {
        if !self.done {
            self.hub.send(HubCmd::Close(self.conn));
        }
    }
}

/// Shareable handle to the member's `longshore::tcp` peer I/O thread.
pub(crate) struct Hub {
    wake: Arc<HubWake>,
    listen_addr: SocketAddr,
    tls_watched: Option<Arc<Watched<LongshorePeerTls>>>,
    last_tls: Mutex<Option<Arc<LongshorePeerTls>>>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for Hub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerTcpHub")
            .field("listen_addr", &self.listen_addr)
            .field("tls", &self.tls_watched.is_some())
            .finish()
    }
}

/// An established outbound Raft peer stream over `longshore::tcp`.
pub(crate) struct PeerTcpStream {
    conn: Conn,
    hub: Arc<Hub>,
    receipts: tokio_mpsc::UnboundedReceiver<u64>,
}

impl PeerTcpStream {
    /// Queue one Raft message payload with `sequence` without waking the I/O thread yet.
    /// Call [`PeerTcpStream::flush`] after queuing a batch.
    pub(crate) fn queue(&self, sequence: u64, payload: Vec<u8>) -> Result<()> {
        ensure!(payload.len() <= FRAME_LIMIT, "peer frame is too large");
        self.hub.send_cmd_nowake(HubCmd::SendMessage {
            conn: self.conn,
            sequence,
            payload,
        })
    }

    /// Wake the I/O thread to transmit all queued frames in one coalesced send.
    pub(crate) fn flush(&self) {
        self.hub.wake();
    }

    /// Receive the next ordered receipt sequence number, or `None` when the stream ends.
    pub(crate) async fn next_receipt(&mut self) -> Option<u64> {
        self.receipts.recv().await
    }

    /// Drain an already-queued receipt without awaiting.
    pub(crate) fn try_next_receipt(&mut self) -> Option<u64> {
        self.receipts.try_recv().ok()
    }
}

impl Drop for PeerTcpStream {
    fn drop(&mut self) {
        let _ = self.hub.send_cmd(HubCmd::Close(self.conn));
    }
}

type ConnectReply = oneshot::Sender<Result<(Conn, tokio_mpsc::UnboundedReceiver<u64>)>>;

enum HubCmd {
    Connect {
        addr: SocketAddr,
        server_name: Option<String>,
        identity: Identity,
        reply: ConnectReply,
    },
    SendMessage {
        conn: Conn,
        sequence: u64,
        payload: Vec<u8>,
    },
    SendReceipt {
        conn: Conn,
        sequence: u64,
    },
    Close(Conn),
    SetTls(TcpTls),
    Shutdown,
}

struct PartialFrame {
    sequence: u64,
    data: Vec<u8>,
}

struct InboundConn {
    admitted: bool,
    process: Option<u64>,
    named: bool,
    last_sequence: u64,
    partial: Option<PartialFrame>,
    tx_queue: VecDeque<Vec<u8>>,
}

struct OutboundConn {
    identity: Identity,
    ready: Option<ConnectReply>,
    receipts: Option<tokio_mpsc::UnboundedSender<u64>>,
    tx_queue: VecDeque<Vec<u8>>,
}

struct ReadyInfo {
    wake: Arc<HubWake>,
    listen_addr: SocketAddr,
}

impl Hub {
    /// Start the dedicated `longshore::tcp` peer listener and I/O thread.
    pub(crate) fn start(
        bind_addr: SocketAddr,
        admit: PeerAdmit,
        peer_events: tokio_mpsc::Sender<NodeEvent>,
        tls_watched: Option<Arc<Watched<LongshorePeerTls>>>,
    ) -> Result<Arc<Self>> {
        let initial_tls = tls_watched.as_ref().map(|watched| {
            let guard = watched.last();
            (guard.clone(), guard.to_tcp_tls())
        });
        let (last_tls_arc, initial_tcp_tls) = match initial_tls {
            Some((arc, tcp_tls)) => (Some(arc), Some(tcp_tls)),
            None => (None, None),
        };
        let (tx, rx) = tokio_mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = mpsc::channel::<Result<ReadyInfo>>();
        let asleep = Arc::new(AtomicBool::new(false));
        let join = std::thread::Builder::new()
            .name("longshore-peer-io".to_owned())
            .spawn(move || {
                run_thread(
                    bind_addr,
                    admit,
                    peer_events,
                    initial_tcp_tls,
                    tx,
                    rx,
                    asleep,
                    ready_tx,
                );
            })
            .context("cannot spawn longshore peer I/O thread")?;
        let ready = ready_rx
            .recv()
            .map_err(|_| anyhow!("longshore peer I/O thread exited during startup"))??;
        Ok(Arc::new(Self {
            wake: ready.wake,
            listen_addr: ready.listen_addr,
            tls_watched,
            last_tls: Mutex::new(last_tls_arc),
            join: Mutex::new(Some(join)),
        }))
    }

    /// Return the bound Raft TCP listener address.
    pub(crate) fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    /// Check whether watched TLS files reloaded and push any new setup to the I/O thread.
    pub(crate) async fn sync_tls(&self) {
        let Some(watched) = &self.tls_watched else {
            return;
        };
        let current = watched.current().await;
        let changed = {
            let mut last = self
                .last_tls
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let changed = last
                .as_ref()
                .is_none_or(|prev| !Arc::ptr_eq(prev, &current));
            if changed {
                *last = Some(current.clone());
            }
            changed
        };
        if changed {
            let _ = self.send_cmd(HubCmd::SetTls(current.to_tcp_tls()));
        }
    }

    /// Dial a peer's `longshore::tcp` Raft listener and complete the identity handshake.
    pub(crate) async fn connect(
        self: &Arc<Self>,
        addr: SocketAddr,
        server_name: Option<String>,
        identity: Identity,
    ) -> Result<PeerTcpStream> {
        self.sync_tls().await;
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_cmd(HubCmd::Connect {
            addr,
            server_name,
            identity,
            reply: reply_tx,
        })?;
        let (conn, receipts) = tokio::time::timeout(Duration::from_secs(2), reply_rx)
            .await
            .map_err(|_| anyhow!("peer TCP connect timed out"))?
            .map_err(|_| anyhow!("peer TCP hub stopped"))??;
        Ok(PeerTcpStream {
            conn,
            hub: Arc::clone(self),
            receipts,
        })
    }

    /// Stop the I/O thread and close all peer TCP sockets.
    pub(crate) fn shutdown(&self) {
        let _ = self.wake.tx.send(HubCmd::Shutdown);
        self.wake.waker.wake();
        let join = self
            .join
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(handle) = join {
            if std::thread::current().id() != handle.thread().id() {
                let _ = handle.join();
            }
        }
    }

    fn send_cmd_nowake(&self, cmd: HubCmd) -> Result<()> {
        self.wake
            .tx
            .send(cmd)
            .map_err(|_| anyhow!("peer TCP hub closed"))
    }

    fn wake(&self) {
        self.wake.wake();
    }

    fn send_cmd(&self, cmd: HubCmd) -> Result<()> {
        self.send_cmd_nowake(cmd)?;
        self.wake();
        Ok(())
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn build_sizes(tls: bool) -> Sizes {
    Sizes::new(MAX_CONNECTS, MAX_ACCEPTS, 1)
        .with_frames(32, MAX_WIRE_FRAME)
        .with_segments(64, MAX_WIRE_FRAME)
        .with_ring(64, 16 * 1024)
        .with_header_max(16)
        .with_spans(WINDOW as u32)
        .with_zero_copy_min(u32::MAX)
        .with_zero_copy_sends(0, 0)
        .with_tls(tls)
        .with_token_base(TCP_TOKEN_BASE)
}

fn conn_opts() -> ConnOpts {
    let framing = Framing::Header(
        HeaderFraming::length_prefix(MAX_WIRE_FRAME).expect("valid 64 KiB length-prefix framing"),
    );
    ConnOpts::new(framing)
        .with_rx(Rx::Ring)
        .with_connect_timeout_ns(CONNECT_TIMEOUT_NS)
        .with_handshake_timeout_ns(CONNECT_TIMEOUT_NS)
}

#[allow(clippy::too_many_arguments)]
fn run_thread(
    bind_addr: SocketAddr,
    admit: PeerAdmit,
    peer_events: tokio_mpsc::Sender<NodeEvent>,
    initial_tls: Option<TcpTls>,
    cmd_tx: tokio_mpsc::UnboundedSender<HubCmd>,
    cmd_rx: tokio_mpsc::UnboundedReceiver<HubCmd>,
    asleep: Arc<AtomicBool>,
    ready: mpsc::Sender<Result<ReadyInfo>>,
) {
    let tls_enabled = initial_tls.is_some();
    let sizes = build_sizes(tls_enabled);
    let (mut limits, cfg) = match TcpConfig::plan(Limits::BASE, sizes) {
        Ok(planned) => planned,
        Err(err) => {
            let _ = ready.send(Err(anyhow!("cannot plan longshore TCP limits: {err:?}")));
            return;
        }
    };
    // Reserve two extra ops for `Op::AwaitWake` and `Op::Timeout`.
    limits = limits.with_ops_max(limits.ops_max().saturating_add(2));

    #[cfg(target_os = "linux")]
    {
        match UringIo::new(limits) {
            Ok(mut io) => {
                io.no_delay(true);
                run_loop(
                    io,
                    cfg,
                    limits,
                    bind_addr,
                    admit,
                    peer_events,
                    initial_tls,
                    cmd_tx,
                    cmd_rx,
                    asleep,
                    ready,
                );
                return;
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "io_uring unavailable for peer TCP transport; falling back to PosixIo"
                );
            }
        }
    }

    match PosixIo::new(limits) {
        Ok(mut io) => {
            io.no_delay(true);
            run_loop(
                io,
                cfg,
                limits,
                bind_addr,
                admit,
                peer_events,
                initial_tls,
                cmd_tx,
                cmd_rx,
                asleep,
                ready,
            );
        }
        Err(err) => {
            let _ = ready.send(Err(anyhow!("cannot start PosixIo for peer TCP: {err}")));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_loop<IO: Io>(
    mut io: IO,
    cfg: TcpConfig,
    limits: Limits,
    bind_addr: SocketAddr,
    admit: PeerAdmit,
    peer_events: tokio_mpsc::Sender<NodeEvent>,
    initial_tls: Option<TcpTls>,
    cmd_tx: tokio_mpsc::UnboundedSender<HubCmd>,
    mut cmd_rx: tokio_mpsc::UnboundedReceiver<HubCmd>,
    asleep: Arc<AtomicBool>,
    ready: mpsc::Sender<Result<ReadyInfo>>,
) {
    let Some(waker) = io.waker() else {
        let _ = ready.send(Err(anyhow!("I/O backend has no wake support")));
        return;
    };
    let tls_enabled = initial_tls.is_some();
    let mut transport = KernelTransport::<IO>::new(&cfg);
    if let Some(tls) = initial_tls {
        transport = transport.with_tls(tls);
    }
    let mut net = Net::new(transport, cfg, &limits);
    let opts = conn_opts();
    let listen_cfg = ListenConfig::new(opts)
        .with_tls(tls_enabled)
        .with_limit(MAX_ACCEPTS);
    let listener = match net.listen(&mut io, bind_addr, listen_cfg) {
        Ok(listener) => listener,
        Err(err) => {
            let _ = ready.send(Err(anyhow!("cannot listen on {bind_addr}: {err:?}")));
            return;
        }
    };
    let Some(listen_addr) = net.listener_addr(listener) else {
        let _ = ready.send(Err(anyhow!("listener on {bind_addr} has no bound address")));
        return;
    };
    let hub_wake = Arc::new(HubWake {
        tx: cmd_tx,
        waker,
        asleep: Arc::clone(&asleep),
    });
    if ready
        .send(Ok(ReadyInfo {
            wake: Arc::clone(&hub_wake),
            listen_addr,
        }))
        .is_err()
    {
        return;
    }

    let mut inbounds: HashMap<Conn, InboundConn> = HashMap::new();
    let mut outbounds: HashMap<Conn, OutboundConn> = HashMap::new();
    let mut completions = Completions::new(256);
    let mut wake_armed = false;
    let mut timer_armed = false;
    let mut stopping = false;

    while !stopping {
        stopping = drain_commands(
            &mut io,
            &mut net,
            &mut cmd_rx,
            tls_enabled,
            opts,
            &mut inbounds,
            &mut outbounds,
        );
        if stopping {
            break;
        }
        let now = io.now_ns();
        net.poll(&mut io, now);

        if !wake_armed && io.submit(WAKE_TOKEN, Op::AwaitWake).is_ok() {
            wake_armed = true;
        }
        // Only arm a timer when `Net` actually has a connect/handshake/reconnect deadline.
        if !timer_armed {
            if let Some(deadline) = net.next_deadline() {
                let wait_ns = deadline.saturating_sub(now).clamp(MS, POLL_MAX_NS);
                if io
                    .submit(TIMER_TOKEN, Op::Timeout { nanos: wait_ns })
                    .is_ok()
                {
                    timer_armed = true;
                }
            }
        }

        // Double-checked sleep flag: skip `eventfd` wakes while we are active,
        // and re-check the command queue once after arming `asleep = true`.
        asleep.store(true, Ordering::SeqCst);
        if !cmd_rx.is_empty() {
            asleep.store(false, Ordering::Relaxed);
            continue;
        }

        let tick_res = io.tick(true, &mut completions);
        asleep.store(false, Ordering::Release);
        if tick_res.is_err() {
            break;
        }
        while let Some(c) = completions.pop() {
            if c.token() == WAKE_TOKEN {
                wake_armed = false;
            } else if c.token() == TIMER_TOKEN {
                timer_armed = false;
            } else {
                let _ = net.on_completion(&mut io, c);
            }
        }

        while let Some(event) = net.next_event() {
            handle_event(
                &mut io,
                &mut net,
                event,
                &admit,
                &peer_events,
                &hub_wake,
                &mut inbounds,
                &mut outbounds,
            );
        }
    }

    let _ = net.close_listener(&mut io, listener);
    for (conn, _) in inbounds.drain() {
        let _ = net.close(&mut io, conn);
    }
    for (conn, mut out) in outbounds.drain() {
        if let Some(reply) = out.ready.take() {
            let _ = reply.send(Err(anyhow!("peer TCP hub stopped")));
        }
        let _ = net.close(&mut io, conn);
    }
    let now = io.now_ns();
    net.poll(&mut io, now);
}

#[allow(clippy::too_many_arguments)]
fn drain_commands<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    rx: &mut tokio_mpsc::UnboundedReceiver<HubCmd>,
    tls_enabled: bool,
    opts: ConnOpts,
    inbounds: &mut HashMap<Conn, InboundConn>,
    outbounds: &mut HashMap<Conn, OutboundConn>,
) -> bool {
    loop {
        match rx.try_recv() {
            Ok(HubCmd::Shutdown) | Err(tokio_mpsc::error::TryRecvError::Disconnected) => {
                return true
            }
            Err(tokio_mpsc::error::TryRecvError::Empty) => return false,
            Ok(HubCmd::SetTls(tls)) => {
                let _previous = net.set_tls(tls);
            }
            Ok(HubCmd::Connect {
                addr,
                server_name,
                identity,
                reply,
            }) => {
                let conn_res = if tls_enabled {
                    let name = server_name.unwrap_or_else(|| addr.ip().to_string());
                    net.connect_tls(io, addr, &name, opts)
                } else {
                    net.connect(io, addr, opts)
                };
                match conn_res {
                    Ok(conn) => {
                        outbounds.insert(
                            conn,
                            OutboundConn {
                                identity,
                                ready: Some(reply),
                                receipts: None,
                                tx_queue: VecDeque::new(),
                            },
                        );
                    }
                    Err(err) => {
                        let _ = reply.send(Err(anyhow!("cannot dial peer {addr}: {err:?}")));
                    }
                }
            }
            Ok(HubCmd::SendMessage {
                conn,
                sequence,
                payload,
            }) => {
                let Some(out) = outbounds.get_mut(&conn) else {
                    continue;
                };
                if !send_raft_payload(io, net, conn, &mut out.tx_queue, sequence, &payload) {
                    let _ = net.close(io, conn);
                    outbounds.remove(&conn);
                }
            }
            Ok(HubCmd::SendReceipt { conn, sequence }) => {
                let Some(inb) = inbounds.get_mut(&conn) else {
                    continue;
                };
                if !send_receipt_inline(io, net, conn, &mut inb.tx_queue, sequence) {
                    let _ = net.close(io, conn);
                    inbounds.remove(&conn);
                }
            }
            Ok(HubCmd::Close(conn)) => {
                inbounds.remove(&conn);
                if let Some(mut out) = outbounds.remove(&conn) {
                    if let Some(reply) = out.ready.take() {
                        let _ = reply.send(Err(anyhow!("peer connection closed")));
                    }
                }
                let _ = net.close(io, conn);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_event<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    event: TcpEvent,
    admit: &PeerAdmit,
    peer_events: &tokio_mpsc::Sender<NodeEvent>,
    hub_wake: &Arc<HubWake>,
    inbounds: &mut HashMap<Conn, InboundConn>,
    outbounds: &mut HashMap<Conn, OutboundConn>,
) {
    match event {
        TcpEvent::Accepted { conn, .. } => {
            inbounds.insert(
                conn,
                InboundConn {
                    admitted: false,
                    process: None,
                    named: false,
                    last_sequence: 0,
                    partial: None,
                    tx_queue: VecDeque::new(),
                },
            );
        }
        TcpEvent::Refused { conn, .. } => {
            let _ = net.close(io, conn);
        }
        TcpEvent::Up(conn) => {
            let Some(out) = outbounds.get_mut(&conn) else {
                let _ = net.close(io, conn);
                return;
            };
            let hello = encode_hello_frame(&out.identity, process_id());
            if !enqueue_or_send(io, net, conn, &mut out.tx_queue, hello) {
                if let Some(reply) = out.ready.take() {
                    let _ = reply.send(Err(anyhow!("cannot send peer hello")));
                }
                outbounds.remove(&conn);
                let _ = net.close(io, conn);
            }
        }
        TcpEvent::Writable(conn) => {
            if let Some(out) = outbounds.get_mut(&conn) {
                if !flush_tx_queue(io, net, conn, &mut out.tx_queue) {
                    if let Some(reply) = out.ready.take() {
                        let _ = reply.send(Err(anyhow!("peer write failed")));
                    }
                    outbounds.remove(&conn);
                    let _ = net.close(io, conn);
                }
            } else if let Some(inb) = inbounds.get_mut(&conn) {
                if !flush_tx_queue(io, net, conn, &mut inb.tx_queue) {
                    inbounds.remove(&conn);
                    let _ = net.close(io, conn);
                }
            }
        }
        TcpEvent::Readable(conn) => {
            if inbounds.contains_key(&conn) {
                handle_inbound_readable(io, net, conn, admit, peer_events, hub_wake, inbounds);
            } else if outbounds.contains_key(&conn) {
                handle_outbound_readable(io, net, conn, outbounds);
            } else {
                let _ = net.close(io, conn);
            }
        }
        TcpEvent::Closed { conn, why } => {
            inbounds.remove(&conn);
            if let Some(mut out) = outbounds.remove(&conn) {
                if let Some(reply) = out.ready.take() {
                    let _ = reply.send(Err(anyhow!("peer TCP connection closed ({why:?})")));
                }
            }
        }
        TcpEvent::Finished(conn) => {
            inbounds.remove(&conn);
            if let Some(mut out) = outbounds.remove(&conn) {
                if let Some(reply) = out.ready.take() {
                    let _ = reply.send(Err(anyhow!("peer TCP connection finished")));
                }
            }
            let _ = net.close(io, conn);
        }
        TcpEvent::Down { conn, .. } => {
            inbounds.remove(&conn);
            outbounds.remove(&conn);
            let _ = net.close(io, conn);
        }
        TcpEvent::ListenFailed { .. } | TcpEvent::Drained => {}
    }
}

enum InboundAction {
    Continue,
    SendHelloOk,
    Close,
}

#[allow(clippy::too_many_arguments)]
fn handle_inbound_readable<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    conn: Conn,
    admit: &PeerAdmit,
    peer_events: &tokio_mpsc::Sender<NodeEvent>,
    hub_wake: &Arc<HubWake>,
    inbounds: &mut HashMap<Conn, InboundConn>,
) {
    loop {
        let frame = match net.next_frame(io, conn) {
            Ok(Some(frame)) => frame,
            Ok(None) => return,
            Err(_) => {
                inbounds.remove(&conn);
                let _ = net.close(io, conn);
                return;
            }
        };
        // Decode directly from the lent ring/extent bytes without copying into a `Vec<u8>`.
        let action = match net.bytes(io, &frame).and_then(|raw| raw.get(4..)) {
            Some(body) => process_inbound_body(conn, body, admit, peer_events, hub_wake, inbounds),
            None => InboundAction::Close,
        };
        if frame.is_held() {
            net.release(frame);
        }
        match action {
            InboundAction::Continue => {}
            InboundAction::SendHelloOk => {
                let Some(state) = inbounds.get_mut(&conn) else {
                    return;
                };
                if !enqueue_or_send(io, net, conn, &mut state.tx_queue, encode_hello_ok_frame()) {
                    inbounds.remove(&conn);
                    let _ = net.close(io, conn);
                    return;
                }
            }
            InboundAction::Close => {
                inbounds.remove(&conn);
                let _ = net.close(io, conn);
                return;
            }
        }
    }
}

fn process_inbound_body(
    conn: Conn,
    body: &[u8],
    admit: &PeerAdmit,
    peer_events: &tokio_mpsc::Sender<NodeEvent>,
    hub_wake: &Arc<HubWake>,
    inbounds: &mut HashMap<Conn, InboundConn>,
) -> InboundAction {
    let Some(state) = inbounds.get_mut(&conn) else {
        return InboundAction::Close;
    };
    let Some((&kind, rest)) = body.split_first() else {
        return InboundAction::Close;
    };
    if !state.admitted {
        if kind != KIND_HELLO {
            return InboundAction::Close;
        }
        let Some((process, cluster, store)) = decode_hello(rest) else {
            return InboundAction::Close;
        };
        if admit.admit(Some(&cluster), store.as_deref()).is_err() {
            return InboundAction::Close;
        }
        state.admitted = true;
        state.process = Some(process);
        return InboundAction::SendHelloOk;
    }

    if rest.len() < 8 {
        return InboundAction::Close;
    }
    let sequence = u64::from_be_bytes(rest[..8].try_into().unwrap());
    let chunk = &rest[8..];
    let (message, size) = match kind {
        KIND_FRAME => {
            if state.partial.is_some()
                || Some(sequence) != state.last_sequence.checked_add(1)
                || chunk.len() > FRAME_LIMIT
            {
                return InboundAction::Close;
            }
            state.last_sequence = sequence;
            let Ok(message) = decode_message(chunk) else {
                return InboundAction::Close;
            };
            (message, chunk.len())
        }
        KIND_FRAME_CHUNK => {
            match &mut state.partial {
                None => {
                    if Some(sequence) != state.last_sequence.checked_add(1)
                        || chunk.len() > FRAME_LIMIT
                    {
                        return InboundAction::Close;
                    }
                    state.partial = Some(PartialFrame {
                        sequence,
                        data: chunk.to_vec(),
                    });
                }
                Some(partial) => {
                    if partial.sequence != sequence
                        || partial.data.len().saturating_add(chunk.len()) > FRAME_LIMIT
                    {
                        return InboundAction::Close;
                    }
                    partial.data.extend_from_slice(chunk);
                }
            }
            return InboundAction::Continue;
        }
        KIND_FRAME_END => {
            let Some(mut partial) = state.partial.take() else {
                return InboundAction::Close;
            };
            if partial.sequence != sequence
                || partial.data.len().saturating_add(chunk.len()) > FRAME_LIMIT
            {
                return InboundAction::Close;
            }
            partial.data.extend_from_slice(chunk);
            state.last_sequence = sequence;
            let size = partial.data.len();
            let Ok(message) = decode_message(partial.data.as_slice()) else {
                return InboundAction::Close;
            };
            (message, size)
        }
        _ => return InboundAction::Close,
    };

    if message.get_msg_type() == MessageType::MsgSnapshot {
        return InboundAction::Close;
    }
    if !state.named {
        state.named = true;
        let member = message.from;
        if peer_events
            .try_send(NodeEvent::PeerProcess {
                member,
                process: state.process,
            })
            .is_err()
        {
            return InboundAction::Close;
        }
    }
    let ack = TcpAck {
        conn,
        sequence,
        hub: Arc::clone(hub_wake),
        done: false,
    };
    if peer_events
        .try_send(NodeEvent::PeerTcpFrame(message, size, ack))
        .is_ok()
    {
        InboundAction::Continue
    } else {
        InboundAction::Close
    }
}

enum OutboundEvent {
    HelloOk,
    Receipt(u64),
    Invalid,
}

fn handle_outbound_readable<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    conn: Conn,
    outbounds: &mut HashMap<Conn, OutboundConn>,
) {
    loop {
        let frame = match net.next_frame(io, conn) {
            Ok(Some(frame)) => frame,
            Ok(None) => return,
            Err(_) => {
                if let Some(mut out) = outbounds.remove(&conn) {
                    if let Some(reply) = out.ready.take() {
                        let _ = reply.send(Err(anyhow!("peer read failed")));
                    }
                }
                let _ = net.close(io, conn);
                return;
            }
        };
        let parsed = match net.bytes(io, &frame).and_then(|raw| raw.get(4..)) {
            Some([KIND_HELLO_OK]) => OutboundEvent::HelloOk,
            Some(body) if body.len() == 9 && body[0] == KIND_RECEIPT => {
                OutboundEvent::Receipt(u64::from_be_bytes(body[1..9].try_into().unwrap()))
            }
            _ => OutboundEvent::Invalid,
        };
        if frame.is_held() {
            net.release(frame);
        }
        let Some(out) = outbounds.get_mut(&conn) else {
            return;
        };
        if let Some(reply) = out.ready.take() {
            if matches!(parsed, OutboundEvent::HelloOk) {
                let (receipts_tx, receipts_rx) = tokio_mpsc::unbounded_channel();
                out.receipts = Some(receipts_tx);
                if reply.send(Ok((conn, receipts_rx))).is_err() {
                    outbounds.remove(&conn);
                    let _ = net.close(io, conn);
                    return;
                }
            } else {
                let _ = reply.send(Err(anyhow!("peer rejected TCP hello")));
                outbounds.remove(&conn);
                let _ = net.close(io, conn);
                return;
            }
            continue;
        }
        let OutboundEvent::Receipt(sequence) = parsed else {
            outbounds.remove(&conn);
            let _ = net.close(io, conn);
            return;
        };
        let closed = out
            .receipts
            .as_ref()
            .is_none_or(|tx| tx.send(sequence).is_err());
        if closed {
            outbounds.remove(&conn);
            let _ = net.close(io, conn);
            return;
        }
    }
}

/// Write one Raft payload directly into `Net`'s registered send segment (zero intermediate copy
/// in the common single-frame fast path).
fn send_raft_payload<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    conn: Conn,
    queue: &mut VecDeque<Vec<u8>>,
    sequence: u64,
    payload: &[u8],
) -> bool {
    if payload.len() <= MAX_CHUNK {
        return send_wire_chunk(io, net, conn, queue, KIND_FRAME, sequence, payload);
    }
    let chunks: Vec<&[u8]> = payload.chunks(MAX_CHUNK).collect();
    let last = chunks.len() - 1;
    for (i, chunk) in chunks.into_iter().enumerate() {
        let kind = if i == last {
            KIND_FRAME_END
        } else {
            KIND_FRAME_CHUNK
        };
        if !send_wire_chunk(io, net, conn, queue, kind, sequence, chunk) {
            return false;
        }
    }
    true
}

fn send_wire_chunk<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    conn: Conn,
    queue: &mut VecDeque<Vec<u8>>,
    kind: u8,
    sequence: u64,
    payload: &[u8],
) -> bool {
    let body_len = 1 + 8 + payload.len();
    let total_len = (4 + body_len) as u32;
    if queue.is_empty() {
        match net.send_frame(io, conn, total_len, |dst| {
            dst[0..4].copy_from_slice(&(body_len as u32).to_be_bytes());
            dst[4] = kind;
            dst[5..13].copy_from_slice(&sequence.to_be_bytes());
            dst[13..].copy_from_slice(payload);
        }) {
            Ok(()) => return true,
            Err(SendError::Full) => {}
            Err(_) => return false,
        }
    }
    let mut owned = Vec::with_capacity(total_len as usize);
    owned.extend_from_slice(&(body_len as u32).to_be_bytes());
    owned.push(kind);
    owned.extend_from_slice(&sequence.to_be_bytes());
    owned.extend_from_slice(payload);
    queue.push_back(owned);
    flush_tx_queue(io, net, conn, queue)
}

fn send_receipt_inline<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    conn: Conn,
    queue: &mut VecDeque<Vec<u8>>,
    sequence: u64,
) -> bool {
    if queue.is_empty() {
        match net.send_frame(io, conn, 13, |dst| {
            dst[0..4].copy_from_slice(&9u32.to_be_bytes());
            dst[4] = KIND_RECEIPT;
            dst[5..13].copy_from_slice(&sequence.to_be_bytes());
        }) {
            Ok(()) => return true,
            Err(SendError::Full) => {}
            Err(_) => return false,
        }
    }
    let mut owned = Vec::with_capacity(13);
    owned.extend_from_slice(&9u32.to_be_bytes());
    owned.push(KIND_RECEIPT);
    owned.extend_from_slice(&sequence.to_be_bytes());
    queue.push_back(owned);
    flush_tx_queue(io, net, conn, queue)
}

fn enqueue_or_send<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    conn: Conn,
    queue: &mut VecDeque<Vec<u8>>,
    frame: Vec<u8>,
) -> bool {
    if !queue.is_empty() {
        queue.push_back(frame);
        return flush_tx_queue(io, net, conn, queue);
    }
    match net.send_bytes(io, conn, &frame) {
        Ok(()) => true,
        Err(SendError::Full) => {
            queue.push_back(frame);
            true
        }
        Err(_) => false,
    }
}

fn flush_tx_queue<IO: Io>(
    io: &mut IO,
    net: &mut Net<KernelTransport<IO>>,
    conn: Conn,
    queue: &mut VecDeque<Vec<u8>>,
) -> bool {
    while let Some(front) = queue.front() {
        match net.send_bytes(io, conn, front) {
            Ok(()) => {
                queue.pop_front();
            }
            Err(SendError::Full) => return true,
            Err(_) => return false,
        }
    }
    true
}

fn encode_hello_frame(identity: &Identity, process: u64) -> Vec<u8> {
    let cluster = identity.cluster.as_bytes();
    let store = identity.store.as_deref().map(str::as_bytes);
    let body_len = 1 + 1 + 8 + 2 + cluster.len() + 1 + store.map_or(0, |s| 2 + s.len());
    let mut out = Vec::with_capacity(4 + body_len);
    out.extend_from_slice(&(body_len as u32).to_be_bytes());
    out.push(KIND_HELLO);
    out.push(PROTOCOL_VERSION);
    out.extend_from_slice(&process.to_be_bytes());
    out.extend_from_slice(&(cluster.len() as u16).to_be_bytes());
    out.extend_from_slice(cluster);
    match store {
        Some(store) => {
            out.push(1);
            out.extend_from_slice(&(store.len() as u16).to_be_bytes());
            out.extend_from_slice(store);
        }
        None => out.push(0),
    }
    out
}

fn decode_hello(bytes: &[u8]) -> Option<(u64, String, Option<String>)> {
    if bytes.len() < 1 + 8 + 2 + 1 || bytes[0] != PROTOCOL_VERSION {
        return None;
    }
    let process = u64::from_be_bytes(bytes[1..9].try_into().ok()?);
    let cluster_len = u16::from_be_bytes(bytes[9..11].try_into().ok()?) as usize;
    let rest = bytes.get(11..)?;
    let cluster_bytes = rest.get(..cluster_len)?;
    let cluster = std::str::from_utf8(cluster_bytes).ok()?.to_owned();
    let rest = rest.get(cluster_len..)?;
    let (&has_store, rest) = rest.split_first()?;
    let store = match has_store {
        0 => {
            if !rest.is_empty() {
                return None;
            }
            None
        }
        1 => {
            if rest.len() < 2 {
                return None;
            }
            let store_len = u16::from_be_bytes(rest[..2].try_into().ok()?) as usize;
            let store_bytes = rest.get(2..)?;
            if store_bytes.len() != store_len {
                return None;
            }
            Some(std::str::from_utf8(store_bytes).ok()?.to_owned())
        }
        _ => return None,
    };
    Some((process, cluster, store))
}

fn encode_hello_ok_frame() -> Vec<u8> {
    let mut out = Vec::with_capacity(5);
    out.extend_from_slice(&1u32.to_be_bytes());
    out.push(KIND_HELLO_OK);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as ProtobufMessage;
    use raft::eraftpb::{Entry, Message};
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
        KeyPair, KeyUsagePurpose,
    };
    use std::path::Path;

    fn test_admit(store: Option<&str>) -> (PeerAdmit, prometheus::IntCounter) {
        let refused = prometheus::IntCounter::new("refused_tcp", "Refused peer stores.").unwrap();
        let admit = PeerAdmit {
            identity: Identity {
                cluster: "tcp-test".into(),
                store: store.map(str::to_owned),
            },
            refusals: Arc::new(Refusals::new(refused.clone())),
        };
        (admit, refused)
    }

    fn write_pki(ca: &Path, cert: &Path, key: &Path, name: &str) {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, format!("{name} CA"));
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca_pem = ca_params.self_signed(&ca_key).unwrap().pem();
        let issuer = Issuer::new(ca_params, ca_key);
        let leaf_key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
        leaf.distinguished_name.push(DnType::CommonName, "peer");
        leaf.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let leaf_pem = leaf.signed_by(&leaf_key, &issuer).unwrap().pem();
        for (path, data) in [
            (ca, ca_pem),
            (cert, leaf_pem),
            (key, leaf_key.serialize_pem()),
        ] {
            let next = path.with_extension("next");
            std::fs::write(&next, data).unwrap();
            std::fs::rename(next, path).unwrap();
        }
    }

    async fn next_tcp_frame(rx: &mut tokio_mpsc::Receiver<NodeEvent>) -> (Message, usize, TcpAck) {
        loop {
            match tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                NodeEvent::PeerProcess { .. } => {}
                NodeEvent::PeerTcpFrame(msg, size, ack) => return (msg, size, ack),
                _ => panic!("unexpected node event"),
            }
        }
    }

    #[tokio::test]
    async fn peer_tcp_transfers_small_and_chunked_frames_with_receipts() {
        let (admit, _) = test_admit(Some("store-a"));
        let (tx_a, mut rx_a) = tokio_mpsc::channel(64);
        let (tx_b, _rx_b) = tokio_mpsc::channel(64);
        let server = Hub::start("127.0.0.1:0".parse().unwrap(), admit.clone(), tx_a, None).unwrap();
        let client = Hub::start("127.0.0.1:0".parse().unwrap(), admit.clone(), tx_b, None).unwrap();

        let mut stream = client
            .connect(server.listen_addr(), None, admit.identity.clone())
            .await
            .unwrap();

        let small = Message {
            from: 1,
            to: 2,
            msg_type: MessageType::MsgHeartbeat as i32,
            ..Default::default()
        };
        let big_payload = vec![0xAB; 200 * 1024];
        let chunked = Message {
            from: 1,
            to: 2,
            msg_type: MessageType::MsgAppend as i32,
            entries: vec![Entry {
                data: big_payload.clone(),
                ..Default::default()
            }],
            ..Default::default()
        };

        stream.queue(1, small.encode_to_vec()).unwrap();
        stream.queue(2, chunked.encode_to_vec()).unwrap();
        stream.flush();

        let (msg1, _, ack1) = next_tcp_frame(&mut rx_a).await;
        assert_eq!(msg1.get_msg_type(), MessageType::MsgHeartbeat);
        ack1.accept();

        let (msg2, size2, ack2) = next_tcp_frame(&mut rx_a).await;
        assert_eq!(msg2.get_msg_type(), MessageType::MsgAppend);
        assert_eq!(msg2.entries.len(), 1);
        assert_eq!(msg2.entries[0].data, big_payload);
        assert!(size2 > MAX_CHUNK);
        ack2.accept();

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), stream.next_receipt())
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), stream.next_receipt())
                .await
                .unwrap(),
            Some(2)
        );

        drop(stream);
        client.shutdown();
        server.shutdown();
    }

    #[tokio::test]
    async fn peer_tcp_rejects_wrong_cluster_and_counts_store_refusal() {
        let (admit, refused) = test_admit(Some("store-a"));
        let (tx_a, _rx_a) = tokio_mpsc::channel(16);
        let (tx_b, _rx_b) = tokio_mpsc::channel(16);
        let server = Hub::start("127.0.0.1:0".parse().unwrap(), admit, tx_a, None).unwrap();
        let (client_admit, _) = test_admit(Some("store-b"));
        let client = Hub::start("127.0.0.1:0".parse().unwrap(), client_admit, tx_b, None).unwrap();

        let wrong_cluster = Identity {
            cluster: "other-cluster".into(),
            store: Some("store-a".into()),
        };
        assert!(client
            .connect(server.listen_addr(), None, wrong_cluster)
            .await
            .is_err());
        assert_eq!(refused.get(), 0);

        let wrong_store = Identity {
            cluster: "tcp-test".into(),
            store: Some("store-b".into()),
        };
        assert!(client
            .connect(server.listen_addr(), None, wrong_store)
            .await
            .is_err());
        assert_eq!(refused.get(), 1);

        client.shutdown();
        server.shutdown();
    }

    #[tokio::test]
    async fn peer_tcp_mtls_and_live_cert_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let [ca, cert, key] = ["ca.pem", "cert.pem", "key.pem"].map(|name| dir.path().join(name));
        write_pki(&ca, &cert, &key, "first");

        let options = crate::tls::Options {
            cert: Some(cert.clone()),
            key: Some(key.clone()),
            ca: Some(ca.clone()),
            client_auth: true,
            auto_tls: None,
        };
        let watched_a = options.longshore_peer_tls().unwrap().unwrap();
        let watched_b = options.longshore_peer_tls().unwrap().unwrap();
        let stale_watched = options.longshore_peer_tls().unwrap().unwrap();

        let (admit, _) = test_admit(None);
        let (tx_a, mut rx_a) = tokio_mpsc::channel(16);
        let (tx_b, _rx_b) = tokio_mpsc::channel(16);
        let (tx_stale, _rx_stale) = tokio_mpsc::channel(16);
        let server = Hub::start(
            "127.0.0.1:0".parse().unwrap(),
            admit.clone(),
            tx_a,
            Some(watched_a.clone()),
        )
        .unwrap();
        let client = Hub::start(
            "127.0.0.1:0".parse().unwrap(),
            admit.clone(),
            tx_b,
            Some(watched_b.clone()),
        )
        .unwrap();
        let stale_client = Hub::start(
            "127.0.0.1:0".parse().unwrap(),
            admit.clone(),
            tx_stale,
            Some(stale_watched),
        )
        .unwrap();

        // First mTLS handshake and frame exchange succeed under the initial CA.
        let mut first = client
            .connect(
                server.listen_addr(),
                Some("127.0.0.1".into()),
                admit.identity.clone(),
            )
            .await
            .unwrap();
        first
            .queue(
                1,
                Message {
                    from: 1,
                    to: 2,
                    msg_type: MessageType::MsgHeartbeat as i32,
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        first.flush();
        let (_, _, ack) = next_tcp_frame(&mut rx_a).await;
        ack.accept();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), first.next_receipt())
                .await
                .unwrap(),
            Some(1)
        );
        drop(first);

        // Rotate PKI to a brand-new CA and reload both active hubs.
        write_pki(&ca, &cert, &key, "second");
        watched_a.expire();
        watched_b.expire();
        server.sync_tls().await;
        client.sync_tls().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let mut rotated = client
            .connect(
                server.listen_addr(),
                Some("127.0.0.1".into()),
                admit.identity.clone(),
            )
            .await
            .unwrap();
        rotated
            .queue(
                1,
                Message {
                    from: 1,
                    to: 2,
                    msg_type: MessageType::MsgHeartbeat as i32,
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        rotated.flush();
        let (_, _, ack) = next_tcp_frame(&mut rx_a).await;
        ack.accept();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), rotated.next_receipt())
                .await
                .unwrap(),
            Some(1)
        );
        drop(rotated);

        // A peer still presenting the old CA fails the rotated mTLS handshake.
        assert!(stale_client
            .connect(
                server.listen_addr(),
                Some("127.0.0.1".into()),
                admit.identity.clone(),
            )
            .await
            .is_err());

        stale_client.shutdown();
        client.shutdown();
        server.shutdown();
    }

    #[tokio::test]
    async fn peer_tcp_auto_tls_self_signed_exchanges_frames() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = crate::tls::Options {
            cert: None,
            key: None,
            ca: None,
            client_auth: false,
            auto_tls: std::num::NonZeroU32::new(1),
        };
        options
            .prepare(
                dir.path(),
                "peer",
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            )
            .unwrap();
        let watched_a = options.longshore_peer_tls().unwrap().unwrap();
        let watched_b = options.longshore_peer_tls().unwrap().unwrap();
        let (admit, _) = test_admit(None);
        let (tx_a, mut rx_a) = tokio_mpsc::channel(16);
        let (tx_b, _rx_b) = tokio_mpsc::channel(16);
        let server = Hub::start(
            "127.0.0.1:0".parse().unwrap(),
            admit.clone(),
            tx_a,
            Some(watched_a),
        )
        .unwrap();
        let client = Hub::start(
            "127.0.0.1:0".parse().unwrap(),
            admit.clone(),
            tx_b,
            Some(watched_b),
        )
        .unwrap();

        let mut stream = client
            .connect(
                server.listen_addr(),
                Some("127.0.0.1".into()),
                admit.identity.clone(),
            )
            .await
            .unwrap();
        stream
            .queue(
                1,
                Message {
                    from: 1,
                    to: 2,
                    msg_type: MessageType::MsgHeartbeat as i32,
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        stream.flush();
        let (_, _, ack) = next_tcp_frame(&mut rx_a).await;
        ack.accept();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), stream.next_receipt())
                .await
                .unwrap(),
            Some(1)
        );
        drop(stream);
        client.shutdown();
        server.shutdown();
    }
}
