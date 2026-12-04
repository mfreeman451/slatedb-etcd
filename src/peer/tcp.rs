//! Dedicated `longshore::tcp::Net` transport for hot peer Raft frame streams.
//!
//! One background I/O thread per member drives both the inbound Raft TCP listener and outbound
//! Raft connections over `UringIo` on Linux (with `PosixIo` fallback) and `PosixIo` on macOS.
//! Snapshots, gRPC forwarding, and HTTP diagnostics continue to use the peer HTTP/gRPC listener.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{anyhow, ensure, Context, Result};
use longshore::io::{Token, Wake};
use longshore::tcp::{Conn, Tls as TcpTls};
use tokio::sync::{mpsc as tokio_mpsc, oneshot};

use crate::api::Refusals;
use crate::node::Event as NodeEvent;
use crate::peer::{Identity, FRAME_LIMIT};
use crate::tls::{LongshorePeerTls, Watched};

mod events;
mod loop_io;
#[cfg(test)]
mod tests;
mod wire;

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
                loop_io::run_thread(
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
