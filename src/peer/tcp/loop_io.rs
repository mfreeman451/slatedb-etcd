//! Dedicated `longshore::tcp` I/O thread setup, event loop, and command drain.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use longshore::io::posix::PosixIo;
#[cfg(target_os = "linux")]
use longshore::io::uring::UringIo;
use longshore::io::{Completions, Io, Limits, Op};
use longshore::tcp::{
    Config as TcpConfig, Conn, ConnOpts, Framing, HeaderFraming, KernelTransport, ListenConfig,
    Net, Rx, Sizes, Tls as TcpTls,
};
use tokio::sync::mpsc as tokio_mpsc;

use super::events::handle_event;
use super::wire::{send_raft_payload, send_receipt_inline};
use super::{
    HubCmd, HubWake, InboundConn, OutboundConn, PeerAdmit, ReadyInfo, CONNECT_TIMEOUT_NS,
    MAX_ACCEPTS, MAX_CONNECTS, MAX_WIRE_FRAME, MS, POLL_MAX_NS, TCP_TOKEN_BASE, TIMER_TOKEN,
    WAKE_TOKEN,
};
use crate::node::Event as NodeEvent;
use crate::peer::WINDOW;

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
pub(super) fn run_thread(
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
