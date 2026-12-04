//! Inbound and outbound `longshore::tcp` event handling for Raft peer streams.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use anyhow::anyhow;
use longshore::io::Io;
use longshore::tcp::{Conn, Event as TcpEvent, KernelTransport, Net};
use raft::eraftpb::MessageType;
use tokio::sync::mpsc as tokio_mpsc;

use super::wire::{
    decode_hello, encode_hello_frame, encode_hello_ok_frame, enqueue_or_send, flush_tx_queue,
};
use super::{
    HubWake, InboundConn, OutboundConn, PartialFrame, PeerAdmit, TcpAck, KIND_FRAME,
    KIND_FRAME_CHUNK, KIND_FRAME_END, KIND_HELLO, KIND_HELLO_OK, KIND_RECEIPT,
};
use crate::node::Event as NodeEvent;
use crate::peer::{decode_message, process_id, FRAME_LIMIT};

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_event<IO: Io>(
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
