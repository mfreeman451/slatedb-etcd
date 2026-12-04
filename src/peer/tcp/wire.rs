//! Wire framing and direct `longshore::tcp` send helpers for peer Raft streams.

use std::collections::VecDeque;

use longshore::io::Io;
use longshore::tcp::{Conn, KernelTransport, Net, SendError};

use super::{
    KIND_FRAME, KIND_FRAME_CHUNK, KIND_FRAME_END, KIND_HELLO, KIND_HELLO_OK, KIND_RECEIPT,
    MAX_CHUNK, PROTOCOL_VERSION,
};
use crate::peer::Identity;

/// Write one Raft payload directly into `Net`'s registered send segment (zero intermediate copy
/// in the common single-frame fast path).
pub(super) fn send_raft_payload<IO: Io>(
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

pub(super) fn send_receipt_inline<IO: Io>(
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

pub(super) fn enqueue_or_send<IO: Io>(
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

pub(super) fn flush_tx_queue<IO: Io>(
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

pub(super) fn encode_hello_frame(identity: &Identity, process: u64) -> Vec<u8> {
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

pub(super) fn decode_hello(bytes: &[u8]) -> Option<(u64, String, Option<String>)> {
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

pub(super) fn encode_hello_ok_frame() -> Vec<u8> {
    let mut out = Vec::with_capacity(5);
    out.extend_from_slice(&1u32.to_be_bytes());
    out.push(KIND_HELLO_OK);
    out
}
