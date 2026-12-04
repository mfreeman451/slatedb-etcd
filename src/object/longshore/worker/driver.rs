//! Queue commands, allocate registered body buffers, and submit `S3` operations.

use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::{Receiver, TryRecvError};

use bytes::Bytes;
use longshore::io::{BufId, Io};
use longshore::store::erase;
use longshore::store::multipart::{self, Part, UploadId};
use longshore::store::report::Limit;
use longshore::store::s3::{Checksum, S3};
use tokio::sync::oneshot;

use super::{
    Command, CompleteResponse, EraseFailure, ExactResponse, WorkerError, ATTEMPTS_MAX, BUFFER_SIZE,
    OPERATION_DEADLINE_NS, REQUESTS_MAX,
};

pub(super) enum InFlightKind {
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

pub(super) struct InFlight {
    pub(super) bufs: Vec<BufId>,
    pub(super) kind: InFlightKind,
}

pub(super) struct Driver {
    pub(super) s3: S3,
    pub(super) free_bufs: Vec<BufId>,
    pub(super) pending: VecDeque<Command>,
    pub(super) in_flight: HashMap<u64, InFlight>,
    pub(super) next_token: u64,
    pub(super) closed: bool,
}

impl Driver {
    pub(super) fn drain_commands(&mut self, rx: &Receiver<Command>) {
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

    pub(super) fn dispatch_pending<IO: Io>(&mut self, io: &mut IO) {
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
                    exact_limit(io),
                ) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.record(token, bufs, InFlightKind::Put { reply });
            }
            Command::Head {
                key,
                expect,
                headers,
                reply,
            } => {
                if let Err(err) =
                    self.s3
                        .head_with(io, token, &key, &expect, &headers, exact_limit(io))
                {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.record(token, bufs, InFlightKind::Head { reply });
            }
            Command::Get {
                key,
                range,
                expect,
                headers,
                reply,
            } => {
                let buf = bufs[0];
                if let Err(err) = self.s3.get_with(
                    io,
                    token,
                    &key,
                    range,
                    &expect,
                    buf,
                    &headers,
                    exact_limit(io),
                ) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.record(token, bufs, InFlightKind::Get { buf, reply });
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
                self.record(token, bufs, InFlightKind::List { buf, reply });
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
                self.record(
                    token,
                    bufs,
                    InFlightKind::EraseMany {
                        response_buf,
                        reply,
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
                self.record(token, bufs, InFlightKind::Copy { reply });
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
                self.record(token, bufs, InFlightKind::MultipartBegin { reply });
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
                self.record(token, bufs, InFlightKind::MultipartPart { number, reply });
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
                self.record(token, bufs, InFlightKind::MultipartComplete { reply });
            }
            Command::MultipartAbort { key, upload, reply } => {
                if let Err(err) = self.s3.multipart_abort(io, token, &key, &upload) {
                    let _ = reply.send(Err(WorkerError::Submit(err)));
                    return Err(bufs);
                }
                self.record(token, bufs, InFlightKind::MultipartAbort { reply });
            }
        }
        Ok(())
    }

    fn record(&mut self, token: u64, bufs: Vec<BufId>, kind: InFlightKind) {
        self.in_flight.insert(token, InFlight { bufs, kind });
    }
}

fn exact_limit(io: &impl Io) -> Limit {
    Limit::new(
        ATTEMPTS_MAX,
        Some(io.now_ns().saturating_add(OPERATION_DEADLINE_NS)),
    )
}
