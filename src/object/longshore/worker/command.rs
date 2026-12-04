//! Commands sent from Tokio tasks to the dedicated `longshore` S3 I/O thread.

use bytes::Bytes;
use longshore::store::multipart::{Part, UploadId};
use longshore::store::options::Options;
use longshore::store::report::{Expect, Put};
use tokio::sync::oneshot;

use super::{CompleteResponse, EraseFailure, ExactResponse, WorkerError};

/// Operations dispatched from Tokio tasks to the longshore I/O thread.
pub(in crate::object::longshore) enum Command {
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
    pub(super) fn buffers_needed(&self) -> usize {
        match self {
            Self::Put { .. }
            | Self::Get { .. }
            | Self::List { .. }
            | Self::MultipartPart { .. }
            | Self::MultipartComplete { .. } => 1,
            Self::EraseMany { .. } => 2,
            Self::Head { .. }
            | Self::Copy { .. }
            | Self::MultipartBegin { .. }
            | Self::MultipartAbort { .. } => 0,
        }
    }

    pub(super) fn is_cancelled(&self) -> bool {
        match self {
            Self::Put { reply, .. } => reply.is_closed(),
            Self::Head { reply, .. } => reply.is_closed(),
            Self::Get { reply, .. } => reply.is_closed(),
            Self::List { reply, .. } => reply.is_closed(),
            Self::EraseMany { reply, .. } => reply.is_closed(),
            Self::Copy { reply, .. } => reply.is_closed(),
            Self::MultipartBegin { reply, .. } => reply.is_closed(),
            Self::MultipartPart { reply, .. } => reply.is_closed(),
            Self::MultipartComplete { reply, .. } => reply.is_closed(),
            Self::MultipartAbort { reply, .. } => reply.is_closed(),
        }
    }

    pub(super) fn fail(self, error: WorkerError) {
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
