//! Implement multipart uploads and large-object PUTs for `LongshoreStore`.

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::FutureExt;
use longshore::store::multipart::{Part, UploadId};
use longshore::store::options::Options;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    Extensions, MultipartUpload, PutMode, PutOptions, PutPayload, PutResult, Result as StoreResult,
    UploadPart,
};

use super::error::map_conditional_worker_error;
use super::headers::{build_put_condition_headers, build_write_options};
use super::worker::{Command, WorkerHandle, BUFFER_SIZE};
use super::{call_worker, call_worker_raw};

pub(super) const MIN_MULTIPART_PART_BYTES: usize = 5 * 1024 * 1024;

pub(super) struct LongshoreMultipart {
    pub(super) worker: Arc<WorkerHandle>,
    pub(super) key: String,
    pub(super) upload: UploadId,
    pub(super) next_part: u32,
    pub(super) parts: Arc<Mutex<Vec<Part>>>,
}

impl fmt::Debug for LongshoreMultipart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LongshoreMultipart")
            .field("key", &self.key)
            .field("next_part", &self.next_part)
            .finish()
    }
}

#[async_trait]
impl MultipartUpload for LongshoreMultipart {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let bytes = collect_payload(data);
        let ranges = split_part_ranges(bytes.len());
        let first_number = self.next_part;
        self.next_part = self.next_part.saturating_add(ranges.len() as u32);
        let worker = Arc::clone(&self.worker);
        let key = self.key.clone();
        let upload = self.upload;
        let parts = Arc::clone(&self.parts);

        async move {
            for (offset, range) in ranges.into_iter().enumerate() {
                let number = first_number + offset as u32;
                let chunk = bytes.slice(range);
                let part = call_worker(&worker, &key, |reply| Command::MultipartPart {
                    key: key.clone(),
                    upload,
                    number,
                    body: chunk,
                    reply,
                })
                .await?;
                parts
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .push(part);
            }
            Ok(())
        }
        .boxed()
    }

    async fn complete(&mut self) -> StoreResult<PutResult> {
        let mut parts = self
            .parts
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        parts.sort_by_key(|part| part.number());
        let completed = call_worker(&self.worker, &self.key, |reply| {
            Command::MultipartComplete {
                key: self.key.clone(),
                upload: self.upload,
                parts,
                headers: Options::new(),
                reply,
            }
        })
        .await?;
        Ok(PutResult {
            e_tag: completed.etag,
            version: completed.version,
            extensions: Extensions::new(),
        })
    }

    async fn abort(&mut self) -> StoreResult<()> {
        call_worker(&self.worker, &self.key, |reply| Command::MultipartAbort {
            key: self.key.clone(),
            upload: self.upload,
            reply,
        })
        .await
    }
}

pub(super) async fn put_large(
    worker: &WorkerHandle,
    location: &Path,
    payload: PutPayload,
    opts: PutOptions,
) -> StoreResult<PutResult> {
    let key = location.as_ref();
    let begin_headers = build_write_options(&opts.attributes, &opts.tags)?;
    let complete_headers = build_put_condition_headers(&opts.mode)?;
    let upload = call_worker(worker, key, |reply| Command::MultipartBegin {
        key: key.to_owned(),
        headers: begin_headers,
        reply,
    })
    .await?;

    let bytes = collect_payload(payload);
    let chunks = split_part_ranges(bytes.len());
    let mut parts = Vec::with_capacity(chunks.len());
    for (index, range) in chunks.into_iter().enumerate() {
        let number = (index + 1) as u32;
        let chunk = bytes.slice(range);
        let result = call_worker(worker, key, |reply| Command::MultipartPart {
            key: key.to_owned(),
            upload,
            number,
            body: chunk,
            reply,
        })
        .await;
        match result {
            Ok(part) => parts.push(part),
            Err(err) => {
                let _ = call_worker(worker, key, |reply| Command::MultipartAbort {
                    key: key.to_owned(),
                    upload,
                    reply,
                })
                .await;
                return Err(err);
            }
        }
    }
    let completed = call_worker_raw(worker, |reply| Command::MultipartComplete {
        key: key.to_owned(),
        upload,
        parts,
        headers: complete_headers,
        reply,
    })
    .await;
    match completed {
        Ok(done) => Ok(PutResult {
            e_tag: done.etag,
            version: done.version,
            extensions: Extensions::new(),
        }),
        Err(err) => {
            let _ = call_worker(worker, key, |reply| Command::MultipartAbort {
                key: key.to_owned(),
                upload,
                reply,
            })
            .await;
            Err(map_conditional_worker_error(
                key,
                matches!(opts.mode, PutMode::Create),
                err,
            ))
        }
    }
}

pub(super) fn collect_payload(payload: PutPayload) -> Bytes {
    let slices: &[Bytes] = payload.as_ref();
    match slices {
        [] => Bytes::new(),
        [single] => single.clone(),
        many => {
            let mut out = BytesMut::with_capacity(payload.content_length());
            for part in many {
                out.extend_from_slice(part);
            }
            out.freeze()
        }
    }
}

/// Split `total` bytes into ranges that each fit in `BUFFER_SIZE` and respect the 5 MiB S3 part
/// minimum for every non-final part.
pub(super) fn split_part_ranges(total: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    if total == 0 {
        ranges.push(0..0);
        return ranges;
    }
    let mut offset = 0;
    while total - offset > BUFFER_SIZE {
        ranges.push(offset..offset + MIN_MULTIPART_PART_BYTES);
        offset += MIN_MULTIPART_PART_BYTES;
    }
    ranges.push(offset..total);
    ranges
}
