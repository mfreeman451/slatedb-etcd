//! Adapt `longshore` S3 I/O to SlateDB's `object_store::ObjectStore` trait.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use futures::StreamExt;
use longshore::store::erase::KEYS_MAX;
use longshore::store::options::Options;
use longshore::store::report::Put;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyMode, CopyOptions, Error, Extensions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as StoreResult,
};
use tokio::sync::oneshot;

mod config;
mod error;
mod headers;
mod list;
mod multipart;
mod read;
#[cfg(test)]
mod tests;
mod worker;

use config::resolve_settings;
use error::{
    check_exact_answer, generic_error, map_conditional_worker_error, map_erase_results,
    map_worker_error,
};
use headers::{build_write_options, etag_string, version_string};
use multipart::{collect_payload, put_large, LongshoreMultipart};
use worker::{Command, WorkerError, WorkerHandle, BUFFER_SIZE};

const STORE_NAME: &str = "longshore";

/// Open an S3 or S3-compatible object store backed by `longshore`.
pub(crate) fn open(config: &super::S3) -> Result<Arc<dyn ObjectStore>> {
    let settings = resolve_settings(config)?;
    let worker = WorkerHandle::shared(settings)?;
    Ok(Arc::new(LongshoreStore {
        bucket: config.bucket.clone(),
        endpoint: config.endpoint.clone(),
        worker,
    }))
}

/// `object_store::ObjectStore` backed by one `longshore` S3 worker thread.
struct LongshoreStore {
    bucket: String,
    endpoint: Option<String>,
    worker: Arc<WorkerHandle>,
}

impl fmt::Debug for LongshoreStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LongshoreStore")
            .field("bucket", &self.bucket)
            .field("endpoint", &self.endpoint)
            .finish()
    }
}

impl fmt::Display for LongshoreStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.endpoint {
            Some(endpoint) => write!(f, "LongshoreStore({endpoint}/{})", self.bucket),
            None => write!(f, "LongshoreStore(s3://{})", self.bucket),
        }
    }
}

impl LongshoreStore {
    async fn call<T>(
        &self,
        path: &str,
        make: impl FnOnce(oneshot::Sender<std::result::Result<T, WorkerError>>) -> Command,
    ) -> StoreResult<T> {
        call_worker(&self.worker, path, make).await
    }
}

#[async_trait]
impl ObjectStore for LongshoreStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        if payload.content_length() > BUFFER_SIZE {
            return put_large(&self.worker, location, payload, opts).await;
        }
        let key = location.as_ref();
        let mut headers = build_write_options(&opts.attributes, &opts.tags)?;
        let mut put = Put::default();
        match &opts.mode {
            PutMode::Overwrite => {}
            PutMode::Create => {
                put = put.with_no_clobber(true);
            }
            PutMode::Update(version) => {
                let etag = version
                    .e_tag
                    .as_deref()
                    .ok_or_else(|| Error::Precondition {
                        path: key.to_owned(),
                        source: "PutMode::Update requires an ETag".into(),
                    })?;
                headers = headers.header("if-match", etag).ok_or_else(|| {
                    generic_error("cannot encode If-Match header for conditional PUT")
                })?;
            }
        }
        let body = collect_payload(payload);
        let response = self
            .call(key, |reply| Command::Put {
                key: key.to_owned(),
                body,
                put,
                headers,
                reply,
            })
            .await?;
        let answer = check_exact_answer(key, &response, matches!(opts.mode, PutMode::Create))?;
        Ok(PutResult {
            e_tag: etag_string(&answer, &response.headers),
            version: version_string(&answer, &response.headers),
            extensions: Extensions::new(),
        })
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        let key = location.as_ref();
        let headers = build_write_options(&opts.attributes, &opts.tags)?;
        let upload = self
            .call(key, |reply| Command::MultipartBegin {
                key: key.to_owned(),
                headers,
                reply,
            })
            .await?;
        Ok(Box::new(LongshoreMultipart {
            worker: Arc::clone(&self.worker),
            key: key.to_owned(),
            upload,
            next_part: 1,
            parts: Arc::new(Mutex::new(Vec::new())),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        read::get_object(&self.worker, location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let worker = Arc::clone(&self.worker);
        locations
            .chunks(KEYS_MAX)
            .then(move |chunk| {
                let worker = Arc::clone(&worker);
                async move {
                    let mut results: Vec<Option<StoreResult<Path>>> =
                        Vec::with_capacity(chunk.len());
                    let mut valid: Vec<(usize, Path)> = Vec::new();
                    for item in chunk {
                        match item {
                            Ok(path) => {
                                let slot = results.len();
                                results.push(None);
                                valid.push((slot, path));
                            }
                            Err(err) => results.push(Some(Err(err))),
                        }
                    }
                    if !valid.is_empty() {
                        let mut seen = HashSet::with_capacity(valid.len());
                        let keys: Vec<String> = valid
                            .iter()
                            .filter_map(|(_, path)| {
                                let key = path.as_ref();
                                seen.insert(key).then(|| key.to_owned())
                            })
                            .collect();
                        match call_worker(&worker, "", |reply| Command::EraseMany { keys, reply })
                            .await
                        {
                            Ok(failures) => map_erase_results(valid, failures, &mut results),
                            Err(err) => {
                                let msg = err.to_string();
                                for (slot, _) in valid {
                                    results[slot] = Some(Err(generic_error(msg.clone())));
                                }
                            }
                        }
                    }
                    stream::iter(results.into_iter().flatten())
                }
            })
            .flatten()
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        list::list_stream(&self.worker, prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        list::list_stream(&self.worker, prefix, Some(offset.as_ref().to_owned()))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        list::list_with_delimiter(&self.worker, prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        let headers = match options.mode {
            CopyMode::Overwrite => Options::new(),
            CopyMode::Create => Options::new()
                .header("if-none-match", "*")
                .ok_or_else(|| generic_error("cannot encode If-None-Match header"))?,
        };
        let from_key = from.as_ref().to_owned();
        let to_key = to.as_ref().to_owned();
        let result = call_worker_raw(&self.worker, |reply| Command::Copy {
            from: from_key.clone(),
            to: to_key.clone(),
            headers,
            reply,
        })
        .await;
        match result {
            Ok(true) => Ok(()),
            Ok(false) => Err(Error::NotFound {
                path: from_key,
                source: "source object not found".into(),
            }),
            Err(err) => Err(map_conditional_worker_error(
                &to_key,
                matches!(options.mode, CopyMode::Create),
                err,
            )),
        }
    }
}

async fn call_worker<T>(
    worker: &WorkerHandle,
    path: &str,
    make: impl FnOnce(oneshot::Sender<std::result::Result<T, WorkerError>>) -> Command,
) -> StoreResult<T> {
    call_worker_raw(worker, make)
        .await
        .map_err(|err| map_worker_error(path, err))
}

async fn call_worker_raw<T>(
    worker: &WorkerHandle,
    make: impl FnOnce(oneshot::Sender<std::result::Result<T, WorkerError>>) -> Command,
) -> std::result::Result<T, WorkerError> {
    let (tx, rx) = oneshot::channel();
    worker.send(make(tx))?;
    rx.await.map_err(|_| WorkerError::Closed)?
}
