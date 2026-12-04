//! Adapt `longshore` S3 I/O to SlateDB's `object_store::ObjectStore` trait.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::IpAddr;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use longshore::http::client::Error as HttpError;
use longshore::store::creds::Credentials;
use longshore::store::erase::KEYS_MAX;
use longshore::store::list::{unescape, Listing};
use longshore::store::multipart::{Part, UploadId};
use longshore::store::options::Options;
use longshore::store::report::{Answer, Cause, ContentRange, ETag, End, Expect, Put, VersionId};
use longshore::store::s3::BUCKET_MAX;
use longshore::store::time::{http_date, parse_http_date};
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    Attribute, AttributeValue, Attributes, CopyMode, CopyOptions, Error, Extensions, GetOptions,
    GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult, TagSet,
    UploadPart,
};
use tokio::sync::oneshot;

mod worker;

use worker::{
    parse_fixed_addr, Command, EraseFailure, ExactResponse, ResponseHeaders, Settings, WorkerError,
    WorkerHandle, BUFFER_SIZE,
};

const STORE_NAME: &str = "longshore";
const MIN_MULTIPART_PART_BYTES: usize = 5 * 1024 * 1024;
const LIST_PAGE_KEYS: u16 = 1000;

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

fn resolve_settings(config: &super::S3) -> Result<Settings> {
    let credentials = resolve_credentials()?;
    resolve_settings_with_credentials(config, credentials)
}

fn resolve_settings_with_credentials(
    config: &super::S3,
    credentials: Credentials,
) -> Result<Settings> {
    validate_bucket_and_region(&config.bucket, &config.region)?;
    let (host_header, dns_host, fixed_addr, port, tls) = match &config.endpoint {
        Some(endpoint) => {
            let url = reqwest::Url::parse(endpoint).context("invalid S3 endpoint")?;
            let tls = match url.scheme() {
                "https" => true,
                "http" if config.allow_http => false,
                _ => bail!("S3 endpoint must use HTTPS, or HTTP with --s3-allow-http"),
            };
            let default_port = if tls { 443 } else { 80 };
            let port = url.port().unwrap_or(default_port);
            let raw_host = url.host_str().context("S3 endpoint has no host")?;
            let fixed_addr = parse_fixed_addr(raw_host, port);
            if tls && matches!(fixed_addr.map(|addr| addr.ip()), Some(IpAddr::V6(_))) {
                bail!("HTTPS with an IPv6 literal endpoint is not supported; use a DNS name");
            }
            let host_header = if port == default_port {
                raw_host.to_owned()
            } else {
                format!("{raw_host}:{port}")
            };
            let dns_host = fixed_addr.is_none().then(|| raw_host.to_owned());
            (host_header, dns_host, fixed_addr, port, tls)
        }
        None => {
            let host = format!("s3.{}.amazonaws.com", config.region);
            (host.clone(), Some(host), None, 443, true)
        }
    };
    ensure!(
        !host_header.is_empty() && host_header.len() <= 253,
        "S3 host name must be 1 to 253 bytes"
    );
    Ok(Settings {
        host_header,
        dns_host,
        fixed_addr,
        port,
        tls,
        bucket_in_path: config.bucket.clone(),
        region: config.region.clone(),
        credentials,
    })
}

fn validate_bucket_and_region(bucket: &str, region: &str) -> Result<()> {
    ensure!(
        (3..=BUCKET_MAX).contains(&bucket.len())
            && bucket.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.'
            }),
        "invalid S3 bucket for longshore: must be 3 to {BUCKET_MAX} lowercase letters, digits, \
         hyphens, or dots"
    );
    ensure!(
        !region.is_empty() && region.len() <= 64,
        "S3 region must be 1 to 64 bytes"
    );
    Ok(())
}

fn resolve_credentials() -> Result<Credentials> {
    let access = std::env::var("AWS_ACCESS_KEY_ID").ok();
    let secret = std::env::var("AWS_SECRET_ACCESS_KEY").ok();
    let session = std::env::var("AWS_SESSION_TOKEN")
        .ok()
        .filter(|value| !value.is_empty());
    match (access, secret) {
        (Some(access), Some(secret)) => match session {
            Some(token) => Credentials::with_session(&access, &secret, &token)
                .context("invalid AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, or AWS_SESSION_TOKEN"),
            None => Credentials::new(&access, &secret)
                .context("invalid AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY"),
        },
        _ => bail!(
            "S3 credentials are required: set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY \
             (and optional AWS_SESSION_TOKEN)"
        ),
    }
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

    async fn put_large(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let key = location.as_ref();
        let begin_headers = build_write_options(&opts.attributes, &opts.tags)?;
        let complete_headers = build_put_condition_headers(&opts.mode)?;
        let upload = self
            .call(key, |reply| Command::MultipartBegin {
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
            let result = self
                .call(key, |reply| Command::MultipartPart {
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
                    let _ = self
                        .call(key, |reply| Command::MultipartAbort {
                            key: key.to_owned(),
                            upload,
                            reply,
                        })
                        .await;
                    return Err(err);
                }
            }
        }
        let completed = call_worker_raw(&self.worker, |reply| Command::MultipartComplete {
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
                let _ = self
                    .call(key, |reply| Command::MultipartAbort {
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

    async fn head_exact(
        &self,
        location: &Path,
        options: &GetOptions,
    ) -> StoreResult<(ObjectMeta, Attributes)> {
        let key = location.as_ref();
        let (expect, headers) = build_read_conditions(options)?;
        let response = self
            .call(key, |reply| Command::Head {
                key: key.to_owned(),
                expect,
                headers,
                reply,
            })
            .await?;
        let answer = check_exact_answer(key, &response, false)?;
        if answer.status() != 200 {
            return Err(generic_error(format!(
                "unexpected HTTP {} for HEAD of {key}",
                answer.status()
            )));
        }
        let size = answer.content_length().ok_or_else(|| {
            generic_error(format!("HEAD response for {key} omitted Content-Length"))
        })?;
        let meta = build_meta(location, size, &answer, &response.headers)?;
        let attributes = extract_attributes(&response.headers);
        Ok((meta, attributes))
    }

    async fn get_chunked(&self, location: &Path, options: &GetOptions) -> StoreResult<GetResult> {
        let (meta, attributes) = self.head_exact(location, options).await?;
        let total = meta.size;
        let requested = match &options.range {
            Some(range) => range.as_range(total).map_err(generic_error)?,
            None => 0..total,
        };
        if requested.is_empty() {
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::empty().boxed()),
                meta,
                range: requested,
                attributes,
                extensions: Extensions::new(),
            });
        }
        let expect = chunk_read_expect(location.as_ref(), &meta, options.version.as_deref())?;
        let worker = Arc::clone(&self.worker);
        let key = location.as_ref().to_owned();
        let end = requested.end;
        let stream = stream::try_unfold(requested.start, move |pos| {
            let worker = Arc::clone(&worker);
            let key = key.clone();
            async move {
                if pos >= end {
                    return Ok(None);
                }
                let next_end = pos.saturating_add(BUFFER_SIZE as u64).min(end);
                let last = next_end - 1;
                let response = call_worker(&worker, &key, |reply| Command::Get {
                    key: key.clone(),
                    range: Some((pos, last)),
                    expect,
                    headers: Options::new(),
                    reply,
                })
                .await?;
                let answer = check_exact_answer(&key, &response, false)?;
                let (_, span) = validate_ranged_response(
                    &key,
                    pos..next_end,
                    Some(total),
                    answer.status(),
                    answer.content_range().map(content_range_tuple),
                    response.body.len(),
                )?;
                Ok(Some((response.body, span.end)))
            }
        })
        .boxed();

        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range: requested,
            attributes,
            extensions: Extensions::new(),
        })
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
        let len = payload.content_length();
        if len > BUFFER_SIZE {
            return self.put_large(location, payload, opts).await;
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
        let is_create = matches!(opts.mode, PutMode::Create);
        let answer = check_exact_answer(key, &response, is_create)?;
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
        if options.head {
            let (meta, attributes) = self.head_exact(location, &options).await?;
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::empty().boxed()),
                meta,
                range: 0..0,
                attributes,
                extensions: Extensions::new(),
            });
        }

        if let Some(range) = &options.range {
            range.is_valid().map_err(generic_error)?;
            match range {
                GetRange::Bounded(r) if r.end - r.start <= BUFFER_SIZE as u64 => {
                    let key = location.as_ref();
                    let (expect, headers) = build_read_conditions(&options)?;
                    let response = self
                        .call(key, |reply| Command::Get {
                            key: key.to_owned(),
                            range: Some((r.start, r.end - 1)),
                            expect,
                            headers,
                            reply,
                        })
                        .await?;
                    let answer = check_exact_answer(key, &response, false)?;
                    let body = response.body;
                    let (total_size, returned_range) = validate_ranged_response(
                        key,
                        r.clone(),
                        None,
                        answer.status(),
                        answer.content_range().map(content_range_tuple),
                        body.len(),
                    )?;
                    let meta = build_meta(location, total_size, &answer, &response.headers)?;
                    let attributes = extract_attributes(&response.headers);
                    return Ok(GetResult {
                        payload: GetResultPayload::Stream(
                            stream::once(async move { Ok(body) }).boxed(),
                        ),
                        meta,
                        range: returned_range,
                        attributes,
                        extensions: Extensions::new(),
                    });
                }
                GetRange::Bounded(_) | GetRange::Offset(_) | GetRange::Suffix(_) => {
                    return self.get_chunked(location, &options).await;
                }
            }
        }

        let key = location.as_ref();
        let (expect, headers) = build_read_conditions(&options)?;
        let response = self
            .call(key, |reply| Command::Get {
                key: key.to_owned(),
                range: None,
                expect,
                headers,
                reply,
            })
            .await?;
        if is_body_too_large(&response.report) {
            return self.get_chunked(location, &options).await;
        }
        let answer = check_exact_answer(key, &response, false)?;
        if answer.status() != 200 {
            return Err(generic_error(format!(
                "unexpected HTTP {} for GET of {key}",
                answer.status()
            )));
        }
        if answer.verified() == Some(false) {
            return Err(generic_error(format!(
                "CRC-64/NVME mismatch while reading {key}"
            )));
        }
        let body = response.body;
        let size = body.len() as u64;
        if let Some(declared) = answer.content_length() {
            if declared != size {
                return Err(generic_error(format!(
                    "GET body length {size} does not match Content-Length {declared} for {key}"
                )));
            }
        }
        let range = 0..size;
        let meta = build_meta(location, size, &answer, &response.headers)?;
        let attributes = extract_attributes(&response.headers);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
            meta,
            range,
            attributes,
            extensions: Extensions::new(),
        })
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
        self.list_stream(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.list_stream(prefix, Some(offset.as_ref().to_owned()))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        let prefix_str = prefix_string(prefix);
        let mut objects = Vec::new();
        let mut common_prefixes = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let xml = self
                .call(&prefix_str, |reply| Command::List {
                    prefix: prefix_str.clone(),
                    start_after: None,
                    continuation: continuation.clone(),
                    delimiter: Some("/".to_owned()),
                    max_keys: LIST_PAGE_KEYS,
                    reply,
                })
                .await?;
            let page = parse_list_page(&xml)?;
            objects.extend(page.objects);
            common_prefixes.extend(page.common_prefixes);
            let Some(token) = page.next_token else {
                break;
            };
            continuation = Some(token);
        }
        Ok(ListResult {
            common_prefixes,
            objects,
            extensions: Extensions::new(),
        })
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

impl LongshoreStore {
    fn list_stream(
        &self,
        prefix: Option<&Path>,
        start_after: Option<String>,
    ) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        struct State {
            worker: Arc<WorkerHandle>,
            prefix: String,
            start_after: Option<String>,
            continuation: Option<String>,
            done: bool,
        }
        let state = State {
            worker: Arc::clone(&self.worker),
            prefix: prefix_string(prefix),
            start_after,
            continuation: None,
            done: false,
        };
        stream::try_unfold(state, |mut state| async move {
            if state.done {
                return Ok::<_, Error>(None);
            }
            let xml = call_worker(&state.worker, &state.prefix, |reply| Command::List {
                prefix: state.prefix.clone(),
                start_after: if state.continuation.is_none() {
                    state.start_after.clone()
                } else {
                    None
                },
                continuation: state.continuation.clone(),
                delimiter: None,
                max_keys: LIST_PAGE_KEYS,
                reply,
            })
            .await?;
            let page = parse_list_page(&xml)?;
            match page.next_token {
                Some(token) => state.continuation = Some(token),
                None => state.done = true,
            }
            Ok(Some((
                stream::iter(page.objects.into_iter().map(Ok)),
                state,
            )))
        })
        .try_flatten()
        .boxed()
    }
}

struct LongshoreMultipart {
    worker: Arc<WorkerHandle>,
    key: String,
    upload: UploadId,
    next_part: u32,
    parts: Arc<Mutex<Vec<Part>>>,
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

fn generic_error(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic {
        store: STORE_NAME,
        source: source.into(),
    }
}

fn map_worker_error(path: &str, error: WorkerError) -> Error {
    match error {
        WorkerError::Status { status: 404, code } => Error::NotFound {
            path: path.to_owned(),
            source: format!("HTTP 404 ({code:?})").into(),
        },
        WorkerError::Status { status: 401, code } => Error::Unauthenticated {
            path: path.to_owned(),
            source: format!("HTTP 401 ({code:?})").into(),
        },
        WorkerError::Status { status: 403, code } => Error::PermissionDenied {
            path: path.to_owned(),
            source: format!("HTTP 403 ({code:?})").into(),
        },
        WorkerError::Status { status: 304, code } => Error::NotModified {
            path: path.to_owned(),
            source: format!("HTTP 304 ({code:?})").into(),
        },
        WorkerError::Status { status: 412, code } => Error::Precondition {
            path: path.to_owned(),
            source: format!("precondition failed ({code:?})").into(),
        },
        other => generic_error(other),
    }
}

fn map_conditional_worker_error(path: &str, is_create: bool, error: WorkerError) -> Error {
    match (is_create, &error) {
        (true, WorkerError::Status { status: 412, .. }) => Error::AlreadyExists {
            path: path.to_owned(),
            source: Box::new(error),
        },
        _ => map_worker_error(path, error),
    }
}

fn is_body_too_large(report: &longshore::store::report::Report) -> bool {
    matches!(
        report.end(),
        End::Unknown(Cause::Transport(HttpError::BodyTooLarge))
            | End::NotSent(Cause::Transport(HttpError::BodyTooLarge))
    )
}

fn map_exact_status(path: &str, status: u16, is_create: bool) -> Error {
    match status {
        304 => Error::NotModified {
            path: path.to_owned(),
            source: "HTTP 304 Not Modified".into(),
        },
        404 => Error::NotFound {
            path: path.to_owned(),
            source: "HTTP 404 Not Found".into(),
        },
        401 => Error::Unauthenticated {
            path: path.to_owned(),
            source: "HTTP 401 Unauthorized".into(),
        },
        403 => Error::PermissionDenied {
            path: path.to_owned(),
            source: "HTTP 403 Forbidden".into(),
        },
        412 => {
            let source: Box<dyn std::error::Error + Send + Sync> =
                "HTTP 412 precondition failed".into();
            if is_create {
                Error::AlreadyExists {
                    path: path.to_owned(),
                    source,
                }
            } else {
                Error::Precondition {
                    path: path.to_owned(),
                    source,
                }
            }
        }
        status => generic_error(format!("S3 store returned HTTP {status} for {path}")),
    }
}

fn check_exact_answer(
    path: &str,
    response: &ExactResponse,
    is_create: bool,
) -> StoreResult<Answer> {
    match response.report.end() {
        End::Answered(answer) => match answer.status() {
            200..=299 => Ok(answer),
            status => Err(map_exact_status(path, status, is_create)),
        },
        End::NotSent(cause) => Err(generic_error(format!(
            "S3 request for {path} was not sent: {cause:?}"
        ))),
        End::Unknown(cause) => Err(generic_error(format!(
            "S3 request for {path} ended without an answer: {cause:?}"
        ))),
    }
}

fn build_write_options(attributes: &Attributes, tags: &TagSet) -> StoreResult<Options> {
    let mut headers = Options::new();
    for (attr, value) in attributes.iter() {
        let val = value.as_ref();
        headers = match attr {
            Attribute::ContentType => headers.content_type(val),
            Attribute::ContentDisposition => headers.header("content-disposition", val),
            Attribute::ContentEncoding => headers.header("content-encoding", val),
            Attribute::ContentLanguage => headers.header("content-language", val),
            Attribute::CacheControl => headers.header("cache-control", val),
            Attribute::Metadata(name) => headers.metadata(name.as_ref(), val),
            Attribute::StorageClass => headers.storage_class(val),
            _ => {
                return Err(Error::NotSupported {
                    source: format!("unsupported object attribute: {attr:?}").into(),
                });
            }
        }
        .ok_or_else(|| generic_error(format!("cannot encode object attribute {attr:?}")))?;
    }
    if !tags.is_empty() {
        headers = headers
            .header("x-amz-tagging", tags.encoded())
            .ok_or_else(|| generic_error("cannot encode x-amz-tagging header"))?;
    }
    Ok(headers)
}

fn build_put_condition_headers(mode: &PutMode) -> StoreResult<Options> {
    let mut headers = Options::new();
    match mode {
        PutMode::Overwrite => {}
        PutMode::Create => {
            headers = headers
                .header("if-none-match", "*")
                .ok_or_else(|| generic_error("cannot encode If-None-Match header"))?;
        }
        PutMode::Update(version) => {
            let etag = version
                .e_tag
                .as_deref()
                .ok_or_else(|| Error::Precondition {
                    path: String::new(),
                    source: "PutMode::Update requires an ETag".into(),
                })?;
            headers = headers
                .header("if-match", etag)
                .ok_or_else(|| generic_error("cannot encode If-Match header"))?;
        }
    }
    Ok(headers)
}

fn build_read_conditions(options: &GetOptions) -> StoreResult<(Expect, Options)> {
    let mut expect = Expect::default();
    if let Some(etag) = options.if_match.as_deref() {
        let parsed = ETag::new(etag.as_bytes())
            .ok_or_else(|| generic_error("If-Match ETag exceeds longshore limit"))?;
        expect = expect.with_etag(Some(parsed));
    }
    if let Some(version) = options.version.as_deref() {
        let parsed = VersionId::new(version.as_bytes())
            .ok_or_else(|| generic_error("versionId exceeds longshore limit"))?;
        expect = expect.with_version(Some(parsed));
    }
    let mut headers = Options::new();
    if let Some(etag) = options.if_none_match.as_deref() {
        headers = headers
            .header("if-none-match", etag)
            .ok_or_else(|| generic_error("cannot encode If-None-Match header"))?;
    }
    if let Some(since) = options.if_modified_since {
        let formatted = format_http_date(since)?;
        headers = headers
            .header("if-modified-since", &formatted)
            .ok_or_else(|| generic_error("cannot encode If-Modified-Since header"))?;
    }
    if let Some(since) = options.if_unmodified_since {
        let formatted = format_http_date(since)?;
        headers = headers
            .header("if-unmodified-since", &formatted)
            .ok_or_else(|| generic_error("cannot encode If-Unmodified-Since header"))?;
    }
    Ok((expect, headers))
}

fn format_http_date(dt: DateTime<Utc>) -> StoreResult<String> {
    let secs = u64::try_from(dt.timestamp())
        .map_err(|_| generic_error("timestamp precedes Unix epoch"))?;
    let bytes = http_date(secs);
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn etag_string(answer: &Answer, headers: &ResponseHeaders) -> Option<String> {
    answer
        .etag()
        .and_then(|tag| std::str::from_utf8(tag.as_bytes()).ok().map(str::to_owned))
        .or_else(|| headers.get("etag").map(str::to_owned))
}

fn version_string(answer: &Answer, headers: &ResponseHeaders) -> Option<String> {
    answer
        .version()
        .and_then(|ver| std::str::from_utf8(ver.as_bytes()).ok().map(str::to_owned))
        .or_else(|| headers.get("x-amz-version-id").map(str::to_owned))
}

fn content_range_tuple(cr: ContentRange) -> (u64, u64, Option<u64>) {
    (cr.first(), cr.last(), cr.size())
}

fn validate_ranged_response(
    key: &str,
    requested: Range<u64>,
    expected_total: Option<u64>,
    status: u16,
    content_range: Option<(u64, u64, Option<u64>)>,
    body_len: usize,
) -> StoreResult<(u64, Range<u64>)> {
    if status != 206 {
        return Err(generic_error(format!(
            "expected HTTP 206 for ranged GET {}..{} of {key}, got HTTP {status}",
            requested.start, requested.end
        )));
    }
    let (first, last, size) = content_range.ok_or_else(|| {
        generic_error(format!(
            "missing Content-Range header in HTTP 206 response for {key}"
        ))
    })?;
    let total = size
        .ok_or_else(|| generic_error(format!("missing total size in Content-Range for {key}")))?;
    if let Some(expected) = expected_total {
        if total != expected {
            return Err(generic_error(format!(
                "Content-Range total size {total} does not match expected {expected} for {key}"
            )));
        }
    }
    let expected_end = requested.end.min(total);
    if requested.start >= expected_end {
        return Err(generic_error(format!(
            "invalid Content-Range for requested {}..{} of {key} (total {total})",
            requested.start, requested.end
        )));
    }
    let expected_last = expected_end - 1;
    if first != requested.start || last != expected_last {
        return Err(generic_error(format!(
            "Content-Range {first}-{last} does not match expected {}-{expected_last} for {key}",
            requested.start
        )));
    }
    let expected_len = expected_end - requested.start;
    if body_len as u64 != expected_len {
        return Err(generic_error(format!(
            "ranged GET body length {body_len} does not match expected {expected_len} for {key}"
        )));
    }
    Ok((total, requested.start..expected_end))
}

fn chunk_read_expect(
    key: &str,
    meta: &ObjectMeta,
    requested_version: Option<&str>,
) -> StoreResult<Expect> {
    let etag = meta
        .e_tag
        .as_deref()
        .ok_or_else(|| generic_error(format!("HEAD response for {key} omitted ETag")))?;
    let parsed_etag = ETag::new(etag.as_bytes())
        .ok_or_else(|| generic_error(format!("HEAD ETag for {key} exceeds longshore limit")))?;
    let mut expect = Expect::default().with_etag(Some(parsed_etag));
    if let Some(version) = meta.version.as_deref().or(requested_version) {
        let parsed = VersionId::new(version.as_bytes())
            .ok_or_else(|| generic_error(format!("versionId for {key} exceeds longshore limit")))?;
        expect = expect.with_version(Some(parsed));
    }
    Ok(expect)
}

fn map_erase_results(
    valid: Vec<(usize, Path)>,
    failures: Vec<EraseFailure>,
    results: &mut [Option<StoreResult<Path>>],
) {
    let failed: HashMap<String, String> = failures
        .into_iter()
        .map(|failure| (failure.key, failure.code))
        .collect();
    for (slot, path) in valid {
        let res = match failed.get(path.as_ref()) {
            Some(code) => Err(generic_error(format!("failed to delete {path}: {code}"))),
            None => Ok(path),
        };
        results[slot] = Some(res);
    }
}

fn parse_last_modified_header(key: &str, headers: &ResponseHeaders) -> StoreResult<DateTime<Utc>> {
    let raw = headers
        .get("last-modified")
        .ok_or_else(|| generic_error(format!("S3 response for {key} omitted Last-Modified")))?;
    let secs = parse_http_date(raw.as_bytes())
        .ok_or_else(|| generic_error(format!("invalid Last-Modified header for {key}: {raw:?}")))?;
    DateTime::from_timestamp(secs as i64, 0).ok_or_else(|| {
        generic_error(format!(
            "out-of-range Last-Modified header for {key}: {raw:?}"
        ))
    })
}

fn build_meta(
    location: &Path,
    size: u64,
    answer: &Answer,
    headers: &ResponseHeaders,
) -> StoreResult<ObjectMeta> {
    let last_modified = parse_last_modified_header(location.as_ref(), headers)?;
    Ok(ObjectMeta {
        location: location.clone(),
        last_modified,
        size,
        e_tag: etag_string(answer, headers),
        version: version_string(answer, headers),
    })
}

fn extract_attributes(headers: &ResponseHeaders) -> Attributes {
    let mut attributes = Attributes::new();
    for (name, value) in &headers.pairs {
        let attr = match name.as_str() {
            "content-type" => Attribute::ContentType,
            "content-disposition" => Attribute::ContentDisposition,
            "content-encoding" => Attribute::ContentEncoding,
            "content-language" => Attribute::ContentLanguage,
            "cache-control" => Attribute::CacheControl,
            "x-amz-storage-class" => Attribute::StorageClass,
            other => match other.strip_prefix("x-amz-meta-") {
                Some(meta) => Attribute::Metadata(Cow::Owned(meta.to_owned())),
                None => continue,
            },
        };
        attributes.insert(attr, AttributeValue::from(value.clone()));
    }
    attributes
}

fn collect_payload(payload: PutPayload) -> Bytes {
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
fn split_part_ranges(total: usize) -> Vec<Range<usize>> {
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

fn prefix_string(prefix: Option<&Path>) -> String {
    match prefix {
        Some(path) if !path.as_ref().is_empty() => format!("{}/", path.as_ref()),
        _ => String::new(),
    }
}

struct ParsedListPage {
    objects: Vec<ObjectMeta>,
    common_prefixes: Vec<Path>,
    next_token: Option<String>,
}

fn parse_list_page(xml: &[u8]) -> StoreResult<ParsedListPage> {
    let listing = Listing::parse(xml)
        .map_err(|err| generic_error(format!("invalid S3 ListObjectsV2 XML: {err:?}")))?;
    let modified_times = extract_last_modified(xml)?;
    let mut objects = Vec::new();
    for (index, item) in listing.entries().enumerate() {
        let entry =
            item.map_err(|err| generic_error(format!("invalid S3 listing entry: {err:?}")))?;
        let key = decode_xml_text(entry.key_raw())?;
        let location = Path::parse(&key)?;
        let e_tag = match entry.etag_raw() {
            Some(raw) => Some(decode_xml_text(raw)?),
            None => None,
        };
        let last_modified = *modified_times.get(index).ok_or_else(|| {
            generic_error("S3 listing entry missing parsed LastModified timestamp")
        })?;
        objects.push(ObjectMeta {
            location,
            last_modified,
            size: entry.size(),
            e_tag,
            version: None,
        });
    }
    if modified_times.len() != objects.len() {
        return Err(generic_error(
            "S3 listing LastModified count does not match entry count",
        ));
    }
    let mut common_prefixes = Vec::new();
    for item in listing.common_prefixes() {
        let raw =
            item.map_err(|err| generic_error(format!("invalid S3 common prefix: {err:?}")))?;
        let decoded = decode_xml_text(raw)?;
        let trimmed = decoded.trim_end_matches('/');
        if !trimmed.is_empty() {
            common_prefixes.push(Path::parse(trimmed)?);
        }
    }
    let next_token = match (listing.is_truncated(), listing.next_token_raw()) {
        (true, Some(raw)) => Some(decode_xml_text(raw)?),
        (true, None) => {
            return Err(generic_error(
                "truncated S3 ListObjectsV2 page omitted NextContinuationToken",
            ));
        }
        (false, Some(_)) => {
            return Err(generic_error(
                "untruncated S3 ListObjectsV2 page included NextContinuationToken",
            ));
        }
        (false, None) => None,
    };
    Ok(ParsedListPage {
        objects,
        common_prefixes,
        next_token,
    })
}

fn decode_xml_text(raw: &[u8]) -> StoreResult<String> {
    let mut decoded = vec![0u8; raw.len()];
    let len = unescape(raw, &mut decoded)
        .ok_or_else(|| generic_error("invalid XML escape sequence in S3 listing"))?;
    String::from_utf8(decoded[..len].to_vec())
        .map_err(|err| generic_error(format!("S3 listing text is not UTF-8: {err}")))
}

fn extract_last_modified(xml: &[u8]) -> StoreResult<Vec<DateTime<Utc>>> {
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = find_bytes(rest, b"<Contents>") {
        let after = &rest[start + b"<Contents>".len()..];
        let Some(end) = find_bytes(after, b"</Contents>") else {
            return Err(generic_error("unterminated <Contents> in S3 listing"));
        };
        let block = &after[..end];
        let lm_start = find_bytes(block, b"<LastModified>")
            .ok_or_else(|| generic_error("S3 listing entry omitted <LastModified>"))?;
        let value_start = &block[lm_start + b"<LastModified>".len()..];
        let lm_end = find_bytes(value_start, b"</LastModified>")
            .ok_or_else(|| generic_error("unterminated <LastModified> in S3 listing"))?;
        let text = std::str::from_utf8(&value_start[..lm_end]).map_err(|err| {
            generic_error(format!("S3 listing <LastModified> is not UTF-8: {err}"))
        })?;
        let trimmed = text.trim();
        let timestamp = DateTime::parse_from_rfc3339(trimmed)
            .map_err(|err| {
                generic_error(format!(
                    "invalid S3 listing <LastModified> {trimmed:?}: {err}"
                ))
            })?
            .to_utc();
        out.push(timestamp);
        rest = &after[end + b"</Contents>".len()..];
    }
    Ok(out)
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_part_ranges_keeps_every_chunk_in_s3_bounds() {
        assert_eq!(split_part_ranges(0), vec![0..0]);
        assert_eq!(split_part_ranges(128), vec![0..128]);
        assert_eq!(split_part_ranges(BUFFER_SIZE), vec![0..BUFFER_SIZE]);

        let total = BUFFER_SIZE + 1;
        let parts = split_part_ranges(total);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], 0..MIN_MULTIPART_PART_BYTES);
        assert_eq!(parts[1], MIN_MULTIPART_PART_BYTES..total);
        for part in &parts {
            assert!(part.len() >= MIN_MULTIPART_PART_BYTES);
            assert!(part.len() <= BUFFER_SIZE);
        }
    }

    #[test]
    fn parse_list_page_reads_entries_timestamps_and_prefixes() {
        let xml = b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
            <ListBucketResult>\
              <IsTruncated>true</IsTruncated>\
              <NextContinuationToken>tok&amp;1</NextContinuationToken>\
              <Contents>\
                <Key>dir/a&amp;b.txt</Key>\
                <LastModified>2026-12-03T15:30:45.125Z</LastModified>\
                <ETag>&quot;abc123&quot;</ETag>\
                <Size>42</Size>\
              </Contents>\
              <CommonPrefixes>\
                <Prefix>dir/sub/</Prefix>\
              </CommonPrefixes>\
            </ListBucketResult>";
        let page = parse_list_page(xml).unwrap();
        assert_eq!(page.next_token.as_deref(), Some("tok&1"));
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].location.as_ref(), "dir/a&b.txt");
        assert_eq!(page.objects[0].size, 42);
        assert_eq!(page.objects[0].e_tag.as_deref(), Some("\"abc123\""));
        assert_eq!(
            page.objects[0].last_modified,
            DateTime::from_timestamp(1_796_311_845, 125_000_000).unwrap()
        );
        assert_eq!(page.common_prefixes, vec![Path::from("dir/sub")]);
    }

    #[test]
    fn parse_list_page_rejects_inconsistent_truncation_and_bad_timestamps() {
        for xml in [
            b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>".as_slice(),
            b"<ListBucketResult><IsTruncated>true</IsTruncated>\
              <NextContinuationToken></NextContinuationToken></ListBucketResult>",
            b"<ListBucketResult><IsTruncated>false</IsTruncated>\
              <NextContinuationToken>tok</NextContinuationToken></ListBucketResult>",
            b"<ListBucketResult><IsTruncated>false</IsTruncated>\
              <Contents><Key>a</Key><Size>1</Size></Contents></ListBucketResult>",
            b"<ListBucketResult><IsTruncated>false</IsTruncated>\
              <Contents><Key>a</Key><LastModified>not-a-date</LastModified><Size>1</Size>\
              </Contents></ListBucketResult>",
        ] {
            assert!(parse_list_page(xml).is_err(), "{xml:?}");
        }
        let with_offset = b"<ListBucketResult><IsTruncated>false</IsTruncated>\
            <Contents><Key>a</Key><LastModified>2026-12-03T17:30:45+02:00</LastModified>\
            <Size>1</Size></Contents></ListBucketResult>";
        let page = parse_list_page(with_offset).unwrap();
        assert_eq!(page.next_token, None);
        assert_eq!(
            page.objects[0].last_modified,
            DateTime::from_timestamp(1_796_311_845, 0).unwrap()
        );
    }

    #[test]
    fn validate_ranged_response_checks_status_bounds_and_body_length() {
        assert_eq!(
            validate_ranged_response(
                "k",
                4064..4096,
                Some(4096),
                206,
                Some((4064, 4095, Some(4096))),
                32
            )
            .unwrap(),
            (4096, 4064..4096)
        );
        assert_eq!(
            validate_ranged_response(
                "k",
                4000..5000,
                None,
                206,
                Some((4000, 4095, Some(4096))),
                96
            )
            .unwrap(),
            (4096, 4000..4096)
        );
        for case in [
            validate_ranged_response("k", 4064..4096, Some(4096), 200, None, 4096),
            validate_ranged_response("k", 4000..5000, None, 200, None, 4096),
            validate_ranged_response("k", 0..32, Some(64), 206, None, 32),
            validate_ranged_response("k", 0..32, Some(64), 206, Some((0, 31, None)), 32),
            validate_ranged_response("k", 0..32, Some(64), 206, Some((0, 31, Some(128))), 32),
            validate_ranged_response("k", 10..32, Some(64), 206, Some((0, 31, Some(64))), 22),
            validate_ranged_response("k", 0..32, Some(64), 206, Some((0, 30, Some(64))), 32),
            validate_ranged_response("k", 0..32, Some(64), 206, Some((0, 31, Some(64))), 31),
        ] {
            assert!(case.is_err());
        }
    }

    #[test]
    fn chunk_read_expect_requires_encodable_etag_and_version() {
        let base = ObjectMeta {
            location: Path::from("k"),
            last_modified: DateTime::from_timestamp(1_796_311_845, 0).unwrap(),
            size: 16,
            e_tag: Some("\"abc\"".into()),
            version: Some("v1".into()),
        };
        assert!(chunk_read_expect("k", &base, None).is_ok());

        let missing_etag = ObjectMeta {
            e_tag: None,
            ..base.clone()
        };
        assert!(chunk_read_expect("k", &missing_etag, None).is_err());

        let long_etag = ObjectMeta {
            e_tag: Some("a".repeat(2048)),
            ..base.clone()
        };
        assert!(chunk_read_expect("k", &long_etag, None).is_err());

        let long_version = ObjectMeta {
            version: Some("v".repeat(2048)),
            ..base
        };
        assert!(chunk_read_expect("k", &long_version, None).is_err());
    }

    #[test]
    fn parse_last_modified_header_rejects_missing_or_invalid_values() {
        let valid = ResponseHeaders {
            pairs: vec![(
                "last-modified".into(),
                "Thu, 03 Dec 2026 15:30:45 GMT".into(),
            )],
        };
        assert_eq!(
            parse_last_modified_header("k", &valid).unwrap(),
            DateTime::from_timestamp(1_796_311_845, 0).unwrap()
        );
        assert!(parse_last_modified_header("k", &ResponseHeaders::default()).is_err());
        let invalid = ResponseHeaders {
            pairs: vec![("last-modified".into(), "not-a-date".into())],
        };
        assert!(parse_last_modified_header("k", &invalid).is_err());
    }

    #[test]
    fn map_erase_results_reports_failure_for_every_duplicate_slot() {
        let valid = vec![
            (0, Path::from("protected")),
            (1, Path::from("other")),
            (2, Path::from("protected")),
        ];
        let failures = vec![EraseFailure {
            key: "protected".into(),
            code: "AccessDenied".into(),
        }];
        let mut results = vec![None, None, None];
        map_erase_results(valid, failures, &mut results);
        assert!(results[0].as_ref().unwrap().is_err());
        assert_eq!(
            results[1].as_ref().unwrap().as_ref().unwrap(),
            &Path::from("other")
        );
        assert!(results[2].as_ref().unwrap().is_err());
    }

    #[test]
    fn http_409_stays_retryable_generic_while_412_maps_to_condition_errors() {
        let conflict = || WorkerError::Status {
            status: 409,
            code: Some("ConditionalRequestConflict".into()),
        };
        let precondition = || WorkerError::Status {
            status: 412,
            code: Some("PreconditionFailed".into()),
        };

        for err in [
            map_worker_error("k", conflict()),
            map_conditional_worker_error("k", true, conflict()),
            map_conditional_worker_error("k", false, conflict()),
            map_exact_status("k", 409, true),
            map_exact_status("k", 409, false),
        ] {
            assert!(matches!(err, Error::Generic { .. }), "{err:?}");
            assert!(err.to_string().contains("409"), "{err}");
        }

        assert!(matches!(
            map_worker_error("k", precondition()),
            Error::Precondition { .. }
        ));
        assert!(matches!(
            map_conditional_worker_error("k", true, precondition()),
            Error::AlreadyExists { .. }
        ));
        assert!(matches!(
            map_conditional_worker_error("k", false, precondition()),
            Error::Precondition { .. }
        ));
        assert!(matches!(
            map_exact_status("k", 412, true),
            Error::AlreadyExists { .. }
        ));
        assert!(matches!(
            map_exact_status("k", 412, false),
            Error::Precondition { .. }
        ));
    }

    #[test]
    fn endpoint_settings_handle_aws_custom_and_ipv6() {
        let creds = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )
        .unwrap();
        let aws = super::super::S3 {
            bucket: "my-bucket".into(),
            region: "us-west-2".into(),
            endpoint: None,
            prefix: "p".into(),
            allow_http: false,
        };
        let aws_settings = resolve_settings_with_credentials(&aws, creds).unwrap();
        assert_eq!(aws_settings.host_header, "s3.us-west-2.amazonaws.com");
        assert_eq!(
            aws_settings.dns_host.as_deref(),
            Some("s3.us-west-2.amazonaws.com")
        );
        assert_eq!(aws_settings.bucket_in_path, "my-bucket");

        let dotted = super::super::S3 {
            bucket: "my.dotted.bucket".into(),
            region: "us-west-2".into(),
            endpoint: None,
            prefix: "p".into(),
            allow_http: false,
        };
        let dotted_settings = resolve_settings_with_credentials(&dotted, creds).unwrap();
        assert_eq!(dotted_settings.host_header, "s3.us-west-2.amazonaws.com");
        assert_eq!(dotted_settings.bucket_in_path, "my.dotted.bucket");

        assert!(validate_bucket_and_region("AB", "us-east-1").is_err());
        assert!(validate_bucket_and_region("UpperCase", "us-east-1").is_err());
        assert_eq!(
            parse_fixed_addr("127.0.0.1", 9000),
            Some("127.0.0.1:9000".parse().unwrap())
        );
        assert_eq!(
            parse_fixed_addr("[::1]", 9000),
            Some("[::1]:9000".parse().unwrap())
        );
        assert_eq!(
            parse_fixed_addr("localhost", 9000),
            Some("127.0.0.1:9000".parse().unwrap())
        );
        assert_eq!(parse_fixed_addr("s3.example.com", 443), None);
    }
}
