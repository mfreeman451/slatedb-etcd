//! Implement single-request, ranged, and chunked S3 reads for `LongshoreStore`.

use std::ops::Range;
use std::sync::Arc;

use futures::stream;
use futures::StreamExt;
use longshore::store::options::Options;
use longshore::store::report::{ContentRange, ETag, Expect, VersionId};
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    Attributes, Extensions, GetOptions, GetRange, GetResult, GetResultPayload, ObjectMeta,
    Result as StoreResult,
};

use super::call_worker;
use super::error::{check_exact_answer, generic_error, is_body_too_large};
use super::headers::{build_meta, build_read_conditions, extract_attributes};
use super::worker::{Command, WorkerHandle, BUFFER_SIZE};

pub(super) async fn head_exact(
    worker: &WorkerHandle,
    location: &Path,
    options: &GetOptions,
) -> StoreResult<(ObjectMeta, Attributes)> {
    let key = location.as_ref();
    let (expect, headers) = build_read_conditions(options)?;
    let response = call_worker(worker, key, |reply| Command::Head {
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
    let size = answer
        .content_length()
        .ok_or_else(|| generic_error(format!("HEAD response for {key} omitted Content-Length")))?;
    let meta = build_meta(location, size, &answer, &response.headers)?;
    let attributes = extract_attributes(&response.headers);
    Ok((meta, attributes))
}

pub(super) async fn get_object(
    worker: &Arc<WorkerHandle>,
    location: &Path,
    options: GetOptions,
) -> StoreResult<GetResult> {
    if options.head {
        let (meta, attributes) = head_exact(worker, location, &options).await?;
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
                return get_bounded_range(worker, location, &options, r.clone()).await;
            }
            GetRange::Bounded(_) | GetRange::Offset(_) | GetRange::Suffix(_) => {
                return get_chunked(worker, location, &options).await;
            }
        }
    }

    let key = location.as_ref();
    let (expect, headers) = build_read_conditions(&options)?;
    let response = call_worker(worker, key, |reply| Command::Get {
        key: key.to_owned(),
        range: None,
        expect,
        headers,
        reply,
    })
    .await?;
    if is_body_too_large(&response.report) {
        return get_chunked(worker, location, &options).await;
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
    let meta = build_meta(location, size, &answer, &response.headers)?;
    let attributes = extract_attributes(&response.headers);
    Ok(GetResult {
        payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
        meta,
        range: 0..size,
        attributes,
        extensions: Extensions::new(),
    })
}

async fn get_bounded_range(
    worker: &WorkerHandle,
    location: &Path,
    options: &GetOptions,
    r: Range<u64>,
) -> StoreResult<GetResult> {
    let key = location.as_ref();
    let (expect, headers) = build_read_conditions(options)?;
    let response = call_worker(worker, key, |reply| Command::Get {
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
        r,
        None,
        answer.status(),
        answer.content_range().map(content_range_tuple),
        body.len(),
    )?;
    let meta = build_meta(location, total_size, &answer, &response.headers)?;
    let attributes = extract_attributes(&response.headers);
    Ok(GetResult {
        payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
        meta,
        range: returned_range,
        attributes,
        extensions: Extensions::new(),
    })
}

async fn get_chunked(
    worker: &Arc<WorkerHandle>,
    location: &Path,
    options: &GetOptions,
) -> StoreResult<GetResult> {
    let (meta, attributes) = head_exact(worker, location, options).await?;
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
    let worker = Arc::clone(worker);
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

fn content_range_tuple(cr: ContentRange) -> (u64, u64, Option<u64>) {
    (cr.first(), cr.last(), cr.size())
}

pub(super) fn validate_ranged_response(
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

pub(super) fn chunk_read_expect(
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
