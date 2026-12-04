//! Implement S3 ListObjectsV2 pagination and XML response parsing.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use longshore::store::list::{unescape, Listing};
use slatedb::object_store::path::Path;
use slatedb::object_store::{Error, Extensions, ListResult, ObjectMeta, Result as StoreResult};

use super::call_worker;
use super::error::generic_error;
use super::worker::{Command, WorkerHandle};

const LIST_PAGE_KEYS: u16 = 1000;

pub(super) fn list_stream(
    worker: &Arc<WorkerHandle>,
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
        worker: Arc::clone(worker),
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

pub(super) async fn list_with_delimiter(
    worker: &WorkerHandle,
    prefix: Option<&Path>,
) -> StoreResult<ListResult> {
    let prefix_str = prefix_string(prefix);
    let mut objects = Vec::new();
    let mut common_prefixes = Vec::new();
    let mut continuation: Option<String> = None;
    loop {
        let xml = call_worker(worker, &prefix_str, |reply| Command::List {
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

fn prefix_string(prefix: Option<&Path>) -> String {
    match prefix {
        Some(path) if !path.as_ref().is_empty() => format!("{}/", path.as_ref()),
        _ => String::new(),
    }
}

pub(super) struct ParsedListPage {
    pub(super) objects: Vec<ObjectMeta>,
    pub(super) common_prefixes: Vec<Path>,
    pub(super) next_token: Option<String>,
}

pub(super) fn parse_list_page(xml: &[u8]) -> StoreResult<ParsedListPage> {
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
