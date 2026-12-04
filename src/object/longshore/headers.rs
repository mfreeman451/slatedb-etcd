//! Build S3 request headers and extract `ObjectMeta` and `Attributes` from responses.

use std::borrow::Cow;

use chrono::{DateTime, Utc};
use longshore::store::options::Options;
use longshore::store::report::{Answer, ETag, Expect, VersionId};
use longshore::store::time::{http_date, parse_http_date};
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    Attribute, AttributeValue, Attributes, Error, GetOptions, ObjectMeta, PutMode,
    Result as StoreResult, TagSet,
};

use super::error::generic_error;
use super::worker::ResponseHeaders;

pub(super) fn build_write_options(attributes: &Attributes, tags: &TagSet) -> StoreResult<Options> {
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

pub(super) fn build_put_condition_headers(mode: &PutMode) -> StoreResult<Options> {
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

pub(super) fn build_read_conditions(options: &GetOptions) -> StoreResult<(Expect, Options)> {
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

pub(super) fn etag_string(answer: &Answer, headers: &ResponseHeaders) -> Option<String> {
    answer
        .etag()
        .and_then(|tag| std::str::from_utf8(tag.as_bytes()).ok().map(str::to_owned))
        .or_else(|| headers.get("etag").map(str::to_owned))
}

pub(super) fn version_string(answer: &Answer, headers: &ResponseHeaders) -> Option<String> {
    answer
        .version()
        .and_then(|ver| std::str::from_utf8(ver.as_bytes()).ok().map(str::to_owned))
        .or_else(|| headers.get("x-amz-version-id").map(str::to_owned))
}

pub(super) fn parse_last_modified_header(
    key: &str,
    headers: &ResponseHeaders,
) -> StoreResult<DateTime<Utc>> {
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

pub(super) fn build_meta(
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

pub(super) fn extract_attributes(headers: &ResponseHeaders) -> Attributes {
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
