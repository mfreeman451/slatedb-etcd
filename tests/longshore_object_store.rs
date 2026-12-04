//! Verify the `longshore` `ObjectStore` adapter against live RustFS.
//!
//! Run through `scripts/rustfs_fixture.py`.

mod common;

use std::borrow::Cow;

use bytes::Bytes;
use chrono::DateTime;
use futures::{stream, StreamExt, TryStreamExt};
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    Attribute, AttributeValue, Attributes, Error, GetOptions, GetRange, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, UpdateVersion,
};

fn key(prefix: &str, suffix: &str) -> Path {
    Path::from(format!("{prefix}/{suffix}"))
}

#[tokio::test]
async fn put_get_head_conditions_and_attributes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = common::s3(dir.path());
    let store = cfg.store().unwrap();
    let base = cfg.prefix.as_str();

    // Put with custom metadata and Content-Type, then verify HEAD and GET return them.
    let path = key(base, "attrs/item.bin");
    let mut attrs = Attributes::new();
    attrs.insert(
        Attribute::ContentType,
        AttributeValue::from("application/octet-stream"),
    );
    attrs.insert(
        Attribute::Metadata(Cow::Borrowed("slatedbputid")),
        AttributeValue::from("01TESTULID0000000000000001"),
    );
    let put = store
        .put_opts(
            &path,
            PutPayload::from_static(b"hello longshore"),
            PutOptions {
                mode: PutMode::Create,
                attributes: attrs,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let etag = put.e_tag.clone().expect("PUT returns an ETag");

    // A second Create at the same key fails with AlreadyExists.
    let dup = store
        .put_opts(
            &path,
            PutPayload::from_static(b"dup"),
            PutMode::Create.into(),
        )
        .await
        .unwrap_err();
    assert!(matches!(dup, Error::AlreadyExists { .. }), "{dup:?}");

    // HEAD returns metadata and attributes with an empty body.
    let head = store
        .get_opts(&path, GetOptions::new().with_head(true))
        .await
        .unwrap();
    assert_eq!(head.meta.size, 15);
    assert_eq!(head.meta.e_tag.as_deref(), Some(etag.as_str()));
    assert!(head.meta.last_modified > DateTime::UNIX_EPOCH);
    assert_eq!(
        head.attributes
            .get(&Attribute::Metadata(Cow::Borrowed("slatedbputid")))
            .map(AsRef::as_ref),
        Some("01TESTULID0000000000000001")
    );
    assert!(head.bytes().await.unwrap().is_empty());

    // Conditional GET with If-None-Match returns NotModified.
    let not_mod = store
        .get_opts(
            &path,
            GetOptions::new().with_if_none_match(Some(etag.clone())),
        )
        .await
        .unwrap_err();
    assert!(matches!(not_mod, Error::NotModified { .. }), "{not_mod:?}");

    // Conditional GET with mismatched If-Match returns Precondition.
    let bad_match = store
        .get_opts(
            &path,
            GetOptions::new().with_if_match(Some("\"00000000000000000000000000000000\"")),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(bad_match, Error::Precondition { .. }),
        "{bad_match:?}"
    );

    // PutMode::Update succeeds with the matching ETag and rejects a stale ETag.
    let stale = store
        .put_opts(
            &path,
            PutPayload::from_static(b"stale"),
            PutMode::Update(UpdateVersion {
                e_tag: Some("\"00000000000000000000000000000000\"".into()),
                version: None,
            })
            .into(),
        )
        .await
        .unwrap_err();
    assert!(matches!(stale, Error::Precondition { .. }), "{stale:?}");

    let updated = store
        .put_opts(
            &path,
            PutPayload::from_static(b"updated payload"),
            PutMode::Update(UpdateVersion {
                e_tag: Some(etag),
                version: None,
            })
            .into(),
        )
        .await
        .unwrap();
    assert!(updated.e_tag.is_some());
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        Bytes::from_static(b"updated payload")
    );

    // Empty objects round-trip cleanly.
    let empty = key(base, "attrs/empty");
    store.put(&empty, PutPayload::new()).await.unwrap();
    let got_empty = store.get(&empty).await.unwrap();
    assert_eq!(got_empty.meta.size, 0);
    assert!(got_empty.bytes().await.unwrap().is_empty());

    // Deleting a missing key succeeds; reading it returns NotFound.
    store.delete(&path).await.unwrap();
    store.delete(&path).await.unwrap();
    let missing = store.get(&path).await.unwrap_err();
    assert!(matches!(missing, Error::NotFound { .. }), "{missing:?}");
}

#[tokio::test]
async fn ranges_listing_copy_and_batch_delete() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = common::s3(dir.path());
    let store = cfg.store().unwrap();
    let base = cfg.prefix.as_str();

    let data: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let ranged = key(base, "range/blob.bin");
    store
        .put(&ranged, PutPayload::from_bytes(Bytes::from(data.clone())))
        .await
        .unwrap();

    // Bounded, truncated-past-EOF, Offset, Suffix, and vectored ranges.
    assert_eq!(
        store.get_range(&ranged, 100..250).await.unwrap(),
        &data[100..250]
    );
    let clamped = store
        .get_opts(&ranged, GetOptions::new().with_range(Some(4000..5000)))
        .await
        .unwrap();
    assert_eq!(clamped.meta.size, 4096);
    assert_eq!(clamped.range, 4000..4096);
    assert_eq!(clamped.bytes().await.unwrap(), &data[4000..4096]);

    let offset = store
        .get_opts(
            &ranged,
            GetOptions::new().with_range(Some(GetRange::Offset(4080))),
        )
        .await
        .unwrap();
    assert_eq!(offset.bytes().await.unwrap(), &data[4080..]);

    let suffix = store
        .get_opts(
            &ranged,
            GetOptions::new().with_range(Some(GetRange::Suffix(32))),
        )
        .await
        .unwrap();
    assert_eq!(suffix.bytes().await.unwrap(), &data[4064..]);

    let multi = store
        .get_ranges(&ranged, &[0..16, 2048..2064, 4080..4096])
        .await
        .unwrap();
    assert_eq!(multi[0], &data[0..16]);
    assert_eq!(multi[1], &data[2048..2064]);
    assert_eq!(multi[2], &data[4080..4096]);

    // Prefix segment isolation, offset listing, and delimiter listing.
    let paths = [
        key(base, "tree/a"),
        key(base, "tree/b"),
        key(base, "tree/sub/c"),
        key(base, "tree_other/d"),
    ];
    for p in &paths {
        store.put(p, PutPayload::from_static(b"x")).await.unwrap();
    }
    let prefix = key(base, "tree");
    let listed: Vec<Path> = store
        .list(Some(&prefix))
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(listed.len(), 3);
    assert!(!listed.contains(&paths[3]));

    let after: Vec<Path> = store
        .list_with_offset(Some(&prefix), &paths[0])
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(after.len(), 2);
    assert!(!after.contains(&paths[0]));

    let delim = store.list_with_delimiter(Some(&prefix)).await.unwrap();
    assert_eq!(delim.objects.len(), 2);
    assert_eq!(delim.common_prefixes, vec![key(base, "tree/sub")]);

    // Copy overwrite, copy_if_not_exists, and missing source.
    let copied = key(base, "copy/target");
    store.copy(&paths[0], &copied).await.unwrap();
    assert_eq!(
        store.get(&copied).await.unwrap().bytes().await.unwrap(),
        Bytes::from_static(b"x")
    );
    let exists = store
        .copy_if_not_exists(&paths[0], &copied)
        .await
        .unwrap_err();
    assert!(matches!(exists, Error::AlreadyExists { .. }), "{exists:?}");
    let no_src = store
        .copy(&key(base, "copy/absent"), &copied)
        .await
        .unwrap_err();
    assert!(matches!(no_src, Error::NotFound { .. }), "{no_src:?}");

    // Batch delete via delete_stream removes every named key.
    let mut to_delete = paths.to_vec();
    to_delete.push(copied);
    to_delete.push(ranged);
    let deleted: Vec<Path> = store
        .delete_stream(stream::iter(to_delete.clone().into_iter().map(Ok)).boxed())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(deleted, to_delete);
    assert!(store.list(Some(&prefix)).next().await.is_none());
}

#[tokio::test]
async fn multipart_and_large_object_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = common::s3(dir.path());
    let store = cfg.store().unwrap();
    let base = cfg.prefix.as_str();

    // 11 MiB exceeds the 10 MiB single-buffer limit, exercising auto-multipart PUT and
    // auto-chunked GET streaming.
    let size = 11 * 1024 * 1024;
    let payload: Vec<u8> = (0..size).map(|i| ((i * 31) % 251) as u8).collect();
    let large = key(base, "large/auto.bin");
    let put = store
        .put(&large, PutPayload::from_bytes(Bytes::from(payload.clone())))
        .await
        .unwrap();
    assert!(put.e_tag.is_some());

    let got = store.get(&large).await.unwrap();
    assert_eq!(got.meta.size, size as u64);
    assert_eq!(got.range, 0..size as u64);
    let bytes = got.bytes().await.unwrap();
    assert_eq!(bytes.len(), size);
    assert_eq!(&bytes[..], &payload[..]);

    // Explicit MultipartUpload with two 5 MiB + 1 MiB parts.
    let multi = key(base, "large/manual.bin");
    let mut upload = store
        .put_multipart_opts(&multi, PutMultipartOptions::default())
        .await
        .unwrap();
    let part1 = Bytes::from(payload[..5 * 1024 * 1024].to_vec());
    let part2 = Bytes::from(payload[5 * 1024 * 1024..6 * 1024 * 1024].to_vec());
    upload
        .put_part(PutPayload::from_bytes(part1))
        .await
        .unwrap();
    upload
        .put_part(PutPayload::from_bytes(part2))
        .await
        .unwrap();
    let done = upload.complete().await.unwrap();
    assert!(done.e_tag.is_some());
    let read_back = store.get(&multi).await.unwrap().bytes().await.unwrap();
    assert_eq!(&read_back[..], &payload[..6 * 1024 * 1024]);

    // Aborted multipart upload leaves no object.
    let aborted = key(base, "large/aborted.bin");
    let mut upload = store.put_multipart(&aborted).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"discarded"))
        .await
        .unwrap();
    upload.abort().await.unwrap();
    assert!(matches!(
        store.head(&aborted).await,
        Err(Error::NotFound { .. })
    ));
}
