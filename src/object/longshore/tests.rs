//! Unit tests for the `longshore` `ObjectStore` adapter.

use chrono::DateTime;
use longshore::store::creds::Credentials;
use slatedb::object_store::path::Path;
use slatedb::object_store::{Error, ObjectMeta};

use super::config::{resolve_settings_with_credentials, validate_bucket_and_region};
use super::error::{
    map_conditional_worker_error, map_erase_results, map_exact_status, map_worker_error,
};
use super::headers::parse_last_modified_header;
use super::list::parse_list_page;
use super::multipart::{split_part_ranges, MIN_MULTIPART_PART_BYTES};
use super::read::{chunk_read_expect, validate_ranged_response};
use super::worker::{parse_fixed_addr, EraseFailure, ResponseHeaders, WorkerError, BUFFER_SIZE};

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
    let aws = crate::object::S3 {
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

    let dotted = crate::object::S3 {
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
