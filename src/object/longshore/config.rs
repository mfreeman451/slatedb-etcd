//! Resolve `longshore` S3 endpoint, bucket, region, and credential settings.

use std::net::IpAddr;

use anyhow::{bail, ensure, Context, Result};
use longshore::store::creds::Credentials;
use longshore::store::s3::BUCKET_MAX;

use super::worker::{parse_fixed_addr, Settings};

pub(super) fn resolve_settings(config: &crate::object::S3) -> Result<Settings> {
    let credentials = resolve_credentials()?;
    resolve_settings_with_credentials(config, credentials)
}

pub(super) fn resolve_settings_with_credentials(
    config: &crate::object::S3,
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

pub(super) fn validate_bucket_and_region(bucket: &str, region: &str) -> Result<()> {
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
