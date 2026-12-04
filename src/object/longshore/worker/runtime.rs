//! Configure the `longshore` I/O backend, DNS resolver, S3 client, and event loop.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Arc;

use anyhow::{anyhow, ensure, Context, Result};
use longshore::client::TlsProvider;
use longshore::dns::{Config as DnsConfig, Family, Resolver};
use longshore::http::client::ClientConfig;
use longshore::io::posix::PosixIo;
#[cfg(target_os = "linux")]
use longshore::io::uring::UringIo;
use longshore::io::{BufId, Completions, Io, Limits, Op, Sock, Wake};
use longshore::store::s3::{Config as S3Config, Endpoint, Vendor, S3};
use longshore::tls::handshake::ClientSetup;

use super::driver::Driver;
use super::{
    Command, Settings, ATTEMPTS_MAX, BACKOFF_MAX_NS, BACKOFF_NS, BUFFERS, BUFFER_SIZE, CONNECTIONS,
    DNS_TOKEN_BASE, HEARTBEAT_NS, HTTP_TOKEN_BASE, REQUESTS_MAX, REQUEST_TIMEOUT_NS, SEC,
    SMALL_BUFFER_SIZE, TIMER_TOKEN, WAKE_TOKEN,
};

/// Read up to two DNS nameservers from `/etc/resolv.conf`.
pub(super) fn read_nameservers() -> Result<Vec<SocketAddr>> {
    let conf = std::fs::read_to_string("/etc/resolv.conf").unwrap_or_default();
    let servers: Vec<SocketAddr> = longshore::dns::codec::parse_resolv_conf(&conf)
        .into_iter()
        .take(2)
        .map(|ip| SocketAddr::new(ip, 53))
        .collect();
    ensure!(
        !servers.is_empty(),
        "no DNS nameserver found in /etc/resolv.conf"
    );
    Ok(servers)
}

fn build_limits(tls: bool) -> (Limits, u32) {
    let tls_buffers = if tls { 2 * CONNECTIONS } else { 0 };
    let limits = Limits::BASE
        .with_sockets_max(CONNECTIONS + 2)
        .with_buffers(tls_buffers + BUFFERS)
        .with_buffer_size(BUFFER_SIZE as u32)
        .with_small_buffers(CONNECTIONS + 3)
        .with_small_buffer_size(SMALL_BUFFER_SIZE)
        .with_ops_max(CONNECTIONS * 3 + 4 + 2);
    (limits, tls_buffers)
}

fn build_s3(settings: &Settings, nameservers: Vec<SocketAddr>, limits: Limits) -> Result<S3> {
    let endpoint = match settings.fixed_addr {
        Some(addr) => Endpoint::Fixed(addr),
        None => {
            let dns_host = settings
                .dns_host
                .clone()
                .context("missing DNS host for unresolved endpoint")?;
            let resolver = Resolver::new(
                DnsConfig::new(
                    nameservers,
                    vec![dns_host],
                    [Sock::new(CONNECTIONS), Sock::new(CONNECTIONS + 1)],
                    [limits.small(CONNECTIONS), limits.small(CONNECTIONS + 1)],
                    limits.small(CONNECTIONS + 2),
                    DNS_TOKEN_BASE,
                )
                .with_family(Family::PreferV4)
                .with_refresh_ns(30 * SEC)
                .with_timeout_ns(2 * SEC),
            )
            .map_err(|err| anyhow!("cannot build longshore DNS resolver: {err}"))?;
            Endpoint::Resolved(resolver)
        }
    };
    let http = ClientConfig::builder(
        CONNECTIONS,
        0,
        limits.small(0).get(),
        limits.buffer_size(),
        HTTP_TOKEN_BASE,
    )
    .head_max(SMALL_BUFFER_SIZE)
    .request_timeout_ns(REQUEST_TIMEOUT_NS)
    .build()
    .map_err(|err| anyhow!("cannot build longshore HTTP config: {err}"))?;
    let mut config = S3Config::new(
        Vendor::S3,
        settings.host_header.clone(),
        settings.region.clone(),
        settings.credentials,
        http,
        endpoint,
    )
    .with_bucket_in_path(Some(settings.bucket_in_path.clone()))
    .with_port(settings.port)
    .with_requests_max(REQUESTS_MAX)
    .with_attempts_max(ATTEMPTS_MAX)
    .with_backoff_ns(BACKOFF_NS)
    .with_backoff_max_ns(BACKOFF_MAX_NS)
    .with_head_capture(SMALL_BUFFER_SIZE);
    if settings.tls {
        let provider =
            TlsProvider::preferred().context("longshore built without a TLS provider feature")?;
        let setup = ClientSetup::with_public_roots_using(provider.into(), false)
            .map_err(|err| anyhow!("cannot build longshore TLS config: {err:?}"))?;
        config = config.with_tls(Some((setup, 0)));
    }
    Ok(S3::new(config))
}

pub(super) fn run_thread(
    settings: Settings,
    nameservers: Vec<SocketAddr>,
    rx: Receiver<Command>,
    ready: Sender<Result<Arc<dyn Wake>>>,
) {
    let (limits, tls_buffers) = build_limits(settings.tls);
    #[cfg(target_os = "linux")]
    {
        match UringIo::new(limits) {
            Ok(io) => {
                run_loop(io, settings, nameservers, limits, tls_buffers, rx, ready);
                return;
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "longshore io_uring setup failed; falling back to portable POSIX backend"
                );
            }
        }
    }
    match PosixIo::new(limits) {
        Ok(io) => run_loop(io, settings, nameservers, limits, tls_buffers, rx, ready),
        Err(err) => {
            let _ = ready.send(Err(anyhow!("longshore I/O backend setup failed: {err}")));
        }
    }
}

fn run_loop<IO: Io>(
    mut io: IO,
    settings: Settings,
    nameservers: Vec<SocketAddr>,
    limits: Limits,
    tls_buffers: u32,
    rx: Receiver<Command>,
    ready: Sender<Result<Arc<dyn Wake>>>,
) {
    let s3 = match build_s3(&settings, nameservers, limits) {
        Ok(s3) => s3,
        Err(err) => {
            let _ = ready.send(Err(err));
            return;
        }
    };
    let Some(waker) = io.waker() else {
        let _ = ready.send(Err(anyhow!("longshore I/O backend has no waker")));
        return;
    };
    let mut driver = Driver {
        s3,
        free_bufs: (0..BUFFERS)
            .map(|offset| BufId::new(tls_buffers + offset))
            .collect(),
        pending: VecDeque::new(),
        in_flight: HashMap::new(),
        next_token: 1,
        closed: false,
    };
    driver.s3.start(&mut io);
    if io.submit(WAKE_TOKEN, Op::AwaitWake).is_err()
        || io
            .submit(
                TIMER_TOKEN,
                Op::Timeout {
                    nanos: HEARTBEAT_NS,
                },
            )
            .is_err()
    {
        let _ = ready.send(Err(anyhow!("cannot arm longshore wakeup or timer")));
        return;
    }
    if ready.send(Ok(waker)).is_err() {
        return;
    }

    let mut completions = Completions::new(64);
    loop {
        driver.collect_done(&mut io);
        driver.drain_commands(&rx);
        loop {
            driver.dispatch_pending(&mut io);
            if !driver.collect_done(&mut io) {
                break;
            }
        }
        if driver.closed && driver.pending.is_empty() && driver.in_flight.is_empty() {
            break;
        }
        if io.tick(true, &mut completions).is_err() {
            driver.fail_all();
            break;
        }
        while let Some(c) = completions.pop() {
            if c.token() == WAKE_TOKEN {
                let _ = io.submit(WAKE_TOKEN, Op::AwaitWake);
            } else if c.token() == TIMER_TOKEN {
                driver.s3.tick(&mut io);
                let _ = io.submit(
                    TIMER_TOKEN,
                    Op::Timeout {
                        nanos: HEARTBEAT_NS,
                    },
                );
            } else {
                let _ = driver.s3.on_completion(&mut io, c);
            }
        }
    }
}
