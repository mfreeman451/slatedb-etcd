mod auto;
mod coalesce;
mod local;
mod reload;
mod self_signed;

use anyhow::{ensure, Context, Result};
use axum::http::Uri;
use axum::{Extension, Router};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
pub use reload::Watched;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{self, RootCertStore};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

#[derive(Clone, Default)]
pub struct Options {
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
    pub client_auth: bool,
    /// Generate a self-signed identity valid for this many years.
    pub auto_tls: Option<std::num::NonZeroU32>,
}

#[derive(Clone, Default)]
pub struct Transport {
    /// AutoTLS peer connections, which trust any self-signed peer.
    auto_tls: Option<ClientTlsConfig>,
    /// Mutual TLS peer connections. They reload when the certificate, key, or CA files change.
    peer_tls: Option<Arc<Watched<PeerClients>>>,
    http: reqwest::Client,
    /// Optional dedicated longshore TCP peer hub for hot Raft frame streams.
    peer_tcp: Arc<std::sync::OnceLock<Arc<crate::peer::tcp::Hub>>>,
}

#[derive(Clone)]
pub struct VerifiedUser(pub String);

#[derive(Clone)]
pub struct PeerServer;

#[derive(Clone)]
pub struct ClientServer;

pub fn validate_url(address: &str, allow_remote: bool, require_tls: bool) -> Result<()> {
    let url = reqwest::Url::parse(&crate::cluster::url(address))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.port_or_known_default().is_some()
            && url.path() == "/"
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid service URL"
    );
    ensure!(
        !require_tls || url.scheme() == "https",
        "TLS requires an HTTPS URL"
    );
    let loopback = url
        .host_str()
        .and_then(|host| {
            host.trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
                .ok()
        })
        .is_some_and(|ip| ip.is_loopback());
    ensure!(
        allow_remote || loopback,
        "remote URLs require --allow-remote"
    );
    Ok(())
}

/// A server TLS configuration that follows its files. See [`Watched`].
pub type ServerTls = Watched<rustls::ServerConfig>;

/// The peer clients of one version of the peer certificate, key, and CA files.
pub struct PeerClients {
    grpc: Arc<rustls::ClientConfig>,
    http: reqwest::Client,
}

fn server_config(cert: &Path, key: &Path, ca: Option<&Path>) -> Result<rustls::ServerConfig> {
    let certificates = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("cannot read TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key).context("cannot read TLS private key")?;
    let config = rustls::ServerConfig::builder();
    let config = match ca {
        Some(ca) => config.with_client_cert_verifier(
            rustls::server::WebPkiClientVerifier::builder(Arc::new(roots(ca)?)).build()?,
        ),
        None => config.with_no_client_auth(),
    };
    let mut config = config.with_single_cert(certificates, key)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}

fn roots(ca: &Path) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(ca)
        .with_context(|| format!("cannot read TLS CA {}", ca.display()))?
    {
        roots.add(cert?)?;
    }
    ensure!(!roots.is_empty(), "no CA certificate in {}", ca.display());
    Ok(roots)
}

fn peer_clients(ca: &Path, cert: &Path, key: &Path) -> Result<PeerClients> {
    let certificates = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("cannot read TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key).context("cannot read TLS private key")?;
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots(ca)?)
        .with_client_auth_cert(certificates, key)?;
    let mut http = config.clone();
    http.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let http = reqwest::Client::builder()
        .https_only(true)
        .tls_backend_preconfigured(http)
        .build()?;
    let mut grpc = config;
    grpc.alpn_protocols = vec![b"h2".to_vec()];
    Ok(PeerClients {
        grpc: Arc::new(grpc),
        http,
    })
}

/// Peer TLS configurations built for `longshore::tcp` (both client and server sides).
#[derive(Clone)]
pub(crate) struct LongshorePeerTls {
    pub client: longshore::tls::handshake::ClientSetup,
    pub server: longshore::tls::handshake::ServerSetup,
}

impl LongshorePeerTls {
    pub(crate) fn to_tcp_tls(&self) -> longshore::tcp::Tls {
        longshore::tcp::Tls::new()
            .with_client(self.client.clone())
            .with_server(self.server.clone())
    }
}

fn load_longshore_peer_tls(
    cert: &Path,
    key: &Path,
    ca: Option<&Path>,
    auto_tls: bool,
) -> Result<LongshorePeerTls> {
    let provider = longshore::tls::record::Provider::preferred();
    let crypto = longshore::tls::handshake::crypto_provider(provider)
        .map_err(|err| anyhow::anyhow!("cannot initialize longshore TLS provider: {err:?}"))?;
    let certificates = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("cannot read TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    let server_key = PrivateKeyDer::from_pem_file(key).context("cannot read TLS private key")?;
    let server_builder = rustls::ServerConfig::builder_with_provider(crypto.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?;
    let server_cfg = match ca {
        Some(ca_path) => {
            let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots(ca_path)?),
                crypto.clone(),
            )
            .build()?;
            server_builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certificates.clone(), server_key)?
        }
        None => server_builder
            .with_no_client_auth()
            .with_single_cert(certificates.clone(), server_key)?,
    };
    let server = longshore::tls::handshake::ServerSetup::from_config_using(provider, server_cfg)
        .map_err(|err| anyhow::anyhow!("cannot configure longshore server TLS: {err:?}"))?;
    let client_cfg = if auto_tls {
        rustls::ClientConfig::builder_with_provider(crypto.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(self_signed::SelfSigned::with_provider(
                crypto,
            )))
            .with_no_client_auth()
    } else {
        let ca_path = ca.context("peer TLS requires a trusted CA")?;
        let client_key =
            PrivateKeyDer::from_pem_file(key).context("cannot read TLS private key")?;
        rustls::ClientConfig::builder_with_provider(crypto)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(roots(ca_path)?)
            .with_client_auth_cert(certificates, client_key)?
    };
    let client = longshore::tls::handshake::ClientSetup::from_config_using(provider, client_cfg)
        .map_err(|err| anyhow::anyhow!("cannot configure longshore client TLS: {err:?}"))?;
    Ok(LongshorePeerTls { client, server })
}

impl Options {
    /// The listener TLS configuration. It reloads when the certificate, key, or CA files change.
    pub fn server(&self) -> Result<Option<Arc<ServerTls>>> {
        ensure!(
            self.cert.is_some() == self.key.is_some(),
            "TLS requires both certificate and key"
        );
        let Some(cert) = self.cert.clone() else {
            ensure!(
                !self.client_auth && self.ca.is_none(),
                "TLS authentication requires a certificate"
            );
            return Ok(None);
        };
        let key = self.key.clone().unwrap();
        let ca = if self.client_auth {
            Some(
                self.ca
                    .clone()
                    .context("client certificate authentication requires a CA")?,
            )
        } else {
            None
        };
        let mut paths = vec![cert.clone(), key.clone()];
        paths.extend(ca.clone());
        let load = move || server_config(&cert, &key, ca.as_deref());
        Ok(Some(Arc::new(Watched::open(paths, load)?)))
    }

    pub fn transport(&self) -> Result<Transport> {
        if self.cert.is_none() {
            return Ok(Transport::default());
        }
        if self.auto_tls.is_some() {
            let config = rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(self_signed::SelfSigned::ring()))
                .with_no_client_auth();
            let http = reqwest::Client::builder()
                .https_only(true)
                .tls_backend_preconfigured(config)
                .build()?;
            return Ok(Transport {
                auto_tls: Some(ClientTlsConfig::new()),
                peer_tls: None,
                http,
                peer_tcp: Arc::new(std::sync::OnceLock::new()),
            });
        }
        let ca = self.ca.clone().context("peer TLS requires a trusted CA")?;
        let cert = self.cert.clone().unwrap();
        let key = self.key.clone().context("peer TLS requires a key")?;
        let paths = vec![ca.clone(), cert.clone(), key.clone()];
        let clients = Watched::open(paths, move || peer_clients(&ca, &cert, &key))?;
        // `http()` takes the current client. A default client would need system CA roots.
        let http = clients.last().http.clone();
        Ok(Transport {
            auto_tls: None,
            peer_tls: Some(Arc::new(clients)),
            http,
            peer_tcp: Arc::new(std::sync::OnceLock::new()),
        })
    }

    /// Build a reloadable `longshore::tcp` peer TLS setup (both client and server sides).
    /// Returns `Ok(None)` when peer TLS is disabled.
    pub(crate) fn longshore_peer_tls(&self) -> Result<Option<Arc<Watched<LongshorePeerTls>>>> {
        let Some(cert) = self.cert.clone() else {
            return Ok(None);
        };
        let key = self.key.clone().context("peer TLS requires a key")?;
        let auto_tls = self.auto_tls.is_some();
        let ca = if auto_tls {
            None
        } else {
            Some(self.ca.clone().context("peer TLS requires a trusted CA")?)
        };
        let mut paths = vec![cert.clone(), key.clone()];
        paths.extend(ca.clone());
        let watched = Watched::open(paths, move || {
            load_longshore_peer_tls(&cert, &key, ca.as_deref(), auto_tls)
        })?;
        Ok(Some(Arc::new(watched)))
    }
}

impl Transport {
    /// Attach the dedicated `longshore::tcp` peer hub to this transport and all its clones.
    pub(crate) fn set_peer_tcp(&self, hub: Arc<crate::peer::tcp::Hub>) {
        let _ = self.peer_tcp.set(hub);
    }

    /// Return the dedicated `longshore::tcp` peer hub, if active.
    pub(crate) fn peer_tcp(&self) -> Option<&Arc<crate::peer::tcp::Hub>> {
        self.peer_tcp.get()
    }
    /// The HTTP client for peer requests, with the current peer TLS files.
    pub async fn http(&self) -> reqwest::Client {
        match &self.peer_tls {
            Some(clients) => clients.current().await.http.clone(),
            None => self.http.clone(),
        }
    }

    /// Peer connections use TLS.
    pub fn is_secure(&self) -> bool {
        self.auto_tls.is_some() || self.peer_tls.is_some()
    }

    pub fn channel(&self, address: &str) -> Result<Channel> {
        if self.auto_tls.is_some() {
            validate_url(address, false, true)?;
        }
        let url = crate::cluster::url(address);
        ensure!(
            !self.is_secure() || url.starts_with("https://"),
            "peer TLS cannot use a plaintext peer URL"
        );
        if let Some(clients) = &self.peer_tls {
            // Tonic's own TLS fixes the client identity, so this connector runs the handshake
            // with the current configuration. Tonic connects to the `http` URI, and the requests
            // carry the `https` origin.
            let origin: Uri = url.parse()?;
            let host = origin.host().context("peer URL has no host")?;
            let host = host.trim_matches(['[', ']']).to_owned();
            let endpoint = Endpoint::from_shared(plain_uri(&origin)?)?
                .origin(origin)
                .timeout(Duration::from_secs(10));
            let clients = clients.clone();
            let connector = tower::service_fn(move |uri: Uri| {
                let (clients, host) = (clients.clone(), host.clone());
                // One deadline covers the file check, the TCP connection, and the handshake, so
                // that a stalled check fails this dial and a later retry can check again.
                let connect = async move {
                    connect_tls(clients.current().await.grpc.clone(), uri, host).await
                };
                async move {
                    tokio::time::timeout(PEER_CONNECT_TIMEOUT, connect)
                        .await
                        .map_err(|_| {
                            std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "peer TLS connection timed out",
                            )
                        })?
                }
            });
            return Ok(endpoint.connect_with_connector_lazy(connector));
        }
        let mut endpoint = Endpoint::from_shared(url)?.timeout(Duration::from_secs(10));
        if let Some(tls) = &self.auto_tls {
            endpoint = endpoint
                .tls_config_with_verifier(tls.clone(), Arc::new(self_signed::SelfSigned::ring()))?;
        }
        Ok(endpoint.connect_lazy())
    }
}

/// The longest time for a peer TLS connection, from the file check to the end of the handshake.
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The `http` URI that the TLS connector dials for the `https` URI `origin`, with its port.
fn plain_uri(origin: &Uri) -> Result<String> {
    let host = origin.host().context("peer URL has no host")?;
    Ok(format!(
        "http://{host}:{}",
        origin.port_u16().unwrap_or(443)
    ))
}

/// Connect to `uri` and run the TLS handshake for `host` with `config`. Hyper's connector tries
/// each address family in turn, like Tonic's own connector.
async fn connect_tls(
    config: Arc<rustls::ClientConfig>,
    uri: Uri,
    host: String,
) -> std::io::Result<TokioIo<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>> {
    let server_name = rustls::pki_types::ServerName::try_from(host)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let mut http = hyper_util::client::legacy::connect::HttpConnector::new();
    http.set_nodelay(true);
    let stream = tower::ServiceExt::oneshot(http, uri)
        .await
        .map_err(std::io::Error::other)?
        .into_inner();
    let stream = tokio_rustls::TlsConnector::from(config)
        .connect(server_name, stream)
        .await?;
    // gRPC needs HTTP/2, which Tonic's own TLS also requires.
    if stream.get_ref().1.alpn_protocol() != Some(b"h2") {
        return Err(std::io::Error::other("the peer did not negotiate HTTP/2"));
    }
    Ok(TokioIo::new(stream))
}

pub async fn serve(listener: TcpListener, app: Router, tls: Option<Arc<ServerTls>>) -> Result<()> {
    serve_until(listener, app, tls, std::future::pending()).await
}

/// A per-connection HTTP service that can carry the verified client certificate user.
pub(crate) trait ConnectionService:
    tower::Service<
        hyper::Request<hyper::body::Incoming>,
        Response = hyper::Response<Self::Body>,
        Error = std::convert::Infallible,
        Future: Send + 'static,
    > + Clone
    + Send
    + 'static
{
    type Body: http_body::Body<Data = bytes::Bytes, Error: Into<Box<dyn std::error::Error + Send + Sync>>>
        + Send
        + 'static;

    fn with_user(self, user: VerifiedUser) -> Self;
}

impl ConnectionService for Router {
    type Body = axum::body::Body;

    fn with_user(self, user: VerifiedUser) -> Self {
        self.layer(Extension(user))
    }
}

pub(crate) async fn serve_until<S: ConnectionService>(
    listener: TcpListener,
    app: S,
    tls: Option<Arc<ServerTls>>,
    stop: impl std::future::Future<Output = ()>,
) -> Result<()> {
    let permits = Arc::new(tokio::sync::Semaphore::new(1024));
    let mut connections = tokio::task::JoinSet::new();
    tokio::pin!(stop);
    let result = loop {
        let incoming = tokio::select! {
            _ = &mut stop => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => continue,
            incoming = listener.accept() => incoming,
        };
        let (stream, _) = match incoming {
            Ok(incoming) => incoming,
            Err(error) => break Err(error.into()),
        };
        // Send small client and Raft replies without waiting for a delayed ACK.
        if let Err(error) = stream.set_nodelay(true) {
            break Err(error.into());
        }
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            continue;
        };
        let tls = tls.clone();
        let app = app.clone();
        connections.spawn(async move {
            let _permit = permit;
            let Some(tls) = tls else {
                let (executor, streams) = local::executor();
                let builder = connection_builder(executor);
                let connection = builder.serve_connection_with_upgrades(
                    TokioIo::new(coalesce::Coalesce::new(stream)),
                    TowerToHyperService::new(app),
                );
                let _ = local::drive(connection, streams).await;
                return;
            };
            // Each connection takes the current configuration of the TLS files.
            let accept = async {
                let acceptor = tokio_rustls::TlsAcceptor::from(tls.current().await);
                acceptor.accept(stream).await
            };
            let stream = match tokio::time::timeout(Duration::from_secs(5), accept).await {
                Ok(Ok(stream)) => stream,
                _ => return,
            };
            // Rustls verifies the certificate chain before exposing its subject.
            let user = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .and_then(|cert| x509_parser::parse_x509_certificate(cert.as_ref()).ok())
                .and_then(|(_, cert)| {
                    cert.subject()
                        .iter_common_name()
                        .next()
                        .and_then(|cn| cn.as_str().ok())
                        .map(str::to_owned)
                });
            let app = if let Some(user) = user {
                app.with_user(VerifiedUser(user))
            } else {
                app
            };
            let (executor, streams) = local::executor();
            let builder = connection_builder(executor);
            let connection = builder.serve_connection_with_upgrades(
                TokioIo::new(coalesce::Coalesce::new(stream)),
                TowerToHyperService::new(app),
            );
            let _ = local::drive(connection, streams).await;
        });
    };
    drop(listener);
    connections.shutdown().await;
    result
}

/// The HTTP/2 connection window. h2 closes a connection whose unread small DATA frames exceed a
/// budget of half this window, about 216 bytes per frame. A Watch client may pipeline thousands
/// of small requests on one stream; a stream reads them at once, but a burst can arrive before
/// it runs. With 16 MiB, the largest window that grpc-go grows to, the budget covers about
/// 38,000 small frames; hyper's 1 MiB default covered about 2,400. The window also bounds the
/// unread request bytes that one connection can hold.
const CONNECTION_WINDOW: u32 = 16 << 20;

fn connection_builder<E>(executor: E) -> hyper_util::server::conn::auto::Builder<E> {
    let mut builder = hyper_util::server::conn::auto::Builder::new(executor);
    builder
        .http2()
        .initial_connection_window_size(CONNECTION_WINDOW);
    builder
}

#[cfg(test)]
mod url_tests {
    use super::{plain_uri, validate_url};

    #[test]
    fn peer_tls_dials_the_https_port() {
        for (url, plain) in [
            ("https://peer.example", "http://peer.example:443"),
            ("https://peer.example:2380", "http://peer.example:2380"),
            ("https://[::1]", "http://[::1]:443"),
            ("https://127.0.0.1:2380", "http://127.0.0.1:2380"),
        ] {
            assert_eq!(plain_uri(&url.parse().unwrap()).unwrap(), plain);
        }
    }

    #[test]
    fn remote_urls_require_tls_and_local_urls_use_literal_loopback() {
        assert!(validate_url("127.0.0.1:2379", false, false).is_ok());
        assert!(validate_url("http://[::1]:2379", false, false).is_ok());
        assert!(validate_url("https://node.example:2379", true, true).is_ok());
        for url in [
            "http://node.example",
            "https://user:password@node.example",
            "https://node.example/path",
            "https://node.example?token=value",
        ] {
            assert!(validate_url(url, true, true).is_err());
        }
        assert!(validate_url("http://localhost:2379", false, false).is_err());
        assert!(validate_url("http://192.0.2.1:2379", false, false).is_err());
    }
}

#[cfg(test)]
mod reload_tests {
    use super::*;
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
        KeyPair, KeyUsagePurpose,
    };

    /// Write a new CA and a peer identity that it signs to `ca`, `cert`, and `key`.
    fn write_pki(ca: &Path, cert: &Path, key: &Path, name: &str) {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, format!("{name} CA"));
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca_pem = ca_params.self_signed(&ca_key).unwrap().pem();
        let issuer = Issuer::new(ca_params, ca_key);
        let leaf_key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
        leaf.distinguished_name.push(DnType::CommonName, "peer");
        leaf.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let leaf_pem = leaf.signed_by(&leaf_key, &issuer).unwrap().pem();
        for (path, data) in [
            (ca, ca_pem),
            (cert, leaf_pem),
            (key, leaf_key.serialize_pem()),
        ] {
            let next = path.with_extension("next");
            std::fs::write(&next, data).unwrap();
            std::fs::rename(next, path).unwrap();
        }
    }

    /// The peer HTTP client and a listener that requires client certificates both follow a
    /// rotation to a new CA. After it, each side trusts only the new CA.
    #[tokio::test]
    async fn peer_http_client_and_listener_follow_rotated_files() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let dir = tempfile::tempdir().unwrap();
        let [ca, cert, key] = ["ca.pem", "cert.pem", "key.pem"].map(|name| dir.path().join(name));
        write_pki(&ca, &cert, &key, "first");
        let options = Options {
            cert: Some(cert.clone()),
            key: Some(key.clone()),
            ca: Some(ca.clone()),
            client_auth: true,
            auto_tls: None,
        };
        let server = options.server().unwrap().unwrap();
        let transport = options.transport().unwrap();
        // Two listeners with the same files: the second takes fresh connections after rotation.
        let app = Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let mut urls = vec![];
        let mut tasks = vec![];
        for _ in 0..2 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("https://{}/", listener.local_addr().unwrap()));
            tasks.push(tokio::spawn(serve(
                listener,
                app.clone(),
                Some(server.clone()),
            )));
        }
        let get = |client: reqwest::Client, url: String| async move {
            client
                .get(url)
                .send()
                .await
                .map(|r| (r.status(), r.version()))
        };
        let first = transport.http().await;
        let ok = (reqwest::StatusCode::OK, reqwest::Version::HTTP_2);
        assert_eq!(get(first.clone(), urls[0].clone()).await.unwrap(), ok);

        write_pki(&ca, &cert, &key, "second");
        server.expire();
        transport.peer_tls.as_ref().unwrap().expire();
        assert_eq!(
            get(transport.http().await, urls[1].clone()).await.unwrap(),
            ok
        );
        // The client of the first files cannot open a new connection.
        assert!(get(first, urls[1].clone()).await.is_err());
        for task in tasks {
            task.abort();
        }
    }

    /// The gRPC connector refuses a TLS peer that does not select HTTP/2.
    #[tokio::test]
    async fn peer_grpc_requires_http2() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let dir = tempfile::tempdir().unwrap();
        let [ca, cert, key] = ["ca.pem", "cert.pem", "key.pem"].map(|name| dir.path().join(name));
        write_pki(&ca, &cert, &key, "alpn");
        let mut config = server_config(&cert, &key, Some(&ca)).unwrap();
        config.alpn_protocols.clear();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _stream = acceptor.accept(stream).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let clients = peer_clients(&ca, &cert, &key).unwrap();
        let uri: Uri = format!("http://{address}").parse().unwrap();
        let error = connect_tls(clients.grpc, uri, "127.0.0.1".into())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("HTTP/2"), "{error}");
        task.abort();
    }
}
