//! Unit tests for the dedicated `longshore::tcp` peer Raft transport.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use prost::Message as ProtobufMessage;
use raft::eraftpb::{Entry, Message, MessageType};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use tokio::sync::mpsc as tokio_mpsc;

use super::{Hub, PeerAdmit, TcpAck, MAX_CHUNK};
use crate::api::Refusals;
use crate::node::Event as NodeEvent;
use crate::peer::Identity;

fn test_admit(store: Option<&str>) -> (PeerAdmit, prometheus::IntCounter) {
    let refused = prometheus::IntCounter::new("refused_tcp", "Refused peer stores.").unwrap();
    let admit = PeerAdmit {
        identity: Identity {
            cluster: "tcp-test".into(),
            store: store.map(str::to_owned),
        },
        refusals: Arc::new(Refusals::new(refused.clone())),
    };
    (admit, refused)
}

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

async fn next_tcp_frame(rx: &mut tokio_mpsc::Receiver<NodeEvent>) -> (Message, usize, TcpAck) {
    loop {
        match tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            NodeEvent::PeerProcess { .. } => {}
            NodeEvent::PeerTcpFrame(msg, size, ack) => return (msg, size, ack),
            _ => panic!("unexpected node event"),
        }
    }
}

#[tokio::test]
async fn peer_tcp_transfers_small_and_chunked_frames_with_receipts() {
    let (admit, _) = test_admit(Some("store-a"));
    let (tx_a, mut rx_a) = tokio_mpsc::channel(64);
    let (tx_b, _rx_b) = tokio_mpsc::channel(64);
    let server = Hub::start("127.0.0.1:0".parse().unwrap(), admit.clone(), tx_a, None).unwrap();
    let client = Hub::start("127.0.0.1:0".parse().unwrap(), admit.clone(), tx_b, None).unwrap();

    let mut stream = client
        .connect(server.listen_addr(), None, admit.identity.clone())
        .await
        .unwrap();

    let small = Message {
        from: 1,
        to: 2,
        msg_type: MessageType::MsgHeartbeat as i32,
        ..Default::default()
    };
    let big_payload = vec![0xAB; 200 * 1024];
    let chunked = Message {
        from: 1,
        to: 2,
        msg_type: MessageType::MsgAppend as i32,
        entries: vec![Entry {
            data: big_payload.clone(),
            ..Default::default()
        }],
        ..Default::default()
    };

    stream.queue(1, small.encode_to_vec()).unwrap();
    stream.queue(2, chunked.encode_to_vec()).unwrap();
    stream.flush();

    let (msg1, _, ack1) = next_tcp_frame(&mut rx_a).await;
    assert_eq!(msg1.get_msg_type(), MessageType::MsgHeartbeat);
    ack1.accept();

    let (msg2, size2, ack2) = next_tcp_frame(&mut rx_a).await;
    assert_eq!(msg2.get_msg_type(), MessageType::MsgAppend);
    assert_eq!(msg2.entries.len(), 1);
    assert_eq!(msg2.entries[0].data, big_payload);
    assert!(size2 > MAX_CHUNK);
    ack2.accept();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), stream.next_receipt())
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), stream.next_receipt())
            .await
            .unwrap(),
        Some(2)
    );

    drop(stream);
    client.shutdown();
    server.shutdown();
}

#[tokio::test]
async fn peer_tcp_rejects_wrong_cluster_and_counts_store_refusal() {
    let (admit, refused) = test_admit(Some("store-a"));
    let (tx_a, _rx_a) = tokio_mpsc::channel(16);
    let (tx_b, _rx_b) = tokio_mpsc::channel(16);
    let server = Hub::start("127.0.0.1:0".parse().unwrap(), admit, tx_a, None).unwrap();
    let (client_admit, _) = test_admit(Some("store-b"));
    let client = Hub::start("127.0.0.1:0".parse().unwrap(), client_admit, tx_b, None).unwrap();

    let wrong_cluster = Identity {
        cluster: "other-cluster".into(),
        store: Some("store-a".into()),
    };
    assert!(client
        .connect(server.listen_addr(), None, wrong_cluster)
        .await
        .is_err());
    assert_eq!(refused.get(), 0);

    let wrong_store = Identity {
        cluster: "tcp-test".into(),
        store: Some("store-b".into()),
    };
    assert!(client
        .connect(server.listen_addr(), None, wrong_store)
        .await
        .is_err());
    assert_eq!(refused.get(), 1);

    client.shutdown();
    server.shutdown();
}

#[tokio::test]
async fn peer_tcp_mtls_and_live_cert_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let [ca, cert, key] = ["ca.pem", "cert.pem", "key.pem"].map(|name| dir.path().join(name));
    write_pki(&ca, &cert, &key, "first");

    let options = crate::tls::Options {
        cert: Some(cert.clone()),
        key: Some(key.clone()),
        ca: Some(ca.clone()),
        client_auth: true,
        auto_tls: None,
    };
    let watched_a = options.longshore_peer_tls().unwrap().unwrap();
    let watched_b = options.longshore_peer_tls().unwrap().unwrap();
    let stale_watched = options.longshore_peer_tls().unwrap().unwrap();

    let (admit, _) = test_admit(None);
    let (tx_a, mut rx_a) = tokio_mpsc::channel(16);
    let (tx_b, _rx_b) = tokio_mpsc::channel(16);
    let (tx_stale, _rx_stale) = tokio_mpsc::channel(16);
    let server = Hub::start(
        "127.0.0.1:0".parse().unwrap(),
        admit.clone(),
        tx_a,
        Some(watched_a.clone()),
    )
    .unwrap();
    let client = Hub::start(
        "127.0.0.1:0".parse().unwrap(),
        admit.clone(),
        tx_b,
        Some(watched_b.clone()),
    )
    .unwrap();
    let stale_client = Hub::start(
        "127.0.0.1:0".parse().unwrap(),
        admit.clone(),
        tx_stale,
        Some(stale_watched),
    )
    .unwrap();

    // First mTLS handshake and frame exchange succeed under the initial CA.
    let mut first = client
        .connect(
            server.listen_addr(),
            Some("127.0.0.1".into()),
            admit.identity.clone(),
        )
        .await
        .unwrap();
    first
        .queue(
            1,
            Message {
                from: 1,
                to: 2,
                msg_type: MessageType::MsgHeartbeat as i32,
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
    first.flush();
    let (_, _, ack) = next_tcp_frame(&mut rx_a).await;
    ack.accept();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), first.next_receipt())
            .await
            .unwrap(),
        Some(1)
    );
    drop(first);

    // Rotate PKI to a brand-new CA and reload both active hubs.
    write_pki(&ca, &cert, &key, "second");
    watched_a.expire();
    watched_b.expire();
    server.sync_tls().await;
    client.sync_tls().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let mut rotated = client
        .connect(
            server.listen_addr(),
            Some("127.0.0.1".into()),
            admit.identity.clone(),
        )
        .await
        .unwrap();
    rotated
        .queue(
            1,
            Message {
                from: 1,
                to: 2,
                msg_type: MessageType::MsgHeartbeat as i32,
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
    rotated.flush();
    let (_, _, ack) = next_tcp_frame(&mut rx_a).await;
    ack.accept();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), rotated.next_receipt())
            .await
            .unwrap(),
        Some(1)
    );
    drop(rotated);

    // A peer still presenting the old CA fails the rotated mTLS handshake.
    assert!(stale_client
        .connect(
            server.listen_addr(),
            Some("127.0.0.1".into()),
            admit.identity.clone(),
        )
        .await
        .is_err());

    stale_client.shutdown();
    client.shutdown();
    server.shutdown();
}

#[tokio::test]
async fn peer_tcp_auto_tls_self_signed_exchanges_frames() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = crate::tls::Options {
        cert: None,
        key: None,
        ca: None,
        client_auth: false,
        auto_tls: std::num::NonZeroU32::new(1),
    };
    options
        .prepare(
            dir.path(),
            "peer",
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        )
        .unwrap();
    let watched_a = options.longshore_peer_tls().unwrap().unwrap();
    let watched_b = options.longshore_peer_tls().unwrap().unwrap();
    let (admit, _) = test_admit(None);
    let (tx_a, mut rx_a) = tokio_mpsc::channel(16);
    let (tx_b, _rx_b) = tokio_mpsc::channel(16);
    let server = Hub::start(
        "127.0.0.1:0".parse().unwrap(),
        admit.clone(),
        tx_a,
        Some(watched_a),
    )
    .unwrap();
    let client = Hub::start(
        "127.0.0.1:0".parse().unwrap(),
        admit.clone(),
        tx_b,
        Some(watched_b),
    )
    .unwrap();

    let mut stream = client
        .connect(
            server.listen_addr(),
            Some("127.0.0.1".into()),
            admit.identity.clone(),
        )
        .await
        .unwrap();
    stream
        .queue(
            1,
            Message {
                from: 1,
                to: 2,
                msg_type: MessageType::MsgHeartbeat as i32,
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
    stream.flush();
    let (_, _, ack) = next_tcp_frame(&mut rx_a).await;
    ack.accept();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), stream.next_receipt())
            .await
            .unwrap(),
        Some(1)
    );
    drop(stream);
    client.shutdown();
    server.shutdown();
}
