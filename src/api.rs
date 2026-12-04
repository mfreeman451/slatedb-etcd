use std::collections::BTreeSet;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use crate::node::Event;
use crate::{ApiError, Request};

#[derive(Clone)]
pub struct ApiState {
    pub events: mpsc::Sender<Event>,
    /// Peer frames have their own queue, so a burst of client requests cannot drop them.
    pub(crate) peer_events: mpsc::Sender<Event>,
    /// The identity that this member sends. It admits peer traffic with the same identity.
    pub(crate) peer: crate::peer::Identity,
    pub(crate) refusals: std::sync::Arc<Refusals>,
    /// Shared mode: the objects that a received format 6 snapshot names.
    pub(crate) shared: std::sync::Arc<crate::state::shared::Source>,
    /// Shared mode: the write probes that the leader asks for before a promotion.
    pub(crate) prober: Option<std::sync::Arc<crate::node::Prober>>,
    /// A read replica answers every write probe with a refusal. See `--replica`.
    pub(crate) replica: bool,
    /// Serve the fault controls under `/debug`. Off unless a test cluster enables them.
    pub(crate) fault_controls: bool,
    /// Bound port of this member's dedicated `longshore::tcp` Raft peer listener, if active.
    pub(crate) raft_tcp_port: Option<u16>,
}

impl ApiState {
    /// Admit peer traffic that names the identity of this member. See `Identity::admits`.
    pub(crate) fn admit(
        &self,
        cluster: Option<&str>,
        store: Option<&str>,
    ) -> Result<(), &'static str> {
        match self.peer.admits(cluster, store) {
            Ok(()) => Ok(()),
            Err(crate::peer::Mismatch::Cluster) => Err("peer cluster does not match"),
            Err(crate::peer::Mismatch::Store) => {
                self.refusals.record(&self.peer, store);
                Err("peer shared store does not match")
            }
        }
    }
}

/// The shortest time between two error logs of refused peer stores.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Peer traffic that this member refused for its shared store.
pub(crate) struct Refusals {
    counter: prometheus::IntCounter,
    /// The time of the last error log. A refused peer tries again on each Raft tick.
    logged: std::sync::Mutex<Option<std::time::Instant>>,
}

impl Refusals {
    pub(crate) fn new(counter: prometheus::IntCounter) -> Self {
        Self {
            counter,
            logged: Default::default(),
        }
    }

    /// Count a refusal of `peer` store, and log an error at most once per interval.
    pub(crate) fn record(&self, local: &crate::peer::Identity, peer: Option<&str>) {
        self.counter.inc();
        let now = std::time::Instant::now();
        let mut logged = self.logged.lock().unwrap();
        if logged.is_none_or(|last| now.duration_since(last) >= REFUSAL_LOG_INTERVAL) {
            *logged = Some(now);
            tracing::error!(
                local = ?local.store,
                peer = ?peer,
                "refused a peer on another shared store: all members must use the same bucket \
                 and prefix"
            );
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = if self.error == "not leader" {
            StatusCode::CONFLICT
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        (status, Json(self)).into_response()
    }
}

pub fn router(state: ApiState) -> Router {
    let mut router = Router::new()
        .route_service(
            "/slatedb.peer.Transport/Exchange",
            crate::peer::service(state.clone()),
        )
        .route("/kv", post(propose))
        .route("/raft", post(raft_message))
        .route("/raft/tcp", get(raft_tcp_info))
        .route(crate::peer::COVERED_ROUTE, post(covered_snapshot))
        .route("/raft/view-ack", post(view_ack))
        .route(crate::node::WRITE_PROBE_ROUTE, post(write_probe))
        .route("/status", get(status))
        .route("/debug/log-stats", get(log_stats))
        .route("/checkpoint", post(checkpoint))
        .route("/debug/value", get(local_value));
    if state.fault_controls {
        router = router
            .route("/debug/partition", post(partition))
            .route("/debug/snapshot-delay", post(snapshot_delay))
            .route("/debug/apply-delay", post(apply_delay))
            .route("/debug/log-fault", post(log_fault))
            .route("/debug/log-read-fault", post(log_read_fault));
    }
    router
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(state)
}

async fn dispatch(
    state: ApiState,
    event: impl FnOnce(crate::node::Response) -> Event,
) -> Result<Json<Value>, ApiError> {
    let unavailable = || ApiError {
        error: "node unavailable or request outcome unknown".to_owned(),
        leader_id: 0,
    };
    let (tx, rx) = oneshot::channel();
    state
        .events
        .try_send(event(tx))
        .map_err(|_| unavailable())?;
    let result = tokio::time::timeout(Duration::from_secs(10), rx)
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())??;
    Ok(Json(result))
}

async fn propose(State(state): State<ApiState>, Json(request): Json<Request>) -> Response {
    if let Err(error) = request.validate() {
        return (StatusCode::BAD_REQUEST, error.to_string()).into_response();
    }
    match serde_json::to_vec(&request) {
        Ok(bytes) if bytes.len() <= 2 * 1024 * 1024 => {}
        _ => return (StatusCode::PAYLOAD_TOO_LARGE, "request exceeds 2 MiB").into_response(),
    }
    dispatch(state, |tx| Event::Propose(request, tx))
        .await
        .into_response()
}

/// Admit the peer request of `headers`. See `ApiState::admit`.
fn admit(state: &ApiState, headers: &HeaderMap) -> Result<(), &'static str> {
    let header = |name| headers.get(name).and_then(|value| value.to_str().ok());
    state.admit(header(crate::peer::CLUSTER), header(crate::peer::STORE))
}

async fn raft_tcp_info(State(state): State<ApiState>, headers: HeaderMap) -> Response {
    if let Err(refusal) = admit(&state, &headers) {
        return (StatusCode::FORBIDDEN, refusal).into_response();
    }
    match state.raft_tcp_port {
        Some(port) => Json(serde_json::json!({ "port": port })).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn raft_message(State(state): State<ApiState>, headers: HeaderMap, body: Bytes) -> Response {
    if let Err(refusal) = admit(&state, &headers) {
        return (StatusCode::FORBIDDEN, refusal).into_response();
    }
    let size = body.len();
    let Ok(message) = crate::peer::decode_message(body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    step_message(state, headers, message, size).await
}

/// Receive a view snapshot above its checkpoint row. The sender names the process of the last
/// transport frame of this member, and another process of this member refuses with 409.
async fn covered_snapshot(
    State(state): State<ApiState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(refusal) = admit(&state, &headers) {
        return (StatusCode::FORBIDDEN, refusal).into_response();
    }
    let target = crate::peer::process_of(
        headers
            .get(crate::peer::TARGET_PROCESS)
            .map(|value| value.as_bytes()),
    );
    if target != Some(crate::peer::process_id()) {
        return (StatusCode::CONFLICT, "the snapshot names another process").into_response();
    }
    let size = body.len();
    let Ok(mut message) = crate::peer::decode_message(body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if message.get_msg_type() != raft::eraftpb::MessageType::MsgSnapshot
        || !crate::state::transfer::above_row(message.get_snapshot())
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    message.context.clear();
    step_message(state, headers, message, size).await
}

async fn step_message(
    state: ApiState,
    headers: HeaderMap,
    message: raft::eraftpb::Message,
    size: usize,
) -> Response {
    // Peer frames use the peer queue, like the peer stream.
    let state = ApiState {
        events: state.peer_events.clone(),
        ..state
    };
    let process = crate::peer::process_of(
        headers
            .get(crate::peer::PROCESS)
            .map(|value| value.as_bytes()),
    );
    let member = message.from;
    if state
        .events
        .try_send(Event::PeerProcess { member, process })
        .is_err()
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if message.get_msg_type() == raft::eraftpb::MessageType::MsgSnapshot {
        // A format 6 snapshot names a shared checkpoint. Open it before Raft accepts the
        // snapshot, and keep it until the install. A failed open fails the request.
        let data = message.get_snapshot().get_data();
        match crate::state::transfer::ViewDescriptor::decode(data) {
            Ok(Some(view)) => {
                let Ok(id) = view.checkpoint() else {
                    return StatusCode::BAD_REQUEST.into_response();
                };
                if let Err(error) = state.shared.receive(id).await {
                    tracing::warn!(%error, "cannot open the snapshot checkpoint");
                    return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
                }
                return dispatch(state, |tx| Event::PeerFrame(message, size, tx))
                    .await
                    .into_response();
            }
            Ok(None) => {}
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        }
    }
    dispatch(state, |tx| Event::PeerFrame(message, size, tx))
        .await
        .into_response()
}

#[derive(Deserialize)]
struct ViewAck {
    member: u64,
    checkpoints: std::collections::HashSet<uuid::Uuid>,
    /// A manual checkpoint on the member asks the leader to publish through this index.
    publish: Option<u64>,
    /// The process of the member.
    coverage: Option<u64>,
    /// The health of the member's shared writer. The leader hands the writer after a writer
    /// fault only to a member that reports it.
    writer: Option<crate::node::WriterReport>,
}

/// Receive the checkpoints that a shared-mode member pins. The leader keeps them for a time.
async fn view_ack(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(report): Json<ViewAck>,
) -> Response {
    if let Err(refusal) = admit(&state, &headers) {
        return (StatusCode::FORBIDDEN, refusal).into_response();
    }
    let event = Event::ViewAck {
        member: report.member,
        checkpoints: report.checkpoints,
        publish: report.publish,
        coverage: report.coverage,
        writer: report.writer,
    };
    match state.peer_events.try_send(event) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// Run a write probe of the leader before it promotes this member. The member creates and
/// deletes a scratch object with the store client of its writer. A member without a prober
/// answers 404.
async fn write_probe(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(probe): Json<crate::node::WriteProbeRequest>,
) -> Response {
    if let Err(refusal) = admit(&state, &headers) {
        return (StatusCode::FORBIDDEN, refusal).into_response();
    }
    let Some(prober) = &state.prober else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if probe.member != prober.member() {
        return (StatusCode::CONFLICT, "the probe names another member").into_response();
    }
    // A read replica does not probe: it must stay a learner whatever its credentials allow.
    let error = if state.replica {
        Some(format!(
            "member {} runs as a read replica (--replica) and cannot be promoted",
            probe.member
        ))
    } else {
        prober.probe().await.err().map(|error| format!("{error:#}"))
    };
    Json(crate::node::WriteProbeReply {
        nonce: probe.nonce,
        process: crate::peer::process_id(),
        store: state.peer.store.clone(),
        error,
    })
    .into_response()
}

async fn status(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    dispatch(state, Event::Status).await
}

async fn log_stats(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    dispatch(state, Event::LogStats).await
}

async fn checkpoint(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    dispatch(state, Event::Checkpoint).await
}

#[derive(Deserialize)]
struct KeyQuery {
    key: String,
}

async fn local_value(
    State(state): State<ApiState>,
    Query(query): Query<KeyQuery>,
) -> Result<Json<Value>, ApiError> {
    dispatch(state, |tx| Event::LocalValue(query.key, tx)).await
}

#[derive(Deserialize)]
struct Partition {
    blocked: BTreeSet<u64>,
}

async fn partition(
    State(state): State<ApiState>,
    Json(partition): Json<Partition>,
) -> Result<Json<Value>, ApiError> {
    dispatch(state, |tx| Event::BlockPeers(partition.blocked, tx)).await
}

#[derive(Deserialize)]
struct SnapshotDelay {
    delay_ms: u64,
}

async fn snapshot_delay(
    State(state): State<ApiState>,
    Json(delay): Json<SnapshotDelay>,
) -> Result<Json<Value>, ApiError> {
    dispatch(state, |tx| Event::SnapshotDelay(delay.delay_ms, tx)).await
}

async fn apply_delay(
    State(state): State<ApiState>,
    Json(delay): Json<SnapshotDelay>,
) -> Result<Json<Value>, ApiError> {
    dispatch(state, |tx| Event::ApplyDelay(delay.delay_ms, tx)).await
}

#[derive(Deserialize)]
struct LogFault {
    #[serde(default)]
    delay_ms: u64,
    #[serde(default)]
    fail: bool,
}

async fn log_fault(
    State(state): State<ApiState>,
    Json(fault): Json<LogFault>,
) -> Result<Json<Value>, ApiError> {
    dispatch(state, |tx| Event::LogFault(fault.delay_ms, fault.fail, tx)).await
}

async fn log_read_fault(
    State(state): State<ApiState>,
    Json(fault): Json<LogFault>,
) -> impl IntoResponse {
    dispatch(state, |tx| {
        Event::LogReadFault(fault.delay_ms, fault.fail, tx)
    })
    .await
}
