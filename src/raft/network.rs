//! Raft network implementation over TLS

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use futures_util::{Stream, StreamExt};
use openraft::base::{BoxFuture, BoxStream};
use openraft::entry::RaftEntry;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::AppendResult;
use openraft::OptionalSend;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsConnector;

use crate::raft::metrics::RaftMetrics;
use crate::raft::types::{
    AppendEntriesRequest, AppendEntriesResponse, LogId, Node, NodeId, Snapshot, SnapshotData,
    SnapshotMeta, SnapshotResponse, TypeConfig, Vote, VoteRequest, VoteResponse,
};
use crate::raft::types::{Command, CommandResponse};
use crate::tls::RaftTlsConfig;

/// What a snapshot sent to another node begins with. The contents follow on
/// the same connection as a series of frames, each a length and that many
/// bytes holding a batch of entries in key order, ended by a length of zero;
/// then the receiver answers.
#[derive(Serialize, Deserialize)]
struct SnapshotHeader {
    vote: Vote,
    meta: SnapshotMeta,
}

/// About how much of a snapshot travels in one frame.
const SNAPSHOT_CHUNK_BYTES: usize = 1024 * 1024;

/// The largest frame of a snapshot that is accepted: one entry of the
/// largest size storage holds, and room for the rest of a chunk.
const SNAPSHOT_FRAME_LIMIT: usize = crate::storage::lsm::block::MAX_VALUE_SIZE
    + crate::storage::lsm::block::MAX_KEY_SIZE
    + 2 * SNAPSHOT_CHUNK_BYTES;

/// How long a snapshot transfer may make no progress before it is given up.
const SNAPSHOT_STALL: Duration = Duration::from_secs(60);

/// Maximum serialized payload bytes grouped into one normal AppendEntries batch.
/// A single transaction larger than this still travels intact as one atomic batch.
pub(crate) const MAX_REPL_BATCH_BYTES: usize = 2 * 1024 * 1024;

/// Maximum aggregate in-flight replication bytes pipelined to a single peer.
const MAX_REPL_INFLIGHT_BYTES: usize = 16 * 1024 * 1024;

/// Maximum number of pipelined AppendEntries requests queued per peer stream.
const MAX_REPL_INFLIGHT_REQUESTS: usize = 64;

/// Chunk size for progress-checked socket writes so large transfers detect
/// stalled peers without imposing a fixed wall-clock ceiling on total size.
const WRITE_CHUNK_BYTES: usize = 64 * 1024;

/// Maximum reply payload size accepted from a peer on a control/append reply.
const MAX_RPC_REPLY_BYTES: usize = 4 * 1024 * 1024;

/// Lower and upper bounds on adaptive reply deadlines for data AppendEntries.
const DATA_REPLY_MIN_TIMEOUT: Duration = Duration::from_secs(2);
const DATA_REPLY_MAX_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_CHUNK_MIN_STALL: Duration = Duration::from_secs(2);

/// Conservative throughput floor (1 MiB/s) used when sizing reply budgets for
/// large batches so slow disks or WAN links do not suffer spurious timeouts.
const MIN_THROUGHPUT_BYTES_PER_SEC: f64 = 1024.0 * 1024.0;

/// Adaptive per-peer round-trip time and throughput estimator (RFC 6298
/// Jacobson/Karels SRTT + 4*RTTVAR, combined with a byte-transfer budget).
#[derive(Debug, Clone)]
struct PeerRto {
    srtt_us: Option<f64>,
    rttvar_us: f64,
    rate_bytes_per_sec: f64,
}

impl Default for PeerRto {
    fn default() -> Self {
        Self {
            srtt_us: None,
            rttvar_us: 0.0,
            rate_bytes_per_sec: 8.0 * 1024.0 * 1024.0,
        }
    }
}

impl PeerRto {
    fn observe(&mut self, payload_bytes: usize, elapsed: Duration) {
        let rtt_us = elapsed.as_secs_f64() * 1_000_000.0;
        match self.srtt_us {
            None => {
                self.srtt_us = Some(rtt_us);
                self.rttvar_us = rtt_us / 2.0;
            }
            Some(srtt) => {
                let err = (srtt - rtt_us).abs();
                self.rttvar_us = 0.75 * self.rttvar_us + 0.25 * err;
                self.srtt_us = Some(0.875 * srtt + 0.125 * rtt_us);
            }
        }
        if payload_bytes >= 64 * 1024 {
            let secs = elapsed.as_secs_f64().max(1e-6);
            let sample_rate = payload_bytes as f64 / secs;
            self.rate_bytes_per_sec = 0.75 * self.rate_bytes_per_sec + 0.25 * sample_rate;
        }
    }

    fn reply_deadline(&self, frame_bytes: usize, soft_ttl: Duration) -> Duration {
        let rto_secs = match self.srtt_us {
            Some(srtt) => (srtt + 4.0 * self.rttvar_us) / 1_000_000.0,
            None => (soft_ttl.as_secs_f64() * 4.0).max(0.2),
        };
        let conservative_rate = (self.rate_bytes_per_sec * 0.25).max(MIN_THROUGHPUT_BYTES_PER_SEC);
        let transfer_secs = frame_bytes as f64 / conservative_rate;
        let min_floor = (soft_ttl * 8).clamp(DATA_REPLY_MIN_TIMEOUT, DATA_REPLY_MAX_TIMEOUT);
        Duration::from_secs_f64(rto_secs + transfer_secs).clamp(min_floor, DATA_REPLY_MAX_TIMEOUT)
    }

    fn write_chunk_stall(&self, soft_ttl: Duration) -> Duration {
        let rto = match self.srtt_us {
            Some(srtt) => Duration::from_secs_f64((srtt + 4.0 * self.rttvar_us) / 1_000_000.0),
            None => Duration::ZERO,
        };
        (soft_ttl * 4)
            .max(rto)
            .clamp(WRITE_CHUNK_MIN_STALL, DATA_REPLY_MAX_TIMEOUT)
    }
}

/// Split a multi-entry `AppendEntriesRequest` into byte-bounded sub-requests
/// while preserving `vote`, `leader_commit`, and log order. A single entry
/// larger than `max_batch_bytes` is never split so transaction atomicity holds.
fn split_append_request(
    req: AppendEntriesRequest,
    max_batch_bytes: usize,
) -> Vec<AppendEntriesRequest> {
    if req.entries.len() <= 1 {
        return vec![req];
    }
    let mut batches = Vec::new();
    let mut current = Vec::new();
    let mut current_bytes: usize = 0;
    let mut prev_log_id = req.prev_log_id;
    let vote = req.vote;
    let leader_commit = req.leader_commit;

    for entry in req.entries {
        let entry_bytes = bincode::serialized_size(&entry)
            .map(|n| n as usize)
            .unwrap_or(max_batch_bytes);
        if !current.is_empty() && current_bytes.saturating_add(entry_bytes) > max_batch_bytes {
            let next_prev = current.last().map(RaftEntry::log_id);
            batches.push(AppendEntriesRequest {
                vote,
                prev_log_id,
                entries: std::mem::take(&mut current),
                leader_commit,
            });
            prev_log_id = next_prev;
            current_bytes = 0;
        }
        current_bytes = current_bytes.saturating_add(entry_bytes);
        current.push(entry);
    }
    if !current.is_empty() {
        batches.push(AppendEntriesRequest {
            vote,
            prev_log_id,
            entries: current,
            leader_commit,
        });
    }
    batches
}

fn encode_rpc_frame<Req: Serialize>(
    msg_type: MessageType,
    target: NodeId,
    request: &Req,
) -> Result<BytesMut, String> {
    let body = bincode::serialize(request).map_err(|e| e.to_string())?;
    let len = u32::try_from(body.len()).map_err(|_| "request larger than 4 GiB".to_string())?;
    let mut buf = BytesMut::with_capacity(13 + body.len());
    buf.put_u8(msg_type as u8);
    buf.put_u64(target);
    buf.put_u32(len);
    buf.put_slice(&body);
    Ok(buf)
}

/// Write a framed request in bounded chunks with a per-chunk progress deadline
/// so actively flowing large batches never time out while stalled peers fail.
async fn write_frame_chunked<W: AsyncWrite + Unpin>(
    writer: &mut W,
    buf: &[u8],
    chunk_stall: Duration,
) -> Result<(), String> {
    let mut offset = 0;
    while offset < buf.len() {
        let end = (offset + WRITE_CHUNK_BYTES).min(buf.len());
        tokio::time::timeout(chunk_stall, writer.write_all(&buf[offset..end]))
            .await
            .map_err(|_| format!("stalled while writing request after {offset} bytes"))?
            .map_err(|e| e.to_string())?;
        offset = end;
    }
    tokio::time::timeout(chunk_stall, writer.flush())
        .await
        .map_err(|_| "stalled while flushing request".to_string())?
        .map_err(|e| e.to_string())
}

struct OwnedByteGauge {
    metrics: Option<Arc<RaftMetrics>>,
    bytes: u64,
}

impl OwnedByteGauge {
    fn new(metrics: Option<Arc<RaftMetrics>>, bytes: u64) -> Self {
        if let Some(ref m) = metrics {
            m.repl_rpcs.fetch_add(1, Ordering::Relaxed);
            m.repl_bytes.fetch_add(bytes, Ordering::Relaxed);
            m.repl_inflight_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        Self { metrics, bytes }
    }
}

impl Drop for OwnedByteGauge {
    fn drop(&mut self) {
        if let Some(ref m) = self.metrics {
            m.repl_inflight_bytes
                .fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

struct InflightMeta {
    prev_log_id: Option<LogId>,
    last_log_id: Option<LogId>,
    frame_bytes: usize,
    sent_at: Instant,
    _permit: OwnedSemaphorePermit,
    _gauge: OwnedByteGauge,
}

struct AbortOnDrop<T> {
    handle: Option<tokio::task::JoinHandle<T>>,
}

impl<T> AbortOnDrop<T> {
    fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    fn take(&mut self) -> Option<tokio::task::JoinHandle<T>> {
        self.handle.take()
    }

    fn abort(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

/// Describe a failed RPC: what was being done, to whom, and why it failed.
fn describe(
    target: NodeId,
    addr: Option<&str>,
    operation: &str,
    err: impl std::fmt::Display,
) -> String {
    let addr = addr.unwrap_or("unknown");
    format!("Raft RPC {operation} to node {target} ({addr}): {err}")
}

/// Message types for Raft RPC
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum MessageType {
    Vote = 1,
    VoteResponse = 2,
    AppendEntries = 3,
    AppendEntriesResponse = 4,
    Snapshot = 5,
    SnapshotResponse = 6,
    Join = 7,
    Removed = 8,
    Members = 9,
    SnapshotStream = 10,
    TransferLeader = 11,
    UpdateAddress = 12,
}

/// The least time a request to take over as leader is given to be answered.
const TRANSFER_LEADER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// What a node says when asked who is in the cluster.
#[derive(Debug, Serialize, Deserialize)]
pub struct MembersReply {
    /// The node answering.
    pub node_id: NodeId,
    /// Who it believes leads.
    pub leader: Option<NodeId>,
    /// The nodes of the membership it has.
    pub members: Vec<NodeId>,
}

/// Whether `addr` (`host:port`) names no particular host: the "any address"
/// a server binds to, or nothing at all.
pub fn is_unspecified(addr: &str) -> bool {
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host.is_empty()
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_unspecified())
}

/// Ask the node at `addr` who is in the cluster.
pub async fn ask_members(tls_config: &RaftTlsConfig, addr: &str) -> Result<MembersReply, String> {
    let connection = RaftNetworkConnection::ephemeral(0, addr, tls_config);
    connection
        .send_request(MessageType::Members, &(), std::time::Duration::from_secs(5))
        .await
}

/// Whether the node `id` has been taken out of its cluster: some node among
/// `peers` that is itself the leader has a membership without it. Only the
/// leader's word counts: it is the one that knows the current membership.
pub async fn removed_from_cluster(
    tls_config: &RaftTlsConfig,
    id: NodeId,
    peers: &[String],
) -> bool {
    for peer in peers {
        if let Ok(reply) = ask_members(tls_config, peer).await {
            if reply.leader == Some(reply.node_id) && !reply.members.contains(&id) {
                return true;
            }
        }
    }
    false
}

/// Reply status byte on the Raft RPC wire.
pub(crate) const RPC_STATUS_ERR: u8 = 0;
pub(crate) const RPC_STATUS_OK: u8 = 1;

/// Tell the node `id` at `addr` that it has been taken out of the cluster. The
/// leader stops sending to a node once it is out, so without this the node
/// would never hear of it. Tried a few times; a node that cannot be reached
/// is down, and has nothing to stop.
pub async fn notify_removed(tls_config: &RaftTlsConfig, id: NodeId, addr: &str) {
    let connection = RaftNetworkConnection::ephemeral(id, addr, tls_config);
    for _ in 0..5 {
        let sent: Result<bool, String> = connection
            .send_request(MessageType::Removed, &(), std::time::Duration::from_secs(5))
            .await;
        if sent.is_ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// A node asking to be admitted to the cluster.
#[derive(Serialize, Deserialize)]
struct JoinRequest {
    /// Where the other nodes can reach its Raft port.
    addr: String,
    /// A number the asking process made up when it started. A node asks
    /// again if the answer was lost, with the same number; a node that
    /// lost its data and starts over asks with a new one.
    instance: u64,
}

/// What a member answers to a node asking to join.
#[derive(Debug, Serialize, Deserialize)]
pub enum JoinReply {
    /// Admitted, under this node ID. The data follows through Raft.
    Joined {
        node_id: NodeId,
    },
    /// Ask the leader instead (at this address, if known).
    NotLeader {
        leader: Option<String>,
    },
    /// Will not be done, however often it is asked.
    Refused(String),
    Failed(String),
}

/// Ask the member at `member` to admit a node whose Raft port is at
/// `own_addr`.
pub async fn request_join(
    tls_config: &RaftTlsConfig,
    member: &str,
    own_addr: &str,
    instance: u64,
) -> Result<JoinReply, String> {
    let connection = RaftNetworkConnection::ephemeral(0, member, tls_config);
    connection
        .send_request(
            MessageType::Join,
            &JoinRequest {
                addr: own_addr.to_string(),
                instance,
            },
            std::time::Duration::from_secs(30),
        )
        .await
}

/// A cluster member asking the leader to update its recorded Raft address.
#[derive(Serialize, Deserialize)]
struct UpdateAddressRequest {
    node_id: NodeId,
    addr: String,
}

/// What a member answers to a node asking to update its advertised address.
#[derive(Debug, Serialize, Deserialize)]
pub enum UpdateAddressReply {
    /// Recorded in the cluster membership (or already set to this address).
    Updated,
    /// Ask the leader instead (at this address, if known).
    NotLeader { leader: Option<String> },
    /// Will not be done (unspecified address, unknown member, or address conflict).
    Refused(String),
    /// Transient failure; caller may retry.
    Failed(String),
}

/// Ask the member at `member` to update `node_id`'s advertised Raft address to `new_addr`.
pub async fn request_update_address(
    tls_config: &RaftTlsConfig,
    member: &str,
    node_id: NodeId,
    new_addr: &str,
) -> Result<UpdateAddressReply, String> {
    let connection = RaftNetworkConnection::ephemeral(0, member, tls_config);
    connection
        .send_request(
            MessageType::UpdateAddress,
            &UpdateAddressRequest {
                node_id,
                addr: new_addr.to_string(),
            },
            std::time::Duration::from_secs(30),
        )
        .await
}

impl TryFrom<u8> for MessageType {
    type Error = ();
    fn try_from(v: u8) -> Result<Self, ()> {
        match v {
            1 => Ok(Self::Vote),
            2 => Ok(Self::VoteResponse),
            3 => Ok(Self::AppendEntries),
            4 => Ok(Self::AppendEntriesResponse),
            5 => Ok(Self::Snapshot),
            6 => Ok(Self::SnapshotResponse),
            7 => Ok(Self::Join),
            8 => Ok(Self::Removed),
            9 => Ok(Self::Members),
            10 => Ok(Self::SnapshotStream),
            11 => Ok(Self::TransferLeader),
            12 => Ok(Self::UpdateAddress),
            _ => Err(()),
        }
    }
}

/// Network factory for creating Raft connections
#[derive(Clone)]
pub struct RaftNetworkFactoryImpl {
    tls_config: RaftTlsConfig,
    nodes: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    /// Live `NodeId -> host:port` addresses synced from Raft's effective
    /// membership so already-running replication and heartbeat streams pick up
    /// address changes (`ChangeMembers::SetNodes`) without rebuilding streams.
    live_addrs: Arc<RwLock<HashMap<NodeId, String>>>,
    metrics: Arc<RaftMetrics>,
}

impl RaftNetworkFactoryImpl {
    pub fn new(tls_config: RaftTlsConfig) -> Self {
        Self::with_metrics(tls_config, Arc::new(RaftMetrics::default()))
    }

    pub fn with_metrics(tls_config: RaftTlsConfig, metrics: Arc<RaftMetrics>) -> Self {
        Self {
            tls_config,
            nodes: Arc::new(RwLock::new(HashMap::new())),
            live_addrs: Arc::new(RwLock::new(HashMap::new())),
            metrics,
        }
    }

    pub fn add_node(&self, id: NodeId, addr: SocketAddr) {
        self.nodes.write().insert(id, addr);
    }

    pub fn remove_node(&self, id: NodeId) {
        self.nodes.write().remove(&id);
        self.live_addrs.write().remove(&id);
    }

    /// Update a single node's live advertised address immediately.
    pub fn set_node_addr(&self, id: NodeId, addr: String) {
        if !addr.is_empty() {
            self.live_addrs.write().insert(id, addr);
        }
    }

    /// Replace the live address table from the current Raft membership.
    pub fn sync_membership_addrs(&self, addrs: impl IntoIterator<Item = (NodeId, String)>) {
        let mut guard = self.live_addrs.write();
        guard.clear();
        for (id, addr) in addrs {
            if !addr.is_empty() {
                guard.insert(id, addr);
            }
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for RaftNetworkFactoryImpl {
    type Network = RaftNetworkConnection;

    async fn new_client(&mut self, target: NodeId, node: &Node) -> Self::Network {
        // A node's address is part of the membership every node replicates,
        // so that is where it is looked for. (Addresses given by hand, with
        // `add_node`, serve members recorded without one.)
        let addr = if node.addr.is_empty() {
            self.nodes.read().get(&target).map(SocketAddr::to_string)
        } else {
            Some(node.addr.clone())
        };
        RaftNetworkConnection {
            target,
            addr,
            live_addrs: Some(self.live_addrs.clone()),
            tls_config: self.tls_config.clone(),
            stream: tokio::sync::Mutex::new(None),
            rto: Arc::new(Mutex::new(PeerRto::default())),
            metrics: Some(self.metrics.clone()),
        }
    }
}

type PeerStream = tokio_rustls::client::TlsStream<TcpStream>;

/// A single network connection to a Raft peer
pub struct RaftNetworkConnection {
    target: NodeId,
    /// Fallback `host:port` recorded when this connection handle was created.
    addr: Option<String>,
    /// Shared live `NodeId -> host:port` map updated from Raft membership.
    live_addrs: Option<Arc<RwLock<HashMap<NodeId, String>>>>,
    /// The connection to the peer and the address it was dialed at, kept
    /// between requests. Dropped immediately if the peer's address changes, or
    /// if a request fails / is abandoned half way.
    stream: tokio::sync::Mutex<Option<(String, PeerStream)>>,
    tls_config: RaftTlsConfig,
    /// Adaptive per-peer RTT/throughput estimator for data replication deadlines.
    rto: Arc<Mutex<PeerRto>>,
    metrics: Option<Arc<RaftMetrics>>,
}

impl RaftNetworkConnection {
    fn ephemeral(target: NodeId, addr: &str, tls_config: &RaftTlsConfig) -> Self {
        Self {
            target,
            addr: Some(addr.to_string()),
            live_addrs: None,
            stream: tokio::sync::Mutex::new(None),
            tls_config: tls_config.clone(),
            rto: Arc::new(Mutex::new(PeerRto::default())),
            metrics: None,
        }
    }

    /// Resolve the peer's current address, preferring the live Raft membership
    /// table over the initial fallback captured at `new_client()` time.
    fn resolve_addr(&self) -> Option<String> {
        if let Some(ref live) = self.live_addrs {
            if let Some(addr) = live.read().get(&self.target) {
                return Some(addr.clone());
            }
        }
        self.addr.clone()
    }
    /// Open a connection to the peer.
    async fn connect(&self, addr: &str) -> Result<PeerStream, String> {
        let stream = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
        // Each request is waited for: send it at once.
        stream.set_nodelay(true).map_err(|e| e.to_string())?;
        let connector = TlsConnector::from(self.tls_config.client_config());
        // Cluster certificates are issued for this name, whatever the address.
        let server_name =
            rustls::pki_types::ServerName::try_from("localhost").map_err(|e| e.to_string())?;
        connector
            .connect(server_name, stream)
            .await
            .map_err(|e| e.to_string())
    }

    /// Read one framed reply: `[responder_id: u64][status: u8][len: u32][body]`.
    async fn read_reply<R: AsyncRead + Unpin>(
        stream: &mut R,
    ) -> std::io::Result<(NodeId, u8, Vec<u8>)> {
        let responder_id = stream.read_u64().await?;
        let status = stream.read_u8().await?;
        let len = stream.read_u32().await? as usize;
        if len > MAX_RPC_REPLY_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("RPC reply length {len} exceeds limit {MAX_RPC_REPLY_BYTES}"),
            ));
        }
        let mut response = vec![0u8; len];
        stream.read_exact(&mut response).await?;
        Ok((responder_id, status, response))
    }

    /// Send one framed request and read the framed reply.
    async fn round_trip(
        stream: &mut PeerStream,
        request: &[u8],
    ) -> std::io::Result<(NodeId, u8, Vec<u8>)> {
        stream.write_all(request).await?;
        stream.flush().await?;
        Self::read_reply(stream).await
    }

    /// Verify that the peer's reply came from `self.target` (when nonzero)
    /// and succeeded (`RPC_STATUS_OK`).
    fn verify_reply(
        &self,
        responder_id: NodeId,
        status: u8,
        body: &[u8],
        fail: impl Fn(&dyn std::fmt::Display) -> String,
    ) -> Result<(), String> {
        if self.target != 0 && responder_id != self.target {
            return Err(fail(&format!(
                "wrong node answered: expected node {}, got node {responder_id}",
                self.target
            )));
        }
        if status != RPC_STATUS_OK {
            let msg = String::from_utf8_lossy(body);
            return Err(fail(&msg));
        }
        Ok(())
    }

    /// Send one request and read its reply, giving up after `limit`. A peer
    /// that has stopped answering must not hold up replication to it for
    /// ever: openraft leaves the time limit to the transport.
    async fn send_request<Req, Resp>(
        &self,
        msg_type: MessageType,
        request: &Req,
        limit: std::time::Duration,
    ) -> Result<Resp, String>
    where
        Req: serde::Serialize,
        Resp: serde::de::DeserializeOwned,
    {
        match tokio::time::timeout(limit, self.exchange(msg_type, request)).await {
            Ok(result) => result,
            Err(_) => Err(describe(
                self.target,
                self.addr.as_deref(),
                &format!("{msg_type:?}"),
                format_args!("no reply within {limit:?}"),
            )),
        }
    }

    /// Send one request and read its reply. Any failure is reported as text.
    async fn exchange<Req, Resp>(
        &self,
        msg_type: MessageType,
        request: &Req,
    ) -> Result<Resp, String>
    where
        Req: serde::Serialize,
        Resp: serde::de::DeserializeOwned,
    {
        let operation = format!("{:?}", msg_type);
        let resolved_addr = self.resolve_addr();
        let fail = |err: &dyn std::fmt::Display| {
            describe(self.target, resolved_addr.as_deref(), &operation, err)
        };
        let addr = resolved_addr
            .as_deref()
            .ok_or_else(|| fail(&"address not configured"))?;

        // Use the connection kept from the last request, or make one. A kept
        // connection may have been closed by the peer meanwhile (it
        // restarted, say); then the request is made once more on a new one.
        let body = bincode::serialize(request).map_err(|e| fail(&e))?;
        let len = u32::try_from(body.len()).map_err(|_| fail(&"request larger than 4 GiB"))?;
        // Request frame: [msg_type: u8][expected_target: u64][len: u32][body]
        let mut buf = BytesMut::with_capacity(13 + body.len());
        buf.put_u8(msg_type as u8);
        buf.put_u64(self.target);
        buf.put_u32(len);
        buf.put_slice(&body);

        let kept = self
            .stream
            .lock()
            .await
            .take()
            .filter(|(connected_addr, _)| connected_addr == addr)
            .map(|(_, s)| s);
        let reused = kept.is_some();
        let mut tls_stream = match kept {
            Some(stream) => stream,
            None => self.connect(addr).await.map_err(|e| fail(&e))?,
        };
        let (responder_id, status, resp_buf) = match Self::round_trip(&mut tls_stream, &buf).await {
            Ok(resp) => resp,
            Err(_) if reused => {
                tls_stream = self.connect(addr).await.map_err(|e| fail(&e))?;
                Self::round_trip(&mut tls_stream, &buf)
                    .await
                    .map_err(|e| fail(&e))?
            }
            Err(e) => return Err(fail(&e)),
        };
        self.verify_reply(responder_id, status, &resp_buf, fail)?;
        *self.stream.lock().await = Some((addr.to_string(), tls_stream));
        bincode::deserialize(&resp_buf).map_err(|e| fail(&e))
    }
}

fn unreachable(message: String) -> Unreachable<TypeConfig> {
    Unreachable::<TypeConfig>::from_string(message)
}

impl RaftNetworkV2<TypeConfig> for RaftNetworkConnection {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // The reply on the wire says only success, conflict or a higher vote;
        // the log positions it refers to are the ones we sent.
        let prev_log_id = req.prev_log_id;
        let last_log_id = req.last_log_id();
        let response: AppendEntriesResponse = if req.entries.is_empty() {
            self.send_request(MessageType::AppendEntries, &req, option.soft_ttl())
                .await
                .map_err(|e| RPCError::Unreachable(unreachable(e)))?
        } else {
            self.send_data_append(&req, option.soft_ttl())
                .await
                .map_err(|e| RPCError::Unreachable(unreachable(e)))?
        };
        Ok(response.into_append_result(prev_log_id, last_log_id))
    }

    fn stream_append<'s, S>(
        &'s mut self,
        mut input: S,
        option: RPCOption,
    ) -> BoxFuture<
        's,
        Result<
            BoxStream<'s, Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>>,
            RPCError<TypeConfig>,
        >,
    >
    where
        S: Stream<Item = AppendEntriesRequest> + OptionalSend + Unpin + 'static,
    {
        Box::pin(async move {
            let Some(first_req) = input.next().await else {
                let empty: BoxStream<'s, _> = Box::pin(futures_util::stream::empty());
                return Ok(empty);
            };

            // Fast path for heartbeats and empty commit-index probes: run on
            // the tight heartbeat deadline with no background writer task.
            if first_req.entries.is_empty() {
                let strm = futures_util::stream::unfold(
                    (Some(first_req), input, self, option, false),
                    |(first, mut input, conn, option, stopped)| async move {
                        if stopped {
                            return None;
                        }
                        let req = match first {
                            Some(req) => req,
                            None => input.next().await?,
                        };
                        let prev = req.prev_log_id;
                        let last = req.last_log_id();
                        let res = conn.append_entries(req, option.clone()).await;
                        let done = !matches!(&res, Ok(Ok(matching)) if *matching == last);
                        let _ = prev;
                        Some((res, (None, input, conn, option, done)))
                    },
                );
                return Ok(Box::pin(strm) as BoxStream<'s, _>);
            }

            // Data replication path: split large multi-entry batches by bytes
            // and pipeline frames over a full-duplex TLS stream with adaptive
            // progress-aware deadlines and per-peer in-flight byte backpressure.
            self.stream_data_append(first_req, input, option).await
        })
    }

    async fn vote(
        &mut self,
        req: VoteRequest,
        option: RPCOption,
    ) -> Result<VoteResponse, RPCError<TypeConfig>> {
        self.send_request(MessageType::Vote, &req, option.soft_ttl())
            .await
            .map_err(|e| RPCError::Unreachable(unreachable(e)))
    }

    async fn transfer_leader(
        &mut self,
        req: openraft::raft::TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<openraft::raft::TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        // Sent once, by a leader that lets go as it sends: a request that
        // is lost to a slow round trip leaves the choice of the next leader
        // to chance. It is given more time than a heartbeat.
        let limit = option.soft_ttl().max(TRANSFER_LEADER_TIMEOUT);
        self.send_request(MessageType::TransferLeader, &req, limit)
            .await
            .map_err(|e| RPCError::Unreachable(unreachable(e)))
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse, StreamingError<TypeConfig>> {
        let SnapshotData::Stored(view) = snapshot.snapshot else {
            return Err(StreamingError::Unreachable(unreachable(
                "this node holds no snapshot contents to send".to_string(),
            )));
        };
        let header = SnapshotHeader {
            vote,
            meta: snapshot.meta,
        };
        // Stop as soon as openraft no longer wants this snapshot sent. The
        // whole transfer may take as long as it takes; only standing still
        // is an error.
        let _ = option;
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            result = self.send_snapshot(&header, view) => {
                result.map_err(|e| StreamingError::Unreachable(unreachable(e)))
            }
        }
    }
}

impl RaftNetworkConnection {
    /// Open a connection to the peer, enforcing `limit` across TCP connect and
    /// TLS handshake so blackholed or stalled peers fail promptly.
    async fn connect_timeout(
        &self,
        addr: &str,
        limit: Duration,
    ) -> Result<PeerStream, (String, bool)> {
        match tokio::time::timeout(limit, self.connect(addr)).await {
            Ok(Ok(stream)) => Ok(stream),
            Ok(Err(e)) => Err((e, false)),
            Err(_) => Err((format!("connect timed out after {limit:?}"), true)),
        }
    }

    /// Send a single data `AppendEntries` request using chunked progress-aware
    /// writes and an adaptive RFC 6298 reply deadline.
    async fn send_data_append(
        &self,
        req: &AppendEntriesRequest,
        soft_ttl: Duration,
    ) -> Result<AppendEntriesResponse, String> {
        let resolved_addr = self.resolve_addr();
        let fail = |err: &dyn std::fmt::Display| {
            describe(self.target, resolved_addr.as_deref(), "AppendEntries", err)
        };
        let addr = resolved_addr
            .as_deref()
            .ok_or_else(|| fail(&"address not configured"))?;
        let frame =
            encode_rpc_frame(MessageType::AppendEntries, self.target, req).map_err(|e| fail(&e))?;
        let frame_bytes = frame.len();
        let _gauge = OwnedByteGauge::new(self.metrics.clone(), frame_bytes as u64);

        let chunk_stall = self.rto.lock().write_chunk_stall(soft_ttl);
        let reply_limit = self.rto.lock().reply_deadline(frame_bytes, soft_ttl);
        let started = Instant::now();

        let kept = self
            .stream
            .lock()
            .await
            .take()
            .filter(|(connected_addr, _)| connected_addr == addr)
            .map(|(_, s)| s);
        let reused = kept.is_some();
        let mut tls_stream = match kept {
            Some(stream) => stream,
            None => match self.connect_timeout(addr, chunk_stall).await {
                Ok(stream) => stream,
                Err((e, timed_out)) => {
                    if let Some(ref m) = self.metrics {
                        m.repl_retries.fetch_add(1, Ordering::Relaxed);
                        if timed_out {
                            m.repl_timeouts.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    return Err(fail(&e));
                }
            },
        };

        let (responder_id, status, resp_buf) =
            match Self::data_round_trip(&mut tls_stream, &frame, chunk_stall, reply_limit).await {
                Ok(resp) => resp,
                Err((_, false)) if reused => {
                    if let Some(ref m) = self.metrics {
                        m.repl_retries.fetch_add(1, Ordering::Relaxed);
                    }
                    tls_stream = match self.connect_timeout(addr, chunk_stall).await {
                        Ok(stream) => stream,
                        Err((e, timed_out)) => {
                            if let Some(ref m) = self.metrics {
                                if timed_out {
                                    m.repl_timeouts.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            return Err(fail(&e));
                        }
                    };
                    match Self::data_round_trip(&mut tls_stream, &frame, chunk_stall, reply_limit)
                        .await
                    {
                        Ok(resp) => resp,
                        Err((e, timed_out)) => {
                            if let Some(ref m) = self.metrics {
                                m.repl_retries.fetch_add(1, Ordering::Relaxed);
                                if timed_out {
                                    m.repl_timeouts.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            return Err(fail(&e));
                        }
                    }
                }
                Err((e, timed_out)) => {
                    if let Some(ref m) = self.metrics {
                        m.repl_retries.fetch_add(1, Ordering::Relaxed);
                        if timed_out {
                            m.repl_timeouts.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    return Err(fail(&e));
                }
            };

        let elapsed = started.elapsed();
        self.rto.lock().observe(frame_bytes, elapsed);
        if let Some(ref m) = self.metrics {
            m.repl_rtt.record(elapsed);
        }
        self.verify_reply(responder_id, status, &resp_buf, fail)?;
        *self.stream.lock().await = Some((addr.to_string(), tls_stream));
        bincode::deserialize(&resp_buf).map_err(|e| fail(&e))
    }

    async fn data_round_trip(
        stream: &mut PeerStream,
        frame: &[u8],
        chunk_stall: Duration,
        reply_limit: Duration,
    ) -> Result<(NodeId, u8, Vec<u8>), (String, bool)> {
        write_frame_chunked(stream, frame, chunk_stall)
            .await
            .map_err(|e| (e, false))?;
        match tokio::time::timeout(reply_limit, Self::read_reply(stream)).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(e)) => Err((e.to_string(), false)),
            Err(_) => Err((format!("no reply within {reply_limit:?}"), true)),
        }
    }

    /// Pipelined, byte-bounded `stream_append` for data replication.
    async fn stream_data_append<'s, S>(
        &'s mut self,
        first_req: AppendEntriesRequest,
        input: S,
        option: RPCOption,
    ) -> Result<
        BoxStream<'s, Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>>,
        RPCError<TypeConfig>,
    >
    where
        S: Stream<Item = AppendEntriesRequest> + OptionalSend + Unpin + 'static,
    {
        let resolved_addr = self.resolve_addr();
        let fail = |err: &dyn std::fmt::Display| {
            RPCError::Unreachable(unreachable(describe(
                self.target,
                resolved_addr.as_deref(),
                "AppendEntries",
                err,
            )))
        };
        let addr = resolved_addr
            .clone()
            .ok_or_else(|| fail(&"address not configured"))?;

        let mut first_batches = split_append_request(first_req, MAX_REPL_BATCH_BYTES).into_iter();
        let head = first_batches
            .next()
            .expect("split_append_request returns at least one batch");
        let head_prev = head.prev_log_id;
        let head_last = head.last_log_id();
        let head_frame = encode_rpc_frame(MessageType::AppendEntries, self.target, &head)
            .map_err(|e| fail(&e))?;
        let head_bytes = head_frame.len();

        let soft_ttl = option.soft_ttl();
        let chunk_stall = self.rto.lock().write_chunk_stall(soft_ttl);

        // Acquire or open TLS stream and send the first frame before splitting,
        // giving a clean one-shot reconnect if a kept idle connection closed.
        let kept = self
            .stream
            .lock()
            .await
            .take()
            .filter(|(connected_addr, _)| connected_addr == &addr)
            .map(|(_, s)| s);
        let reused = kept.is_some();
        let mut tls_stream = match kept {
            Some(stream) => stream,
            None => match self.connect_timeout(&addr, chunk_stall).await {
                Ok(stream) => stream,
                Err((e, timed_out)) => {
                    if let Some(ref m) = self.metrics {
                        m.repl_retries.fetch_add(1, Ordering::Relaxed);
                        if timed_out {
                            m.repl_timeouts.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    return Err(fail(&e));
                }
            },
        };

        let sem = Arc::new(Semaphore::new(MAX_REPL_INFLIGHT_BYTES));
        let head_permits = head_bytes.clamp(1, MAX_REPL_INFLIGHT_BYTES) as u32;
        let head_permit = sem
            .clone()
            .acquire_many_owned(head_permits)
            .await
            .map_err(|e| fail(&e))?;
        let head_gauge = OwnedByteGauge::new(self.metrics.clone(), head_bytes as u64);
        let head_sent_at = Instant::now();

        if let Err(first_err) = write_frame_chunked(&mut tls_stream, &head_frame, chunk_stall).await
        {
            if reused {
                if let Some(ref m) = self.metrics {
                    m.repl_retries.fetch_add(1, Ordering::Relaxed);
                }
                tls_stream = match self.connect_timeout(&addr, chunk_stall).await {
                    Ok(stream) => stream,
                    Err((e, timed_out)) => {
                        if let Some(ref m) = self.metrics {
                            if timed_out {
                                m.repl_timeouts.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        return Err(fail(&e));
                    }
                };
                write_frame_chunked(&mut tls_stream, &head_frame, chunk_stall)
                    .await
                    .map_err(|e| fail(&e))?;
            } else {
                return Err(fail(&first_err));
            }
        }

        let (tls_read, mut tls_write) = tokio::io::split(tls_stream);
        let (meta_tx, meta_rx) = mpsc::channel::<InflightMeta>(MAX_REPL_INFLIGHT_REQUESTS);
        let _ = meta_tx
            .send(InflightMeta {
                prev_log_id: head_prev,
                last_log_id: head_last,
                frame_bytes: head_bytes,
                sent_at: head_sent_at,
                _permit: head_permit,
                _gauge: head_gauge,
            })
            .await;

        let target = self.target;
        let metrics = self.metrics.clone();
        let rto = self.rto.clone();
        let remaining_head: Vec<AppendEntriesRequest> = first_batches.collect();

        let writer_handle = tokio::spawn(async move {
            let mut input = input;
            let mut pending: std::collections::VecDeque<AppendEntriesRequest> =
                remaining_head.into();
            loop {
                let req = match pending.pop_front() {
                    Some(req) => req,
                    None => match input.next().await {
                        Some(next_req) => {
                            let mut split =
                                split_append_request(next_req, MAX_REPL_BATCH_BYTES).into_iter();
                            let first = match split.next() {
                                Some(f) => f,
                                None => continue,
                            };
                            pending.extend(split);
                            first
                        }
                        None => return Ok(tls_write),
                    },
                };

                let prev_log_id = req.prev_log_id;
                let last_log_id = req.last_log_id();
                let frame = encode_rpc_frame(MessageType::AppendEntries, target, &req)?;
                let frame_bytes = frame.len();
                let permits = frame_bytes.clamp(1, MAX_REPL_INFLIGHT_BYTES) as u32;
                let Ok(permit) = sem.clone().acquire_many_owned(permits).await else {
                    return Err("replication pipeline closed".to_string());
                };
                let gauge = OwnedByteGauge::new(metrics.clone(), frame_bytes as u64);
                let sent_at = Instant::now();
                let stall = rto.lock().write_chunk_stall(soft_ttl);
                write_frame_chunked(&mut tls_write, &frame, stall).await?;

                if meta_tx
                    .send(InflightMeta {
                        prev_log_id,
                        last_log_id,
                        frame_bytes,
                        sent_at,
                        _permit: permit,
                        _gauge: gauge,
                    })
                    .await
                    .is_err()
                {
                    return Err("replication reader stopped".to_string());
                }
            }
        });

        struct StreamState<'a> {
            conn: &'a RaftNetworkConnection,
            addr: String,
            tls_read: Option<tokio::io::ReadHalf<PeerStream>>,
            meta_rx: mpsc::Receiver<InflightMeta>,
            writer: AbortOnDrop<Result<tokio::io::WriteHalf<PeerStream>, String>>,
            soft_ttl: Duration,
            finished: bool,
        }

        let state = StreamState {
            conn: self,
            addr,
            tls_read: Some(tls_read),
            meta_rx,
            writer: AbortOnDrop::new(writer_handle),
            soft_ttl,
            finished: false,
        };

        let strm = futures_util::stream::unfold(state, |mut st| async move {
            if st.finished {
                return None;
            }
            let fail = |err: &dyn std::fmt::Display| {
                RPCError::Unreachable(unreachable(describe(
                    st.conn.target,
                    Some(&st.addr),
                    "AppendEntries",
                    err,
                )))
            };

            match st.meta_rx.recv().await {
                Some(meta) => {
                    let reply_limit = st
                        .conn
                        .rto
                        .lock()
                        .reply_deadline(meta.frame_bytes, st.soft_ttl);
                    let reader = st.tls_read.as_mut().expect("reader present while active");
                    let reply = tokio::time::timeout(reply_limit, Self::read_reply(reader)).await;
                    let (responder_id, status, resp_buf) = match reply {
                        Ok(Ok(r)) => r,
                        Ok(Err(e)) => {
                            if let Some(ref m) = st.conn.metrics {
                                m.repl_retries.fetch_add(1, Ordering::Relaxed);
                            }
                            st.writer.abort();
                            st.tls_read = None;
                            st.finished = true;
                            return Some((Err(fail(&e)), st));
                        }
                        Err(_) => {
                            if let Some(ref m) = st.conn.metrics {
                                m.repl_timeouts.fetch_add(1, Ordering::Relaxed);
                                m.repl_retries.fetch_add(1, Ordering::Relaxed);
                            }
                            st.writer.abort();
                            st.tls_read = None;
                            st.finished = true;
                            return Some((
                                Err(fail(&format_args!("no reply within {reply_limit:?}"))),
                                st,
                            ));
                        }
                    };

                    let elapsed = meta.sent_at.elapsed();
                    st.conn.rto.lock().observe(meta.frame_bytes, elapsed);
                    if let Some(ref m) = st.conn.metrics {
                        m.repl_rtt.record(elapsed);
                    }
                    let prev_log_id = meta.prev_log_id;
                    let last_log_id = meta.last_log_id;
                    // Drop meta now to release semaphore permits and inflight bytes.
                    drop(meta);

                    if let Err(e) = st.conn.verify_reply(responder_id, status, &resp_buf, |d| {
                        describe(st.conn.target, Some(&st.addr), "AppendEntries", d)
                    }) {
                        st.writer.abort();
                        st.tls_read = None;
                        st.finished = true;
                        return Some((Err(RPCError::Unreachable(unreachable(e))), st));
                    }

                    let parsed: AppendEntriesResponse = match bincode::deserialize(&resp_buf) {
                        Ok(r) => r,
                        Err(e) => {
                            st.writer.abort();
                            st.tls_read = None;
                            st.finished = true;
                            return Some((Err(fail(&e)), st));
                        }
                    };
                    let append_res = parsed.into_append_result(prev_log_id, last_log_id);
                    let full_match =
                        matches!(&append_res, Ok(matching) if *matching == last_log_id);
                    if !full_match {
                        // Drop the connection on conflict, higher vote, or partial
                        // match so pipelined trailing frames never pollute reuse.
                        st.writer.abort();
                        st.tls_read = None;
                        st.finished = true;
                    }
                    Some((Ok(append_res), st))
                }
                None => {
                    st.finished = true;
                    let handle = st.writer.take()?;
                    match handle.await {
                        Ok(Ok(tls_write)) => {
                            if let Some(tls_read) = st.tls_read.take() {
                                let reunited = tls_read.unsplit(tls_write);
                                *st.conn.stream.lock().await = Some((st.addr.clone(), reunited));
                            }
                            None
                        }
                        Ok(Err(write_err)) => {
                            if let Some(ref m) = st.conn.metrics {
                                m.repl_retries.fetch_add(1, Ordering::Relaxed);
                            }
                            Some((Err(fail(&write_err)), st))
                        }
                        Err(join_err) => Some((Err(fail(&join_err)), st)),
                    }
                }
            }
        });

        Ok(Box::pin(strm) as BoxStream<'s, _>)
    }

    /// Send a snapshot: its header, then its contents read from `view` a
    /// piece at a time, then wait for the receiver's answer.
    async fn send_snapshot(
        &self,
        header: &SnapshotHeader,
        view: Arc<dyn crate::storage::traits::SnapshotView>,
    ) -> Result<SnapshotResponse, String> {
        let operation = "Snapshot";
        let resolved_addr = self.resolve_addr();
        let fail = |err: &dyn std::fmt::Display| {
            describe(self.target, resolved_addr.as_deref(), operation, err)
        };
        let step = |what: &'static str| {
            let addr_ref = resolved_addr.as_deref();
            move |_| {
                describe(
                    self.target,
                    addr_ref,
                    operation,
                    format_args!("stalled while {what}"),
                )
            }
        };
        let started = Instant::now();
        let addr = resolved_addr
            .as_deref()
            .ok_or_else(|| fail(&"address not configured"))?;
        let stream = tokio::time::timeout(SNAPSHOT_STALL, TcpStream::connect(addr))
            .await
            .map_err(|elapsed| {
                if let Some(ref m) = self.metrics {
                    m.snapshot_stalls.fetch_add(1, Ordering::Relaxed);
                }
                step("connecting")(elapsed)
            })?
            .map_err(|e| fail(&e))?;
        let connector = TlsConnector::from(self.tls_config.client_config());
        let server_name =
            rustls::pki_types::ServerName::try_from("localhost").map_err(|e| fail(&e))?;
        let mut stream = connector
            .connect(server_name, stream)
            .await
            .map_err(|e| fail(&e))?;

        let body = bincode::serialize(header).map_err(|e| fail(&e))?;
        let mut frame = BytesMut::with_capacity(13 + body.len());
        frame.put_u8(MessageType::SnapshotStream as u8);
        frame.put_u64(self.target);
        frame.put_u32(body.len() as u32);
        frame.put_slice(&body);
        stream.write_all(&frame).await.map_err(|e| fail(&e))?;

        let mut sent_bytes = frame.len() as u64;
        let mut after: Option<Vec<u8>> = None;
        let mut write_failed: Option<String> = None;
        loop {
            let (entries, done) = view
                .next_chunk(after.as_deref(), SNAPSHOT_CHUNK_BYTES)
                .await
                .map_err(|e| fail(&e))?;
            if let Some((last, _, _)) = entries.last() {
                after = Some(last.clone());
            }
            if !entries.is_empty() {
                let body = bincode::serialize(&entries).map_err(|e| fail(&e))?;
                let len = u32::try_from(body.len())
                    .map_err(|_| fail(&"snapshot frame larger than 4 GiB"))?;
                let write = async {
                    stream.write_u32(len).await?;
                    stream.write_all(&body).await
                };
                match tokio::time::timeout(SNAPSHOT_STALL, write).await {
                    Ok(Ok(())) => {
                        sent_bytes += 4 + body.len() as u64;
                    }
                    Ok(Err(e)) => {
                        write_failed = Some(fail(&e));
                        break;
                    }
                    Err(elapsed) => {
                        if let Some(ref m) = self.metrics {
                            m.snapshot_stalls.fetch_add(1, Ordering::Relaxed);
                        }
                        return Err(step("sending")(elapsed));
                    }
                }
            }
            if done {
                break;
            }
        }
        if write_failed.is_none() {
            if let Err(e) = stream.write_u32(0).await {
                write_failed = Some(fail(&e));
            } else if let Err(e) = stream.flush().await {
                write_failed = Some(fail(&e));
            }
        }

        // The receiver switches to the new contents before it answers — or, on
        // an immediate rejection (such as a wrong target node ID), sends an
        // error reply before closing the stream.
        let reply_timeout = if write_failed.is_some() {
            std::time::Duration::from_millis(500)
        } else {
            SNAPSHOT_STALL * 10
        };
        match tokio::time::timeout(reply_timeout, Self::read_reply(&mut stream)).await {
            Ok(Ok((responder_id, status, body))) => {
                self.verify_reply(responder_id, status, &body, fail)?;
                if let Some(err) = write_failed {
                    return Err(err);
                }
                if let Some(ref m) = self.metrics {
                    m.snapshot_sent_bytes
                        .fetch_add(sent_bytes, Ordering::Relaxed);
                    m.snapshot_sent_count.fetch_add(1, Ordering::Relaxed);
                    let us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                    m.snapshot_us_total.fetch_add(us, Ordering::Relaxed);
                }
                bincode::deserialize(&body).map_err(|e| fail(&e))
            }
            Ok(Err(e)) => Err(write_failed.unwrap_or_else(|| fail(&e))),
            Err(elapsed) => {
                if write_failed.is_none() {
                    if let Some(ref m) = self.metrics {
                        m.snapshot_stalls.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(write_failed.unwrap_or_else(|| step("waiting for the answer")(elapsed)))
            }
        }
    }
}

/// RPC server handler - processes incoming Raft messages
pub struct RaftRpcHandler {
    /// This node's Raft ID, verified against every incoming request's target
    /// and returned in every reply header.
    node_id: NodeId,
    raft: crate::raft::types::Raft,
    /// Set while this node is the only member of its cluster (see
    /// `RaftNode`); cleared here when a second node is admitted.
    alone: Arc<std::sync::atomic::AtomicBool>,
    /// Signalled when this node is told it has been removed.
    removed: Arc<tokio::sync::Notify>,
    /// For asking other nodes whether that is true.
    tls_config: RaftTlsConfig,
    /// Shared peer network factory so committed address updates take effect
    /// immediately on existing replication and heartbeat connections.
    network: RaftNetworkFactoryImpl,
    /// Where a snapshot sent to this node is written.
    storage: Arc<dyn crate::storage::StorageEngine>,
    /// Held while a snapshot is being received.
    receiving_snapshot: tokio::sync::Mutex<()>,
    /// Held while a node is being admitted or updated: Raft changes its
    /// membership one step at a time.
    admitting: Arc<tokio::sync::Mutex<()>>,
    /// Nodes admitted by this process: address, the instance that asked,
    /// and the ID it was given.
    admitted: parking_lot::Mutex<Vec<(String, u64, NodeId)>>,
    metrics: Arc<RaftMetrics>,
}

impl RaftRpcHandler {
    pub fn new(
        node_id: NodeId,
        raft: crate::raft::types::Raft,
        alone: Arc<std::sync::atomic::AtomicBool>,
        removed: Arc<tokio::sync::Notify>,
        tls_config: RaftTlsConfig,
        network: RaftNetworkFactoryImpl,
        storage: Arc<dyn crate::storage::StorageEngine>,
    ) -> Self {
        Self::with_metrics(
            node_id,
            raft,
            alone,
            removed,
            tls_config,
            network,
            storage,
            Arc::new(RaftMetrics::default()),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_metrics(
        node_id: NodeId,
        raft: crate::raft::types::Raft,
        alone: Arc<std::sync::atomic::AtomicBool>,
        removed: Arc<tokio::sync::Notify>,
        tls_config: RaftTlsConfig,
        network: RaftNetworkFactoryImpl,
        storage: Arc<dyn crate::storage::StorageEngine>,
        metrics: Arc<RaftMetrics>,
    ) -> Self {
        Self {
            node_id,
            raft,
            alone,
            removed,
            tls_config,
            network,
            storage,
            receiving_snapshot: tokio::sync::Mutex::new(()),
            admitting: Arc::new(tokio::sync::Mutex::new(())),
            admitted: parking_lot::Mutex::new(Vec::new()),
            metrics,
        }
    }

    /// This node's Raft ID.
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Whether a request of this type is a snapshot, whose contents follow
    /// the request on the connection (see `receive_snapshot`).
    pub fn is_snapshot(msg_type: u8) -> bool {
        msg_type == MessageType::SnapshotStream as u8
    }

    /// Receive a snapshot: `header` has been read; the contents are read
    /// from `stream`, written out as a replacement for this node's storage,
    /// and handed to Raft, which switches to them. Returns the answer to
    /// send back.
    pub async fn receive_snapshot<S>(&self, header: &[u8], stream: &mut S) -> Result<Bytes, String>
    where
        S: tokio::io::AsyncRead + Unpin,
    {
        use openraft::async_runtime::WatchReceiver;
        use tokio::io::AsyncReadExt;
        let header_len = header.len() as u64;
        let header: SnapshotHeader = bincode::deserialize(header).map_err(|e| e.to_string())?;
        // A snapshot from a leader this node has already moved on from
        // would be refused in the end; refuse it before any of it is
        // written.
        if header.vote < self.raft.metrics().borrow_watched().vote {
            return Err("the snapshot comes from a leader that has been superseded".to_string());
        }
        // One at a time: a second sender would only fill the disk.
        let Ok(_receiving) = self.receiving_snapshot.try_lock() else {
            return Err("another snapshot is being received".to_string());
        };
        // The contents are written at the snapshot's log index, as the
        // entries up to it were. (Raft installs only a snapshot past what
        // this node has committed, so past every sequence it has written.)
        let seq = header
            .meta
            .last_log_id
            .as_ref()
            .map_or(self.storage.visible_seq() + 1, |log_id| log_id.index);
        let started = Instant::now();
        let mut recv_bytes = header_len;
        let mut ingest = self
            .storage
            .clone()
            .ingest(seq)
            .await
            .map_err(|e| e.to_string())?;
        loop {
            let frame = async {
                let len = stream.read_u32().await? as usize;
                // A frame is a batch of whole entries: about a chunk, or
                // one entry if that is larger. Nothing honest is bigger.
                if len > SNAPSHOT_FRAME_LIMIT {
                    return Err(std::io::Error::other("snapshot frame too large"));
                }
                let mut body = vec![0u8; len];
                stream.read_exact(&mut body).await?;
                Ok::<_, std::io::Error>(body)
            };
            let body = tokio::time::timeout(SNAPSHOT_STALL, frame)
                .await
                .map_err(|_| {
                    self.metrics.snapshot_stalls.fetch_add(1, Ordering::Relaxed);
                    "the snapshot stopped arriving".to_string()
                })?
                .map_err(|e| e.to_string())?;
            if body.is_empty() {
                break;
            }
            recv_bytes += 4 + body.len() as u64;
            let entries: Vec<crate::storage::traits::SeqKeyValue> =
                bincode::deserialize(&body).map_err(|e| e.to_string())?;
            ingest.add(entries).await.map_err(|e| e.to_string())?;
        }
        let snapshot = Snapshot {
            meta: header.meta,
            snapshot: SnapshotData::Received(ingest),
        };
        let response = self
            .raft
            .install_full_snapshot(header.vote, snapshot)
            .await
            .map_err(|e| e.to_string())?;
        self.metrics
            .snapshot_recv_bytes
            .fetch_add(recv_bytes, Ordering::Relaxed);
        self.metrics
            .snapshot_recv_count
            .fetch_add(1, Ordering::Relaxed);
        let us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.metrics
            .snapshot_us_total
            .fetch_add(us, Ordering::Relaxed);
        let encoded = bincode::serialize(&response).map_err(|e| e.to_string())?;
        Ok(Bytes::from(encoded))
    }

    /// This node and the addresses of the other nodes it knows of.
    fn peers(&self) -> (NodeId, Vec<String>) {
        use openraft::async_runtime::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let peers = metrics
            .membership_config
            .nodes()
            .filter(|(id, _)| **id != metrics.id)
            .map(|(_, node)| node.addr.clone())
            .collect();
        (metrics.id, peers)
    }

    /// Admit a node that asks to join: give it a node ID, add it as a
    /// learner, and make it a voter once it has caught up. Only the leader
    /// can; any other member says who the leader is.
    async fn join(&self, request: JoinRequest) -> JoinReply {
        use openraft::async_runtime::WatchReceiver;

        let (id, leader, membership) = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            (
                metrics.id,
                metrics.current_leader,
                metrics.membership_config.clone(),
            )
        };
        if leader != Some(id) {
            let leader = leader.and_then(|leader| {
                membership
                    .nodes()
                    .find(|(node, _)| **node == leader)
                    .map(|(_, node)| node.addr.clone())
            });
            return JoinReply::NotLeader { leader };
        }
        // Asked again by the same process (its first answer may have been
        // lost): the same answer.
        let asked_before = self
            .admitted
            .lock()
            .iter()
            .find(|(addr, instance, _)| *addr == request.addr && *instance == request.instance)
            .map(|(_, _, node_id)| *node_id);
        if let Some(node_id) = asked_before {
            return JoinReply::Joined { node_id };
        }
        // The address belongs to a member, and it is not that member asking
        // again: a node that lost its data, started over. It must not be
        // given the old node's place. The cluster counts that node's vote
        // and what it had acknowledged; a node with nothing in its place
        // can cost the cluster writes it has acknowledged.
        if let Some((node_id, _)) = membership
            .nodes()
            .find(|(_, node)| node.addr == request.addr)
        {
            return JoinReply::Refused(format!(
                "{} is the address of node {node_id}, which is a member already. \
                 If that node has lost its data, remove it first: \
                 ALTER CLUSTER REMOVE NODE {node_id}",
                request.addr
            ));
        }
        // Other nodes are told this node's address as the membership has
        // it. One that means "any address" would have them call themselves.
        let own_addr = membership
            .nodes()
            .find(|(node, _)| **node == id)
            .map(|(_, node)| node.addr.clone())
            .unwrap_or_default();
        if is_unspecified(&own_addr) {
            return JoinReply::Refused(format!(
                "the primary advertises {own_addr:?}, which other nodes cannot reach it at; \
                 restart it with --advertise-host"
            ));
        }

        let node_id = match self.raft.client_write(Command::AllocNodeId).await {
            Ok(response) => match response.data {
                CommandResponse::Ok(Some(bytes)) if bytes.len() == 8 => {
                    u64::from_le_bytes(bytes.try_into().expect("eight bytes"))
                }
                other => return JoinReply::Failed(format!("no node ID was allocated: {other:?}")),
            },
            Err(e) => return JoinReply::Failed(e.to_string()),
        };

        // No longer alone: this node needs its timers, to send heartbeats
        // and to notice if the others stop answering.
        self.alone.store(false, std::sync::atomic::Ordering::SeqCst);
        let runtime = self.raft.runtime_config();
        runtime.tick(true);
        runtime.heartbeat(true);
        runtime.elect(true);

        self.admitted
            .lock()
            .push((request.addr.clone(), request.instance, node_id));

        // The node is told its ID now and starts listening; meanwhile it is
        // sent the log (or a snapshot), and made a voter when it has it all.
        // One node at a time: Raft refuses a change of membership while
        // another is under way. And until it has worked: the node has been
        // told it is in.
        let raft = self.raft.clone();
        let node = Node::new(request.addr.clone());
        let admitting = self.admitting.clone();
        tokio::spawn(async move {
            let _one_at_a_time = admitting.lock().await;
            let voters = std::collections::BTreeSet::from([node_id]);
            let mut added = false;
            loop {
                if !raft.is_leader() {
                    tracing::error!(
                        node_id,
                        "No longer the leader: a joining node was not admitted"
                    );
                    return;
                }
                let step = if added {
                    raft.change_membership(
                        openraft::ChangeMembers::AddVoterIds(voters.clone()),
                        false,
                    )
                    .await
                    .map(|_| ())
                } else {
                    raft.add_learner(node_id, node.clone(), true)
                        .await
                        .map(|_| ())
                };
                match step {
                    Ok(()) if added => {
                        tracing::info!(node_id, "A node joined the cluster");
                        return;
                    }
                    Ok(()) => added = true,
                    Err(e) => {
                        tracing::warn!(node_id, error = %e, "Admitting a node: will try again");
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    }
                }
            }
        });
        JoinReply::Joined { node_id }
    }

    /// Update a cluster member's advertised Raft address. Only the leader can;
    /// any other member points the caller at the current leader.
    async fn update_address(&self, request: UpdateAddressRequest) -> UpdateAddressReply {
        use openraft::async_runtime::WatchReceiver;

        let _one_at_a_time = self.admitting.lock().await;
        let (id, leader, membership) = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            (
                metrics.id,
                metrics.current_leader,
                metrics.membership_config.clone(),
            )
        };
        if leader != Some(id) {
            let leader = leader.and_then(|leader| {
                membership
                    .nodes()
                    .find(|(node, _)| **node == leader)
                    .map(|(_, node)| node.addr.clone())
            });
            return UpdateAddressReply::NotLeader { leader };
        }
        if is_unspecified(&request.addr) {
            return UpdateAddressReply::Refused(format!(
                "cannot advertise {:?}: give --advertise-host (or bind to a specific address)",
                request.addr
            ));
        }
        let Some((_, current)) = membership.nodes().find(|(nid, _)| **nid == request.node_id)
        else {
            return UpdateAddressReply::Refused(format!(
                "node {} is not a member of the cluster",
                request.node_id
            ));
        };
        if current.addr == request.addr {
            self.network.set_node_addr(request.node_id, request.addr);
            return UpdateAddressReply::Updated;
        }
        if let Some((other_id, _)) = membership
            .nodes()
            .find(|(nid, node)| **nid != request.node_id && node.addr == request.addr)
        {
            return UpdateAddressReply::Refused(format!(
                "{} is already the address of node {other_id}",
                request.addr
            ));
        }

        let nodes =
            std::collections::BTreeMap::from([(request.node_id, Node::new(request.addr.clone()))]);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            match self
                .raft
                .change_membership(openraft::ChangeMembers::SetNodes(nodes.clone()), true)
                .await
            {
                Ok(_) => {
                    self.network
                        .set_node_addr(request.node_id, request.addr.clone());
                    let _ = self.raft.trigger().reset_backoff([request.node_id]).await;
                    tracing::info!(
                        node_id = request.node_id,
                        addr = %request.addr,
                        "Updated cluster member advertised address"
                    );
                    return UpdateAddressReply::Updated;
                }
                Err(e)
                    if crate::raft::node::membership_change_in_progress(&e)
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                Err(e) => return UpdateAddressReply::Failed(e.to_string()),
            }
        }
    }

    /// Handle an incoming RPC request
    pub async fn handle_request(&self, msg_type: u8, body: &[u8]) -> Result<Bytes, String> {
        let msg_type = MessageType::try_from(msg_type)
            .map_err(|_| format!("Unknown message type: {}", msg_type))?;

        match msg_type {
            MessageType::Vote => {
                let req: VoteRequest = bincode::deserialize(body).map_err(|e| e.to_string())?;
                let resp = self.raft.vote(req).await.map_err(|e| e.to_string())?;
                let encoded = bincode::serialize(&resp).map_err(|e| e.to_string())?;
                Ok(Bytes::from(encoded))
            }
            MessageType::AppendEntries => {
                // Offload large AppendEntries deserialization to the blocking
                // pool so async worker threads stay responsive to heartbeats.
                let req: AppendEntriesRequest = if body.len() >= 256 * 1024 {
                    let owned = body.to_vec();
                    tokio::task::spawn_blocking(move || bincode::deserialize(&owned))
                        .await
                        .map_err(|e| e.to_string())?
                        .map_err(|e| e.to_string())?
                } else {
                    bincode::deserialize(body).map_err(|e| e.to_string())?
                };
                let resp: AppendEntriesResponse = self
                    .raft
                    .append_entries(req)
                    .await
                    .map_err(|e| e.to_string())?
                    .into();
                let encoded = bincode::serialize(&resp).map_err(|e| e.to_string())?;
                Ok(Bytes::from(encoded))
            }
            MessageType::TransferLeader => {
                let req: openraft::raft::TransferLeaderRequest<TypeConfig> =
                    bincode::deserialize(body).map_err(|e| e.to_string())?;
                let resp = self
                    .raft
                    .handle_transfer_leader(req)
                    .await
                    .map_err(|e| e.to_string())?;
                let encoded = bincode::serialize(&resp).map_err(|e| e.to_string())?;
                Ok(Bytes::from(encoded))
            }
            MessageType::Removed => {
                // The message is a hint, not an order: a stray or forged
                // one must not stop a member. The node asks the leader
                // itself, and stops only if the leader's membership no
                // longer has it.
                let (id, peers) = self.peers();
                let tls_config = self.tls_config.clone();
                let removed = self.removed.clone();
                tokio::spawn(async move {
                    if removed_from_cluster(&tls_config, id, &peers).await {
                        removed.notify_one();
                    }
                });
                let encoded = bincode::serialize(&true).map_err(|e| e.to_string())?;
                Ok(Bytes::from(encoded))
            }
            MessageType::Members => {
                use openraft::async_runtime::WatchReceiver;
                let reply = {
                    let metrics = self.raft.metrics();
                    let metrics = metrics.borrow_watched();
                    MembersReply {
                        node_id: metrics.id,
                        leader: metrics.current_leader,
                        members: metrics
                            .membership_config
                            .nodes()
                            .map(|(id, _)| *id)
                            .collect(),
                    }
                };
                let encoded = bincode::serialize(&reply).map_err(|e| e.to_string())?;
                Ok(Bytes::from(encoded))
            }
            MessageType::Join => {
                let request: JoinRequest = bincode::deserialize(body).map_err(|e| e.to_string())?;
                let reply = self.join(request).await;
                let encoded = bincode::serialize(&reply).map_err(|e| e.to_string())?;
                Ok(Bytes::from(encoded))
            }
            MessageType::UpdateAddress => {
                let request: UpdateAddressRequest =
                    bincode::deserialize(body).map_err(|e| e.to_string())?;
                let reply = self.update_address(request).await;
                let encoded = bincode::serialize(&reply).map_err(|e| e.to_string())?;
                Ok(Bytes::from(encoded))
            }
            _ => Err(format!("Unexpected message type: {:?}", msg_type)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::changes::{ChangeSet, RowChange};
    use crate::raft::types::Entry;
    use openraft::alias::CommittedLeaderIdOf;
    use openraft::vote::RaftLeaderId;
    use openraft::EntryPayload;

    fn log_id(term: u64, node: u64, index: u64) -> LogId {
        LogId::new(CommittedLeaderIdOf::<TypeConfig>::new(term, node), index)
    }

    fn sized_entry(index: u64, payload_len: usize) -> Entry {
        let mut cs = ChangeSet::new();
        cs.push(RowChange::insert(
            format!("k{index}").into_bytes(),
            vec![b'a'; payload_len],
        ));
        Entry {
            log_id: log_id(1, 1, index),
            payload: EntryPayload::Normal(Command::DataChange(cs)),
        }
    }

    #[test]
    fn split_append_request_bounds_batches_and_preserves_atomicity() {
        let prev = Some(log_id(1, 1, 10));
        let commit = Some(log_id(1, 1, 10));
        let req = AppendEntriesRequest {
            vote: Vote::new(1, 1),
            prev_log_id: prev,
            entries: vec![
                sized_entry(11, 600),
                sized_entry(12, 600),
                sized_entry(13, 3000), // oversized single entry must remain atomic
                sized_entry(14, 500),
            ],
            leader_commit: commit,
        };
        let parts = split_append_request(req, 1500);
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0].prev_log_id, prev);
        assert_eq!(parts[0].entries.len(), 2);
        assert_eq!(parts[1].prev_log_id, Some(parts[0].entries[1].log_id));
        assert_eq!(parts[1].entries.len(), 1);
        assert_eq!(parts[1].entries[0].log_id.index, 13);
        assert_eq!(parts[2].prev_log_id, Some(parts[1].entries[0].log_id));
        assert_eq!(parts[2].entries.len(), 1);
        assert_eq!(parts[2].entries[0].log_id.index, 14);
        for p in &parts {
            assert_eq!(p.leader_commit, commit);
        }
    }

    #[test]
    fn peer_rto_scales_deadline_with_payload_and_rtt_variance() {
        let mut rto = PeerRto::default();
        let soft = Duration::from_millis(37);
        let small = rto.reply_deadline(4096, soft);
        let large = rto.reply_deadline(16 * 1024 * 1024, soft);
        assert!(
            large > small,
            "large={large:?} should exceed small={small:?}"
        );
        assert!(large <= DATA_REPLY_MAX_TIMEOUT);

        // Observing slow, jittery replies must expand the adaptive deadline.
        rto.observe(1024 * 1024, Duration::from_millis(200));
        rto.observe(1024 * 1024, Duration::from_millis(800));
        let adapted = rto.reply_deadline(16 * 1024 * 1024, soft);
        assert!(adapted >= DATA_REPLY_MIN_TIMEOUT);
        assert!(adapted <= DATA_REPLY_MAX_TIMEOUT);
        // Large soft_ttl (> 3.75s) must never panic in clamp.
        let huge = rto.reply_deadline(4096, Duration::from_secs(10));
        assert_eq!(huge, DATA_REPLY_MAX_TIMEOUT);
    }
}
