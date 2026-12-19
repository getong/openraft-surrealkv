//! gRPC server implementation for Raft network communication.
//!
//! This module provides:
//! - RaftService server implementation
//! - Serialization/deserialization using postcard
//! - Integration with OpenRaft RaftNetwork

use std::{
  collections::HashMap,
  future::{Future, pending},
  io::Cursor,
  sync::Arc,
};

use openraft::{
  errors::{Fatal, RaftError},
  raft::{AppendEntriesRequest, SnapshotResponse, StreamAppendResult, VoteRequest, VoteResponse},
  type_config::alias::{SnapshotMetaOf as SnapshotMeta, VoteOf as Vote},
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};
use tracing::{debug, error};

use crate::{
  error::{Error, Result},
  network::InstallSnapshotRequest,
  proto::{
    RaftMessage,
    raft_service_server::{RaftService, RaftServiceServer},
  },
  types::{RaftTypeConfig, Snapshot},
};

/// Trait for handling Raft RPCs.
#[async_trait::async_trait]
pub trait RaftServiceHandler: Send + Sync + 'static {
  async fn append_entries(
    &self,
    req: AppendEntriesRequest<RaftTypeConfig>,
  ) -> std::result::Result<StreamAppendResult<RaftTypeConfig>, RaftError<RaftTypeConfig>>;

  async fn vote(
    &self,
    req: VoteRequest<RaftTypeConfig>,
  ) -> std::result::Result<VoteResponse<RaftTypeConfig>, RaftError<RaftTypeConfig>>;

  async fn install_snapshot(
    &self,
    vote: Vote<RaftTypeConfig>,
    snapshot: Snapshot<RaftTypeConfig>,
  ) -> std::result::Result<SnapshotResponse<RaftTypeConfig>, Fatal<RaftTypeConfig>>;
}

// Implement RaftServiceHandler for OpenRaft's Raft instance
#[async_trait::async_trait]
impl RaftServiceHandler for openraft::Raft<RaftTypeConfig, crate::storage::SurrealStorage> {
  async fn append_entries(
    &self,
    req: AppendEntriesRequest<RaftTypeConfig>,
  ) -> std::result::Result<StreamAppendResult<RaftTypeConfig>, RaftError<RaftTypeConfig>> {
    self
      .append_entries(req)
      .await
      .map(|result| result.map_err(Into::into))
  }

  async fn vote(
    &self,
    req: VoteRequest<RaftTypeConfig>,
  ) -> std::result::Result<VoteResponse<RaftTypeConfig>, RaftError<RaftTypeConfig>> {
    self.vote(req).await
  }

  async fn install_snapshot(
    &self,
    vote: Vote<RaftTypeConfig>,
    snapshot: Snapshot<RaftTypeConfig>,
  ) -> std::result::Result<SnapshotResponse<RaftTypeConfig>, Fatal<RaftTypeConfig>> {
    self.install_full_snapshot(vote, snapshot).await
  }
}

struct SnapshotBuffer {
  vote: Vote<RaftTypeConfig>,
  meta: SnapshotMeta<RaftTypeConfig>,
  data: Vec<u8>,
}

/// gRPC server implementation for RaftService
pub struct RaftGrpcServer<H> {
  /// The Raft service handler
  handler: Arc<H>,
  snapshot_buffers: Arc<Mutex<HashMap<String, SnapshotBuffer>>>,
}

impl<H> RaftGrpcServer<H>
where
  H: RaftServiceHandler,
{
  pub fn new(handler: Arc<H>) -> Self {
    Self {
      handler,
      snapshot_buffers: Arc::new(Mutex::new(HashMap::new())),
    }
  }

  async fn receive_snapshot_chunk(
    &self,
    req: InstallSnapshotRequest<RaftTypeConfig>,
  ) -> std::result::Result<Option<(Vote<RaftTypeConfig>, Snapshot<RaftTypeConfig>)>, Status> {
    let snapshot_id = req.snapshot_id.clone();
    let mut buffers = self.snapshot_buffers.lock().await;

    if req.offset == 0 {
      buffers.insert(
        snapshot_id.clone(),
        SnapshotBuffer {
          vote: req.vote,
          meta: req.meta.clone(),
          data: Vec::new(),
        },
      );
    }

    let buffer = buffers.get_mut(&snapshot_id).ok_or_else(|| {
      Status::failed_precondition(format!(
        "snapshot transfer {snapshot_id} has no first chunk"
      ))
    })?;

    if buffer.meta != req.meta {
      return Err(Status::invalid_argument(
        "snapshot metadata changed during transfer",
      ));
    }

    let expected_offset = buffer.data.len() as u64;
    let chunk_end = req
      .offset
      .checked_add(req.data.len() as u64)
      .ok_or_else(|| Status::invalid_argument("snapshot chunk offset overflow"))?;

    if req.offset > expected_offset {
      return Err(Status::out_of_range(format!(
        "snapshot chunk starts at {}, expected {}",
        req.offset, expected_offset
      )));
    }

    if req.offset < expected_offset {
      let start = usize::try_from(req.offset)
        .map_err(|_| Status::out_of_range("snapshot chunk offset does not fit in usize"))?;
      let end = start
        .checked_add(req.data.len())
        .ok_or_else(|| Status::invalid_argument("snapshot chunk length overflow"))?;
      if end > buffer.data.len() || buffer.data[start .. end] != req.data {
        return Err(Status::aborted(
          "snapshot chunk conflicts with received data",
        ));
      }
    } else {
      buffer.data.extend_from_slice(&req.data);
    }

    if !req.done {
      return Ok(None);
    }

    if chunk_end != buffer.data.len() as u64 {
      return Err(Status::invalid_argument(
        "final snapshot chunk is incomplete",
      ));
    }

    let buffer = buffers
      .remove(&snapshot_id)
      .expect("snapshot buffer exists while holding the mutex");
    Ok(Some((
      buffer.vote,
      Snapshot::<RaftTypeConfig> {
        meta: buffer.meta,
        snapshot: Cursor::new(buffer.data),
      },
    )))
  }
}

#[tonic::async_trait]
impl<H> RaftService for RaftGrpcServer<H>
where
  H: RaftServiceHandler,
{
  async fn append_entries(
    &self,
    request: Request<RaftMessage>,
  ) -> std::result::Result<Response<RaftMessage>, Status> {
    let req_payload = request.into_inner().payload;

    let req: AppendEntriesRequest<RaftTypeConfig> =
      postcard::from_bytes(&req_payload).map_err(|e| {
        error!(error = %e, "Failed to deserialize AppendEntriesRequest");
        Status::invalid_argument(format!("Deserialization failed: {}", e))
      })?;

    debug!(vote = %req.vote, "Received AppendEntries");

    let resp = self.handler.append_entries(req).await.map_err(|e| {
      error!(error = ?e, "AppendEntries failed");
      Status::internal(format!("Raft operation failed: {}", e))
    })?;

    let resp_payload = postcard::to_stdvec(&resp).map_err(|e| {
      error!(error = %e, "Failed to serialize AppendEntriesResponse");
      Status::internal(format!("Serialization failed: {}", e))
    })?;

    Ok(Response::new(RaftMessage {
      payload: resp_payload.into(),
    }))
  }

  async fn request_vote(
    &self,
    request: Request<RaftMessage>,
  ) -> std::result::Result<Response<RaftMessage>, Status> {
    let req_payload = request.into_inner().payload;

    let req: VoteRequest<RaftTypeConfig> = postcard::from_bytes(&req_payload).map_err(|e| {
      error!(error = %e, "Failed to deserialize VoteRequest");
      Status::invalid_argument(format!("Deserialization failed: {}", e))
    })?;

    debug!(vote = %req.vote, "Received RequestVote");

    let resp = self.handler.vote(req).await.map_err(|e| {
      error!(error = ?e, "RequestVote failed");
      Status::internal(format!("Raft operation failed: {}", e))
    })?;

    let resp_payload = postcard::to_stdvec(&resp).map_err(|e| {
      error!(error = %e, "Failed to serialize VoteResponse");
      Status::internal(format!("Serialization failed: {}", e))
    })?;

    Ok(Response::new(RaftMessage {
      payload: resp_payload.into(),
    }))
  }

  async fn install_snapshot(
    &self,
    request: Request<RaftMessage>,
  ) -> std::result::Result<Response<RaftMessage>, Status> {
    let req_payload = request.into_inner().payload;

    let req: InstallSnapshotRequest<RaftTypeConfig> =
      postcard::from_bytes(&req_payload).map_err(|e| {
        error!(error = %e, "Failed to deserialize InstallSnapshotRequest");
        Status::invalid_argument(format!("Deserialization failed: {}", e))
      })?;

    debug!(vote = %req.vote, offset = req.offset, done = req.done, "Received InstallSnapshot");

    let request_vote = req.vote;
    let resp = match self.receive_snapshot_chunk(req).await? {
      Some((vote, snapshot)) => self
        .handler
        .install_snapshot(vote, snapshot)
        .await
        .map_err(|e| {
          error!(error = ?e, "InstallSnapshot failed");
          Status::internal(format!("Raft operation failed: {}", e))
        })?,
      None => SnapshotResponse::new(request_vote),
    };

    let resp_payload = postcard::to_stdvec(&resp).map_err(|e| {
      error!(error = %e, "Failed to serialize InstallSnapshotResponse");
      Status::internal(format!("Serialization failed: {}", e))
    })?;

    Ok(Response::new(RaftMessage {
      payload: resp_payload.into(),
    }))
  }
}

/// Server configuration
#[derive(Debug, Clone)]
pub struct ServerConfig {
  /// Server bind address
  pub addr: String,
  /// Maximum message size (bytes)
  pub max_message_size: usize,
}

impl Default for ServerConfig {
  fn default() -> Self {
    Self {
      addr: "127.0.0.1:50051".to_string(),
      max_message_size: 64 * 1024 * 1024, // 64MB
    }
  }
}

/// Start the gRPC server.
pub async fn start_server<H>(config: ServerConfig, handler: Arc<H>) -> Result<()>
where
  H: RaftServiceHandler,
{
  start_server_with_shutdown(config, handler, pending()).await
}

/// Start the gRPC server with a shutdown signal.
pub async fn start_server_with_shutdown<H, F>(
  config: ServerConfig,
  handler: Arc<H>,
  shutdown: F,
) -> Result<()>
where
  H: RaftServiceHandler,
  F: Future<Output = ()> + Send + 'static,
{
  let server = RaftGrpcServer::new(handler);
  let service = RaftServiceServer::new(server)
    .max_decoding_message_size(config.max_message_size)
    .max_encoding_message_size(config.max_message_size);

  let addr = config
    .addr
    .parse()
    .map_err(|e| Error::Network(format!("Invalid server address {}: {}", config.addr, e)))?;

  tracing::info!(addr = %addr, "Starting gRPC server");

  tonic::transport::Server::builder()
    .add_service(service)
    .serve_with_shutdown(addr, shutdown)
    .await
    .map_err(|e| Error::Network(format!("Server failed: {}", e)))?;

  Ok(())
}
