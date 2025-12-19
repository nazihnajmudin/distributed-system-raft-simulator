use tonic::{Request, Response, Status};
use std::sync::Arc;

use crate::core::node::RaftNode;
use crate::consensus::election::ElectionHandler;
use crate::consensus::replication::ReplicationHandler;
use crate::consensus::membership::MembershipHandler;
use crate::utils::parse_node_id;

use super::raft_proto::raft_service_server::RaftService;
use super::raft_proto::{
    AppendEntriesRequest, AppendEntriesResponse, 
    VoteRequest, VoteResponse, 
    JoinRequest, JoinResponse
};

/**
 * Implementasi gRPC service untuk komunikasi antar node Raft
 * Bertindak sebagai adapter antara layer jaringan (gRPC) dan logika Raft core
 */
#[derive(Debug)]
pub struct RaftServiceManager {
    node: Arc<RaftNode>, 
}

impl RaftServiceManager {
    /**
     * Membuat instance baru RaftServiceManager
     * @param node Reference ke RaftNode untuk delegasi logic
     */
    pub fn new(node: Arc<RaftNode>) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl RaftService for RaftServiceManager {
    /**
     * Handler untuk RPC RequestVote
     * Dipanggil ketika candidate meminta vote dalam pemilihan leader
     */
    async fn request_vote(
        &self,
        request: Request<VoteRequest>,
    ) -> Result<Response<VoteResponse>, Status> {
        let req = request.into_inner();
        
        // Log incoming request untuk debugging
        println!("[GRPC INCOMING] VoteRequest dari Node {} (Term {})", req.candidate_id, req.term);

        // Delegasi ke ElectionHandler di RaftNode
        match self.node.handle_request_vote(req).await {
            Ok(resp) => {
                println!("[GRPC SUCCESS] VoteResponse dikirim balik");
                Ok(Response::new(resp))
            },
            Err(e) => {
                println!("[GRPC ERROR] Handle Vote Gagal: {}", e);
                Err(Status::internal(e.to_string()))
            }
        }
    }

    /**
     * Handler untuk RPC AppendEntries
     * Dipanggil ketika leader mengirim log entries atau heartbeat
     */
    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let req = request.into_inner();
        
        // Log incoming request (dikomentari untuk mengurangi noise pada heartbeat)
        // println!("[GRPC INCOMING] AppendEntries dari Node {}", req.leader_id);

        // Delegasi ke ReplicationHandler di RaftNode
        // Logic untuk membedakan heartbeat vs data log sudah dihandle internal
        match self.node.handle_append_entries(req).await {
            Ok(resp) => Ok(Response::new(resp)),
            Err(e) => {
                println!("[GRPC ERROR] Handle AE Gagal: {}", e);
                Err(Status::internal(e.to_string()))
            }
        }
    }

    /**
     * Handler untuk RPC JoinCluster
     * Dipanggil ketika node baru ingin bergabung dengan cluster
     */
    async fn join_cluster(
        &self,
        request: Request<JoinRequest>,
    ) -> Result<Response<JoinResponse>, Status> {
        let req = request.into_inner();
        
        // Parse node_id dari string ke u64
        let numeric_id = parse_node_id(&req.node_id);
        if numeric_id == 0 {
            return Err(Status::invalid_argument("Invalid Node ID format"));
        }

        // Delegasi ke MembershipHandler di RaftNode
        match self.node.handle_join_request(numeric_id, req.node_address).await {
            Ok(success) => {
                // TODO: Implement proper leader hint dan current config retrieval
                Ok(Response::new(JoinResponse {
                    success,
                    leader_hint: "".to_string(), // Placeholder untuk leader hint
                    current_config: vec![],      // Placeholder untuk config
                }))
            },
            Err(e) => {
                println!("Error handling JoinRequest: {}", e);
                Err(Status::internal(e.to_string()))
            }
        }
    }
}