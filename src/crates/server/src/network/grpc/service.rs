use tonic::{Request, Response, Status};
use std::sync::Arc;

// WAFI 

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

#[derive(Debug)]
pub struct RaftServiceManager {
    node: Arc<RaftNode>, 
}

impl RaftServiceManager {
    pub fn new(node: Arc<RaftNode>) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl RaftService for RaftServiceManager {
    async fn request_vote(
        &self,
        request: Request<VoteRequest>,
    ) -> Result<Response<VoteResponse>, Status> {
        let req = request.into_inner();
        
        // Teruskan ke ElectionLogic di core/consensus/election.rs
        match self.node.handleRequestVote(req).await {
            Ok(resp) => Ok(Response::new(resp)),
            Err(e) => {
                println!("Gagal menangani RequestVote: {}", e);
                Err(Status::internal(e.to_string()))
            }
        }
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let req = request.into_inner();
        
        // Logika Heartbeat vs Data Log sudah dihandle di dalam handle_append_entries
        match self.node.handleAppendEntries(req).await {
            Ok(resp) => Ok(Response::new(resp)),
            Err(e) => {
                println!("Gagal menangani AppendEntries: {}", e);
                Err(Status::internal(e.to_string()))
            }
        }
    }

    async fn join_cluster(
        &self,
        request: Request<JoinRequest>,
    ) -> Result<Response<JoinResponse>, Status> {
        let req = request.into_inner();
        
        let numeric_id = parse_node_id(&req.node_id);
        if numeric_id == 0 {
            return Err(Status::invalid_argument("Invalid Node ID format"));
        }

        // Teruskan ke MembershipLogic
        match self.node.handleJoinRequest(
            // req.node_id.parse().unwrap_or(0), 
            numeric_id, 
            req.node_address
        ).await {
            Ok(success) => {
                // TODO: Ambil current config dan leader hint yang proper
                // Untuk sekarang simplifikasi response
                Ok(Response::new(JoinResponse {
                    success,
                    leader_hint: "".to_string(), // Bisa diisi self.node.state.leader_id
                    current_config: vec![],
                }))
            },
            Err(e) => {
                println!("Gagal menangani JoinRequest: {}", e);
                Err(Status::internal(e.to_string()))
            }
        }
    }
}