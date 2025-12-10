use tonic::{Request, Response, Status};
use crate::storage::log_store::DiskStorage;
use prost::Message;

pub mod raft_proto {
    tonic::include_proto!("raft"); 
}

use raft_proto::raft_service_server::RaftService;
use raft_proto::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse};

#[derive(Debug)]
pub struct RaftServiceManager {
    storage: DiskStorage,
}

impl RaftServiceManager {
    pub fn new(storage: DiskStorage) -> Self {
        Self { storage }
    }
}

#[tonic::async_trait]
impl RaftService for RaftServiceManager {
    // Req Vote
    async fn request_vote(
        &self,
        request: Request<VoteRequest>,
    ) -> Result<Response<VoteResponse>, Status> {
        let req = request.into_inner();
        
        println!("Menerima RequestVote dari Candidate ID: {}", req.candidate_id);

        // Logika voting (waiting nazih, sementara always granted)
        let reply = VoteResponse {
            term: 1, 
            vote_granted: true, 
        };

        Ok(Response::new(reply))
    }

    // Append Entries
    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let req = request.into_inner();

        if req.entries.is_empty() {
            println!("Menerima HEARTBEAT dari Leader ID: {}", req.leader_id);
        } else {
            println!("Menerima LOG REPLICATION: {} entries", req.entries.len());

            for entry in &req.entries {
                let mut bytes = Vec::new();
                if let Err(e) = entry.encode(&mut bytes) {
                    println!("Failed encode log: {}", e);
                    continue;
                }

                match self.storage.save_log(entry.index, &bytes) {
                    Ok(_) => println!("--> Log Index {} tersimpan di disk.", entry.index),
                    Err(e) => println!("--> Gagal simpan ke disk: {}", e),
                }
            }
        }

        // Validasi Term & Commit Index (waiting)
        let reply = AppendEntriesResponse {
            term: 1, // sementara hardcoded
            success: true,
        };

        Ok(Response::new(reply))
    }
}