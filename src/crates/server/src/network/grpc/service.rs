use tonic::{Request, Response, Status};
use std::sync::Arc;
use prost::Message; // Trait untuk encode/decode

use crate::storage::sled_store::DiskStorage;
use crate::storage::StorageEngine;

use super::raft_proto::raft_service_server::RaftService;
use super::raft_proto::{
    AppendEntriesRequest, AppendEntriesResponse, 
    VoteRequest, VoteResponse, 
    JoinRequest, JoinResponse
};

#[derive(Debug)]
pub struct RaftServiceManager {
    storage: Arc<DiskStorage>, 
}

impl RaftServiceManager {
    pub fn new(storage: Arc<DiskStorage>) -> Self {
        Self { storage }
    }
}

#[tonic::async_trait]
impl RaftService for RaftServiceManager {
    async fn request_vote(
        &self,
        request: Request<VoteRequest>,
    ) -> Result<Response<VoteResponse>, Status> {
        let req = request.into_inner();
        println!("[gRPC] RequestVote dari Candidate ID: {}", req.candidate_id);

        // TODO: Integrasi dengan core::consensus::election::ElectionHandler
        // Saat ini kita return dummy agar compile
        let reply = VoteResponse {
            term: 0, 
            vote_granted: false, 
        };

        Ok(Response::new(reply))
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let req = request.into_inner();

        if req.entries.is_empty() {
            println!("[gRPC] Heartbeat dari Leader ID: {}", req.leader_id);
        } else {
            println!("[gRPC] AppendEntries: {} entries", req.entries.len());
            
            // Contoh penggunaan logic storage teman yang sudah diadaptasi
            for entry in &req.entries {
                // Konversi entry proto ke bytes agar bisa disimpan oleh DiskStorage
                // Catatan: Ini cara naive, idealnya StorageEngine menerima struct LogEntry
                // tapi karena kontrak Trait kita menerima &[u8], kita encode dulu.
                let mut bytes = Vec::new();
                if let Err(e) = entry.encode(&mut bytes) {
                    println!("Failed encode log: {}", e);
                    continue;
                }
                
                // Panggil trait method
                match self.storage.append_log(entry.index, &bytes) {
                    Ok(_) => println!("--> Log Index {} tersimpan di disk.", entry.index),
                    Err(e) => println!("--> Gagal simpan ke disk: {}", e),
                }
            }
        }

        // TODO: Integrasi dengan core::consensus::replication::ReplicationHandler
        let reply = AppendEntriesResponse {
            term: 0,
            success: true,
            conflict_index: 0,
            conflict_term: 0,
        };

        Ok(Response::new(reply))
    }

    async fn join_cluster(
        &self,
        request: Request<JoinRequest>,
    ) -> Result<Response<JoinResponse>, Status> {
        let req = request.into_inner();
        println!("[gRPC] JoinRequest dari Node ID: {}", req.node_id);

        // TODO: Implementasi Membership Change
        // 1. Cek apakah saya Leader
        // 2. Jika ya, tambahkan ke config dan replicate
        // 3. Jika tidak, return leader_hint

        Ok(Response::new(JoinResponse {
            success: false,
            leader_hint: "Unknown".to_string(),
            current_config: Vec::new(),
        }))
    }
}