use anyhow::Result;
// use crate::proto::{VoteRequest, VoteResponse};  // TODO: Generate proto first

// NAZIH

// Temporary placeholder until proto is generated
// pub struct VoteRequest;
// pub struct VoteResponse;

/**
 * Trait untuk menangani logika Pemilihan Leader (Election)
 */
#[tonic::async_trait]
pub trait ElectionHandler {
    /**
     * Memulai proses election:
     * 1. Increment current_term
     * 2. Vote diri sendiri
     * 3. Reset timer
     * 4. Broadcast RequestVote RPC ke semua peer
     */
    async fn startElection(&self) -> Result<()>;

    /**
     * Menangani RequestVote RPC yang masuk dari Candidate lain
     * @param request Data request vote (term, candidate_id, last_log...)
     * @return VoteResponse (term, vote_granted)
     */
    async fn handleRequestVote(&self, request: crate::network::grpc::raft_proto::VoteRequest) -> Result<crate::network::grpc::raft_proto::VoteResponse>;

    /**
     * Menangani response vote dari peer
     * @param peer_id ID peer yang merespons
     * @param response VoteResponse
     */
    async fn onVoteResponse(&self, peer_id: u64, response: crate::network::grpc::raft_proto::VoteResponse) -> Result<()>;
}

// Implementasi akan dilakukan pada Struct `RaftNode` atau struct khusus `ConsensusModule`
// yang memegang referensi ke `RaftNode`.