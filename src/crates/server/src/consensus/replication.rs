use anyhow::Result;
// use crate::proto::{AppendEntriesRequest, AppendEntriesResponse};  // TODO: Generate proto first

// NAZIH

// Temporary placeholder until proto is generated
// pub struct AppendEntriesRequest;
// pub struct AppendEntriesResponse;

/**
 * Trait untuk menangani Replikasi Log dan Heartbeat
 */
#[tonic::async_trait]
pub trait ReplicationHandler {
    /**
     * (Leader Only) Mengirim AppendEntries (Heartbeat atau Data) ke semua follower
     * Harus menghandle retry dan backoff jika network fail.
     */
    async fn sendAppendEntries(&self) -> Result<()>;

    /**
     * Menangani AppendEntries RPC yang masuk dari Leader
     * @param request Data log/heartbeat
     * @return AppendEntriesResponse (success, term, conflict_index)
     */
    async fn handleAppendEntries(&self, request: crate::network::grpc::raft_proto::AppendEntriesRequest) -> Result<crate::network::grpc::raft_proto::AppendEntriesResponse>;

    /**
     * (Leader Only) Logika ketika mendapat response sukses/gagal dari follower
     * Jika sukses: update match_index & next_index, cek commit index
     * Jika gagal: kurangi next_index, retry
     */
    async fn onAppendEntriesResponse(&self, peer_id: u64, response: crate::network::grpc::raft_proto::AppendEntriesResponse) -> Result<()>;
    
    /// Menerapkan log yang sudah commit ke State Machine (KV Store)
    async fn applyToStateMachine(&self) -> Result<()>;
}