use anyhow::Result;

use crate::network::grpc::raft_proto::{AppendEntriesRequest, AppendEntriesResponse};

/**
 * Trait untuk menangani Replikasi Log dan Heartbeat
 */
#[tonic::async_trait]
pub trait ReplicationHandler {
    /**
     * (Leader Only) Mengirim AppendEntries (Heartbeat atau Data) ke semua follower
     * Harus menghandle retry dan backoff jika network fail.
     */
    async fn send_append_entries(&self) -> Result<()>;

    /**
     * Menangani AppendEntries RPC yang masuk dari Leader
     * @param request Data log/heartbeat
     * @return AppendEntriesResponse (success, term, conflict_index)
     */
    async fn handle_append_entries(&self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse>;

    /**
     * (Leader Only) Logika ketika mendapat response sukses/gagal dari follower
     * Jika sukses: update match_index & next_index, cek commit index
     * Jika gagal: kurangi next_index, retry
     */
    async fn on_append_entries_response(&self, peer_id: String, response: AppendEntriesResponse) -> Result<()>;
    
    /// Menerapkan log yang sudah commit ke State Machine (KV Store)
    async fn apply_to_state_machine(&self) -> Result<()>;
}