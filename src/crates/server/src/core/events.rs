use crate::network::grpc::raft_proto::{VoteResponse, AppendEntriesResponse};
use common::dto::ClientCmd;
use tokio::sync::oneshot;
use common::dto::ClientResponse;

#[derive(Debug)]
pub enum InternalEvent {
    /**
     * Event saat node menerima respons vote dari peer
     */
    VoteResult {
        peer_id: u64,
        response: VoteResponse,
    },

    /**
     * Event saat node menerima respons append entries dari peer
     */
    AppendEntriesResult {
        peer_id: u64,
        response: AppendEntriesResponse,
        /// Index log terakhir yang dikirim dalam request ini
        msg_match_index: u64,
    },
    
    /**
     * Event saat Client (REST API) mengirim command (SET/DEL/etc)
     * Dilengkapi oneshot channel untuk membalas ke HTTP handler
     */
    ClientCommand {
        cmd: ClientCmd,
        tx: oneshot::Sender<ClientResponse>,
    },

    Tick,

    /**
     * Trigger shutdown graceful
     */
    Shutdown,
}