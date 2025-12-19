use crate::network::grpc::raft_proto::{VoteResponse, AppendEntriesResponse};
use common::dto::ClientCmd;
use tokio::sync::oneshot;
use common::dto::ClientResponse;

/**
 * Enum yang merepresentasikan event internal dalam sistem Raft
 * Digunakan untuk komunikasi antara komponen-komponen dalam node
 */
#[derive(Debug)]
pub enum InternalEvent {
    /**
     * Event yang diterima saat node mendapatkan respons vote dari peer
     * Digunakan dalam proses pemilihan leader
     */
    VoteResult {
        peer_id: u64,           // ID peer yang mengirim respons
        response: VoteResponse, // Respons vote dari peer
    },

    /**
     * Event yang diterima saat node mendapatkan respons append entries dari peer
     * Digunakan dalam proses replikasi log
     */
    AppendEntriesResult {
        peer_id: u64,                   // ID peer yang mengirim respons
        response: AppendEntriesResponse,// Respons append entries dari peer
        msg_match_index: u64,           // Index log terakhir yang dikirim dalam request
    },
    
    /**
     * Event yang diterima saat client mengirim command melalui REST API
     * Command akan diproses oleh leader dan direplikasi ke followers
     */
    ClientCommand {
        cmd: ClientCmd,                     // Command dari client (SET/DEL/GET)
        tx: oneshot::Sender<ClientResponse>,// Channel untuk mengirim respons ke HTTP handler
    },

    /**
     * Event timer tick untuk trigger periodic actions
     * Dipicu oleh timer eksternal untuk memeriksa timeout
     */
    Tick,

    /**
     * Event untuk memulai shutdown graceful
     * Menghentikan semua operasi dengan aman sebelum node dimatikan
     */
    Shutdown,
}