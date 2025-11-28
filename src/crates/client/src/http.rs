use common::dto::{ClientCmd, ClientResponse};
use anyhow::Result;

pub struct RaftHttpClient {
    /// Alamat node yang saat ini dianggap leader
    current_leader: String,
}

impl RaftHttpClient {
    pub fn new(seed_node: String) -> Self {
        Self { current_leader: seed_node }
    }

    /**
     * Mengirim command ke cluster dengan auto-redirect logic
     * @param cmd Command (SET/GET)
     */
    pub async fn send_command(&mut self, cmd: ClientCmd) -> Result<ClientResponse> {
        // Logic:
        // 1. POST to self.current_leader
        // 2. If Success: return
        // 3. If Redirect: update self.current_leader -> retry
        // 4. If Timeout/Error: pick random other node -> retry
        todo!()
    }
}