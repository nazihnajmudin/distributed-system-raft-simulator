use serde::{Deserialize, Serialize};

// WAFI

/**
 * Struct untuk interaksi Client (HTTP) ke Server
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct ClientCmd {
    /// Operasi: "GET", "SET", "DELETE"
    pub op: String,
    /// Key data
    pub key: String,
    /// Value data (Opsional untuk GET/DELETE)
    pub value: Option<String>,
}

/**
 * Respon standar ke Client
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct ClientResponse {
    pub success: bool,
    pub data: Option<String>,
    pub error: Option<String>,
    /// Jika node ini bukan leader, berikan alamat leader
    pub leader_redirect: Option<String>,
}

/**
 * Payload untuk endpoint Admin Join (Manager -> Node Baru)
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct AdminJoinCmd {
    /// Alamat leader yang diketahui Manager (contoh: "http://node-1:50051")
    pub leader_addr: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AdminLeaveCmd {
    /// ID Node yang akan dihapus dari cluster (string atau numerik)
    pub node_id: String,
}
