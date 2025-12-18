use serde::{Deserialize, Serialize};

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
 * Response standar ke Client
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct ClientResponse {
    pub success: bool,
    pub data: Option<String>,
    pub error: Option<String>,
    /// Jika node ini bukan leader, beri alamat leader
    pub leader_redirect: Option<String>,
}

/**
 * Payload untuk endpoint Admin Join (Manager -> Node Baru)
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct AdminJoinCmd {
    /// Alamat leader yang diketahui Manager (e.g., "http://node-1:50051")
    pub leader_addr: String,
}

// [BARU] Response dari Manager saat Node bertanya "Siapa saja di cluster?"
#[derive(Debug, Serialize, Deserialize)]
pub struct ClusterInfo {
    pub leader_id: Option<u64>,
    pub nodes: Vec<NodeInfo>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: u64,
    pub ip: String,
    pub status: String,
}