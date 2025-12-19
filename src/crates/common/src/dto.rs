use serde::{Deserialize, Serialize};

/**
 * Struct untuk command dari client ke server Raft
 * Digunakan untuk operasi read/write pada key-value store
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct ClientCmd {
    /// Jenis operasi: "set", "get", "del", "append", "strln"
    pub op: String,
    /// Key data yang akan dioperasikan
    pub key: String, 
    /// Value data (required untuk set/append, optional untuk lainnya)
    pub value: Option<String>, 
}

/**
 * Response standar dari server Raft ke client
 * Digunakan untuk semua operasi HTTP/REST API
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct ClientResponse {
    /// Status keberhasilan operasi
    pub success: bool,
    /// Data hasil operasi (nilai untuk get, panjang untuk strln, dll)
    pub data: Option<String>,
    /// Pesan error jika operasi gagal
    pub error: Option<String>,
    /// Alamat leader untuk redirect jika node bukan leader
    pub leader_redirect: Option<String>,
}

/**
 * Payload untuk endpoint admin join
 * Digunakan oleh Manager untuk menginstruksikan node baru bergabung
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct AdminJoinCmd {
    /// Alamat leader target yang diketahui Manager
    pub leader_addr: String,
}

/**
 * Response dari Manager saat node meminta informasi cluster
 * Digunakan untuk service discovery dan dynamic membership
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct ClusterInfo {
    /// ID leader saat ini jika diketahui
    pub leader_id: Option<u64>,
    /// Daftar semua node dalam cluster
    pub nodes: Vec<NodeInfo>,
}

/**
 * Informasi tentang satu node dalam cluster
 * Digunakan dalam ClusterInfo untuk representasi peer nodes
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct NodeInfo {
    /// ID unik node dalam cluster
    pub id: u64,
    /// Alamat IP atau hostname node
    pub ip: String,
    /// Status node: "active", "inactive", "joining", dll
    pub status: String,
}