use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EventType {
    Log,            // Text log biasa
    StateChange,    // Perubahan Role/Term
    Heartbeat,      // Event kirim/terima heartbeat
    Election,       // Event pemilu
    DockerLog,
    // [BARU] Event Data Push
    RaftLogEntry,   // Saat ada log baru di-append
    KvUpdate,       // Saat ada data KV di-apply
}

/**
 * Struktur data yang dikirim via TCP Stream dari Node ke Manager
 */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitorEvent {
    /// Unix timestamp dalam milidetik
    pub timestamp: u64, 
    /// ID Node pengirim (e.g., "node-1")
    pub node_id: String, 
    /// Jenis event
    pub event_type: EventType, 
    /// Payload detail (JSON fleksibel)
    pub payload: serde_json::Value, 
}