use serde::{Deserialize, Serialize};

/**
 * Jenis-jenis event yang dapat dikirim ke monitor
 * Digunakan untuk kategorisasi dan pemrosesan event yang berbeda
 */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EventType {
    /// Log teks biasa untuk debugging dan informasi umum
    Log,
    /// Perubahan state node (role/term)
    StateChange,
    /// Pengiriman atau penerimaan heartbeat antar node
    Heartbeat,
    /// Event terkait proses pemilihan leader
    Election,
    /// Log yang dihasilkan oleh kontainer Docker
    DockerLog,
    /// Event ketika log baru ditambahkan ke Raft log
    RaftLogEntry,
    /// Event ketika data key-value di-update di state machine
    KvUpdate,
}

/**
 * Struktur data yang dikirim via TCP Stream dari Node ke Manager
 * Merepresentasikan sebuah event yang terjadi dalam sistem Raft
 */
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitorEvent {
    /// Unix timestamp dalam milidetik saat event terjadi
    pub timestamp: u64,
    /// ID Node pengirim (contoh: "node-1")
    pub node_id: String,
    /// Jenis event yang terjadi
    pub event_type: EventType,
    /// Payload detail dalam format JSON yang fleksibel
    pub payload: serde_json::Value,
}