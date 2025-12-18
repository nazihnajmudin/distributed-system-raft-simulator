pub mod sled_store;

use std::{collections::HashMap, fmt::Debug};

use anyhow::Result;

/**
 * Interface untuk Persistence Layer
 * Memastikan Log dan State tersimpan aman di disk.
 */
pub trait StorageEngine: Send + Sync + Debug {
    /// @return Current Term yang tersimpan
    fn get_term(&self) -> Result<u64>;
    
    /// @param term Term baru untuk disimpan
    fn set_term(&self, term: u64) -> Result<()>;

    /// @return ID node yang kita vote di term ini
    fn get_voted_for(&self) -> Result<Option<u64>>;

    /// @param node_id ID node yang kita vote
    fn set_voted_for(&self, node_id: Option<u64>) -> Result<()>;

    /// Atomic Persistence untuk Hard State
    fn save_hard_state(&self, term: u64, voted_for: Option<u64>) -> Result<()>;

    /// @param entry Log entry binary (protobuf serialized)
    fn append_log(&self, index: u64, entry: &[u8]) -> Result<()>;

    /// @param index Index log yang ingin diambil
    /// @return Log entry binary
    fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>>;

    /// @return Index log terakhir yang tersimpan
    fn last_log_index(&self) -> Result<u64>;

    /// Menghapus log mulai dari index tertentu sampai akhir (Log Truncation)
    fn delete_logs_from(&self, from_index: u64) -> Result<()>;

    /// Menyimpan state machine aplikasi (Key-Value)
    /// @param key Kunci data
    /// @param value Nilai data
    fn apply_kv(&self, key: &str, value: &str) -> Result<()>;
    
    fn get_kv(&self, key: &str) -> Result<Option<String>>;
    fn delete_kv(&self, key: &str) -> Result<()>;

    fn get_all_kv(&self) -> Result<HashMap<String, String>>;

    // [BARU] Manajemen Peers Persisten
    // Menyimpan info peer (ID & Address) ke disk
    fn save_peer(&self, node_id: u64, addr: String) -> Result<()>;
    
    // Mengambil semua peer yang tersimpan
    fn get_peers(&self) -> Result<HashMap<u64, String>>;
}