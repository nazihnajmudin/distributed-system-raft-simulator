pub mod sled_store;

use anyhow::Result;
use crate::core::state::RaftTerm;

/**
 * Interface untuk Persistence Layer
 * Memastikan Log dan State tersimpan aman di disk.
 */
pub trait StorageEngine: Send + Sync {
    /// @return Current Term yang tersimpan
    fn get_term(&self) -> Result<u64>;
    
    /// @param term Term baru untuk disimpan
    fn set_term(&self, term: u64) -> Result<()>;

    /// @return ID node yang kita vote di term ini
    fn get_voted_for(&self) -> Result<Option<String>>;

    /// @param node_id ID node yang kita vote
    fn set_voted_for(&self, node_id: Option<String>) -> Result<()>;

    /// @param entry Log entry binary (protobuf serialized)
    fn append_log(&self, entry: &[u8]) -> Result<()>;

    /// @param index Index log yang ingin diambil
    /// @return Log entry binary
    fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>>;

    /// @return Index log terakhir yang tersimpan
    fn last_log_index(&self) -> Result<u64>;

    /// Menyimpan state machine aplikasi (Key-Value)
    /// @param key Kunci data
    /// @param value Nilai data
    fn apply_kv(&self, key: &str, value: &str) -> Result<()>;
    
    fn get_kv(&self, key: &str) -> Result<Option<String>>;
}