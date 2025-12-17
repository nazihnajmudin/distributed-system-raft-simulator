pub mod sled_store;

// WAFI

use anyhow::Result;
// use crate::core::state::RaftTerm;  // TODO: Define if needed

/**
 * Interface untuk Persistence Layer
 * Memastikan Log dan State tersimpan aman di disk.
 */
pub trait StorageEngine: Send + Sync + std::fmt::Debug {
    /// @return Current Term yang tersimpan
    fn getTerm(&self) -> Result<u64>;
    
    /// @param term Term baru untuk disimpan
    fn setTerm(&self, term: u64) -> Result<()>;

    /// @return ID node yang kita vote di term ini
    fn getVotedFor(&self) -> Result<Option<String>>;

    /// @param node_id ID node yang kita vote
    fn setVotedFor(&self, node_id: Option<String>) -> Result<()>;

    /// @param entry Log entry binary (protobuf serialized)
    fn appendLog(&self, entry: &[u8]) -> Result<()>;

    /// @param index Index log yang ingin diambil
    /// @return Log entry binary
    fn getLog(&self, index: u64) -> Result<Option<Vec<u8>>>;

    /// @return Index log terakhir yang tersimpan
    fn lastLogIndex(&self) -> Result<u64>;

    /// Menyimpan state machine aplikasi (Key-Value)
    /// @param key Kunci data
    /// @param value Nilai data
    fn applyKv(&self, key: &str, value: &str) -> Result<()>;
    
    fn getKv(&self, key: &str) -> Result<Option<String>>;
}