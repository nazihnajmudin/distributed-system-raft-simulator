pub mod sled_store;

use std::{collections::HashMap, fmt::Debug};

use anyhow::Result;

/**
 * Interface untuk Persistence Layer
 * Memastikan Log dan State tersimpan aman di disk.
 */
pub trait StorageEngine: Send + Sync + Debug {
    /// Mengambil current term yang tersimpan di disk
    /// @return Current Term yang tersimpan
    fn get_term(&self) -> Result<u64>;
    
    /// Menyimpan term baru ke disk
    /// @param term Term baru untuk disimpan
    fn set_term(&self, term: u64) -> Result<()>;

    /// Mengambil ID node yang kita vote di term ini
    /// @return ID node yang kita vote di term ini
    fn get_voted_for(&self) -> Result<Option<u64>>;

    /// Menyimpan ID node yang kita vote untuk term ini
    /// @param node_id ID node yang kita vote
    fn set_voted_for(&self, node_id: Option<u64>) -> Result<()>;

    /// Atomic Persistence untuk Hard State
    /// Menyimpan term dan voted_for dalam satu operasi atomik
    /// @param term Term yang akan disimpan
    /// @param voted_for ID node yang kita vote
    fn save_hard_state(&self, term: u64, voted_for: Option<u64>) -> Result<()>;

    /// Menambahkan log entry baru ke storage
    /// @param index Index log entry
    /// @param entry Log entry binary (protobuf serialized)
    fn append_log(&self, index: u64, entry: &[u8]) -> Result<()>;

    /// Mengambil log entry berdasarkan index
    /// @param index Index log yang ingin diambil
    /// @return Log entry binary
    fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>>;

    /// Mengambil index log terakhir yang tersimpan
    /// @return Index log terakhir yang tersimpan
    fn last_log_index(&self) -> Result<u64>;

    /// Menghapus log mulai dari index tertentu sampai akhir (Log Truncation)
    /// Digunakan ketika leader mengirim log yang konflik dengan follower
    /// @param from_index Index awal yang akan dihapus
    fn delete_logs_from(&self, from_index: u64) -> Result<()>;

    /// Menyimpan state machine aplikasi (Key-Value)
    /// @param key Kunci data
    /// @param value Nilai data
    fn apply_kv(&self, key: &str, value: &str) -> Result<()>;
    
    /// Mengambil nilai dari state machine berdasarkan kunci
    /// @param key Kunci data
    /// @return Nilai data jika ditemukan
    fn get_kv(&self, key: &str) -> Result<Option<String>>;
    
    /// Menghapus data dari state machine berdasarkan kunci
    /// @param key Kunci data yang akan dihapus
    fn delete_kv(&self, key: &str) -> Result<()>;

    /// Mengambil semua data dari state machine
    /// @return HashMap berisi semua key-value pairs
    fn get_all_kv(&self) -> Result<HashMap<String, String>>;

    /// Menyimpan info peer (ID & Address) ke disk
    /// @param node_id ID node peer
    /// @param addr Alamat gRPC peer
    fn save_peer(&self, node_id: u64, addr: String) -> Result<()>;
    
    /// Mengambil semua peer yang tersimpan di disk
    /// @return HashMap berisi ID dan alamat semua peer
    fn get_peers(&self) -> Result<HashMap<u64, String>>;
}