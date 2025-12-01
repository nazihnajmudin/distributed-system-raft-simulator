use super::StorageEngine;
use sled::Db;
use anyhow::Result;

/**
 * Implementasi StorageEngine menggunakan Sled (Embedded DB)
 */
pub struct SledStore {
    db: Db, // Instance database sled
}

impl SledStore {
    // Membuka atau membuat database di path tertentu
    pub fn new(path: &str) -> Result<Self> {
        // Implementasi dummy untuk inisialisasi
        let db = sled::open(path)?;
        Ok(Self { db })
    }
}

// Implementasi trait StorageEngine untuk SledStore
impl StorageEngine for SledStore {
    fn get_term(&self) -> Result<u64> { todo!() }
    fn set_term(&self, term: u64) -> Result<()> { todo!() }
    fn get_voted_for(&self) -> Result<Option<String>> { todo!() }
    fn set_voted_for(&self, node_id: Option<String>) -> Result<()> { todo!() }
    fn append_log(&self, entry: &[u8]) -> Result<()> { todo!() }
    fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>> { todo!() }
    fn last_log_index(&self) -> Result<u64> { todo!() }
    fn apply_kv(&self, key: &str, value: &str) -> Result<()> { todo!() }
    fn get_kv(&self, key: &str) -> Result<Option<String>> { todo!() }
}