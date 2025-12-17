use sled::Db;
use anyhow::{Result, anyhow};
use serde::{Serialize, Deserialize};
use super::StorageEngine;

// WAFI

#[derive(Serialize, Deserialize, Debug, Clone)]
struct HardState {
    pub current_term: u64,
    pub voted_for: Option<String>,
}

/**
 * Implementasi StorageEngine menggunakan Sled (Embedded DB)
 */
#[derive(Clone, Debug)]
 pub struct DiskStorage {
    db: Db, // Instance database sled
}

impl DiskStorage {
    pub fn new(path: &str) -> Result<Self> {
        let db = sled::open(path)?;
        Ok(Self { db })
    }

    // -- Hard State (Term & Vote) -- 
    fn save_hard_state(&self, term: u64, voted_for: Option<String>) -> Result<()> {
        let state = HardState { current_term: term, voted_for };
        let encoded = bincode::serialize(&state)?;
        self.db.insert("hard_state", encoded)?;
        self.db.flush()?;
        Ok(())
    }

    fn load_hard_state(&self) -> Result<HardState> {
        match self.db.get("hard_state")? {
            Some(data) => {
                let decoded: HardState = bincode::deserialize(&data)?;
                Ok(decoded)
            },
            None => Ok(HardState { current_term: 0, voted_for: None }),
        }
    }
}

impl StorageEngine for DiskStorage {
    fn getTerm(&self) -> Result<u64> {
        Ok(self.load_hard_state()?.current_term)
    }

    fn setTerm(&self, term: u64) -> Result<()> {
        let mut state = self.load_hard_state()?;
        state.current_term = term;
        self.save_hard_state(state.current_term, state.voted_for)
    }

    fn getVotedFor(&self) -> Result<Option<String>> {
        Ok(self.load_hard_state()?.voted_for)
    }

    fn setVotedFor(&self, node_id: Option<String>) -> Result<()> {
        let mut state = self.load_hard_state()?;
        state.voted_for = node_id;
        self.save_hard_state(state.current_term, state.voted_for)
    }

    fn appendLog(&self, entry: &[u8]) -> Result<()> {
        let index = self.lastLogIndex()? + 1;
        let key = index.to_be_bytes();
        self.db.insert(key, entry)?;
        // TODO: Update 'last_index' metadata secara atomik agar performa last_log_index() cepat
        Ok(())
    }

    fn getLog(&self, index: u64) -> Result<Option<Vec<u8>>> {
        let key = index.to_be_bytes();
        match self.db.get(key)? {
            Some(data) => Ok(Some(data.to_vec())),
            None => Ok(None),
        }
    }

    fn lastLogIndex(&self) -> Result<u64> {
        // TODO: Logic ini perlu dioptimasi. Sled mengurutkan key secara lexicographical byte order.
        // Kita perlu memastikan hanya key log (8 bytes) yang diambil, bukan key metadata lain.
        match self.db.last()? {
            Some((key, _)) => {
                if key.len() == 8 {
                     let bytes: [u8; 8] = key[0..8].try_into().unwrap_or([0;8]);
                     Ok(u64::from_be_bytes(bytes))
                } else {
                    // Fallback jika DB berisi key lain (misal "hard_state") dan log kosong
                    Ok(0)
                }
            },
            None => Ok(0),
        }
    }
    fn applyKv(&self, key: &str, value: &str) -> Result<()> {
        let kv_key = format!("kv:{}", key);
        self.db.insert(kv_key, value.as_bytes())?;
        self.db.flush()?;
        Ok(())
    }
    
    fn getKv(&self, key: &str) -> Result<Option<String>> {
        let kv_key = format!("kv:{}", key);
        match self.db.get(kv_key)? {
            Some(data) => Ok(Some(String::from_utf8(data.to_vec())?)),
            None => Ok(None),
        }
    }
}