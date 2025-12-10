use sled::Db;
use anyhow::{Result, anyhow};
use serde::{Serialize, Deserialize};
use super::StorageEngine;

#[derive(Serialize, Deserialize, Debug, Clone)]
struct HardState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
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
    fn save_hard_state(&self, term: u64, voted_for: Option<u64>) -> Result<()> {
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
    fn get_term(&self) -> Result<u64> {
        Ok(self.load_hard_state()?.current_term)
    }

    fn set_term(&self, term: u64) -> Result<()> {
        let mut state = self.load_hard_state()?;
        state.current_term = term;
        self.save_hard_state(state.current_term, state.voted_for)
    }

    fn get_voted_for(&self) -> Result<Option<u64>> {
        Ok(self.load_hard_state()?.voted_for)
    }

    fn set_voted_for(&self, node_id: Option<u64>) -> Result<()> {
        let mut state = self.load_hard_state()?;
        state.voted_for = node_id;
        self.save_hard_state(state.current_term, state.voted_for)
    }

    fn append_log(&self, index: u64, entry: &[u8]) -> Result<()> {
        let key = index.to_be_bytes();
        self.db.insert(key, entry)?;
        // TODO: Update 'last_index' metadata secara atomik agar performa last_log_index() cepat
        Ok(())
    }

    fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>> {
        let key = index.to_be_bytes();
        match self.db.get(key)? {
            Some(data) => Ok(Some(data.to_vec())),
            None => Ok(None),
        }
    }

    fn last_log_index(&self) -> Result<u64> {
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

    fn apply_kv(&self, _key: &str, _value: &str) -> Result<()> {
        // TODO: Implementasi KV Store (State Machine)
        todo!("Implementasi apply_kv belum ada")
    }
    
    fn get_kv(&self, _key: &str) -> Result<Option<String>> {
        // TODO: Implementasi KV Store (State Machine)
        todo!("Implementasi get_kv belum ada")
    }
}