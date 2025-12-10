use sled::Db;
use std::error::Error;
use std::sync::Arc;
use bincode;
use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct HardState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
}

#[derive(Clone)]
pub struct DiskStorage {
    db: Db,
}

impl DiskStorage {
    pub fn new(path: &str) -> Result<Self, Box<dyn Error>> {
        let db = sled::open(path)?;
        Ok(Self { db })
    }

    // -- Hard State (Term & Vote) -- 
    pub fn save_hard_state(&self, term: u64, voted_for: Option<u64>) -> Result<(), Box<dyn Error>> {
        let state = HardState { current_term: term, voted_for };
        let encoded = bincode::serialize(&state)?;

        self.db.insert("hard_state", encoded)?;
        self.db.flush()?;
        Ok(())
    }

    pub fn load_hard_state(&self) -> Result<HardState, Box<dyn Error>> {
        match self.db.get("hard_state")? {
            Some(data) => {
                let decoded: HardState = bincode::deserialize(&data)?;
                Ok(decoded)
            },
            None => {
                Ok(HardState { current_term: 0, voted_for: None })
            }
        }
    }

    // --- Log Entries ---
    pub fn save_log(&self, index: u64, entry_bytes: &[u8]) -> Result<(), Box<dyn Error>> {
        let key = index.to_be_bytes(); 
        self.db.insert(key, entry_bytes)?;
        Ok(())
    }

    pub fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>, Box<dyn Error>> {
        let key = index.to_be_bytes();
        match self.db.get(key)? {
            Some(data) => Ok(Some(data.to_vec())),
            None => Ok(None),
        }
    }

    pub fn get_last_index(&self) -> Result<u64, Box<dyn Error>> {
        match self.db.last()? {
            Some((key, _)) => {
                let bytes: [u8; 8] = key[0..8].try_into()?;
                Ok(u64::from_be_bytes(bytes))
            },
            None => Ok(0),
        }
    }
}