use std::collections::HashMap;

use sled::{Db, Tree};
use anyhow::{Result, anyhow};
use serde::{Serialize, Deserialize};
use super::StorageEngine;

/**
 * Struktur untuk menyimpan Hard State Raft
 * Hard State terdiri dari current term dan voted_for
 * Struktur ini diserialize menggunakan bincode
 */
#[derive(Serialize, Deserialize, Debug, Clone)]
struct HardState {
    pub current_term: u64,      // Current term Raft
    pub voted_for: Option<u64>, // ID node yang di-vote di term ini
}

/**
 * Implementasi StorageEngine menggunakan Sled (Embedded Database)
 * 
 * Menggunakan Tree terpisah untuk isolasi data:
 * - log_tree: Menyimpan log entries dengan key berupa index (u64 big-endian)
 * - state_tree: Menyimpan hard state (term dan voted_for)
 * - kv_tree: Menyimpan data aplikasi (key-value)
 * - peers_tree: Menyimpan informasi peer (ID dan alamat)
 * 
 * Isolasi tree mencegah tabrakan key dan menjamin iterasi yang benar
 */
#[derive(Clone, Debug)]
pub struct DiskStorage {
    db: Db,             // Instance database utama (handle)
    log_tree: Tree,     // Namespace khusus Log Entry (Key: u64 BigEndian)
    state_tree: Tree,   // Namespace khusus HardState (Metadata Raft)
    kv_tree: Tree,      // Namespace khusus Data Aplikasi (Key-Value)
    peers_tree: Tree,   // Namespace khusus Peer Information
}

impl DiskStorage {
    /**
     * Membuat instance baru DiskStorage
     * @param path Path ke direktori database sled
     * @return Instance DiskStorage yang siap digunakan
     */
    pub fn new(path: &str) -> Result<Self> {
        // Buka database dan buat tree terpisah untuk setiap jenis data
        let db = sled::open(path)?;
        let log_tree = db.open_tree("logs")?;
        let state_tree = db.open_tree("state")?;
        let kv_tree = db.open_tree("kv")?;
        let peers_tree = db.open_tree("peers")?;

        Ok(Self { 
            db, 
            log_tree, 
            state_tree, 
            kv_tree,
            peers_tree
        })
    }

    // Memuat hard state dari storage
    fn load_hard_state(&self) -> Result<HardState> {
        match self.state_tree.get("hard_state")? {
            Some(data) => {
                let decoded: HardState = bincode::deserialize(&data)?;
                Ok(decoded)
            },
            None => Ok(HardState { current_term: 0, voted_for: None }),
        }
    }
}

impl StorageEngine for DiskStorage {
    fn save_hard_state(&self, term: u64, voted_for: Option<u64>) -> Result<()> {
        println!("[STORAGE] Persisting HardState: Term={}, VotedFor={:?}", term, voted_for);
        let state = HardState { current_term: term, voted_for };
        let encoded = bincode::serialize(&state)?;
        self.state_tree.insert("hard_state", encoded)?;
        self.state_tree.flush()?;  // Ensure durability
        Ok(())
    }

    // --- Metadata Implementation (State Tree) ---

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

    // --- Log Implementation (Log Tree) ---

    fn append_log(&self, index: u64, entry: &[u8]) -> Result<()> {
        println!("[STORAGE] Appending Log Index={}", index);
        // Convert index ke big-endian untuk lexicographical order
        let key = index.to_be_bytes();
        self.log_tree.insert(key, entry)?;
        Ok(())
    }

    fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>> {
        let key = index.to_be_bytes();
        match self.log_tree.get(key)? {
            Some(data) => Ok(Some(data.to_vec())),
            None => Ok(None),
        }
    }

    fn last_log_index(&self) -> Result<u64> {
        match self.log_tree.last()? {
            Some((key, _)) => {
                // Pastikan key valid u64 bytes
                if key.len() == 8 {
                    let bytes: [u8; 8] = key[0..8].try_into().unwrap_or([0; 8]);
                    Ok(u64::from_be_bytes(bytes))
                } else {
                    Err(anyhow!("Corrupt Log Index Key"))
                }
            },
            None => Ok(0), // Log kosong
        }
    }

    fn delete_logs_from(&self, from_index: u64) -> Result<()> {
        let from_key = from_index.to_be_bytes();
        
        // 1. Collect semua key yang akan dihapus
        let keys_to_remove: Vec<sled::IVec> = self.log_tree
            .range(from_key..)
            .keys()
            .filter_map(|res| res.ok())
            .collect();

        // 2. Hapus semua key yang sudah dikumpulkan
        for key in keys_to_remove {
            self.log_tree.remove(&key)?;
        }
        
        // 3. Flush untuk konsistensi disk
        self.log_tree.flush()?;
        Ok(())
    }

    // --- KV State Machine Implementation (KV Tree) ---

    fn apply_kv(&self, key: &str, value: &str) -> Result<()> {
        self.kv_tree.insert(key, value.as_bytes())?;
        self.kv_tree.flush()?;
        Ok(())
    }
    
    fn get_kv(&self, key: &str) -> Result<Option<String>> {
        match self.kv_tree.get(key)? {
            Some(data) => Ok(Some(String::from_utf8(data.to_vec())?)),
            None => Ok(None),
        }
    }

    fn delete_kv(&self, key: &str) -> Result<()> {
        self.kv_tree.remove(key)?;
        self.kv_tree.flush()?;
        Ok(())
    }

    fn get_all_kv(&self) -> Result<HashMap<String, String>> {
        let mut map = HashMap::new();
        
        // Iterasi seluruh item di kv_tree dan convert ke string
        for item in self.kv_tree.iter() {
            let (k, v) = item?;
            let key_str = String::from_utf8(k.to_vec())
                .map_err(|e| anyhow!("Invalid UTF-8 Key: {}", e))?;
            let val_str = String::from_utf8(v.to_vec())
                .map_err(|e| anyhow!("Invalid UTF-8 Value: {}", e))?;
            map.insert(key_str, val_str);
        }
        
        Ok(map)
    }

    // --- Peer Management Implementation ---

    fn save_peer(&self, node_id: u64, addr: String) -> Result<()> {
        let key = node_id.to_be_bytes();
        self.peers_tree.insert(key, addr.as_bytes())?;
        self.peers_tree.flush()?;
        Ok(())
    }

    fn get_peers(&self) -> Result<HashMap<u64, String>> {
        let mut peers = HashMap::new();
        
        // Parse semua peer dari storage
        for item in self.peers_tree.iter() {
            let (k, v) = item?;
            let bytes = k.to_vec();
            if bytes.len() != 8 { continue; }
            let id = u64::from_be_bytes(bytes.try_into().unwrap());
            let addr = String::from_utf8(v.to_vec())?;
            peers.insert(id, addr);
        }
        Ok(peers)
    }
}