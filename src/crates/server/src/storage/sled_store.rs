use std::collections::HashMap;

use sled::{Db, Tree};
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
 * Menggunakan Tree terpisah untuk isolasi Log, State, dan KV data.
 */
#[derive(Clone, Debug)]
pub struct DiskStorage {
    db: Db,          // Instance database utama (handle)
    log_tree: Tree,  // Namespace khusus Log Entry (Key: u64 BigEndian)
    state_tree: Tree,// Namespace khusus HardState (Metadata Raft)
    kv_tree: Tree,   // Namespace khusus Data Aplikasi (Key-Value)
    peers_tree: Tree,
}

impl DiskStorage {
    pub fn new(path: &str) -> Result<Self> {
        let db = sled::open(path)?;
        
        // Membuka tree terpisah untuk setiap jenis data
        // Ini mencegah tabrakan key dan menjamin iterasi yang benar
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

    // -- Hard State (Term & Vote) -- 
    // Disimpan di `state_tree`
    fn save_hard_state(&self, term: u64, voted_for: Option<u64>) -> Result<()> {
        let state = HardState { current_term: term, voted_for };
        let encoded = bincode::serialize(&state)?;
        self.state_tree.insert("hard_state", encoded)?;
        self.state_tree.flush()?; // Flush tree spesifik
        Ok(())
    }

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
        println!("[STORAGE] Persisting HardState: Term={}, VotedFor={:?}", term, voted_for); // LOG
        let state = HardState { current_term: term, voted_for };
        let encoded = bincode::serialize(&state)?;
        self.state_tree.insert("hard_state", encoded)?;
        self.state_tree.flush()?; 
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
        println!("[STORAGE] Appending Log Index={}", index); // LOG
        // Menggunakan Big Endian bytes agar urutan key sesuai urutan angka (lexicographical order)
        let key = index.to_be_bytes();
        self.log_tree.insert(key, entry)?;
        // Kita tidak perlu flush setiap append jika performa diutamakan, 
        // tapi untuk safety Raft, sebaiknya flush atau batch flush.
        // Sled melakukan flush background, tapi kita bisa force jika perlu durable commit.
        Ok(())
    }

    fn get_log(&self, index: u64) -> Result<Option<Vec<u8>>> {
        // println!("[STORAGE] Reading Log Index={}", index);
        let key = index.to_be_bytes();
        match self.log_tree.get(key)? {
            Some(data) => Ok(Some(data.to_vec())),
            None => Ok(None),
        }
    }

    fn last_log_index(&self) -> Result<u64> {
        // Karena `log_tree` HANYA berisi log dengan key u64 big-endian,
        // method .last() dijamin mengembalikan index log tertinggi.
        match self.log_tree.last()? {
            Some((key, _)) => {
                // Pastikan key valid u64 bytes
                if key.len() == 8 {
                    let bytes: [u8; 8] = key[0..8].try_into().unwrap_or([0; 8]);
                    Ok(u64::from_be_bytes(bytes))
                } else {
                    // Seharusnya tidak mungkin terjadi jika isolasi benar
                    Err(anyhow!("Corrupt Log Index Key"))
                }
            },
            None => Ok(0), // Log kosong
        }
    }

    fn delete_logs_from(&self, from_index: u64) -> Result<()> {
        let from_key = from_index.to_be_bytes();
        
        // 1. Scan semua key mulai dari from_index sampai akhir
        // Kita harus mengumpulkan keys dulu (collect) karena tidak bisa iterasi sambil hapus di Sled iterator
        let keys_to_remove: Vec<sled::IVec> = self.log_tree
            .range(from_key..)
            .keys()
            .filter_map(|res| res.ok())
            .collect();

        // 2. Hapus satu per satu
        for key in keys_to_remove {
            self.log_tree.remove(&key)?;
        }
        
        // 3. Flush untuk memastikan konsistensi disk
        self.log_tree.flush()?;
        Ok(())
    }

    // --- KV State Machine Implementation (KV Tree) ---

    fn apply_kv(&self, key: &str, value: &str) -> Result<()> {
        // Tidak perlu prefix "kv:" lagi karena sudah ada di Tree terpisah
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
        
        // Iterasi seluruh item di kv_tree
        for item in self.kv_tree.iter() {
            let (k, v) = item?; // Handle potential Sled error
            
            // Convert bytes ke String (asumsi data valid UTF-8)
            let key_str = String::from_utf8(k.to_vec())
                .map_err(|e| anyhow!("Invalid UTF-8 Key: {}", e))?;
            let val_str = String::from_utf8(v.to_vec())
                .map_err(|e| anyhow!("Invalid UTF-8 Value: {}", e))?;
                
            map.insert(key_str, val_str);
        }
        
        Ok(map)
    }

    // [BARU] Implementasi Persistensi Peer
    fn save_peer(&self, node_id: u64, addr: String) -> Result<()> {
        let key = node_id.to_be_bytes();
        self.peers_tree.insert(key, addr.as_bytes())?;
        self.peers_tree.flush()?;
        Ok(())
    }

    fn get_peers(&self) -> Result<HashMap<u64, String>> {
        let mut peers = HashMap::new();
        for item in self.peers_tree.iter() {
            let (k, v) = item?;
            
            // Parse Key (u64)
            let bytes = k.to_vec();
            if bytes.len() != 8 { continue; }
            let id = u64::from_be_bytes(bytes.try_into().unwrap());
            
            // Parse Value (String Address)
            let addr = String::from_utf8(v.to_vec())?;
            
            peers.insert(id, addr);
        }
        Ok(peers)
    }
}