use std::collections::{HashMap, HashSet};
use serde::{Deserialize, Serialize};
use std::time::Instant;

/**
 * Enum Role Node dalam Raft
 */
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/**
 * Menyimpan semua state Raft (Persistent & Volatile)
 * Struct ini membungkus data agar Node lebih bersih.
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct RaftState {
    /**
     * Persistent State
     * (Disimpan juga di Storage, ini buat cache memory)
     */
    /// Term saat ini (monotonically increasing)
    pub current_term: u64,
    /// ID kandidat yang menerima vote dari node ini di term saat ini
    pub voted_for: Option<u64>,

    /**
     * Volatile State (Semua Node)
     */
    /// Index log tertinggi yang diketahui telah dicommit
    pub commit_index: u64,
    /// Index log tertinggi yang telah diaplikasikan ke State Machine
    pub last_applied: u64,
    /// Role saat ini
    pub role: RaftRole,
    /// ID dari Leader yang diketahui saat ini (untuk redirect client)
    pub leader_id: Option<u64>,
    /// Daftar alamat/ID peers dalam cluster
    pub peers: HashSet<u64>,

    /** 
     * Volatile (Candidate Only)
     */
    /// Set ID node yang memberikan vote pada term ini
    pub votes_received: HashSet<u64>, 

    /**
     * Volatile State (Leader Only)
     */
    /// Index log entry berikutnya yang akan dikirim ke setiap server
    /// Map<NodeId, NextIndex>
    pub next_index: HashMap<u64, u64>,
    /// Index log entry tertinggi yang diketahui telah direplikasi di server tersebut
    /// Map<NodeId, MatchIndex>
    pub match_index: HashMap<u64, u64>,

    // [BARU] Melacak waktu terakhir kita menerima respon dari Peer
    // Digunakan untuk Linearizable Read (Lease Check)
    // Field ini tidak perlu disimpan ke disk (Skip Serialization)
    #[serde(skip)]
    pub last_ack: HashMap<u64, Instant>,
}

impl RaftState {
    /// Membuat state awal (default: Follower)
    pub fn new(peers: HashSet<u64>) -> Self {
        let mut next_index = HashMap::new();
        let mut match_index = HashMap::new();
        let last_log_index = 0; // Ambil dari storage saat init

        // Init next_index dan match_index untuk Leader (peers.len() + 1 karena diri sendiri)
        for peer_id in &peers {
            next_index.insert(*peer_id, last_log_index + 1);
            match_index.insert(*peer_id, 0);
        }
        
        Self {
            current_term: 0,
            voted_for: None,
            commit_index: 0,
            last_applied: 0,
            role: RaftRole::Follower,
            leader_id: None,
            peers,
            votes_received: HashSet::new(),
            next_index,
            match_index,
            last_ack: HashMap::new(),
        }
    }

    /// Helper untuk mengetahui apakah node ini Leader
    pub fn is_leader(&self) -> bool {
        self.role == RaftRole::Leader
    }
}