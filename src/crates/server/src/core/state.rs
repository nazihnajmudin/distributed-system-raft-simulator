use std::collections::{HashMap, HashSet};
use serde::{Deserialize, Serialize};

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
pub struct RaftState {
    /**
     * Persistent State
     * (Disimpan juga di Storage, ini buat cache memory)
     */
    /// Term saat ini (monotonically increasing)
    pub current_term: u64,
    /// ID kandidat yang menerima vote dari node ini di term saat ini
    pub voted_for: Option<String>,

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
    pub leader_id: Option<String>,
    /// Daftar alamat/ID peers dalam cluster
    pub peers: HashSet<String>,

    /**
     * Volatile State (Leader Only)
     */
    /// Index log entry berikutnya yang akan dikirim ke setiap server
    /// Map<NodeId, NextIndex>
    pub next_index: HashMap<String, u64>,
    /// Index log entry tertinggi yang diketahui telah direplikasi di server tersebut
    /// Map<NodeId, MatchIndex>
    pub match_index: HashMap<String, u64>,
}

impl RaftState {
    /// Membuat state awal (default: Follower)
    pub fn new(peers: HashSet<String>) -> Self {
        Self {
            current_term: 0,
            voted_for: None,
            commit_index: 0,
            last_applied: 0,
            role: RaftRole::Follower,
            leader_id: None,
            peers,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
        }
    }

    /// Helper untuk mengetahui apakah node ini Leader
    pub fn is_leader(&self) -> bool {
        self.role == RaftRole::Leader
    }
}