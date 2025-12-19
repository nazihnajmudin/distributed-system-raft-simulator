use std::collections::{HashMap, HashSet};
use serde::{Deserialize, Serialize};
use std::time::Instant;

/**
 * Enum yang merepresentasikan peran node dalam algoritma Raft
 * Node dapat berperan sebagai Follower, Candidate, atau Leader
 */
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum RaftRole {
    Follower,   // Node yang mengikuti leader, merespon RPC
    Candidate,  // Node yang sedang mencalonkan diri dalam pemilihan leader
    Leader,     // Node yang terpilih sebagai leader, mengelola replikasi log
}

/**
 * Struktur yang menyimpan semua state Raft (Persistent dan Volatile)
 * Digunakan untuk membungkus data state agar implementasi Node lebih terstruktur
 */
#[derive(Debug, Serialize, Deserialize)]
pub struct RaftState {
    // --- Persistent State ---
    // State ini harus bertahan melewati restart node
    // Juga disimpan di Storage sebagai cache di memory
    
    /// Term saat ini (bertambah monotonik)
    pub current_term: u64,
    /// ID kandidat yang menerima vote dari node ini di term saat ini
    pub voted_for: Option<u64>,

    // --- Volatile State (Semua Node) ---
    // State ini direset saat node restart
    
    /// Index log tertinggi yang diketahui telah dicommit
    pub commit_index: u64,
    /// Index log tertinggi yang telah diaplikasikan ke State Machine
    pub last_applied: u64,
    /// Role node saat ini
    pub role: RaftRole,
    /// ID dari Leader yang diketahui saat ini (digunakan untuk redirect client)
    pub leader_id: Option<u64>,
    /// Daftar ID peers dalam cluster
    pub peers: HashSet<u64>,

    // --- Volatile State (Hanya untuk Candidate) ---
    
    /// Set ID node yang memberikan vote pada term ini
    pub votes_received: HashSet<u64>, 

    // --- Volatile State (Hanya untuk Leader) ---
    
    /// Index log entry berikutnya yang akan dikirim ke setiap server
    /// Map<NodeId, NextIndex>
    pub next_index: HashMap<u64, u64>,
    /// Index log entry tertinggi yang diketahui telah direplikasi di server tersebut
    /// Map<NodeId, MatchIndex>
    pub match_index: HashMap<u64, u64>,

    // --- Runtime State (Tidak Diserialize) ---
    // Melacak waktu terakhir menerima respons dari Peer
    // Digunakan untuk implementasi Linearizable Read (Lease Check)
    #[serde(skip)]
    pub last_ack: HashMap<u64, Instant>,
}

impl RaftState {
    /// Membuat state awal dengan node berperan sebagai Follower
    /// @param peers Daftar ID peers dalam cluster
    pub fn new(peers: HashSet<u64>) -> Self {
        let mut next_index = HashMap::new();
        let mut match_index = HashMap::new();
        let last_log_index = 0; // Diambil dari storage saat inisialisasi

        // Inisialisasi next_index dan match_index untuk setiap peer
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

    /// Mengecek apakah node saat ini berperan sebagai Leader
    pub fn is_leader(&self) -> bool {
        self.role == RaftRole::Leader
    }
}