use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::Mutex;
use crate::config::Config;
use crate::core::timer::{self, RaftTimer, TimerImpl};
use crate::storage::StorageEngine;
use crate::core::state::{self, RaftState};
use anyhow::Result;

/**
 * Struktur Utama Node Raft
 * Bertugas mengorkestrasi komponen (Timer, Network, Storage, State)
 */
pub struct RaftNode {
    /// Identitas Node
    pub id: String,
    pub http_addr: String,  // Alamat untuk Client/Manager (HTTP)
    pub grpc_addr: String,  // Alamat internal Raft (gRPC)

    /// Konfigurasi Cluster
    pub config: Config,

    /// State Raft (Volatile & Persistent view)
    pub state: Arc<Mutex<RaftState>>,
    /// Persistence Storage Handler
    pub storage: Arc<Box<dyn StorageEngine>>,
    /// Timer manager (Election & Heartbeat)
    pub timer: Mutex<Box<dyn RaftTimer>>, // Mutex karena akan diakses mutable di dalam loop
}

impl RaftNode {
    /**
     * Inisialisasi Node baru
     * @param id: Identitas Node ini (e.g., "node-1")
     * @param http_addr: Alamat untuk HTTP Client
     * @param grpc_addr: Alamat untuk komunikasi internal
     * @param config: Config cluster global
     * @param storage: Implementasi storage engine
     */
    pub async fn new(
        id: String, 
        http_addr: String, 
        grpc_addr: String, 
        config: Config,
        storage: Box<dyn StorageEngine>
    ) -> Result<Self> {

        // 1. Setup Peers: Ambil dari config, kecuali diri sendiri
        let mut peers = HashSet::new();
        for peer_addr in &config.peers {
            if peer_addr != &grpc_addr {
                peers.insert(peer_addr.clone());
            }
        }

        // 2. Setup State: Load state (term, voted_for) dari storage saat crash recovery
        let state = RaftState::new(peers);
        
        // 3. Setup Timer
        let timer = TimerImpl::new(
            config.election_timeout_min, 
            config.election_timeout_max, 
            config.heartbeat_interval
        );

        return Ok(Self {
            id, http_addr, grpc_addr,
            config,
            state: Arc::new(Mutex::new(state)),
            storage: Arc::new(storage),
            timer: Mutex::new(Box::new(timer)),
        })
    }

    /// Loop utama node (Tick timer, process events)
    /// Akan dijalankan di tokio task terpisah
    pub async fn run(&self) -> Result<()> {
        // Loop utama ini akan diisi nanti setelah network layer siap.
        // Logikanya akan seperti ini:
        // loop {
        //   check_timers();
        //   process_incoming_rpc();
        //   process_client_request();
        // }
        
        println!("Node {} berjalan di {}", self.id, self.grpc_addr);
        
        // Placeholder agar loop tidak exit langsung saat test
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    }
}