use std::sync::Arc;
use tokio::sync::Mutex;
use crate::storage::StorageEngine;
use crate::core::state::RaftState;
use anyhow::Result;

/**
 * Struktur Utama Node Raft
 * Bertugas mengorkestrasi komponen (Timer, Network, Storage, State)
 */
pub struct RaftNode {
    /// Identitas Node (e.g., "node-1")
    pub id: String,
    /// Alamat untuk Client/Manager (HTTP)
    pub http_addr: String,
    /// Alamat internal Raft (gRPC)
    pub grpc_addr: String,
    /// State Raft (dilindungi Mutex untuk akses thread-safe)
    pub state: Arc<Mutex<RaftState>>,
    /// Persistence Storage Handler
    pub storage: Arc<Box<dyn StorageEngine>>,
}

impl RaftNode {
    /**
     * Inisialisasi Node baru
     * @param id Node ID
     * @param config Konfigurasi awal (peers, dll)
     * @param storage Storage Engine yang sudah di-init
     */
    pub async fn new(
        id: String, 
        http_addr: String, 
        grpc_addr: String, 
        storage: Box<dyn StorageEngine>
    ) -> Result<Self> {
        // Load term & voted_for dari storage jika ada (Crash Recovery)
        // let term = storage.get_term()?;
        // ...
        
        // Init State
        // let state = RaftState::new(...);
        
        Ok(Self {
            id,
            http_addr,
            grpc_addr,
            state: Arc::new(Mutex::new(RaftState::new(std::collections::HashSet::new()))), // Placeholder peers
            storage: Arc::new(storage),
        })
    }

    /// Loop utama node (Tick timer, process events)
    pub async fn run(&self) -> Result<()> {
        // Loop:
        // select! {
        //   _ = election_timer.tick() => self.start_election(),
        //   _ = heartbeat_timer.tick() => self.send_heartbeats(),
        // }
        todo!()
    }
}