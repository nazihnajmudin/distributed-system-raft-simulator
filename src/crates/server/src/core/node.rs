use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::Mutex;
use crate::config::Config;
use crate::core::timer::{RaftTimer, TimerImpl};
use crate::network::grpc::client::RaftClient;
use crate::storage::StorageEngine;
use crate::core::state::{RaftState};
use anyhow::Result;

/**
 * Struktur Utama Node Raft
 * Bertugas mengorkestrasi komponen (Timer, Network, Storage, State)
 */
pub struct RaftNode {
    /// Identitas Node
    pub id: u64,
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

    /// Kumpulan koneksi gRPC ke peer lain Map<NodeId, Client>
    pub peers: HashMap<u64, RaftClient>,
}

impl RaftNode {
    /**
     * Inisialisasi Node baru
     * @param config Konfigurasi awal (peers, dll)
     * @param storage Storage Engine yang sudah di-init
     */
    pub async fn new(
        config: Config, 
        storage: Box<dyn StorageEngine>,
    ) -> Result<Self> {
        
        // 1. Load Persistent State (Crash Recovery)
        let initial_term = storage.get_term()?;
        let initial_voted_for = storage.get_voted_for()?;

        // 2. Setup Network Clients
        let mut peers: HashMap<u64, RaftClient> = HashMap::new();
        let mut peer_ids: HashSet<u64> = HashSet::new();
        
        // TODO: Kita berasumsi peer_id 2, 3, 4, dst. karena config.peers hanya list alamat.
        // Implementasi sebenarnya butuh Config yang memetakan ID -> Alamat.
        for (idx, addr) in config.peers.iter().enumerate() {
            let peer_id = (idx + 2) as u64; // Mulai ID 2 (karena node_id kita 1)
            
            println!("Node {}: Mencoba connect ke Peer {} di {}", config.node_id, peer_id, addr);
            match RaftClient::connect(addr.clone()).await {
                Ok(client) => {
                    peers.insert(peer_id, client);
                    peer_ids.insert(peer_id);
                },
                Err(e) => {
                    println!("WARNING: Gagal connect ke peer {}({}): {}", peer_id, addr, e);
                    // Lanjut, mungkin peer belum aktif.
                }
            }
        }
        
        // 3. Setup State
        let mut state = RaftState::new(peer_ids);
        state.current_term = initial_term;
        state.voted_for = initial_voted_for;
        
        // 4. Setup Timer
        let timer = TimerImpl::new(
            config.election_timeout_min, 
            config.election_timeout_max, 
            config.heartbeat_interval
        );

        Ok(Self {
            id: config.node_id,
            http_addr: config.http_addr.clone(),
            grpc_addr: config.node_addr.clone(),
            config,
            state: Arc::new(Mutex::new(state)),
            storage: Arc::new(storage),
            timer: Mutex::new(Box::new(timer)),
            peers,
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