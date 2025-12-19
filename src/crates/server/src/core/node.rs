use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use common::dto::{ClientCmd, ClientResponse};
use common::events::MonitorEvent;
use prost::Message;
use tokio::sync::{Mutex, mpsc, oneshot};
use dashmap::DashMap;

use crate::config::Config;
use crate::core::timer::{RaftTimer, TimerImpl};
use crate::network::grpc::client::RaftClient;
use crate::network::grpc::raft_proto::LogEntry;
use crate::storage::StorageEngine;
use crate::core::state::{RaftState, RaftRole};
use crate::core::events::InternalEvent;
use anyhow::Result;

/**
 * Struktur utama yang merepresentasikan Node Raft
 * Mengenkapsulasi semua state, storage, dan koneksi jaringan untuk satu node
 */
#[derive(Debug)]
pub struct RaftNode {
    /// Identitas Node
    pub id: u64,
    pub http_addr: String,
    pub grpc_addr: String,

    /// Konfigurasi Cluster
    pub config: Config,

    /// State Raft (Volatile & Persistent view)
    pub state: Arc<Mutex<RaftState>>,
    /// Persistence Storage Handler
    pub storage: Arc<Box<dyn StorageEngine>>,
    /// Timer manager untuk election timeout dan heartbeat
    pub timer: Mutex<Box<dyn RaftTimer>>,

    /// Kumpulan koneksi gRPC ke peer lain
    /// Menggunakan DashMap untuk concurrent access yang aman
    pub peers: DashMap<u64, RaftClient>,

    /// Channel internal untuk komunikasi antar komponen
    pub event_tx: mpsc::Sender<InternalEvent>,
    /// Channel untuk mengirim event ke MonitorClient (TCP ke Manager)
    pub monitor_tx: mpsc::Sender<MonitorEvent>,
    /// Map untuk menyimpan pending client responses berdasarkan log index
    pub pending_responses: Mutex<HashMap<u64, oneshot::Sender<ClientResponse>>>,
}

impl RaftNode {
    /**
     * Membuat instance baru RaftNode
     * @param config Konfigurasi node
     * @param storage Implementasi storage engine
     * @param event_tx Channel sender untuk internal events
     * @param monitor_tx Channel sender untuk monitor events
     * @return Arc<RaftNode> untuk shared ownership
     */
    pub async fn new(
        config: Config, 
        storage: Box<dyn StorageEngine>,
        event_tx: mpsc::Sender<InternalEvent>,
        monitor_tx: mpsc::Sender<MonitorEvent>,
    ) -> Result<Arc<Self>> {
        
        let initial_term = storage.get_term()?;
        let initial_voted_for = storage.get_voted_for()?;
        
        // 1. Load Peers dari Storage (persistent peers)
        let mut combined_peers = storage.get_peers().unwrap_or_default();

        // 2. Discovery via Manager untuk dynamic cluster membership
        println!("[BOOT] Menghubungi Manager untuk Discovery...");
        let client = reqwest::Client::new();
        match client.get("http://manager:8081/cluster-info").timeout(Duration::from_secs(5)).send().await {
            Ok(resp) => {
                if let Ok(info) = resp.json::<common::dto::ClusterInfo>().await {
                    println!("[BOOT] Menerima info cluster dari Manager: {} nodes", info.nodes.len());
                    for node in info.nodes {
                        if node.id != config.node_id && node.id != 0 {
                            let addr = format!("raft-node-{}:50051", node.id);
                            combined_peers.insert(node.id, addr.clone());
                            
                            // Persist ke disk untuk persistence across restarts
                            let _ = storage.save_peer(node.id, addr); 
                        }
                    }
                }
            },
            Err(e) => {
                println!("[BOOT] Gagal menghubungi Manager (Mode Offline?): {}", e);
                println!("[BOOT] Pastikan Manager berjalan dan port 8081 terbuka.");
            }
        }

        // 3. Setup Client gRPC connections
        let peers = DashMap::new();
        let mut peer_ids = HashSet::new();

        for (pid, addr) in combined_peers {
             println!("[BOOT] Menambahkan Peer Node {} ({})", pid, addr);
             peer_ids.insert(pid);
             let peers_clone = peers.clone();
             tokio::spawn(async move {
                 if let Ok(c) = RaftClient::connect(addr).await {
                     peers_clone.insert(pid, c);
                 }
             });
        }
        
        // 4. Initialize RaftState dengan peers yang ditemukan
        let mut state = RaftState::new(peer_ids);
        state.current_term = initial_term;
        state.voted_for = initial_voted_for;
        
        // 5. Setup timer dengan konfigurasi
        let mut timer = TimerImpl::new(
            config.election_timeout_min, 
            config.election_timeout_max, 
            config.heartbeat_interval
        );
        timer.reset_election_timer();
        
        Ok(Arc::new(Self {
            id: config.node_id,
            http_addr: config.http_addr.clone(),
            grpc_addr: config.node_addr.clone(),
            config,
            state: Arc::new(Mutex::new(state)),
            storage: Arc::new(storage),
            timer: Mutex::new(Box::new(timer)),
            peers,
            event_tx,
            monitor_tx,
            pending_responses: Mutex::new(HashMap::new()),
        }))
    }

    /**
     * Main event loop untuk node Raft
     * @param rx Channel receiver untuk internal events
     */
    pub async fn run(self: Arc<Self>, mut rx: mpsc::Receiver<InternalEvent>) -> Result<()> {
        println!("Node {} running logic loop...", self.id);
        
        // 1. Spawn Background Ticker untuk periodic checks
        let tx_ticker = self.event_tx.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_millis(50));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if tx_ticker.send(InternalEvent::Tick).await.is_err() { break; }
            }
        });

        // 2. Spawn Discovery & Reconnect Loop untuk dynamic membership
        let node_discovery = self.clone();
        tokio::spawn(async move {
            node_discovery.start_discovery_monitor().await;
        });

        // 3. Main Event Processing Loop
        while let Some(event) = rx.recv().await {
            self.handle_event(event).await?;
        }

        Ok(())
    }

    /// Central event handler untuk semua internal events
    async fn handle_event(self: &Arc<Self>, event: InternalEvent) -> Result<()> {
        match event {
            InternalEvent::VoteResult { peer_id, response } => {
                use crate::consensus::election::ElectionHandler;
                self.on_vote_response(peer_id, response).await?;
            }
            
            InternalEvent::AppendEntriesResult { peer_id, response, msg_match_index } => {
                use crate::consensus::replication::ReplicationHandler;
                self.on_append_entries_response(peer_id, response, msg_match_index).await?;
            }
            
            InternalEvent::ClientCommand { cmd, tx } => {
                self.propose(cmd, tx).await?;
            }
            
            InternalEvent::Tick => {
                self.handle_timer_tick().await?;
            }

            InternalEvent::Shutdown => {
                println!("Node shutting down...");
            }
        }
        Ok(())
    }

    /**
     * Proses client command baru (write operation)
     * 1. Cek apakah Leader
     * 2. Append Log Lokal
     * 3. Simpan channel response untuk dijawab saat commit
     * 4. Trigger Replikasi ke followers
     */
    pub async fn propose(&self, cmd: ClientCmd, tx: oneshot::Sender<ClientResponse>) -> Result<()> {
        let state = self.state.lock().await;

        // 1. Cek Role: Hanya Leader yang boleh menerima write
        if state.role != RaftRole::Leader {
            let leader_addr = if let Some(lid) = state.leader_id {
                Some(format!("node-{}", lid))
            } else {
                None
            };

            let _ = tx.send(ClientResponse {
                success: false,
                data: None,
                error: Some("Not Leader".to_string()),
                leader_redirect: leader_addr,
            });
            return Ok(());
        }

        // 2. Persiapkan Log Entry Baru
        let last_index = self.storage.last_log_index()?;
        let new_index = last_index + 1;
        let current_term = state.current_term;

        let cmd_bytes = serde_json::to_vec(&cmd)?;
        
        let entry = LogEntry {
            index: new_index,
            term: current_term,
            command: cmd_bytes,
            entry_type: "COMMAND".to_string(),
        };

        // 3. Append ke Storage Lokal
        let mut entry_bytes = Vec::new();
        entry.encode(&mut entry_bytes)?;
        self.storage.append_log(new_index, &entry_bytes)?;

        // 4. Kirim event log creation ke monitor
        let mon_tx = self.monitor_tx.clone();
        let nid = format!("node-{}", self.id);
        let log_payload = serde_json::json!({
            "index": new_index,
            "term": current_term,
            "command": format!("{} {}", cmd.op, cmd.key)
        });

        tokio::spawn(async move {
            let event = MonitorEvent {
                timestamp: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),
                node_id: nid,
                event_type: common::events::EventType::RaftLogEntry,
                payload: log_payload,
            };
            let _ = mon_tx.send(event).await;
        });

        println!("Leader Proposed Log Index: {} (Term {})", new_index, current_term);

        // 5. Simpan pending response untuk dijawab saat commit
        {
            let mut pending = self.pending_responses.lock().await;
            pending.insert(new_index, tx);
        }

        // 6. Trigger replikasi segera
        drop(state);
        use crate::consensus::replication::ReplicationHandler;
        self.send_append_entries().await?;

        Ok(())
    }

    /// Memberikan respon sukses ke client untuk range index yang baru saja commit
    pub async fn notify_pending_clients(&self, old_commit: u64, new_commit: u64) {
        let mut pending = self.pending_responses.lock().await;
        
        for idx in (old_commit + 1)..=new_commit {
            if let Some(tx) = pending.remove(&idx) {
                let _ = tx.send(ClientResponse {
                    success: true,
                    data: None,
                    error: None,
                    leader_redirect: None,
                });
                println!("Client notified for Log Index {}", idx);
            }
        }
    }

    /// Helper: Ambil term dari log pada index tertentu
    pub fn get_log_term(&self, index: u64) -> Result<u64> {
        if index == 0 { return Ok(0); }
        
        match self.storage.get_log(index)? {
            Some(bytes) => {
                match LogEntry::decode(&bytes[..]) {
                    Ok(entry) => Ok(entry.term),
                    Err(_) => Ok(0), // Corrupt log, treat as term 0
                }
            }
            None => Ok(0), // Log tidak ditemukan
        }
    }

    /// Handler untuk timer tick events
    pub async fn handle_timer_tick(self: &Arc<Self>) -> Result<()> {
        let mut timer = self.timer.lock().await;
        let state = self.state.lock().await;

        if state.is_leader() {
            if timer.heartbeat_expired() {
                timer.reset_heartbeat_timer();
                drop(state);
                drop(timer);
                
                let node = self.clone(); 
                tokio::spawn(async move {
                    use crate::consensus::replication::ReplicationHandler;
                    if let Err(_) = node.send_append_entries().await {}
                });
            }
        } else {
            if timer.election_expired() {
                timer.reset_election_timer();
                drop(state);
                drop(timer);
                
                use crate::consensus::election::ElectionHandler;
                let node_clone = self.clone(); 
                tokio::spawn(async move {
                    if let Err(_) = node_clone.start_election().await {}
                });
            }
        }
        Ok(())
    }

    /**
     * Implementasi linearizable read (Raft Figure 8)
     * Membutuhkan quorum active nodes untuk menjamin read freshness
     */
    pub async fn linearizable_read(self: &Arc<Self>, key: &str) -> Result<ClientResponse> {
        let start_time = Instant::now();
        let timeout = Duration::from_secs(2);

        loop {
            if start_time.elapsed() > timeout {
                return Ok(ClientResponse {
                    success: false, 
                    data: None, 
                    error: Some("Read Timeout: Quorum not reachable".to_string()), 
                    leader_redirect: None,
                });
            }

            let state = self.state.lock().await;
            
            // 1. Cek Leadership
            if state.role != RaftRole::Leader {
                let leader_addr = if let Some(lid) = state.leader_id { 
                    Some(format!("node-{}", lid)) 
                } else { 
                    None 
                };
                return Ok(ClientResponse {
                    success: false, 
                    data: None, 
                    error: Some("Not Leader".to_string()), 
                    leader_redirect: leader_addr,
                });
            }

            // 2. Cek Lease (Quorum Freshness)
            let cluster_size = state.peers.len() + 1;
            let quorum = (cluster_size / 2) + 1;
            let mut active_nodes = 1; // Diri sendiri
            
            let lease_duration = Duration::from_millis(self.config.election_timeout_min / 2);
            
            for ack_time in state.last_ack.values() {
                if ack_time.elapsed() < lease_duration {
                    active_nodes += 1;
                }
            }

            drop(state);

            if active_nodes >= quorum {
                // 3. Quorum Active! Safe to read local state machine
                let val = self.storage.get_kv(key)?;
                return Ok(ClientResponse {
                    success: true,
                    data: val,
                    error: None,
                    leader_redirect: None,
                });
            } else {
                // 4. Quorum Stale, trigger heartbeat untuk refresh ack
                let node = self.clone();
                tokio::spawn(async move {
                    use crate::consensus::replication::ReplicationHandler;
                    let _ = node.send_append_entries().await;
                });

                // Wait sebelum cek ulang
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    /**
     * Background task untuk dynamic discovery dan reconnection
     * Polling manager secara periodic untuk update cluster membership
     */
    async fn start_discovery_monitor(self: Arc<Self>) { 
        let mut interval = tokio::time::interval(Duration::from_secs(3));
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let manager_url = "http://manager:8081/cluster-info";

        loop {
            interval.tick().await;

            match client.get(manager_url).send().await {
                Ok(resp) => {
                    if let Ok(info) = resp.json::<common::dto::ClusterInfo>().await {
                        for node_info in info.nodes {
                            if node_info.id == self.id || node_info.id == 0 { continue; }

                            let peer_addr = format!("raft-node-{}:50051", node_info.id);
                            
                            // Cek apakah node baru
                            let is_new = {
                                let state = self.state.lock().await;
                                !state.peers.contains(&node_info.id)
                            };

                            if is_new {
                                println!("[DISCOVERY] Menemukan Node Baru: {} ({})", node_info.id, peer_addr);
                                let _ = self.storage.save_peer(node_info.id, peer_addr.clone());
                                
                                {
                                    let mut state = self.state.lock().await;
                                    state.peers.insert(node_info.id);
                                    let last_idx = self.storage.last_log_index().unwrap_or(0);
                                    state.next_index.insert(node_info.id, last_idx + 1);
                                    state.match_index.insert(node_info.id, 0);
                                }
                            }

                            // Reconnect logic untuk lost connections
                            if !self.peers.contains_key(&node_info.id) {
                                let pid = node_info.id;
                                let paddr = peer_addr.clone();
                                let node_clone = self.clone();
                                
                                tokio::spawn(async move {
                                    match RaftClient::connect(paddr.clone()).await {
                                        Ok(client) => {
                                            println!("[CONNECT] Berhasil terhubung ke Node {}", pid);
                                            node_clone.peers.insert(pid, client);
                                            
                                            // Trigger heartbeat segera
                                            let tx = node_clone.event_tx.clone();
                                            let _ = tx.send(InternalEvent::Tick).await;
                                        },
                                        Err(e) => {
                                            println!("[CONNECT FAIL] {}", e.to_string()); 
                                        }
                                    }
                                });
                            }
                        }
                    }
                },
                Err(_) => {
                    // Manager belum siap, ignore dan coba lagi nanti
                }
            }
        }
    }
}