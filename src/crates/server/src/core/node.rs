use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use common::dto::{ClientCmd, ClientResponse};
use common::events::MonitorEvent;
use prost::Message;
use tokio::sync::{Mutex, mpsc, oneshot};
use dashmap::DashMap; // Import DashMap

use crate::config::Config;
use crate::core::timer::{RaftTimer, TimerImpl};
use crate::network::grpc::client::RaftClient;
use crate::network::grpc::raft_proto::LogEntry;
use crate::storage::StorageEngine;
use crate::core::state::{RaftState, RaftRole};
use crate::core::events::InternalEvent;
use anyhow::Result;

/**
 * Struktur Utama Node Raft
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
    /// Timer manager
    pub timer: Mutex<Box<dyn RaftTimer>>,

    /// Kumpulan koneksi gRPC ke peer lain
    /// MENGGUNAKAN DASHMAP untuk Interior Mutability (Thread-safe concurrent map)
    pub peers: DashMap<u64, RaftClient>,

    // Channel internal
    pub event_tx: mpsc::Sender<InternalEvent>,
    // [BARU] Channel ke MonitorClient (TCP ke Manager)
    pub monitor_tx: mpsc::Sender<MonitorEvent>,
    pub pending_responses: Mutex<HashMap<u64, oneshot::Sender<ClientResponse>>>,
}

impl RaftNode {
    pub async fn new(
        config: Config, 
        storage: Box<dyn StorageEngine>,
        event_tx: mpsc::Sender<InternalEvent>,
        monitor_tx: mpsc::Sender<MonitorEvent>,
    ) -> Result<Arc<Self>> {
        
        let initial_term = storage.get_term()?;
        let initial_voted_for = storage.get_voted_for()?;
        
        // 1. Load Peers dari Storage (Disk)
        let mut combined_peers = storage.get_peers().unwrap_or_default();

        // 2. [SKENARIO 1] Discovery via Manager
        // Hubungi Manager http://manager:8081/cluster-info
        println!("[BOOT] Menghubungi Manager untuk Discovery...");
        let client = reqwest::Client::new();
        // Asumsi hostname manager adalah "manager" di docker-compose
        match client.get("http://manager:8081/cluster-info").timeout(Duration::from_secs(5)).send().await {
            Ok(resp) => {
                if let Ok(info) = resp.json::<common::dto::ClusterInfo>().await {
                    println!("[BOOT] Menerima info cluster dari Manager: {} nodes", info.nodes.len());
                    for node in info.nodes {
                        if node.id != config.node_id && node.id != 0 {
                            // Format alamat internal docker: raft-node-{id}:50051
                            // Atau gunakan IP dari manager jika direct routing
                            let addr = format!("raft-node-{}:50051", node.id);
                            combined_peers.insert(node.id, addr.clone());
                            
                            // Persist ke disk agar next restart tidak perlu tanya manager lagi
                            let _ = storage.save_peer(node.id, addr); 
                        }
                    }
                }
            },
            Err(e) => {
                // Tambahkan detail error
                println!("[BOOT] Gagal menghubungi Manager (Mode Offline?): {}", e);
                println!("[BOOT] Pastikan Manager berjalan dan port 8081 terbuka.");
            }
        }

        // 3. Setup Client gRPC
        let peers = DashMap::new();
        let mut peer_ids = HashSet::new();

        for (pid, addr) in combined_peers {
             println!("[BOOT] Menambahkan Peer Node {} ({})", pid, addr);
             peer_ids.insert(pid);
             // Connect Async... (kode lama)
             let peers_clone = peers.clone();
             tokio::spawn(async move {
                 // ... connect logic ...
                 if let Ok(c) = RaftClient::connect(addr).await {
                     peers_clone.insert(pid, c);
                 }
             });
        }
        
        let mut state = RaftState::new(peer_ids);
        state.current_term = initial_term;
        state.voted_for = initial_voted_for;
        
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

    // REMOVED: fn guess_id_from_addr(...)

    pub async fn run(self: Arc<Self>, mut rx: mpsc::Receiver<InternalEvent>) -> Result<()> {
        println!("Node {} running logic loop...", self.id);
        
        // 1. Spawn Background Ticker (Heartbeat/Election Timer)
        let tx_ticker = self.event_tx.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_millis(50));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if tx_ticker.send(InternalEvent::Tick).await.is_err() { break; }
            }
        });

        // 2. Spawn Discovery & Reconnect Loop
        let node_discovery = self.clone(); // self di sini sudah Arc<Self>
        tokio::spawn(async move {
            // Panggil tanpa .await dulu karena signature berubah menjadi consume self
            node_discovery.start_discovery_monitor().await;
        });

        // 3. Main Event Processing Loop
        while let Some(event) = rx.recv().await {
            self.handle_event(event).await?;
        }

        Ok(())
    }

    /// Handler event sentral (Implementation details di langkah selanjutnya)
    async fn handle_event(self: &Arc<Self>, event: InternalEvent) -> Result<()> {
        match event {
            InternalEvent::VoteResult { peer_id, response } => {
                use crate::consensus::election::ElectionHandler;
                // Memanggil handler di election.rs
                self.on_vote_response(peer_id, response).await?;
            }
            
            InternalEvent::AppendEntriesResult { peer_id, response, msg_match_index } => {
                use crate::consensus::replication::ReplicationHandler;
                self.on_append_entries_response(peer_id, response, msg_match_index).await?;
            }
            
            InternalEvent::ClientCommand { cmd, tx } => {
                // Panggil propose yang baru kita buat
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
     * Menangani command baru dari Client (Write Operation)
     * 1. Cek apakah Leader
     * 2. Append Log Lokal
     * 3. Simpan channel response untuk dijawab nanti saat commit
     * 4. Trigger Replikasi
     */
    pub async fn propose(&self, cmd: ClientCmd, tx: oneshot::Sender<ClientResponse>) -> Result<()> {
        let mut state = self.state.lock().await;

        // 1. Cek Role: Hanya Leader yang boleh terima write
        if state.role != RaftRole::Leader {
            let leader_addr = if let Some(lid) = state.leader_id {
                // TODO: Mapping ID ke Address yang benar (disini simplifikasi)
                // Idealnya ambil dari Config map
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

        // Serialize command (ClientCmd -> JSON Bytes)
        let cmd_bytes = serde_json::to_vec(&cmd)?;
        
        let entry = LogEntry {
            index: new_index,
            term: current_term,
            command: cmd_bytes,
            entry_type: "COMMAND".to_string(),
        };

        // 3. Append ke Storage Lokal (Disk)
        let mut entry_bytes = Vec::new();
        entry.encode(&mut entry_bytes)?; // Protobuf encode
        self.storage.append_log(new_index, &entry_bytes)?;

        // [BARU] PUSH EVENT: Raft Log Entry Created
        // Kita kirim asinkron, jangan tunggu/await
        let mon_tx = self.monitor_tx.clone();
        let nid = format!("node-{}", self.id);
        let log_payload = serde_json::json!({
            "index": new_index,
            "term": current_term,
            "command": format!("{} {}", cmd.op, cmd.key) // Ringkasan command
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

        // 4. Update Log Index diri sendiri
        // Karena kita leader, next_index dan match_index diri sendiri tidak di-track di map `peers`,
        // tapi secara implisit log kita sudah up-to-date.
        // Namun, kita perlu simpan 'pending response' untuk dijawab saat commit nanti.
        {
            let mut pending = self.pending_responses.lock().await;
            pending.insert(new_index, tx);
        }

        // Drop lock state sebelum memanggil fungsi async lain (send_append_entries)
        drop(state);

        // 5. Trigger Replikasi Segera
        use crate::consensus::replication::ReplicationHandler;
        self.send_append_entries().await?;

        Ok(())
    }

    /// Memberikan respon sukses ke client untuk range index yang baru saja commit
    pub async fn notify_pending_clients(&self, old_commit: u64, new_commit: u64) {
        let mut pending = self.pending_responses.lock().await;
        
        for idx in (old_commit + 1)..=new_commit {
            if let Some(tx) = pending.remove(&idx) {
                // Kirim respons sukses
                let _ = tx.send(ClientResponse {
                    success: true,
                    data: None, // Untuk operasi write (SET/DEL), data biasanya kosong/OK
                    error: None,
                    leader_redirect: None,
                });
                println!("Client notified for Log Index {}", idx);
            }
        }
    }

    /// Helper: Ambil term dari log pada index X (untuk validasi VoteRequest)
    pub fn get_log_term(&self, index: u64) -> Result<u64> {
        if index == 0 { return Ok(0); }
        
        match self.storage.get_log(index)? {
            Some(bytes) => {
                // Decode LogEntry manual karena StorageEngine mengembalikan raw bytes
                match LogEntry::decode(&bytes[..]) {
                    Ok(entry) => Ok(entry.term),
                    Err(_) => Ok(0), // Corrupt log?
                }
            }
            None => Ok(0),
        }
    }

    // Logic Timer Check (Dipanggil saat terima event Tick)
    pub async fn handle_timer_tick(self: &Arc<Self>) -> Result<()> {
        let mut timer = self.timer.lock().await;
        let mut state = self.state.lock().await;

        if state.is_leader() {
            if timer.heartbeat_expired() {
                timer.reset_heartbeat_timer();
                // Lepas lock sebelum async call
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
                // println!("Node {} Election Timeout! Starting election...", self.id);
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

    pub async fn linearizable_read(self: &Arc<Self>, key: &str) -> Result<ClientResponse> {
        // Loop retry check quorum
        // Timeout total misal 2 detik
        let start_time = Instant::now();
        let timeout = Duration::from_secs(2);

        loop {
            if start_time.elapsed() > timeout {
                return Ok(ClientResponse {
                    success: false, data: None, error: Some("Read Timeout: Quorum not reachable".to_string()), leader_redirect: None,
                });
            }

            let state = self.state.lock().await;
            
            // 1. Cek Leadership
            if state.role != RaftRole::Leader {
                let leader_addr = if let Some(lid) = state.leader_id { Some(format!("node-{}", lid)) } else { None };
                return Ok(ClientResponse {
                    success: false, data: None, error: Some("Not Leader".to_string()), leader_redirect: leader_addr,
                });
            }

            // 2. Cek Lease (Quorum Freshness)
            // Syarat: (Majority of peers replied within election_timeout)
            // Cluster size = peers.len() + 1 (diri sendiri)
            let cluster_size = state.peers.len() + 1;
            let quorum = (cluster_size / 2) + 1;
            
            // Diri sendiri selalu aktif
            let mut active_nodes = 1; 
            
            // Threshold lease (misal setengah dari election timeout minimum)
            // Ini asumsi clock drift antar node wajar.
            let lease_duration = Duration::from_millis(self.config.election_timeout_min / 2);
            
            for ack_time in state.last_ack.values() {
                if ack_time.elapsed() < lease_duration {
                    active_nodes += 1;
                }
            }

            drop(state); // Lepas lock

            if active_nodes >= quorum {
                // 3. Quorum Active! Safe to read local state machine.
                let val = self.storage.get_kv(key)?;
                return Ok(ClientResponse {
                    success: true,
                    data: val,
                    error: None,
                    leader_redirect: None,
                });
            } else {
                // 4. Quorum Stale? Trigger Heartbeat
                // Trigger heartbeat untuk memperbarui ack
                use crate::consensus::replication::ReplicationHandler;
                // Kita panggil send_append_entries (async)
                // Karena kita pakai &Arc<Self>, kita bisa clone
                let node = self.clone();
                tokio::spawn(async move {
                    let _ = node.send_append_entries().await;
                });

                // Wait sebentar sebelum cek lagi
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    // Ubah &self menjadi self: Arc<Self>
    async fn start_discovery_monitor(self: Arc<Self>) { 
        let mut interval = tokio::time::interval(Duration::from_secs(3));
        let client = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().unwrap();
        // Ganti URL sesuai environment (manager:8081 untuk docker, localhost:8081 untuk local)
        let manager_url = "http://manager:8081/cluster-info"; 

        loop {
            interval.tick().await;

            // A. Fetch Info dari Manager
            match client.get(manager_url).send().await {
                Ok(resp) => {
                    if let Ok(info) = resp.json::<common::dto::ClusterInfo>().await {
                        // Iterasi semua node yang dilaporkan Manager
                        for node_info in info.nodes {
                            // Skip diri sendiri
                            if node_info.id == self.id || node_info.id == 0 { continue; }

                            let peer_addr = format!("raft-node-{}:50051", node_info.id);
                            
                            // B. Cek apakah ini Node Baru?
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
                                
                                // [TAMBAHAN BARU] Connect & LANGSUNG KIRIM HEARTBEAT

                                // let tx: mpsc::Sender<InternalEvent> = self.event_tx.clone();
                                // tokio::spawn(async move {
                                //     // Paksa Tick segera agar heartbeat jalan tanpa menunggu timer 100ms
                                //     let _ = tx.send(InternalEvent::Tick).await;
                                // });
                            }

                            // B. Reconnect Logic (DENGAN FIX CLONE)
                            if !self.peers.contains_key(&node_info.id) {
                                let pid = node_info.id;
                                let paddr = peer_addr.clone();
                                
                                // [FIX] Clone Arc<RaftNode> agar merujuk ke object yang SAMA
                                let node_clone = self.clone(); 
                                
                                tokio::spawn(async move {
                                    match RaftClient::connect(paddr.clone()).await {
                                        Ok(client) => {
                                            println!("[CONNECT] Berhasil terhubung ke Node {}", pid);
                                            // INSERT KE MAP ASLI VIA ARC
                                            node_clone.peers.insert(pid, client);
                                            
                                            // Kirim Heartbeat Pancingan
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
                    // Manager mungkin belum siap, ignore.
                }
            }
        }
    }
}