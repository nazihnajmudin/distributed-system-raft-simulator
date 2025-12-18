use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use common::dto::{ClientCmd, ClientResponse};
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
    pub pending_responses: Mutex<HashMap<u64, oneshot::Sender<ClientResponse>>>,
}

impl RaftNode {
    pub async fn new(
        config: Config, 
        storage: Box<dyn StorageEngine>,
        event_tx: mpsc::Sender<InternalEvent>,
    ) -> Result<Arc<Self>> {
        
        let initial_term = storage.get_term()?;
        let initial_voted_for = storage.get_voted_for()?;

        let peers = DashMap::new();
        let mut peer_ids: HashSet<u64> = HashSet::new();
        
        // UPDATED: Parsing Peer Config secara Deterministik
        // Format Config CLI: --peer "2=127.0.0.1:50052"
        for peer_cfg in &config.peers {
            // Parsing format "ID=ADDRESS"
            let parts: Vec<&str> = peer_cfg.split('=').collect();
            if parts.len() != 2 {
                eprintln!("ERROR: Format peer salah: '{}'. Gunakan format 'ID=ADDRESS' (e.g., 2=127.0.0.1:50052)", peer_cfg);
                continue; // Skip atau bisa panic jika ingin strict
            }

            let peer_id: u64 = parts[0].parse().unwrap_or(0);
            let peer_addr = parts[1].to_string();

            if peer_id == 0 || peer_id == config.node_id {
                continue;
            }

            println!("Node {}: Mengonfigurasi Peer {} di {}", config.node_id, peer_id, peer_addr);
            peer_ids.insert(peer_id);

            // Coba connect (Best effort saat startup)
            match RaftClient::connect(peer_addr.clone()).await {
                Ok(client) => {
                    peers.insert(peer_id, client);
                },
                Err(e) => {
                    println!("WARNING: Gagal connect ke peer {}: {}. Akan dicoba nanti.", peer_id, e);
                    // Tetap masukkan ke peer_ids agar logika consensus tahu dia ada
                }
            }
        }
        
        let mut state = RaftState::new(peer_ids);
        state.current_term = initial_term;
        state.voted_for = initial_voted_for;
        
        let timer = TimerImpl::new(
            config.election_timeout_min, 
            config.election_timeout_max, 
            config.heartbeat_interval
        );

        // Task 5.3 Preparation: Set interval behavior di run()
        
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
            pending_responses: Mutex::new(HashMap::new()),
        }))
    }

    // REMOVED: fn guess_id_from_addr(...)

    pub async fn run(self: Arc<Self>, mut rx: mpsc::Receiver<InternalEvent>) -> Result<()> {
        println!("Node {} running logic loop...", self.id);
        
        // 1. Spawn Background Ticker Task
        // Task ini bertugas mengirim sinyal 'Tick' ke event loop utama.
        // Dengan masuk antrean yang sama (mpsc), Tick tidak akan di-starve oleh network event.
        let tx_ticker = self.event_tx.clone();
        tokio::spawn(async move {
            // Interval tick resolusi tinggi (misal 20ms) agar timer check cukup akurat
            let mut interval = tokio::time::interval(tokio::time::Duration::from_millis(20));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            
            loop {
                interval.tick().await;
                // Kirim tick ke main loop
                if tx_ticker.send(InternalEvent::Tick).await.is_err() {
                    // Main loop dropped receiver (shutdown), stop ticker
                    break;
                }
            }
        });

        // 2. Main Event Processing Loop
        // Tidak ada lagi select! yang kompleks. Semua adalah Event.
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
}