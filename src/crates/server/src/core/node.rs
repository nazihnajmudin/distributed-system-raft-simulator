use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use common::dto::{ClientCmd, ClientResponse};
use prost::Message;
use tokio::sync::{Mutex, mpsc, oneshot};
use crate::config::Config;
use crate::core::timer::{RaftTimer, TimerImpl};
use crate::network::grpc::client::RaftClient;
use crate::network::grpc::raft_proto::LogEntry;
use crate::consensus::election::ElectionHandler;
use crate::storage::StorageEngine;
use crate::core::state::{RaftState, RaftRole};
use crate::core::events::InternalEvent;
use anyhow::Result;

/**
 * Struktur Utama Node Raft
 * Bertugas mengorkestrasi komponen (Timer, Network, Storage, State)
 */
#[derive(Debug)]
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

    // Channel untuk mengirim event ke diri sendiri (Main Loop)
    pub event_tx: mpsc::Sender<InternalEvent>,
    // Key: Log Index, Value: Sender untuk membalas ke REST Handler
    pub pending_responses: Mutex<HashMap<u64, oneshot::Sender<ClientResponse>>>,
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
        event_tx: mpsc::Sender<InternalEvent>,
    ) -> Result<Arc<Self>> {
        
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

    // Helper parsing ID dari string "node-2:50051" atau "http://node-2:50051"
    fn guess_id_from_addr(addr: &str) -> u64 {
        // Logika kasar: cari angka di dalam string.
        // node-2 -> 2
        let s = addr.replace("http://", "").replace("https://", "");
        let host = s.split(':').next().unwrap_or("");
        let parts: Vec<&str> = host.split('-').collect();
        if parts.len() > 1 {
            return parts.last().unwrap().parse().unwrap_or(0);
        }
        return 0;
    }

    /// Loop utama node (Tick timer, process events)
    pub async fn run(self: Arc<Self>, mut rx: mpsc::Receiver<InternalEvent>) -> Result<()> {
        println!("Node {} running logic loop...", self.id);
        
        // Interval tick untuk timer check (sangat cepat, misal 10ms)
        let mut tick_interval = tokio::time::interval(tokio::time::Duration::from_millis(10));

        loop {
            tokio::select! {
                // 1. Timer Tick
                _ = tick_interval.tick() => {
                    self.handle_timer_tick().await?;
                }

                // 2. Incoming Internal Events (Vote Result, Append Result, Client Cmd)
                Some(event) = rx.recv() => {
                    self.handle_event(event).await?;
                }
            }
        }
    }

    /// Timer Tick
    async fn handle_timer_tick(self: &Arc<Self>) -> Result<()> {
        let mut timer = self.timer.lock().await;
        let mut state = self.state.lock().await;

        if state.is_leader() {
            if timer.heartbeat_expired() {
                timer.reset_heartbeat_timer();
                drop(state);
                drop(timer);
                let node = self.clone(); 
                
                tokio::spawn(async move {
                    use crate::consensus::replication::ReplicationHandler;
                    if let Err(e) = node.send_append_entries().await {
                        eprintln!("Error sending heartbeat: {}", e);
                    }
                });
            }
        } else {
            if timer.election_expired() {
                println!("Node {} Election Timeout! Starting election...", self.id);
                timer.reset_election_timer();
                drop(state);
                drop(timer);

                use crate::consensus::election::ElectionHandler;
                
                // Clone Arc untuk dibawa ke task baru
                let node_clone = self.clone(); 
                
                tokio::spawn(async move {
                    if let Err(e) = node_clone.start_election().await {
                        println!("Error starting election: {}", e);
                    }
                });
            }
        }
        Ok(())
    }

    /// Handler event sentral (Implementation details di langkah selanjutnya)
    async fn handle_event(&self, event: InternalEvent) -> Result<()> {
        match event {
            InternalEvent::VoteResult { peer_id, response } => {
                use crate::consensus::election::ElectionHandler;
                // Memanggil handler di election.rs
                self.on_vote_response(peer_id, response).await?;
            }
            
            InternalEvent::AppendEntriesResult { peer_id, response } => {
                use crate::consensus::replication::ReplicationHandler;
                // Memanggil handler di replication.rs
                self.on_append_entries_response(peer_id, response).await?;
            }
            
            InternalEvent::ClientCommand { cmd, tx } => {
                // Panggil propose yang baru kita buat
                self.propose(cmd, tx).await?;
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
}