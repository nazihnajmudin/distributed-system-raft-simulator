// Force recompile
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
use crate::consensus::replication::ReplicationHandler;
use crate::storage::StorageEngine;
use crate::core::state::{RaftState, RaftRole};
use crate::core::events::InternalEvent;
use anyhow::Result;

// NAZIH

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
        id: u64,
        http_addr: String,
        grpc_addr: String,
        config: Config,
        state: Arc<Mutex<RaftState>>,
        storage: Arc<Box<dyn StorageEngine>>,
        timer: TimerImpl,
        peers: HashMap<u64, RaftClient>,
        event_tx: mpsc::Sender<InternalEvent>,
    ) -> Result<Self> {
        // Load persistent state
        let initial_term = storage.getTerm()?;
        let initial_voted_for = storage.getVotedFor()?;
        {
            let mut s = state.lock().await;
            s.current_term = initial_term;
            s.voted_for = initial_voted_for;
        }

        Ok(Self {
            id,
            http_addr,
            grpc_addr,
            config,
            state,
            storage,
            timer: Mutex::new(Box::new(timer)),
            peers,
            event_tx,
            pending_responses: Mutex::new(HashMap::new()),
        })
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
        println!("Node {} menjalankan loop logika...", self.id);
        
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
                    if let Err(e) = node.sendAppendEntries().await {
                        eprintln!("Gagal mengirim heartbeat: {}", e);
                    }
                });
            }
        } else {
            if timer.election_expired() {
                println!("Node {} timeout pemilihan! Memulai election...", self.id);
                timer.reset_election_timer();
                drop(state);
                drop(timer);

                use crate::consensus::election::ElectionHandler;
                
                // Clone Arc untuk dibawa ke task baru
                let node_clone = self.clone(); 

                tokio::spawn(async move {
                    if let Err(e) = node_clone.startElection().await {
                            println!("Gagal memulai pemilihan: {}", e);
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
                self.onVoteResponse(peer_id, response).await?;
            }
            
            InternalEvent::AppendEntriesResult { peer_id, response } => {
                use crate::consensus::replication::ReplicationHandler;
                // Memanggil handler di replication.rs
                self.onAppendEntriesResponse(peer_id, response).await?;
            }
            
            InternalEvent::ClientCommand { cmd, tx } => {
                // Panggil propose yang baru kita buat
                self.propose(cmd, tx).await?;
            }
            
            InternalEvent::Shutdown => {
                println!("Node berhenti (shutdown)...");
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
        println!("[RaftNode] propose dipanggil dengan cmd={:?}", cmd);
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
        let last_index = self.storage.lastLogIndex()?;
        let new_index = last_index + 1;
        let current_term = state.current_term;

        // Drop the initial state lock before performing IO and before re-locking later.
        drop(state);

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
            self.storage.appendLog(&entry_bytes)?;

        println!("Leader mengusulkan indeks log: {} (Term {})", new_index, current_term);

        // 4. Update Log Index diri sendiri
        // Karena kita leader, next_index dan match_index diri sendiri tidak di-track di map `peers`,
        // tapi secara implisit log kita sudah up-to-date.
        // Namun, kita perlu simpan 'pending response' untuk dijawab saat commit nanti.
        {
            let mut pending = self.pending_responses.lock().await;
            pending.insert(new_index, tx);
            println!("[RaftNode] respons pending disimpan untuk indeks {}", new_index);
        }

        // Drop lock state sebelum memanggil fungsi async lain (sendAppendEntries)
        // But before that, mark self as replicated for the new index (fast-commit for single-node)
        {
            let mut state = self.state.lock().await;
            // mark match_index for self
            state.match_index.insert(self.id, new_index);
            state.next_index.insert(self.id, new_index + 1);

            // If cluster size is 1 (no peers), we can commit immediately
            let total_nodes = state.peers.len() + 1;
            let majority = (total_nodes / 2) + 1;
            let mut replicated = 0usize;
            // count nodes including self that have match_index >= new_index
            for (&peer, &midx) in &state.match_index {
                if midx >= new_index { replicated += 1; }
            }
            // include self if not present
            if !state.match_index.contains_key(&self.id) { replicated += 1; }

            if replicated >= majority {
                let old_commit = state.commit_index;
                state.commit_index = new_index;
                println!("Leader melakukan commit indeks {} segera (direplikasi {}/{})", new_index, replicated, total_nodes);
                drop(state);
                let _ = self.applyToStateMachine().await;
                let _ = self.notifyPendingClients(old_commit, new_index).await;
            } else {
                drop(state);
            }
        }

        // 5. Trigger Replikasi Segera
        use crate::consensus::replication::ReplicationHandler;
        self.sendAppendEntries().await?;

        Ok(())
    }

    /// Memberikan respon sukses ke client untuk range index yang baru saja commit
    pub async fn notifyPendingClients(&self, old_commit: u64, new_commit: u64) {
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
                println!("Client diberitahu untuk Indeks Log {}", idx);
            }
        }
    }

    /// Helper: Ambil term dari log pada index X (untuk validasi VoteRequest)
    pub fn getLogTerm(&self, index: u64) -> Result<u64> {
        if index == 0 { return Ok(0); }
        
        match self.storage.getLog(index)? {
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

// NAZIH - Implementasi ElectionHandler
#[tonic::async_trait]
impl ElectionHandler for RaftNode {
    async fn startElection(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        state.role = RaftRole::Candidate;
        state.current_term += 1;
        state.voted_for = Some(self.id.to_string()); // Vote diri sendiri
        // Reset votes_received and count self-vote
        state.votes_received.clear();
        state.votes_received.insert(self.id);
        println!("[{}] Pemilihan dimulai (term {})", self.id, state.current_term);

        // Quick majority check (helpful for single-node or small dev clusters)
        let total_nodes = state.peers.len() + 1; // peers + self
        let majority = (total_nodes / 2) + 1;
        if state.votes_received.len() >= majority {
            state.role = RaftRole::Leader;
            state.leader_id = Some(self.id);
            println!("[{}] Menjadi LEADER (mayoritas segera: {}/{})", self.id, state.votes_received.len(), total_nodes);
            drop(state);
            use crate::consensus::replication::ReplicationHandler;
            // Send initial empty AppendEntries (heartbeats)
            if let Err(e) = self.sendAppendEntries().await {
                eprintln!("Gagal mengirim heartbeat awal: {}", e);
            }
            return Ok(());
        }

        // Broadcast RequestVote ke semua peers
                let request = crate::network::grpc::raft_proto::VoteRequest {
            term: state.current_term,
            candidate_id: self.id,  // u64
            last_log_index: self.storage.lastLogIndex()?,
            last_log_term: self.getLogTerm(self.storage.lastLogIndex()?)?,
        };

        drop(state); // Unlock

        let event_tx = self.event_tx.clone();
        for (peer_id, client) in &self.peers {
            let req = request.clone();
            let mut client = client.clone();
            let event_tx = event_tx.clone();
            let peer_id = *peer_id; // Copy
            tokio::spawn(async move {
                match client.send_vote_request(req).await {
                    Ok(resp) => {
                        let _ = event_tx.send(InternalEvent::VoteResult { peer_id, response: resp }).await;
                    }
                    Err(e) => println!("Permintaan vote ke {} gagal: {}", peer_id, e),
                }
            });
        }

        Ok(())
    }

    async fn handleRequestVote(&self, request: crate::network::grpc::raft_proto::VoteRequest) -> Result<crate::network::grpc::raft_proto::VoteResponse> {
        let mut state = self.state.lock().await;

        let vote_granted = if request.term < state.current_term {
            false
        } else {
            if request.term > state.current_term {
                state.current_term = request.term;
                state.voted_for = None;
                state.role = RaftRole::Follower;
            }

            // Vote jika belum vote atau sudah vote untuk candidate ini
            if state.voted_for.is_none() || state.voted_for.as_ref() == Some(&request.candidate_id.to_string()) {
                // Cek log up-to-date
                let last_log_index = self.storage.lastLogIndex()?;
                let last_log_term = self.getLogTerm(last_log_index)?;
                if request.last_log_term > last_log_term ||
                   (request.last_log_term == last_log_term && request.last_log_index >= last_log_index) {
                    state.voted_for = Some(request.candidate_id.to_string());
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };

        Ok(crate::network::grpc::raft_proto::VoteResponse {
            term: state.current_term,
            vote_granted,
        })
    }

    async fn onVoteResponse(&self, peer_id: u64, response: crate::network::grpc::raft_proto::VoteResponse) -> Result<()> {
        let mut state = self.state.lock().await;

        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.votes_received.clear();
            return Ok(());
        }

        if state.role == RaftRole::Candidate && response.vote_granted {
            state.votes_received.insert(peer_id);
            let total_nodes = state.peers.len() + 1;
            let majority = (total_nodes / 2) + 1;
            println!("[{}] Menerima suara dari {} (jumlah {}/{})", self.id, peer_id, state.votes_received.len(), total_nodes);
            if state.votes_received.len() >= majority {
                state.role = RaftRole::Leader;
                state.leader_id = Some(self.id);
                println!("[{}] Menjadi LEADER (term {})", self.id, state.current_term);
                drop(state);
                use crate::consensus::replication::ReplicationHandler;
                if let Err(e) = self.sendAppendEntries().await {
                    eprintln!("Gagal mengirim heartbeat setelah menjadi leader: {}", e);
                }
            }
        }

        Ok(())
    }
}

// NAZIH - Implementasi ReplicationHandler
#[tonic::async_trait]
impl ReplicationHandler for RaftNode {
    async fn sendAppendEntries(&self) -> Result<()> {
        let state = self.state.lock().await;
        if state.role != RaftRole::Leader {
            return Ok(());
        }
        // For each peer, build AppendEntries with entries starting at peer_next_index
        let last_index = self.storage.lastLogIndex()?;

        let event_tx = self.event_tx.clone();
        for (peer_id, client) in &self.peers {
            let mut client = client.clone();
            let event_tx = event_tx.clone();
            let peer_id = *peer_id; // Copy

            // Determine next index for this peer
            let peer_next = state.next_index.get(&peer_id).cloned().unwrap_or(1);

            // prev_log_index is peer_next - 1
            let prev_log_index = if peer_next == 0 { 0 } else { peer_next - 1 };
            let prev_log_term = self.getLogTerm(prev_log_index)?;

            // Collect entries from peer_next ..= last_index
            let mut entries = Vec::new();
            for idx in peer_next..=last_index {
                if let Some(bytes) = self.storage.getLog(idx)? {
                    if let Ok(entry) = crate::network::grpc::raft_proto::LogEntry::decode(&bytes[..]) {
                        entries.push(entry);
                    }
                }
            }

            let request = crate::network::grpc::raft_proto::AppendEntriesRequest {
                term: state.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: state.commit_index,
            };

            tokio::spawn(async move {
                match client.send_append_entries(request).await {
                    Ok(resp) => {
                        let _ = event_tx.send(InternalEvent::AppendEntriesResult { peer_id, response: resp }).await;
                    }
                    Err(e) => println!("Pengiriman AppendEntries ke {} gagal: {}", peer_id, e),
                }
            });
        }

        drop(state);

        Ok(())
    }

    async fn handleAppendEntries(&self, request: crate::network::grpc::raft_proto::AppendEntriesRequest) -> Result<crate::network::grpc::raft_proto::AppendEntriesResponse> {
        let mut state = self.state.lock().await;
        let resp_term = state.current_term;

        if request.term < state.current_term {
            return Ok(crate::network::grpc::raft_proto::AppendEntriesResponse {
                term: resp_term,
                success: false,
                conflict_index: 0,
                conflict_term: 0,
            });
        }

        if request.term > state.current_term {
            state.current_term = request.term;
            state.voted_for = None;
            state.role = RaftRole::Follower;
        }

        // Reset election timer
        // TODO: call timer.reset_election_timer();

        // Check log consistency
        let success = if request.prev_log_index == 0 ||
                      (self.storage.lastLogIndex()? >= request.prev_log_index &&
                       self.getLogTerm(request.prev_log_index)? == request.prev_log_term) {
            // Append entries
            for entry in &request.entries {
                // Encode entry back to bytes and append to storage
                let mut buf = Vec::new();
                if let Ok(_) = entry.encode(&mut buf) {
                    let _ = self.storage.appendLog(&buf);
                }
            }
            if request.leader_commit > state.commit_index {
                let new_commit = std::cmp::min(request.leader_commit, self.storage.lastLogIndex()?);
                let old_commit = state.commit_index;
                state.commit_index = new_commit;
                drop(state);
                // Apply entries and notify pending clients
                let _ = self.applyToStateMachine().await;
                let _ = self.notifyPendingClients(old_commit, new_commit).await;
                // re-lock for consistency after applying
                let mut state = self.state.lock().await;
                // update resp_term in case term changed
                // (we will still return resp_term captured earlier)
            }
            true
        } else {
            false
        };

        Ok(crate::network::grpc::raft_proto::AppendEntriesResponse {
            term: resp_term,
            success,
            conflict_index: 0,
            conflict_term: 0,
        })
    }

    async fn onAppendEntriesResponse(&self, _peer_id: u64, response: crate::network::grpc::raft_proto::AppendEntriesResponse) -> Result<()> {
        let mut state = self.state.lock().await;

        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            return Ok(());
        }


        if state.role == RaftRole::Leader && response.success {
            // Update match_index/next_index for the peer
            // Note: response does not include follower's match index in our proto; assume success for last sent index
            // For simplicity, set match_index to leader last_log_index
            let last_index = self.storage.lastLogIndex()?;
            state.match_index.insert(_peer_id, last_index);
            state.next_index.insert(_peer_id, last_index + 1);

            // Advance commit_index if a majority have replicated
            let mut match_indices: Vec<u64> = state.match_index.values().cloned().collect();
            // include self
            match_indices.push(self.storage.lastLogIndex()?);
            match_indices.sort_unstable();
            // find N such that a majority have match_index >= N
            let majority = (state.peers.len() + 1) / 2 + 1;
            // pick the element at position len - majority
            if match_indices.len() >= majority {
                let idx_pos = match_indices.len() - majority;
                let candidate = match_indices[idx_pos];
                if candidate > state.commit_index {
                    // only commit entries from current term
                    if self.getLogTerm(candidate)? == state.current_term {
                        let old_commit = state.commit_index;
                        state.commit_index = candidate;
                        drop(state);
                        let _ = self.applyToStateMachine().await;
                        let _ = self.notifyPendingClients(old_commit, candidate).await;
                        return Ok(());
                    }
                }
            }
        }

        Ok(())
    }

    async fn applyToStateMachine(&self) -> Result<()> {
        // Apply committed but not yet applied entries
        let mut state = self.state.lock().await;
        let mut last_applied = state.last_applied;
        let commit_index = state.commit_index;

        drop(state);

        for index in (last_applied + 1)..=commit_index {
            if let Some(log_bytes) = self.storage.getLog(index)? {
                let entry: crate::network::grpc::raft_proto::LogEntry = prost::Message::decode(&log_bytes[..])?;
                if !entry.command.is_empty() {
                    // Deserialize ClientCmd
                    if let Ok(cmd) = serde_json::from_slice::<common::dto::ClientCmd>(&entry.command) {
                        match cmd.op.as_str() {
                            "set" => {
                                if let Some(val) = cmd.value {
                                        let _ = self.storage.applyKv(&cmd.key, &val);
                                }
                            }
                            "append" => {
                                    let existing = self.storage.getKv(&cmd.key)? .unwrap_or_default();
                                let add = cmd.value.unwrap_or_default();
                                let newv = format!("{}{}", existing, add);
                                    let _ = self.storage.applyKv(&cmd.key, &newv);
                            }
                            "del" => {
                                // Return deleted value by setting empty string
                                    let existing = self.storage.getKv(&cmd.key)? .unwrap_or_default();
                                    let _ = self.storage.applyKv(&cmd.key, "");
                                // If there is a pending response, send deleted value
                                let mut pending = self.pending_responses.lock().await;
                                if let Some(tx) = pending.remove(&index) {
                                    let _ = tx.send(common::dto::ClientResponse { success: true, data: Some(existing), error: None, leader_redirect: None });
                                }
                                // continue to next
                                last_applied = index;
                                continue;
                            }
                            "strln" => {
                                let existing = self.storage.getKv(&cmd.key)? .unwrap_or_default();
                                let len = existing.len().to_string();
                                let mut pending = self.pending_responses.lock().await;
                                if let Some(tx) = pending.remove(&index) {
                                    let _ = tx.send(common::dto::ClientResponse { success: true, data: Some(len), error: None, leader_redirect: None });
                                }
                                last_applied = index;
                                continue;
                            }
                            _ => {}
                        }

                        // For set/append we may need to reply OK
                        if cmd.op == "set" || cmd.op == "append" {
                            let mut pending = self.pending_responses.lock().await;
                            if let Some(tx) = pending.remove(&index) {
                                let _ = tx.send(common::dto::ClientResponse { success: true, data: None, error: None, leader_redirect: None });
                            }
                        }
                    }
                }
            }
            last_applied = index;
        }

        // Update state.last_applied
        let mut state = self.state.lock().await;
        state.last_applied = last_applied;

        Ok(())
    }
}

impl RaftNode {
    async fn onVoteResponse(&self, peer_id: u64, response: crate::network::grpc::raft_proto::VoteResponse) -> Result<()> {
        self.handleVoteResult(peer_id, response).await
    }

    pub async fn handleVoteResult(&self, peer_id: u64, response: crate::network::grpc::raft_proto::VoteResponse) -> Result<()> {
        let mut state = self.state.lock().await;

        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            return Ok(());
        }

        Ok(())
    }

    pub async fn handleAppendEntriesResult(&self, peer_id: u64, response: crate::network::grpc::raft_proto::AppendEntriesResponse) -> Result<()> {
        let mut state = self.state.lock().await;

        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            return Ok(());
        }

        if state.role == RaftRole::Leader && response.success {
            // TODO: Update match_index, check commit
        }

        Ok(())
    }
}