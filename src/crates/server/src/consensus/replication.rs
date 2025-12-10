use std::cmp;

use anyhow::Result;
use prost::Message;
use crate::core::node::RaftNode;
use crate::core::state::RaftRole;
use  crate::network::grpc::raft_proto::{AppendEntriesRequest, AppendEntriesResponse, LogEntry};

/**
 * Trait untuk menangani Replikasi Log dan Heartbeat
 */
#[tonic::async_trait]
pub trait ReplicationHandler {
    /**
     * (Leader Only) Mengirim AppendEntries (Heartbeat atau Data) ke semua follower
     * Harus menghandle retry dan backoff jika network fail.
     */
    async fn send_append_entries(&self) -> Result<()>;

    /**
     * Menangani AppendEntries RPC yang masuk dari Leader
     * @param request Data log/heartbeat
     * @return AppendEntriesResponse (success, term, conflict_index)
     */
    async fn handle_append_entries(&self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse>;

    /**
     * (Leader Only) Logika ketika mendapat response sukses/gagal dari follower
     * Jika sukses: update match_index & next_index, cek commit index
     * Jika gagal: kurangi next_index, retry
     */
    async fn on_append_entries_response(&self, peer_id: u64, response: AppendEntriesResponse) -> Result<()>;
    
    /// Menerapkan log yang sudah commit ke State Machine (KV Store)
    async fn apply_to_state_machine(&self) -> Result<()>;
}


#[tonic::async_trait]
impl ReplicationHandler for RaftNode {
    async fn send_append_entries(&self) -> Result<()> {
        let state = self.state.lock().await;

        if state.role != RaftRole::Leader {
            return Ok(());
        }

        // Iterasi ke setiap peer untuk mengirim Log atau Heartbeat
        for peer_id in &state.peers {
            let peer_id = *peer_id;
            
            // 1. Tentukan index log yang harus dikirim ke peer ini
            let next_idx = *state.next_index.get(&peer_id).unwrap_or(&1);
            let last_log_index = self.storage.last_log_index()?;

            // 2. Siapkan entries (jika next_idx <= last_log_index)
            let mut entries = Vec::new();
            if last_log_index >= next_idx {
                for i in next_idx..=last_log_index {
                    if let Some(entry_bytes) = self.storage.get_log(i)? {
                        // Decode bytes ke LogEntry struct
                        let entry = LogEntry::decode(&entry_bytes[..])?;
                        entries.push(entry);
                    }
                }
            }

            // 3. Tentukan prev_log_index dan prev_log_term (untuk konsistensi)
            let prev_log_index = next_idx - 1;
            let prev_log_term = if prev_log_index == 0 {
                0
            } else {
                self.get_log_term(prev_log_index)?
            };

            // 4. Build Request
            let request = AppendEntriesRequest {
                term: state.current_term,
                leader_id: self.id, // ID Leader (u64)
                prev_log_index,
                prev_log_term,
                leader_commit: state.commit_index,
                entries,
            };

            // 5. Kirim via gRPC Client (Non-blocking spawn)
            if let Some(client) = self.peers.get(&peer_id) {
                let mut client = client.clone();
                let node = self.clone(); // Clone Arc untuk move ke async block (bukan rekursif, tapi referensi ke self)
                // Note: Self di sini adalah &RaftNode, tapi implementasi ini ada di Arc<RaftNode> biasanya.
                // Untuk amannya, kita asumsikan struktur pemanggil menghandle ini. 
                // Di sini kita pakai logic mock channel atau print dulu seperti election.
                
                tokio::spawn(async move {
                    match client.send_append_entries(request).await {
                        Ok(resp) => {
                            // TODO: Di production, kirim event ke main loop.
                            // Disini kita panggil handler langsung (perlu wrap logic agar safe)
                            // node.on_append_entries_response(peer_id, resp).await;
                            
                            // Mock call:
                            println!("AE Response dari {}: success={}", peer_id, resp.success);
                        },
                        Err(e) => {
                            println!("Gagal kirim AppendEntries ke {}: {}", peer_id, e);
                        }
                    };
                });
            }
        }

        Ok(())
    }

    async fn handle_append_entries(&self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse> {
        let mut state = self.state.lock().await;

        // 1. Reply false if term < currentTerm
        if request.term < state.current_term {
            return Ok(AppendEntriesResponse {
                term: state.current_term,
                success: false,
                conflict_index: 0,
                conflict_term: 0,
            });
        }

        // 2. Jika term valid, reset heartbeat & update state
        state.current_term = request.term;
        state.role = RaftRole::Follower;
        state.leader_id = Some(request.leader_id);
        self.storage.set_term(state.current_term)?;

        // Reset Timer
        {
            let mut timer = self.timer.lock().await;
            timer.reset_election_timer();
        }

        // 3. Reply false if log doesn't contain an entry at prevLogIndex whose term matches prevLogTerm
        let last_log_index = self.storage.last_log_index()?;
        
        // Drop lock untuk akses storage helper
        drop(state);
        
        if request.prev_log_index > last_log_index {
            // Kita bahkan tidak punya log sampai index itu
            let current_term = self.storage.get_term()?; // Ambil term lagi krn drop lock
            return Ok(AppendEntriesResponse {
                term: current_term,
                success: false,
                conflict_index: last_log_index + 1, // Hint utk leader
                conflict_term: 0,
            });
        }
        
        // Cek Term pada prev_log_index
        let my_prev_term = self.get_log_term(request.prev_log_index)?;
        if my_prev_term != request.prev_log_term {
             let current_term = self.storage.get_term()?;
             return Ok(AppendEntriesResponse {
                term: current_term,
                success: false,
                conflict_index: request.prev_log_index, // Retry dari sini
                conflict_term: my_prev_term,
            });
        }

        // 4. Jika ada entries baru (Bukan sekadar Heartbeat)
        let entries_count = request.entries.len() as u64;
        for entry in request.entries {
            // Logic: Jika ada entry di index ini tapi term beda, hapus existing dan semua setelahnya.
            let idx = entry.index;
            let existing_term = self.get_log_term(idx)?;

            if existing_term > 0 && existing_term != entry.term {
                println!("Conflict di index {}. Overwriting...", idx);
                // Sled tidak punya "delete range", jadi kita overwrite saja nanti.
                // Tapi idealnya kita hapus "future logs" agar bersih.
                // Untuk implementation simple, kita timpa (append_log overwrite key).
            }
            
            // Encode ulang ke bytes (karena storage kita simpan bytes)
            let mut bytes = Vec::new();
            entry.encode(&mut bytes)?;
            self.storage.append_log(idx, &bytes)?;
        }

        // 5. Update Commit Index
        let mut state = self.state.lock().await; // Lock lagi
        if request.leader_commit > state.commit_index {
            // commitIndex = min(leaderCommit, index of last new entry)
            let last_new_entry = request.prev_log_index + entries_count; // Estimasi index terakhir
            state.commit_index = cmp::min(request.leader_commit, last_new_entry);
            
            // TODO: Trigger apply_to_state_machine
        }

        Ok(AppendEntriesResponse {
            term: state.current_term,
            success: true,
            conflict_index: 0,
            conflict_term: 0,
        })
    }

    async fn on_append_entries_response(&self, peer_id: u64, response: AppendEntriesResponse) -> Result<()> {
        let mut state = self.state.lock().await;

        // 1. Cek Term: Jika follower punya term lebih tinggi, kita turun jadi Follower
        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            self.storage.set_term(state.current_term)?;
            self.storage.set_voted_for(None)?;
            return Ok(());
        }

        if state.role != RaftRole::Leader {
            return Ok(());
        }

        if response.success {
            // 2. Log Replication Sukses
            // Update match_index dan next_index untuk peer tersebut
            // Kita butuh tahu berapa banyak entry yang tadi dikirim.
            // Karena kita tidak menyimpan context request di sini, kita estimasi:
            // match_index = match_index + entries.len() (Idealnya context dipassing).
            
            // Simplifikasi: set match_index ke last_log_index kita SAAT INI (optimistic)
            // Atau logic yang lebih robust: update berdasarkan index log terakhir yang kita punya.
            let last_idx = self.storage.last_log_index()?;
            
            // Update state
            state.match_index.insert(peer_id, last_idx);
            state.next_index.insert(peer_id, last_idx + 1);

            // 3. Cek Commit Index (Quorum Check)
            // Cari N sedemikian rupa sehingga N > commit_index,
            // log[N].term == current_term, dan match_index[i] >= N untuk mayoritas peer.
            let mut match_indexes: Vec<u64> = state.match_index.values().cloned().collect();
            match_indexes.push(last_idx); // Tambahkan diri sendiri
            match_indexes.sort_unstable(); // Sort ascending

            // Ambil median (titik quorum)
            // [1, 2, 5, 5, 6] -> quorum idx = 2 (nilai 5)
            let quorum_idx = match_indexes.len() / 2; 
            let n = match_indexes[quorum_idx]; // Ini adalah index yang direplikasi di mayoritas

            if n > state.commit_index {
                // Pastikan term log pada index N adalah current_term (Safety Rule Raft Figure 8)
                // Kita harus drop lock state dulu untuk akses storage
                drop(state);
                let log_term = self.get_log_term(n)?;
                let mut state = self.state.lock().await; // Lock lagi

                if log_term == state.current_term {
                    state.commit_index = n;
                    println!("Leader Commit Index naik ke {}", state.commit_index);
                    // Trigger Apply State Machine (bisa via channel notification)
                }
            }

        } else {
            // 4. Log Replication Gagal (Inconsistency)
            // Mundurkan next_index agar leader mengirim log yang lebih lama (backtracking)
            let current_next = *state.next_index.get(&peer_id).unwrap_or(&1);
            let new_next = if current_next > 1 { current_next - 1 } else { 1 };
            
            state.next_index.insert(peer_id, new_next);
            println!("Log conflict dengan {}. Backtracking next_index ke {}", peer_id, new_next);
            
            // Di run loop berikutnya, leader akan mengirim ulang dengan index lebih rendah.
        }

        Ok(())
    }

    async fn apply_to_state_machine(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        
        while state.last_applied < state.commit_index {
            state.last_applied += 1;
            let idx = state.last_applied;
            
            // Drop lock untuk baca log
            drop(state);
            
            if let Some(bytes) = self.storage.get_log(idx)? {
                let entry = LogEntry::decode(&bytes[..])?;
                println!("APPLYING LOG [{}] Term {}: {:?}", idx, entry.term, entry.command);
                
                // Disini kita parse command. 
                // Misal command bytes adalah JSON atau String: "SET A 10"
                // self.storage.apply_kv(...)
            }
            
            state = self.state.lock().await;
        }
        
        Ok(())
    }
}