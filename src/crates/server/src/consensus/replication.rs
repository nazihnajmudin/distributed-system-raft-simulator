use std::cmp;
use std::time::Instant;

use anyhow::Result;
use common::dto::ClientCmd;
use prost::Message;
use crate::core::events::InternalEvent;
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
    async fn on_append_entries_response(&self, peer_id: u64, response: AppendEntriesResponse, msg_match_index: u64) -> Result<()>;
    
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

        for peer_id in &state.peers {
            let peer_id = *peer_id;
            // Get client from DashMap
            let client_opt = self.peers.get(&peer_id).map(|c| c.value().clone());
            if client_opt.is_none() { continue; }
            let mut client = client_opt.unwrap();

            let next_idx = *state.next_index.get(&peer_id).unwrap_or(&1);
            let last_log_index = self.storage.last_log_index()?;

            let mut entries = Vec::new();
            if last_log_index >= next_idx {
                let end_idx = cmp::min(last_log_index, next_idx + 100); 
                for i in next_idx..=end_idx {
                    if let Some(entry_bytes) = self.storage.get_log(i)? {
                        let entry = LogEntry::decode(&entry_bytes[..])?;
                        entries.push(entry);
                    }
                }
            }

            let prev_log_index = next_idx - 1;
            let prev_log_term = self.get_log_term(prev_log_index)?;
            
            // [BARU] Hitung index terakhir yang dikirim dalam batch ini
            // Jika entries kosong (heartbeat), match index tetap di prev_log_index
            let entries_len = entries.len() as u64;
            let msg_match_index = prev_log_index + entries_len;

            let request = AppendEntriesRequest {
                term: state.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                leader_commit: state.commit_index,
                entries,
                sender_id: self.id,
            };

            let tx = self.event_tx.clone();
            tokio::spawn(async move {
                match client.send_append_entries(request).await {
                    Ok(resp) => {
                        let event = InternalEvent::AppendEntriesResult {
                            peer_id,
                            response: resp,
                            msg_match_index, // Pass context ke event loop
                        };
                        let _ = tx.send(event).await;
                    },
                    Err(_) => {}
                };
            });
        }

        Ok(())
    }

    async fn handle_append_entries(&self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse> {
        let mut state = self.state.lock().await;

        if request.term < state.current_term {
            return Ok(AppendEntriesResponse {
                term: state.current_term,
                success: false,
                conflict_index: 0,
                conflict_term: 0,
            });
        }

        // UPDATED: Logic Safe Persistence
        if request.term > state.current_term {
            state.current_term = request.term;
            state.voted_for = None; // Reset vote karena term baru
            // Atomic persist
            self.storage.save_hard_state(state.current_term, None)?;
        }
        // Jika term sama, state.voted_for tidak berubah

        state.role = RaftRole::Follower;
        state.leader_id = Some(request.leader_id); 
        
        {
            let mut timer = self.timer.lock().await;
            timer.reset_election_timer();
        }

        let last_log_index = self.storage.last_log_index()?;
        let current_term = state.current_term;
        drop(state);

        if request.prev_log_index > last_log_index {
            return Ok(AppendEntriesResponse {
                term: current_term,
                success: false,
                conflict_index: last_log_index + 1,
                conflict_term: 0,
            });
        }
        
        let my_prev_term = self.get_log_term(request.prev_log_index)?;
        if my_prev_term != request.prev_log_term {
             return Ok(AppendEntriesResponse {
                term: current_term,
                success: false,
                conflict_index: request.prev_log_index,
                conflict_term: my_prev_term,
            });
        }

        let entries_count = request.entries.len() as u64;
        for entry in request.entries {
            let existing_term = self.get_log_term(entry.index)?;
            if existing_term != 0 && existing_term != entry.term {
                println!("Conflict di index {}. Existing Term: {}, New Term: {}. Truncating...", 
                    entry.index, existing_term, entry.term);
                self.storage.delete_logs_from(entry.index)?;
            }
            let mut bytes = Vec::new();
            entry.encode(&mut bytes)?;
            self.storage.append_log(entry.index, &bytes)?;
        }

        let mut state = self.state.lock().await;
        if request.leader_commit > state.commit_index {
            let last_new_entry = request.prev_log_index + entries_count; 
            state.commit_index = cmp::min(request.leader_commit, last_new_entry);
            drop(state); 
            if let Err(e) = self.apply_to_state_machine().await {
                println!("Error apply: {}", e);
            }
        }

        Ok(AppendEntriesResponse {
            term: current_term,
            success: true,
            conflict_index: 0,
            conflict_term: 0,
        })
    }

    async fn on_append_entries_response(&self, peer_id: u64, response: AppendEntriesResponse, msg_match_index: u64) -> Result<()> {
        let mut state = self.state.lock().await;
        
        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            self.storage.save_hard_state(state.current_term, None)?;
            return Ok(());
        }
        
        if state.role != RaftRole::Leader { return Ok(()); }

        // [BARU] Update Last Ack Time (Untuk Lease Check)
        // Kita update setiap kali dapat respon dari term ini (sukses/gagal tetap berarti kontak hidup)
        state.last_ack.insert(peer_id, Instant::now());

        if response.success {
            let current_match = *state.match_index.get(&peer_id).unwrap_or(&0);
            if msg_match_index > current_match {
                state.match_index.insert(peer_id, msg_match_index);
                state.next_index.insert(peer_id, msg_match_index + 1);
            }

            let mut match_indexes: Vec<u64> = state.match_index.values().cloned().collect();
            let my_last_log = self.storage.last_log_index()?;
            match_indexes.push(my_last_log); 
            match_indexes.sort_unstable(); 
            let quorum_idx = (match_indexes.len() - 1) / 2; 
            let n = match_indexes[quorum_idx]; 

            if n > state.commit_index {
                drop(state);
                let log_term = self.get_log_term(n)?;
                let mut state = self.state.lock().await;
                if log_term == state.current_term && state.role == RaftRole::Leader {
                    let old_commit = state.commit_index;
                    state.commit_index = n;
                    drop(state); 
                    self.notify_pending_clients(old_commit, n).await;
                    let _ = self.apply_to_state_machine().await;
                }
            }
        } else {
            let next = *state.next_index.get(&peer_id).unwrap_or(&1);
            let new_next = if response.conflict_index > 0 { response.conflict_index } else { if next > 1 { next - 1 } else { 1 } };
            state.next_index.insert(peer_id, new_next);
        }
        Ok(())
    }

    /**
     * Menerapkan log yang sudah commit ke State Machine (KV Store)
     */
    async fn apply_to_state_machine(&self) -> Result<()> {
        // Kita gunakan loop agar terus mengejar ketertinggalan last_applied
        loop {
            // 1. Ambil Lock State untuk cek index
            let mut state = self.state.lock().await;
            
            if state.last_applied >= state.commit_index {
                break; // Sudah up-to-date
            }

            let index_to_apply = state.last_applied + 1;
            
            // Drop lock agar operasi DB/Parsing tidak memblokir Raft (Election/Heartbeat)
            drop(state);

            // 2. Ambil Log dari Storage
            if let Some(bytes) = self.storage.get_log(index_to_apply)? {
                let entry = LogEntry::decode(&bytes[..])?;
                
                // Pastikan tipe entry adalah COMMAND (bukan ConfigChange dummy)
                if entry.entry_type == "COMMAND" {
                    // 3. Parse Command
                    let cmd: ClientCmd = serde_json::from_slice(&entry.command)?;
                    println!("Applying Log [{}]: {} {}", index_to_apply, cmd.op, cmd.key);

                    // 4. Eksekusi ke KV Store
                    match cmd.op.as_str() {
                        "set" => {
                            if let Some(val) = cmd.value {
                                self.storage.apply_kv(&cmd.key, &val)?;
                            }
                        },
                        "del" => {
                            self.storage.delete_kv(&cmd.key)?;
                        },
                        "append" => {
                            // Logic: Read Old -> Concat -> Write New
                            let old_val = self.storage.get_kv(&cmd.key)?.unwrap_or_default();
                            let append_val = cmd.value.unwrap_or_default();
                            let new_val = format!("{}{}", old_val, append_val);
                            self.storage.apply_kv(&cmd.key, &new_val)?;
                        },
                        // "strln" adalah Read-Only operation, tidak perlu diaplikasikan ke storage
                        // karena state tidak berubah. Client akan membaca hasilnya via GET/Execute langsung.
                        _ => {}
                    }
                }
            }

            // 5. Update last_applied
            let mut state = self.state.lock().await;
            state.last_applied = index_to_apply;
            
            // Loop continue untuk cek apakah ada log berikutnya...
        }
        
        Ok(())
    }
}