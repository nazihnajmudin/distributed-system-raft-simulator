use std::cmp;
use std::time::Instant;

use anyhow::Result;
use common::dto::ClientCmd;
use common::events::MonitorEvent;
use prost::Message;
use crate::core::events::InternalEvent;
use crate::core::node::RaftNode;
use crate::core::state::RaftRole;
use crate::network::grpc::raft_proto::{AppendEntriesRequest, AppendEntriesResponse, LogEntry};

/**
 * Trait untuk menangani Replikasi Log dan Heartbeat dalam Raft
 * Mengatur pengiriman log entries dari leader ke followers dan menjaga konsistensi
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

        // 1. Kirim AppendEntries ke setiap peer
        for peer_id in &state.peers {
            let peer_id = *peer_id;
            let client_opt = self.peers.get(&peer_id).map(|c| c.value().clone());
            if client_opt.is_none() { continue; }
            let mut client = client_opt.unwrap();

            // 2. Siapkan log entries untuk dikirim
            let next_idx = *state.next_index.get(&peer_id).unwrap_or(&1);
            let last_log_index = self.storage.last_log_index()?;

            let mut entries = Vec::new();
            if last_log_index >= next_idx {
                let end_idx = cmp::min(last_log_index, next_idx + 100); // Batch limit
                for i in next_idx..=end_idx {
                    if let Some(entry_bytes) = self.storage.get_log(i)? {
                        let entry = LogEntry::decode(&entry_bytes[..])?;
                        entries.push(entry);
                    }
                }
            }

            // 3. Hitung prev_log_index dan term
            let prev_log_index = next_idx - 1;
            let prev_log_term = self.get_log_term(prev_log_index)?;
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

            // 4. Kirim request secara async
            let tx = self.event_tx.clone();
            tokio::spawn(async move {
                match client.send_append_entries(request).await {
                    Ok(resp) => {
                        let event = InternalEvent::AppendEntriesResult {
                            peer_id,
                            response: resp,
                            msg_match_index,
                        };
                        let _ = tx.send(event).await;
                    },
                    Err(e) => {
                        println!("[RPC FAIL] AE -> Node {} Error: {}", peer_id, e);
                    }
                };
            });
        }

        Ok(())
    }

    async fn handle_append_entries(&self, request: AppendEntriesRequest) -> Result<AppendEntriesResponse> {
        // 1. Validasi term leader dan update state jika diperlukan
        let mut state = self.state.lock().await;

        println!("[RPC HANDLER] Received AE from Node {} (Term {}) | My Term {}", 
            request.leader_id, request.term, state.current_term);

        if request.term < state.current_term {
            println!("[AE REJECT] Term Leader {} < My Term {}", request.term, state.current_term);
            return Ok(AppendEntriesResponse {
                term: state.current_term,
                success: false,
                conflict_index: 0,
                conflict_term: 0,
            });
        }

        // 2. Update term dan akui leader
        if request.term > state.current_term {
            state.current_term = request.term;
            state.voted_for = None;
            self.storage.save_hard_state(state.current_term, None)?;
        }

        state.role = RaftRole::Follower;
        state.leader_id = Some(request.leader_id);
        let current_term = state.current_term;
        drop(state); // Lepas lock state sebelum I/O

        // 3. Reset election timer
        {
            let mut timer = self.timer.lock().await;
            timer.reset_election_timer();
            println!("[TIMER] Reset Election Timer (Heartbeat Received)");
        }

        // 4. Validasi log consistency
        let last_log_index = self.storage.last_log_index()?;
        
        if request.prev_log_index > last_log_index {
            println!("[AE REJECT] Log Gap. PrevLogIdx {} > My LastLogIdx {}", request.prev_log_index, last_log_index);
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

        // 5. Append atau overwrite log entries
        let entries_count = request.entries.len() as u64;
        for entry in request.entries {
            let existing_term = self.get_log_term(entry.index)?;
            if existing_term != 0 && existing_term != entry.term {
                self.storage.delete_logs_from(entry.index)?;
            }
            let mut bytes = Vec::new();
            entry.encode(&mut bytes)?;
            self.storage.append_log(entry.index, &bytes)?;
        }

        // 6. Update commit index
        {
            let mut state = self.state.lock().await;
            if request.leader_commit > state.commit_index {
                let last_new_entry = request.prev_log_index + entries_count; 
                state.commit_index = cmp::min(request.leader_commit, last_new_entry);
                drop(state);

                // Apply log yang sudah commit
                if let Err(e) = self.apply_to_state_machine().await {
                    println!("Error apply: {}", e);
                }
            }
        }

        println!("[AE SUCCESS] Accepted logs from Node {}", request.leader_id);
        Ok(AppendEntriesResponse {
            term: current_term,
            success: true,
            conflict_index: 0,
            conflict_term: 0,
        })
    }

    async fn on_append_entries_response(&self, peer_id: u64, response: AppendEntriesResponse, msg_match_index: u64) -> Result<()> {
        let mut state = self.state.lock().await;
        
        // 1. Step down jika response term lebih tinggi
        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            self.storage.save_hard_state(state.current_term, None)?;
            return Ok(());
        }
        
        if state.role != RaftRole::Leader { return Ok(()); }

        // 2. Update last acknowledgment time untuk lease check
        state.last_ack.insert(peer_id, Instant::now());

        if response.success {
            // 3. Update replication progress untuk follower
            let current_match = *state.match_index.get(&peer_id).unwrap_or(&0);
            if msg_match_index > current_match {
                state.match_index.insert(peer_id, msg_match_index);
                state.next_index.insert(peer_id, msg_match_index + 1);
            }

            // 4. Hitung commit index baru berdasarkan quorum
            let mut match_indexes: Vec<u64> = state.match_index.values().cloned().collect();
            let my_last_log = self.storage.last_log_index()?;
            match_indexes.push(my_last_log); 
            match_indexes.sort_unstable(); 
            let quorum_idx = (match_indexes.len() - 1) / 2; 
            let n = match_indexes[quorum_idx]; 

            // 5. Commit log jika mencapai quorum di term yang sama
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
            // 6. Decrement next_index untuk retry dengan log yang lebih lama
            let next = *state.next_index.get(&peer_id).unwrap_or(&1);
            let new_next = if response.conflict_index > 0 { response.conflict_index } else { if next > 1 { next - 1 } else { 1 } };
            state.next_index.insert(peer_id, new_next);
        }
        Ok(())
    }

    async fn apply_to_state_machine(&self) -> Result<()> {
        // Loop untuk menerapkan semua log yang belum diaplikasikan
        loop {
            // 1. Ambil lock state untuk cek indeks aplikasi
            let state = self.state.lock().await;
            
            if state.last_applied >= state.commit_index {
                break; // Semua log sudah diaplikasikan
            }

            let index_to_apply = state.last_applied + 1;
            drop(state); // Lepas lock untuk operasi I/O

            // 2. Ambil log entry dari storage
            if let Some(bytes) = self.storage.get_log(index_to_apply)? {
                let entry = LogEntry::decode(&bytes[..])?;
                
                // 3. Proses command jika tipe COMMAND
                if entry.entry_type == "COMMAND" {
                    let cmd: ClientCmd = serde_json::from_slice(&entry.command)?;
                    println!("Applying Log [{}]: {} {}", index_to_apply, cmd.op, cmd.key);

                    // 4. Eksekusi operasi sesuai jenis command
                    match cmd.op.as_str() {
                        "set" => {
                            if let Some(val) = cmd.value {
                                self.storage.apply_kv(&cmd.key, &val)?;
                                self.send_kv_update_event(&cmd.key, &val).await;
                            }
                        },
                        "del" => {
                            self.storage.delete_kv(&cmd.key)?;
                        },
                        "append" => {
                            let old_val = self.storage.get_kv(&cmd.key)?.unwrap_or_default();
                            let append_val = cmd.value.unwrap_or_default();
                            let new_val = format!("{}{}", old_val, append_val);
                            self.storage.apply_kv(&cmd.key, &new_val)?;
                            self.send_kv_update_event(&cmd.key, &new_val).await;
                        },
                        "config_add" => {
                            // 5. Handle perubahan konfigurasi cluster
                            let node_id: u64 = cmd.key.parse().unwrap_or(0);
                            let address = cmd.value.clone().unwrap_or_default();
                            
                            if node_id != 0 && !address.is_empty() {
                                println!("Applying ConfigChange: Add Node {} @ {}", node_id, address);
                                
                                // Simpan peer ke disk
                                if let Err(e) = self.storage.save_peer(node_id, address.clone()) {
                                    eprintln!("Gagal menyimpan peer ke disk: {}", e);
                                }

                                // Update state peers
                                {
                                    let mut state = self.state.lock().await;
                                    if !state.peers.contains(&node_id) && node_id != self.id {
                                        state.peers.insert(node_id);
                                        if state.role == RaftRole::Leader {
                                            let last_idx = self.storage.last_log_index().unwrap_or(0);
                                            state.next_index.insert(node_id, last_idx + 1);
                                            state.match_index.insert(node_id, 0);
                                        }
                                    }
                                }

                                // Buat koneksi gRPC ke node baru
                                if !self.peers.contains_key(&node_id) && node_id != self.id {
                                    let address_clone = address.clone();
                                    let peers_map = self.peers.clone();
                                    
                                    tokio::spawn(async move {
                                        match crate::network::grpc::client::RaftClient::connect(address_clone.clone()).await {
                                            Ok(client) => {
                                                peers_map.insert(node_id, client);
                                                println!("Koneksi gRPC ke Node Baru {} terbentuk.", node_id);
                                            },
                                            Err(e) => println!("Gagal connect ke Node Baru {}: {}", node_id, e),
                                        }
                                    });
                                }
                            }
                        },
                        _ => {}
                    }
                }
            }

            // 6. Update last_applied index
            let mut state = self.state.lock().await;
            state.last_applied = index_to_apply;
        }
        
        Ok(())
    }
}

impl RaftNode {
    /// Helper untuk mengirim KV update event ke monitor
    async fn send_kv_update_event(&self, key: &str, value: &str) {
        let mon_tx = self.monitor_tx.clone();
        let nid = format!("node-{}", self.id);
        let kv_payload = serde_json::json!({
            "key": key,
            "value": value
        });
        
        tokio::spawn(async move {
            let event = MonitorEvent {
                timestamp: 0,
                node_id: nid,
                event_type: common::events::EventType::KvUpdate,
                payload: kv_payload,
            };
            let _ = mon_tx.send(event).await;
        });
    }
}