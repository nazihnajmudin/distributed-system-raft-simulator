use anyhow::Result;
use prost::Message;
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::async_trait;

use crate::core::node::RaftNode;
use crate::core::state::{RaftRole, RaftState};
use crate::network::grpc::raft_proto::{LogEntry, VoteRequest, VoteResponse};

/**
 * Trait untuk menangani logika Pemilihan Leader (Election)
 */
#[tonic::async_trait]
pub trait ElectionHandler {
    /**
     * Memulai proses election:
     * 1. Increment current_term
     * 2. Vote diri sendiri
     * 3. Reset timer
     * 4. Broadcast RequestVote RPC ke semua peer
     */
    async fn start_election(&self) -> Result<()>;

    /**
     * Menangani RequestVote RPC yang masuk dari Candidate lain
     * @param request Data request vote (term, candidate_id, last_log...)
     * @return VoteResponse (term, vote_granted)
     */
    async fn handle_request_vote(&self, request: VoteRequest) -> Result<VoteResponse>;
    
    /**
     * Logic ketika menerima respons vote dari peer
     * Jika mayoritas tercapai -> Become Leader
     */
    async fn on_vote_response(&self, peer_id: u64, response: VoteResponse) -> Result<()>;
}

#[async_trait]
impl ElectionHandler for RaftNode {

    async fn start_election(&self) -> Result<()> {
        let mut state = self.state.lock().await;

        // 1. Ubah Role & Increment Term
        state.role = RaftRole::Candidate;
        state.current_term += 1;
        state.voted_for = Some(self.id);
        
        // 2. Reset Vote Counter & Vote diri sendiri
        state.votes_received.clear();
        state.votes_received.insert(self.id);

        // 3. Persist State
        self.storage.set_term(state.current_term)?;
        self.storage.set_voted_for(Some(self.id.clone()))?;
        println!("Node {} memulai election di Term {}", self.id, state.current_term);

        // 4. Reset Election Timer
        let mut timer = self.timer.lock().await;
        timer.reset_election_timer();

        // Ambil snapshot data yang diperlukan sebelum melepaskan lock
        let term = state.current_term;
        let candidate_id = self.id;

        // Drop lock sebelum IO/Async calls
        drop(state);

        // Ambil data yang tidak tergantung pada `state` setelah lock dilepas
        let last_log_index = self.storage.last_log_index()?;
        let last_log_term = self.get_log_term(last_log_index)?; 

        // 6. Broadcast Vote Request
        for (peer_id, client) in &self.peers {
            let mut client = client.clone();
            let peer_id = *peer_id;
            
            let request = VoteRequest {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            };

            // TODO:
            // Kita butuh clone Arc node agar bisa dipanggil dalam tokio spawn
            // Tapi karena method ini &self, agak tricky.
            // Solusi: Kita spawn task yang hanya kirim request, lalu hasilnya dikirim via channel 
            // ATAU (simplifikasi untuk sekarang): Kita print response dulu.
            // Di implementasi production, hasil response akan dimasukkan ke mpsc channel 'events'.
            
            tokio::spawn(async move {
                match client.send_vote_request(request).await {
                    Ok(resp) => {
                        println!("Dapat VoteResponse dari {}: Granted={}", peer_id, resp.vote_granted);
                        // TODO: Panggil self.on_vote_response(...)
                        // Ini butuh arsitektur Message Passing (Event Loop) di run()
                    },
                    Err(e) => println!("Gagal request vote ke {}: {}", peer_id, e),
                }
            });
        }

        return  Ok(());
    }

    async fn handle_request_vote(&self, request:VoteRequest) -> Result<VoteResponse> {
        let mut state = self.state.lock().await;

        // Rule 1: Jika request term < current term -> tolak vote
        if request.term < state.current_term {
            return Ok(VoteResponse { 
                term: state.current_term, 
                vote_granted: false, 
            });
        }

        // Rule 2: Jika request term > current term -> update term & jadi follower
        if request.term > state.current_term {
            println!("Node {} update term ke {} karena request vote dari {}", self.id, request.term, request.candidate_id);
            state.current_term = request.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.votes_received.clear();
            state.leader_id = None;

            // Persist
            self.storage.set_term(state.current_term)?;
            self.storage.set_voted_for(None)?;
        }

        // Rule 3: Cek apakah sudah vote orang lain di term ini
        let can_vote = state.voted_for.is_none() || state.voted_for.as_ref() == Some(&request.candidate_id);
        if !can_vote {
            return Ok(VoteResponse { 
                term: state.current_term, 
                vote_granted: false, 
            });
        }

        // Rule 4: Log up to date Check (Election Safety)
        // Candidate harus punya log yang minimal sama uptodate nya
        let last_log_index = self.storage.last_log_index()?;
        let last_log_term = self.get_log_term(last_log_index)?;

        let log_is_ok = if request.last_log_term > last_log_term {
            true
        } else {
            request.last_log_term == last_log_term && 
            request.last_log_index >= last_log_index
        };

        if log_is_ok {
            // Berikan vote
            state.voted_for = Some(request.candidate_id.clone());
            self.storage.set_voted_for(Some(request.candidate_id.clone()))?;

            // Reset timer karena dengar kabar dari valid candidate
            let mut timer = self.timer.lock().await;
            timer.reset_election_timer();

            print!("Node {} memberikan vote ke {}", self.id, request.candidate_id);
        
            return  Ok(VoteResponse { 
                term: state.current_term, 
                vote_granted: true, 
            });
        } else {
            println!("Node {} menolak vote ke {} (Log tidak update)", self.id, request.candidate_id);
            return  Ok(VoteResponse { 
                term: state.current_term, 
                vote_granted: false, 
            });
        }

    }

    async fn on_vote_response(&self, peer_id:u64, response:VoteResponse) -> Result<()> {
        let mut state = self.state.lock().await;

        // Ignore jika term lama
        if response.term < state.current_term {
            return Ok(());
        }
        
        // Jika response term > current term -> berarti ketinggalan -> jadi follower
        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.votes_received.clear();
            state.leader_id = None;

            // Persist
            self.storage.set_term(state.current_term)?;
            self.storage.set_voted_for(None)?;
            return Ok(());
        }

        // Jika vote diterima dan kita masih Candidate
        if state.role == RaftRole::Candidate && response.vote_granted {
            state.votes_received.insert(peer_id);
            
            // Total peers di cluster + diri sendiri
            let cluster_size = state.peers.len() + 1; 
            let total_votes = state.votes_received.len();
            let quorum = (cluster_size / 2) + 1;

            println!("Node {} dapat vote dari {}. Total: {}/{}", self.id, peer_id, total_votes, cluster_size);

            if total_votes >= quorum {
                println!("Node {} MENANG ELECTION! Menjadi LEADER Term {}", self.id, state.current_term);
                state.role = RaftRole::Leader;
                
                // Init Volatile State Leader
                let last_idx = self.storage.last_log_index()?;
                let peers = state.peers.clone();
                for peer in &peers {
                    state.next_index.insert(*peer, last_idx + 1);
                    state.match_index.insert(*peer, 0);
                }

                // TODO: Trigger Heartbeat segera (akan dilakukan di run loop tick berikutnya atau panggil handler replication)
                // self.send_append_entries().await?; 
            }
        }

        return Ok(());
    }
}