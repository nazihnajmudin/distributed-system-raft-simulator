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
    async fn on_vote_response(&self, peer_id: String, response: VoteResponse) -> Result<()>;
}

#[async_trait]
impl ElectionHandler for RaftNode {

    async fn start_election(&self) -> Result<()> {
        let mut state = self.state.lock().await;

        // 1. Transisi ke Candidate
        state.role = RaftRole::Candidate;

        // 2. Increment Term
        state.current_term += 1;

        // 3. Vote diri sendiri
        state.voted_for = Some(self.id.clone());

        // 4. Persist State
        self.storage.set_term(state.current_term)?;
        self.storage.set_voted_for(Some(self.id.clone()))?;
        println!("Node {} memulai election di Term {}", self.id, state.current_term);

        // 5. Reset Election Timer
        let mut timer = self.timer.lock().await;
        timer.reset_election_timer();

        // 6. Broadcast RequestVote (placeholder)
        // foreach peer in peers:
        //  send_request_vote(peer, term, last_log_index, last_log_term)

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

    async fn on_vote_response(&self, _peer_id:String, response:VoteResponse) -> Result<()> {
        let mut state = self.state.lock().await;

        // Jika response term > current term -> berarti ketinggalan -> jadi follower
        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.leader_id = None;

            // Persist
            self.storage.set_term(state.current_term)?;
            self.storage.set_voted_for(None)?;
            return Ok(());
        }

        // Jika vote diterima dan kita masih Candidate
        if state.role == RaftRole::Candidate && response.vote_granted {
            // TODO: Hitung quorum
            // if votes > total_peers / 2 {
            //     become_leader(&mut state);
            //
        }

        return Ok(());
    }
}

// Helper private methods untuk RaftNode
impl RaftNode {
    /// Mengambil Term dari log pada index tertentu
    fn get_log_term(&self, index: u64) -> Result<u64> {
        if index == 0 {
            return Ok(0);
        }
        
        match self.storage.get_log(index)? {
            Some(bytes) => {
                let entry = LogEntry::decode(&bytes[..])?;
                Ok(entry.term)
            }
            None => Ok(0), // Error kalau index > 0 tapi log gak ada
        }
    }
}