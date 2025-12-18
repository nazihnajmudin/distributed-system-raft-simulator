use anyhow::Result;
use prost::Message;
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::async_trait;

use crate::core::events::InternalEvent;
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

        state.role = RaftRole::Candidate;
        state.current_term += 1;
        state.voted_for = Some(self.id);
        state.votes_received.clear();
        state.votes_received.insert(self.id);

        // UPDATED: Atomic Persistence
        self.storage.save_hard_state(state.current_term, state.voted_for)?;
        
        println!("Node {} memulai election di Term {}", self.id, state.current_term);

        let mut timer = self.timer.lock().await;
        timer.reset_election_timer();

        let term = state.current_term;
        let candidate_id = self.id;
        drop(state);
        drop(timer);

        let last_log_index = self.storage.last_log_index()?;
        let last_log_term = self.get_log_term(last_log_index)?; 

        for entry in &self.peers {
            let peer_id = *entry.key();
            let mut client = entry.value().clone();
            let tx = self.event_tx.clone();
            let request = VoteRequest {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                sender_id: self.id,
            };
            tokio::spawn(async move {
                match client.send_vote_request(request).await {
                    Ok(resp) => {
                        let event = InternalEvent::VoteResult { peer_id, response: resp };
                        let _ = tx.send(event).await;
                    }, Err(_) => {}
                }
            });
        }
        Ok(())
    }

    async fn handle_request_vote(&self, request:VoteRequest) -> Result<VoteResponse> {
        let mut state = self.state.lock().await;
        
        if request.term < state.current_term {
            return Ok(VoteResponse { term: state.current_term, vote_granted: false });
        }

        if request.term > state.current_term {
            state.current_term = request.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.votes_received.clear();
            state.leader_id = None;
            // UPDATED: Atomic Persistence
            self.storage.save_hard_state(state.current_term, None)?;
        }

        let can_vote = state.voted_for.is_none() || state.voted_for.as_ref() == Some(&request.candidate_id);
        if !can_vote {
            return Ok(VoteResponse { term: state.current_term, vote_granted: false });
        }

        let last_log_index = self.storage.last_log_index()?;
        let last_log_term = self.get_log_term(last_log_index)?;
        let log_is_ok = if request.last_log_term > last_log_term { true } else {
            request.last_log_term == last_log_term && request.last_log_index >= last_log_index
        };

        if log_is_ok {
            state.voted_for = Some(request.candidate_id.clone());
            // UPDATED: Atomic Persistence
            self.storage.save_hard_state(state.current_term, state.voted_for)?;
            
            let mut timer = self.timer.lock().await;
            timer.reset_election_timer();
            return Ok(VoteResponse { term: state.current_term, vote_granted: true });
        } else {
            return Ok(VoteResponse { term: state.current_term, vote_granted: false });
        }
    }

    async fn on_vote_response(&self, peer_id:u64, response:VoteResponse) -> Result<()> {
        let mut state = self.state.lock().await;
        if response.term < state.current_term { return Ok(()); }
        
        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.votes_received.clear();
            state.leader_id = None;
            // UPDATED: Atomic Persistence
            self.storage.save_hard_state(state.current_term, None)?;
            return Ok(());
        }

        if state.role == RaftRole::Candidate && response.vote_granted {
            state.votes_received.insert(peer_id);
            let cluster_size = state.peers.len() + 1; 
            let total_votes = state.votes_received.len();
            let quorum = (cluster_size / 2) + 1;
            println!("Node {} dapat vote dari {}. Total: {}/{}", self.id, peer_id, total_votes, cluster_size);
            if total_votes >= quorum {
                println!("Node {} MENANG ELECTION! Menjadi LEADER Term {}", self.id, state.current_term);
                state.role = RaftRole::Leader;
                let last_idx = self.storage.last_log_index()?;
                let peers_vec: Vec<u64> = state.peers.iter().cloned().collect();
                for peer in peers_vec {
                    state.next_index.insert(peer, last_idx + 1);
                    state.match_index.insert(peer, 0);
                }
            }
        }
        Ok(())
    }
}