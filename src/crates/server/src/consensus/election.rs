use anyhow::Result;
use tonic::async_trait;

use crate::core::events::InternalEvent;
use crate::core::node::RaftNode;
use crate::core::state::{RaftRole};
use crate::network::grpc::client::RaftClient;
use crate::network::grpc::raft_proto::{VoteRequest, VoteResponse};

/**
 * Trait untuk menangani logika Pemilihan Leader (Election) dalam Raft
 * Mengatur proses candidate selection, voting, dan leader election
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

        // 1. Ubah role menjadi Candidate dan increment term
        state.role = RaftRole::Candidate;
        state.current_term += 1;
        state.voted_for = Some(self.id);
        state.votes_received.clear();
        state.votes_received.insert(self.id);
        
        self.storage.save_hard_state(state.current_term, state.voted_for)?;
        
        println!("[EVENT] Node {} MEMULAI ELECTION Term {} (Peers: {})", 
            self.id, state.current_term, state.peers.len());

        // 2. Reset election timer dan cek instant win
        let mut timer = self.timer.lock().await;
        timer.reset_election_timer();
        drop(timer);

        let cluster_size = state.peers.len() + 1;
        if state.votes_received.len() >= (cluster_size / 2) + 1 {
            // 3. Node menang instant (single-node cluster)
            println!("[EVENT] Node {} MENANG INSTAN (Sendirian). Leader Term {}", self.id, state.current_term);
            state.role = RaftRole::Leader;
            
            let last_idx = self.storage.last_log_index().unwrap_or(0);
            let peers_vec: Vec<u64> = state.peers.iter().cloned().collect();
            for peer in peers_vec {
                state.next_index.insert(peer, last_idx + 1);
                state.match_index.insert(peer, 0);
            }
            drop(state);

            // 4. Kirim heartbeat awal sebagai leader baru
            use crate::consensus::replication::ReplicationHandler;
            if let Err(e) = self.send_append_entries().await {
                 eprintln!("Gagal kirim heartbeat awal: {}", e);
            }
            
            return Ok(());
        }

        // 5. Broadcast RequestVote ke semua peer
        let term = state.current_term;
        let last_log_index = self.storage.last_log_index()?;
        let last_log_term = self.get_log_term(last_log_index)?;
        let candidate_id = self.id;
        
        let peers_vec: Vec<(u64, RaftClient)> = self.peers.iter().map(|r| (*r.key(), r.value().clone())).collect();
        drop(state); 

        for (peer_id, mut client) in peers_vec {
            let tx = self.event_tx.clone();
            let req = VoteRequest {
                term, candidate_id, last_log_index, last_log_term, sender_id: self.id,
            };
            
            println!("[RPC SEND] VoteRequest -> Node {} (Term {})", peer_id, term);
            
            tokio::spawn(async move {
                let request_future = client.send_vote_request(req);
                match tokio::time::timeout(std::time::Duration::from_millis(500), request_future).await {
                    Ok(rpc_result) => match rpc_result {
                        Ok(resp) => {
                            println!("[RPC RECV] VoteResponse <- Node {} (Granted: {})", peer_id, resp.vote_granted);
                            let _ = tx.send(InternalEvent::VoteResult { peer_id, response: resp }).await;
                        },
                        Err(status) => {
                            println!("[RPC ERROR] VoteRequest Node {} Gagal: Status={:?}", peer_id, status);
                        }
                    },
                    Err(_) => {
                        println!("[RPC TIMEOUT] VoteRequest Node {} tidak merespon dalam 500ms", peer_id);
                    }
                }
            });
        }
        Ok(())
    }

    async fn handle_request_vote(&self, request: VoteRequest) -> Result<VoteResponse> {
        let mut state = self.state.lock().await;

        println!("[RPC HANDLER] Received VoteRequest from Node {} (Term {})", request.candidate_id, request.term);

        // 1. Reject jika candidate term lebih rendah
        if request.term < state.current_term {
            println!("[VOTE REJECT] Node {} tolak Node {} (Candidate Term {} < My Term {})", 
                self.id, request.candidate_id, request.term, state.current_term);
            return Ok(VoteResponse { term: state.current_term, vote_granted: false });
        }

        // 2. Step down jika candidate term lebih tinggi
        if request.term > state.current_term {
            println!("[STATE CHANGE] Term {} > My Term {}. Updating term.", request.term, state.current_term);
            state.current_term = request.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.leader_id = None;
            self.storage.save_hard_state(state.current_term, None)?;
        }

        // 3. Cek apakah sudah vote di term ini
        if let Some(voted) = state.voted_for {
            if voted != request.candidate_id {
                 println!("[VOTE REJECT] Node {} tolak Node {} (Already voted for {})", 
                    self.id, request.candidate_id, voted);
                 return Ok(VoteResponse { term: state.current_term, vote_granted: false });
            }
        }

        // 4. Cek log completeness (syarat up-to-date)
        let last_log_index = self.storage.last_log_index()?;
        let last_log_term = self.get_log_term(last_log_index)?;
        
        let log_is_up_to_date = (request.last_log_term > last_log_term) ||
                                (request.last_log_term == last_log_term && request.last_log_index >= last_log_index);

        if log_is_up_to_date {
            // 5. Grant vote jika semua syarat terpenuhi
            println!("[VOTE GRANT] Node {} -> Node {} (Term {})", self.id, request.candidate_id, state.current_term);
            state.voted_for = Some(request.candidate_id);
            state.role = RaftRole::Follower;
            self.storage.save_hard_state(state.current_term, state.voted_for)?;
            
            drop(state);
            let mut timer = self.timer.lock().await;
            timer.reset_election_timer();
            
            return Ok(VoteResponse { term: request.term, vote_granted: true });
        } else {
            // 6. Reject jika log candidate tidak up-to-date
            println!("[VOTE REJECT] Node {} tolak Node {} (Log Stale: Cand [{}:{}] vs Me [{}:{}])", 
                self.id, request.candidate_id, request.last_log_term, request.last_log_index, last_log_term, last_log_index);
            return Ok(VoteResponse { term: state.current_term, vote_granted: false });
        }
    }

    async fn on_vote_response(&self, peer_id:u64, response:VoteResponse) -> Result<()> {
        let mut state = self.state.lock().await;
        
        // 1. Step down jika response term lebih tinggi
        if response.term < state.current_term { return Ok(()); }
        
        if response.term > state.current_term {
            state.current_term = response.term;
            state.role = RaftRole::Follower;
            state.voted_for = None;
            state.votes_received.clear();
            state.leader_id = None;
            self.storage.save_hard_state(state.current_term, None)?;
            return Ok(());
        }

        // 2. Hitung vote jika masih candidate
        if state.role == RaftRole::Candidate && response.vote_granted {
            state.votes_received.insert(peer_id);
            let cluster_size = state.peers.len() + 1; 
            let total_votes = state.votes_received.len();
            let quorum = (cluster_size / 2) + 1;
            println!("Node {} dapat vote dari {}. Total: {}/{}", self.id, peer_id, total_votes, cluster_size);
            
            // 3. Menjadi leader jika mencapai quorum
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