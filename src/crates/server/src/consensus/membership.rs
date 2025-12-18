use anyhow::Result;

use crate::core::node::RaftNode;
use crate::network::grpc::client::RaftClient;

/**
 * Trait untuk menangani logika Membership
 */
pub trait MembershipHandler {
    /**
     * Menangani request node baru yang ingin join
     * @param node_id ID node baru
     * @param address Alamat gRPC node baru
     * @return Sukses atau gagal
     */
    async fn handle_join_request(&self, node_id: u64, address: String) -> Result<bool>;

    /**
     * Menambahkan node ke konfigurasi cluster (Log Entry ConfigChange)
     */
    async fn add_node_to_cluster(&self, node_id: u64, address: String) -> Result<()>;
}

impl MembershipHandler for RaftNode {
    async fn handle_join_request(&self, node_id: u64, address: String) -> Result<bool> {
        let is_leader = {
            let state = self.state.lock().await;
            state.is_leader()
        };

        if !is_leader {
            return Ok(false);
        }

        println!("Leader menerima Join Request dari Node {} ({})", node_id, address);
        
        // 1. Update Logical State (Memory)
        {
            let mut state = self.state.lock().await;
            if !state.peers.contains(&node_id) {
                state.peers.insert(node_id);
                // Init replication index untuk node baru
                let last_idx = self.storage.last_log_index()?;
                state.next_index.insert(node_id, last_idx + 1);
                state.match_index.insert(node_id, 0);
            }
        }

        // 2. Update Connection Map (DashMap) - Dynamic Membership
        if !self.peers.contains_key(&node_id) {
            println!("Menambahkan koneksi gRPC baru ke Node {}...", node_id);
            
            // Connect async, jika gagal kita return false agar node baru retry nanti
            match RaftClient::connect(address.clone()).await {
                Ok(client) => {
                    self.peers.insert(node_id, client);
                    println!("Node {} berhasil ditambahkan ke cluster peers.", node_id);
                },
                Err(e) => {
                    println!("Gagal connect ke Node baru {}: {}", address, e);
                    // Kita bisa return true karena logic state sudah update, 
                    // connection akan dicoba lagi nanti saat heartbeat loop di RaftNode::new() (jika restart)
                    // TAPI untuk runtime sekarang, replication ke node ini akan gagal sampai koneksi berhasil.
                    // DashMap memudahkan kita untuk insert kapan saja.
                    return Ok(false); 
                }
            }
        }

        Ok(true)
    }

    async fn add_node_to_cluster(&self, _node_id: u64, _address: String) -> Result<()> {
        Ok(())
    }
}