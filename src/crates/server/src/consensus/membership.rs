use anyhow::Result;
use common::dto::ClientCmd;
use tokio::sync::oneshot;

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
        // 1. Cek Leadership
        // Kita gunakan scope block agar lock segera dilepas
        let is_leader = {
            self.state.lock().await.is_leader()
        };

        if !is_leader {
            // Idealnya return false atau redirect, 
            // tapi untuk simplicity return false agar node baru retry connect
            return Ok(false);
        }

        // Cek apakah node sudah ada (untuk menghindari duplikasi log)
        {
            let state = self.state.lock().await;
            if state.peers.contains(&node_id) {
                return Ok(true); // Sudah member, return success
            }
        }

        println!("Leader memproses Join Node {} ({}). Mengajukan Config Change...", node_id, address);

        // 2. Buat Command "config_add"
        // Kita manfaatkan struct ClientCmd yang sudah ada.
        // Op: "config_add", Key: Node ID, Value: Address
        let cmd = ClientCmd {
            op: "config_add".to_string(),
            key: node_id.to_string(),
            value: Some(address),
        };

        // 3. Propose Log ke Cluster
        // Kita butuh channel dummy karena propose butuh channel untuk reply ke client
        let (tx, _rx) = oneshot::channel();
        
        // Panggil propose (ini akan append log & trigger replication ke semua follower)
        // Jika propose berhasil masuk log, kita anggap join initiated sukses.
        // Node baru akan efektif menjadi member setelah log ini 'committed' & 'applied'.
        match self.propose(cmd, tx).await {
            Ok(_) => Ok(true),
            Err(e) => {
                println!("Gagal propose config change: {}", e);
                Ok(false)
            }
        }
    }

    async fn add_node_to_cluster(&self, _node_id: u64, _address: String) -> Result<()> {
        Ok(())
    }
}