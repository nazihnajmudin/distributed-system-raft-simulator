use anyhow::Result;
use common::dto::ClientCmd;
use tokio::sync::oneshot;

use crate::core::node::RaftNode;

/**
 * Trait untuk menangani logika membership dan konfigurasi cluster
 * Mengatur penambahan dan pengurangan node dalam cluster Raft
 */
pub trait MembershipHandler {
    /// Menangani request node baru yang ingin bergabung dengan cluster
    /// @param node_id ID node baru
    /// @param address Alamat gRPC node baru
    /// @return Sukses jika request diproses
    async fn handle_join_request(&self, node_id: u64, address: String) -> Result<bool>;

    /// Menambahkan node ke konfigurasi cluster melalui Log Entry ConfigChange
    /// @param node_id ID node yang akan ditambahkan
    /// @param address Alamat node yang akan ditambahkan
    async fn add_node_to_cluster(&self, node_id: u64, address: String) -> Result<()>;
}

impl MembershipHandler for RaftNode {
    async fn handle_join_request(&self, node_id: u64, address: String) -> Result<bool> {
        // 1. Verifikasi leadership node saat ini
        let is_leader = {
            self.state.lock().await.is_leader()
        };

        if !is_leader {
            // Node bukan leader, reject join request
            return Ok(false);
        }

        // 2. Cek apakah node sudah menjadi member cluster
        {
            let state = self.state.lock().await;
            if state.peers.contains(&node_id) {
                return Ok(true); // Node sudah menjadi member
            }
        }

        println!("Leader memproses Join Node {} ({}). Mengajukan Config Change...", node_id, address);

        // 3. Buat command config_add untuk perubahan konfigurasi
        let cmd = ClientCmd {
            op: "config_add".to_string(),
            key: node_id.to_string(),
            value: Some(address),
        };

        // 4. Propose log entry perubahan konfigurasi ke cluster
        let (tx, _rx) = oneshot::channel();
        
        match self.propose(cmd, tx).await {
            Ok(_) => Ok(true),  // Log entry berhasil diajukan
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