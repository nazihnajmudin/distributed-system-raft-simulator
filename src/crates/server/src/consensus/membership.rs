use anyhow::Result;

use crate::core::node::RaftNode;

// NAZIH 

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
    async fn handleJoinRequest(&self, node_id: u64, address: String) -> Result<bool>;

    /**
     * Menambahkan node ke konfigurasi cluster (Log Entry ConfigChange)
     */
    async fn add_node_to_cluster(&self, node_id: u64, address: String) -> Result<()>;
}

impl MembershipHandler for RaftNode {
    async fn handleJoinRequest(&self, node_id: u64, address: String) -> Result<bool> {
        // Kita tidak bisa lock state terlalu lama jika melakukan koneksi network
        // Jadi kita cek role dulu.
        let is_leader = {
            let state = self.state.lock().await;
            state.is_leader()
        };

        if !is_leader {
            // Jika bukan leader, request ditolak (caller harus redirect)
            return Ok(false);
        }

        println!("Leader menerima permintaan Join dari Node {} ({})", node_id, address);
        
        // Di Raft yang benar (Safety), perubahan config adalah Log Entry (ConfigChange).
        // Tapi untuk simulasi tahap 1, kita lakukan "Unsafe Config Change" (langsung update memory).
        
        // Kita butuh mutable access ke node untuk update peers map.
        // Karena `&self` immutable, kita perlu interior mutability pada `peers`.
        // TAPI, `peers` di struct RaftNode saat ini tidak dibungkus Mutex/RwLock.
        // SOLUSI: Untuk sementara kita hanya update `state.peers` (agar replication jalan)
        // dan buat `peers` koneksi baru.
        
        // TODO IMPORTANT: Refactor RaftNode.peers agar dibungkus DashMap atau Mutex<HashMap>
        // Agar bisa diupdate runtime.
        
        // Mock Implementation (Assuming we can insert to state):
        let mut state = self.state.lock().await;
        
        if !state.peers.contains(&node_id) {
            state.peers.insert(node_id);
            // Init replication index untuk node baru
            let last_idx = self.storage.lastLogIndex()?;
            state.next_index.insert(node_id, last_idx + 1);
            state.match_index.insert(node_id, 0);
            
            println!("Node {} ditambahkan ke state cluster.", node_id);
            
            // TODO: Buka koneksi gRPC client ke node baru dan simpan ke self.peers
            // Karena keterbatasan struct RaftNode sekarang (peers is immutable map),
            // kita tidak bisa update koneksi keluar secara dinamis tanpa restart/refactor.
            // Namun, State Raft sudah tahu dia ada, jadi saat `send_append_entries` loop,
            // dia akan coba ambil koneksi. Jika tidak ada di map peers, dia skip.
        }

        Ok(true)
    }

    async fn add_node_to_cluster(&self, node_id: u64, address: String) -> Result<()> {
        // Implementasi dipindah ke handle_join_request karena keterbatasan &mut self
        // dalam arsitektur async trait yang di-share via Arc.
        Ok(())
    }
}