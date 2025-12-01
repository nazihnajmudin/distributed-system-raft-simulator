use anyhow::Result;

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
    async fn handle_join_request(&self, node_id: String, address: String) -> Result<bool>;

    /**
     * Menambahkan node ke konfigurasi cluster (Log Entry ConfigChange)
     */
    async fn add_node_to_cluster(&self, node_id: String, address: String) -> Result<()>;
}