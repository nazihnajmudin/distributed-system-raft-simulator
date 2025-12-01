use axum::{
    routing::{get, post},
    Router, Json, Extension, extract::{Path, State},
};
use std::sync::Arc;
use crate::core::node::RaftNode;
use common::dto::{ClientCmd, ClientResponse, AdminJoinCmd};

/**
 * Setup Router untuk HTTP Server
 */
pub fn app(node: Arc<RaftNode>) -> Router {
    Router::new()
        .route("/kv", post(handle_client_command))
        .route("/kv/:key", get(handle_get_kv))
        .route("/admin/join", post(handle_admin_join))
        .layer(Extension(node)) // Dependency Injection Node ke Handler
}

/**
 * Handler untuk Client Command (SET/DELETE)
 * Mengubah request menjadi Log Entry dan mengajukan ke Raft Consensus
 */
async fn handle_client_command(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<ClientCmd>,
) -> Json<ClientResponse> {
    // 1. Cek apakah saya Leader?
    // 2. Jika ya, append to log, tunggu commit.
    // 3. Jika tidak, return leader_redirect info.
    todo!()
}

/**
 * Handler untuk GET Key (Read-Only)
 * Bisa menerapkan "Lease Read" atau "Read Index" untuk konsistensi kuat
 */
async fn handle_get_kv(
    Extension(node): Extension<Arc<RaftNode>>,
    Path(key): Path<String>,
) -> Json<ClientResponse> {
    todo!()
}

/**
 * Handler untuk Admin Join (Dipanggil Manager saat node baru start)
 */
async fn handle_admin_join(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<AdminJoinCmd>,
) -> Json<serde_json::Value> {
    // 1. Node terima alamat Leader
    // 2. Node kirim gRPC JoinCluster ke Leader tersebut
    todo!()
}