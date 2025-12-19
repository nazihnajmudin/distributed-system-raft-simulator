use axum::{
    routing::{get, post},
    Router, Json, Extension, extract::{Path},
};
use std::sync::Arc;
use serde_json::json;
use tokio::sync::oneshot;

use crate::{core::node::{RaftNode}, network::grpc::{client::RaftClient, raft_proto::JoinRequest}};
use crate::core::events::InternalEvent;
use common::dto::{ClientCmd, ClientResponse, AdminJoinCmd};


/**
 * Setup Router untuk HTTP REST API Server
 * Menyediakan endpoint untuk client operations dan administrative tasks
 */
pub fn app(node: Arc<RaftNode>) -> Router {
    Router::new()
        // Endpoint Ping & Get (Read Operations)
        .route("/ping", get(handle_ping))           
        .route("/kv/:key", get(handle_get_kv))
        .route("/strln/:key", get(handle_strln))
        
        // Endpoint Execute (Write & Complex Operations: Set, Del, Append, Strln)
        .route("/execute", post(handle_execute))    
        
        // Endpoint Admin
        .route("/admin/join", post(handle_admin_join))
        .route("/status", get(handle_status))
        .route("/debug/raft_logs", get(handle_debug_raft_logs)) 
        .route("/debug/kv", get(handle_debug_kv))
        .layer(Extension(node))
}

/// Handler untuk ping endpoint - basic health check
async fn handle_ping() -> Json<ClientResponse> {
    Json(ClientResponse {
        success: true,
        data: Some("PONG".to_string()),
        error: None,
        leader_redirect: None,
    })
}

/**
 * Handler untuk operasi STRLN - menghitung panjang string di server
 * Implementasi linearizable read dengan komputasi di server side
 */
async fn handle_strln(
    Path(key): Path<String>,
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<ClientResponse> {
    // 1. Baca data dengan linearizable read untuk konsistensi
    match node.linearizable_read(&key).await {
        Ok(mut resp) => {
            if resp.success {
                // 2. Hitung panjang string di server side
                let len = match &resp.data {
                    Some(val) => val.len(),
                    None => 0, // Key tidak ada = panjang 0
                };
                // 3. Update response dengan hasil komputasi
                resp.data = Some(len.to_string());
            }
            Json(resp)
        },
        Err(e) => Json(ClientResponse {
            success: false, 
            data: None, 
            error: Some(e.to_string()), 
            leader_redirect: None,
        }),
    }
}

/**
 * Handler untuk read operation (GET)
 * Menggunakan linearizable read untuk menjamin konsistensi
 */
async fn handle_get_kv(
    Path(key): Path<String>,
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<ClientResponse> {
    match node.linearizable_read(&key).await {
        Ok(resp) => Json(resp),
        Err(e) => Json(ClientResponse {
            success: false,
            data: None,
            error: Some(e.to_string()),
            leader_redirect: None,
        }),
    }
}

/**
 * Handler untuk write operations (SET, DEL, etc)
 * Mengirim command ke Raft event loop untuk diproses secara terdistribusi
 */
async fn handle_execute(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<ClientCmd>,
) -> Json<ClientResponse> {
    // 1. Buat oneshot channel untuk komunikasi async dengan Raft node
    let (tx, rx) = oneshot::channel();

    // 2. Bungkus command menjadi InternalEvent
    let event = InternalEvent::ClientCommand {
        cmd,
        tx,
    };

    // 3. Kirim event ke Raft main event loop
    if let Err(e) = node.event_tx.send(event).await {
        return Json(ClientResponse {
            success: false,
            data: None,
            error: Some(format!("Gagal mengirim event ke Raft Node: {}", e)),
            leader_redirect: None,
        });
    }

    // 4. Tunggu response dari Raft node
    match rx.await {
        Ok(response) => Json(response),
        Err(_) => Json(ClientResponse {
            success: false,
            data: None,
            error: Some("Raft Node dropped the request (Timeout/Shutdown)".to_string()),
            leader_redirect: None,
        }),
    }
}

/**
 * Handler untuk admin join command
 * Memungkinkan node baru bergabung dengan cluster secara dinamis
 */
async fn handle_admin_join(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<AdminJoinCmd>,
) -> Json<serde_json::Value> {
    
    let target_leader_addr = cmd.leader_addr.clone();
    let my_node_id = node.id.to_string();
    let my_addr = node.grpc_addr.clone();

    println!("[Admin] Menginisiasi Join ke Leader: {}", target_leader_addr);
    let addr_for_task = target_leader_addr.clone();

    // Spawn async task agar HTTP request tidak blocking
    tokio::spawn(async move {
        // 1. Connect ke target leader via gRPC
        match RaftClient::connect(addr_for_task.clone()).await {
            Ok(mut client) => {
                // 2. Buat JoinRequest
                let req = JoinRequest {
                    node_id: my_node_id,
                    node_address: my_addr,
                };

                // 3. Kirim RPC request
                match client.send_join_cluster(req).await {
                    Ok(resp) => {
                        if resp.success {
                            println!("BERHASIL Join ke Cluster via {}", addr_for_task);
                        } else {
                            println!("DITOLAK Leader. Hint: {}", resp.leader_hint);
                        }
                    },
                    Err(e) => println!("Gagal kirim RPC Join: {}", e),
                }
            },
            Err(e) => println!("Gagal connect ke Leader {}: {}", addr_for_task, e),
        }
    });
    
    // Return immediate response bahwa proses sudah diinisiasi
    Json(json!({
        "status": "initiated",
        "target": target_leader_addr
    }))
}

/// Handler untuk mendapatkan status node saat ini
async fn handle_status(Extension(node): Extension<Arc<RaftNode>>) -> Json<serde_json::Value> {
    let state = node.state.lock().await;
    Json(serde_json::json!({
        "role": format!("{:?}", state.role),
        "term": state.current_term,
        "id": node.id
    }))
}

/**
 * Debug endpoint untuk melihat Raft logs
 * Mengambil 50 log entries terakhir untuk debugging purposes
 */
async fn handle_debug_raft_logs(
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<serde_json::Value> {
    let last_index = node.storage.last_log_index().unwrap_or(0);
    let start_index = last_index.saturating_sub(50).max(1);
    
    let mut logs = Vec::new();
    for i in start_index..=last_index {
        if let Ok(Some(bytes)) = node.storage.get_log(i) {
            use crate::network::grpc::raft_proto::LogEntry;
            use prost::Message;
            
            if let Ok(entry) = LogEntry::decode(&bytes[..]) {
                let cmd_str = String::from_utf8(entry.command).unwrap_or("BINARY".to_string());
                logs.push(serde_json::json!({
                    "index": entry.index,
                    "term": entry.term,
                    "type": entry.entry_type,
                    "command": cmd_str
                }));
            }
        }
    }
    
    Json(serde_json::json!(logs))
}

/**
 * Debug endpoint untuk melihat seluruh key-value store
 * Menggunakan storage engine untuk membaca semua data
 */
async fn handle_debug_kv(
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<serde_json::Value> {
    match node.storage.get_all_kv() {
        Ok(kv_map) => Json(serde_json::json!(kv_map)),
        Err(e) => Json(serde_json::json!({"error": e.to_string()}))
    }
}