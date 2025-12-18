use axum::{
    routing::{get, post},
    Router, Json, Extension, extract::{Path},
};
use std::sync::Arc;
use serde_json::json;
use tokio::sync::oneshot;

use anyhow::Result;
use crate::{core::node::{self, RaftNode}, network::grpc::{client::RaftClient, raft_proto::JoinRequest}};
use crate::core::events::InternalEvent;
use common::dto::{ClientCmd, ClientResponse, AdminJoinCmd};


/**
 * Setup Router untuk HTTP Server
 */
pub fn app(node: Arc<RaftNode>) -> Router {
    Router::new()
        // Endpoint Ping & Get (Read Operations)
        .route("/ping", get(handle_ping))           
        .route("/kv/:key", get(handle_get_kv))
        .route("/strln/:key", get(handle_strln))
        
        // Endpoint Execute (Write & Complex Operations: Set, Del, Append, Strln)
        // http.rs akan mengirim 'strln' dan 'append' ke sini via POST
        .route("/execute", post(handle_execute))    
        
        // Endpoint Admin
        .route("/admin/join", post(handle_admin_join))
        .route("/status", get(handle_status)) // [BARU]
        .route("/debug/raft_logs", get(handle_debug_raft_logs)) 
        .route("/debug/kv", get(handle_debug_kv))
        .layer(Extension(node))
}

async fn handle_ping() -> Json<ClientResponse> {
    Json(ClientResponse {
        success: true,
        data: Some("PONG".to_string()),
        error: None,
        leader_redirect: None,
    })
}

// [BARU] Handler STRLN: Hitung panjang di server
async fn handle_strln(
    Path(key): Path<String>,
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<ClientResponse> {
    // 1. Baca data secara konsisten (Linearizable Read)
    match node.linearizable_read(&key).await {
        Ok(mut resp) => {
            if resp.success {
                // 2. Hitung panjang string di Server
                let len = match &resp.data {
                    Some(val) => val.len(),
                    None => 0, // Key tidak ada = panjang 0
                };
                // 3. Update data response dengan angka panjangnya
                resp.data = Some(len.to_string());
            }
            Json(resp)
        },
        Err(e) => Json(ClientResponse {
            success: false, data: None, error: Some(e.to_string()), leader_redirect: None,
        }),
    }
}

// Handler Read (GET) - Masih direct ke storage (Safe untuk Read)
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

// Handler Write (SET, DEL, etc) - Via Event Loop
async fn handle_execute(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<ClientCmd>,
) -> Json<ClientResponse> {
    // 1. Buat channel untuk menerima balasan dari Main Loop
    let (tx, rx) = oneshot::channel();

    // 2. Bungkus command ke dalam Event
    let event = InternalEvent::ClientCommand {
        cmd,
        tx, // Node akan menggunakan tx ini untuk mengirim balik ClientResponse
    };

    // 3. Kirim ke Main Loop
    if let Err(e) = node.event_tx.send(event).await {
        return Json(ClientResponse {
            success: false,
            data: None,
            error: Some(format!("Gagal mengirim event ke Raft Node: {}", e)),
            leader_redirect: None,
        });
    }

    // 4. Tunggu balasan (Await response)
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

async fn handle_admin_join(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<AdminJoinCmd>,
) -> Json<serde_json::Value> {
    
    let target_leader_addr = cmd.leader_addr.clone();
    let my_node_id = node.id.to_string();
    let my_addr = node.grpc_addr.clone(); // Alamat gRPC kita sendiri

    println!("[Admin] Menginisiasi Join ke Leader: {}", target_leader_addr);
    let addr_for_task = target_leader_addr.clone();

    // Spawn task agar HTTP request tidak blocking lama
    tokio::spawn(async move {
        // 1. Connect ke Leader Target
        match RaftClient::connect(addr_for_task.clone()).await {
            Ok(mut client) => {
                // 2. Buat Request
                let req = JoinRequest {
                    node_id: my_node_id,
                    node_address: my_addr,
                };

                // 3. Kirim RPC
                match client.send_join_cluster(req).await {
                    Ok(resp) => {
                        if resp.success {
                            println!("BERHASIL Join ke Cluster via {}", addr_for_task);
                            // Logika tambahan nanti: Update config lokal
                        } else {
                            println!("DITOLAK Leader. Hint: {}", resp.leader_hint);
                            // Idealnya: Retry ke leader_hint
                        }
                    },
                    Err(e) => println!("Gagal kirim RPC Join: {}", e),
                }
            },
            Err(e) => println!("Gagal connect ke Leader {}: {}", addr_for_task, e),
        }
    });
    
    // Return respons cepat ke Manager (bahwa proses sudah dimulai)
    Json(json!({
        "status": "initiated",
        "target": target_leader_addr
    }))
}

async fn handle_status(Extension(node): Extension<Arc<RaftNode>>) -> Json<serde_json::Value> {
    let state = node.state.lock().await;
    Json(serde_json::json!({
        "role": format!("{:?}", state.role), // "Leader", "Follower"
        "term": state.current_term,
        "id": node.id
    }))
}

// Handler: Ambil seluruh Raft Log (Warning: Berat jika log jutaan, tapi oke untuk simulator)
async fn handle_debug_raft_logs(
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<serde_json::Value> {
    // Kita akses storage langsung
    // Asumsi: Anda menambahkan method `get_all_logs` di trait StorageEngine
    // atau kita iterate manual jika menggunakan Sled. 
    // Untuk simplifikasi, kita ambil info index dulu.
    
    // Idealnya StorageEngine punya method scan/iter. 
    // Jika tidak, kita bisa return metadata saja atau implementasi scan sederhana.
    // Di sini kita coba ambil last 50 logs agar aman.
    
    let last_index = node.storage.last_log_index().unwrap_or(0);
    let start_index = last_index.saturating_sub(50).max(1); // Ambil 50 terakhir
    
    let mut logs = Vec::new();
    for i in start_index..=last_index {
        if let Ok(Some(bytes)) = node.storage.get_log(i) {
            // Decode protobuf log entry agar bisa dibaca manusia
            use crate::network::grpc::raft_proto::LogEntry;
            use prost::Message;
            
            if let Ok(entry) = LogEntry::decode(&bytes[..]) {
                // Try decode command string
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

// Handler: Ambil seluruh isi Key-Value Store
async fn handle_debug_kv(
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<serde_json::Value> {
    // Kita butuh akses ke State Machine.
    // Karena State Machine ada di memori (RaftState) atau di Storage (Sled),
    // Kita asumsikan Sled digunakan untuk menyimpan KV data juga (Tree khusus).
    
    // Jika State Machine Anda ada di Memory (HashMap di RaftState):
    // let state = node.state.lock().await;
    // return Json(json!(state.kv_store)); 
    
    // JIKA Task 2.x Anda menyimpan KV di Sled:
    // Anda perlu expose method `scan_all_kv()` di StorageEngine.
    // Untuk saat ini, mari kita anggap kita bisa membaca KV dari StorageEngine
    // atau node memiliki method `debug_get_all_kv()`.
    
    // IMPLEMENTASI SEMENTARA (Mock atau Real call):
    match node.storage.get_all_kv() { // <-- Anda perlu implementasi ini di StorageTrait
        Ok(kv_map) => Json(serde_json::json!(kv_map)),
        Err(e) => Json(serde_json::json!({"error": e.to_string()}))
    }
}