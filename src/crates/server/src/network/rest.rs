use prost::Message;
use axum::{
    routing::{get, post},
    Router, Json, Extension, extract::{Path},
};
use std::sync::Arc;
use serde_json::json;
use tokio::sync::oneshot;
use std::time::Duration;
use tokio::time::timeout;

// WAFI
// NAZIH 

use anyhow::Result;
use crate::{core::node::RaftNode, network::grpc::{client::RaftClient, raft_proto::JoinRequest}};
use crate::core::events::InternalEvent;
use common::dto::{ClientCmd, ClientResponse, AdminJoinCmd, AdminLeaveCmd};


/**
 * Setup Router untuk HTTP Server
 */
pub fn app(node: Arc<RaftNode>) -> Router {
    Router::new()
        // Endpoint Ping & Get (Operasi Baca)
        .route("/ping", get(handlePing))
        .route("/kv/:key", get(handleGetKv))

        // Endpoint Execute (Operasi Tulis & Kompleks: set, del, append, strln)
        // http.rs akan mengirim 'strln' dan 'append' ke sini via POST
        .route("/execute", post(handleExecute))

        // Endpoint Admin
        .route("/admin/join", post(handleAdminJoin))
        .route("/admin/leave", post(handleAdminLeave))
        .route("/admin/request_log", get(handleRequestLog))

        .layer(Extension(node))
}

async fn handlePing() -> Json<ClientResponse> {
    Json(ClientResponse {
        success: true,
        data: Some("PONG".to_string()),
        error: None,
        leader_redirect: None,
    })
}

// Handler Read (GET) - Masih direct ke storage (Safe untuk Read)
async fn handleGetKv(
    Extension(node): Extension<Arc<RaftNode>>,
    Path(key): Path<String>,
) -> Json<ClientResponse> {

    // Membaca langsung dari storage karena operasi ini read-only.
    // Untuk jaminan linearizability perlu mekanisme ReadIndex, ini simplifikasi.
    let result = node.storage.getKv(&key);

    match result {
        Ok(opt_val) => Json(ClientResponse {
            success: true,
            data: opt_val,
            error: None,
            leader_redirect: None,
        }),
        Err(e) => Json(ClientResponse {
            success: false,
            data: None,
            error: Some(e.to_string()),
            leader_redirect: None,
        })
    }
}

// Handler Write (SET, DEL, etc) - Via Event Loop
async fn handleExecute(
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

    // 4. Tunggu balasan (Await response) dengan timeout untuk menghindari hang
    match timeout(Duration::from_secs(8), rx).await {
        Ok(Ok(response)) => Json(response),
        Ok(Err(_)) => Json(ClientResponse {
            success: false,
            data: None,
            error: Some("Raft Node dropped the request (Shutdown)".to_string()),
            leader_redirect: None,
        }),
        Err(_) => Json(ClientResponse {
            success: false,
            data: None,
            error: Some("Timeout waiting for Raft commit".to_string()),
            leader_redirect: None,
        }),
    }
}

async fn handleAdminJoin(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<AdminJoinCmd>,
) -> Json<serde_json::Value> {
    
    let target_leader_addr = cmd.leader_addr.clone();
    let my_node_id = node.id.to_string();
    let my_addr = node.grpc_addr.clone(); // Alamat gRPC kita sendiri

    println!("[Admin] Menginisiasi join ke leader: {}", target_leader_addr);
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
                            println!("BERHASIL bergabung ke cluster via {}", addr_for_task);
                            // Logika tambahan nanti: Update config lokal
                        } else {
                            println!("DITOLAK oleh leader. Petunjuk: {}", resp.leader_hint);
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

async fn handleAdminLeave(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<AdminLeaveCmd>,
) -> Json<serde_json::Value> {
    // Penghapusan lokal sederhana dari set peer (tidak melalui Raft)
    let mut state = node.state.lock().await;
    // coba parse node id
    if let Ok(id) = cmd.node_id.parse::<u64>() {
        state.peers.remove(&id);
        state.next_index.remove(&id);
        state.match_index.remove(&id);
        println!("[Admin] Node {} dihapus dari peer set lokal", id);
        return Json(json!({ "status": "removed", "node": id }));
    }

    Json(json!({ "status": "error", "reason": "invalid node id" }))
}

async fn handleRequestLog(
    Extension(node): Extension<Arc<RaftNode>>,
) -> Json<serde_json::Value> {
    // Return log entries from 1..=last_log_index
    match node.storage.lastLogIndex() {
        Ok(last) => {
            let mut logs = Vec::new();
            for idx in 1..=last {
                if let Ok(Some(bytes)) = node.storage.getLog(idx) {
                            if let Ok(entry) = crate::network::grpc::raft_proto::LogEntry::decode(&bytes[..]) {
                                let cmd_str = if entry.command.is_empty() { None } else { Some(String::from_utf8_lossy(&entry.command).to_string()) };
                                logs.push(json!({ "index": entry.index, "term": entry.term, "command": cmd_str }));
                            }
                }
            }
            Json(json!({ "last_log_index": last, "logs": logs }))
        }
        Err(e) => Json(json!({ "error": e.to_string() })),
    }
}