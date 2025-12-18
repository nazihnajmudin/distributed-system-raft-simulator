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