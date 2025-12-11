use axum::{
    routing::{get, post},
    Router, Json, Extension, extract::{Path},
};
use std::sync::Arc;
use serde_json::json;
use tokio::sync::oneshot;

use crate::core::node::RaftNode;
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

// Handler Read (GET) - Masih direct ke storage (Safe untuk Read)
async fn handle_get_kv(
    Extension(node): Extension<Arc<RaftNode>>,
    Path(key): Path<String>,
) -> Json<ClientResponse> {
    
    // Langsung baca storage karena Read-Only tidak perlu masuk Raft Log (untuk Linearizability Read nanti perlu ReadIndex)
    let result = node.storage.get_kv(&key);

    match result {
        Ok(opt_val) => Json(ClientResponse {
            success: true,
            data: opt_val, // Return Some(val) atau None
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
    // Trigger join via gRPC client ke Leader
    // Ini masih placeholder logika, idealnya Manager yang memanggil gRPC join langsung.
    // Atau node ini memanggil dirinya sendiri.
    
    Json(json!({
        "status": "processing",
        "info": "Fitur ini idealnya dipanggil via gRPC langsung ke Leader"
    }))
}