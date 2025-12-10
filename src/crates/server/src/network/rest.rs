use axum::{
    routing::{get, post},
    Router, Json, Extension, extract::{Path},
};
use std::sync::Arc;
use serde_json::json;
use crate::core::node::RaftNode;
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

/**
 * Handler Ping
 */
async fn handle_ping() -> Json<ClientResponse> {
    Json(ClientResponse {
        success: true,
        data: Some("PONG".to_string()),
        error: None,
        leader_redirect: None,
    })
}

/**
 * Handler Read (GET)
 */
async fn handle_get_kv(
    Extension(node): Extension<Arc<RaftNode>>,
    Path(key): Path<String>,
) -> Json<ClientResponse> {
    // TODO: Ganti dengan node.storage.get_kv(&key) saat sudah implementasi
    println!("[HTTP] GET Key: {}", key);

    Json(ClientResponse {
        success: true,
        data: Some(format!("Mock-Value-{}", key)), // Mock response
        error: None,
        leader_redirect: None,
    })
}

/**
 * Handler Execute (SET, DEL, STRLN, APPEND)
 */
async fn handle_execute(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<ClientCmd>,
) -> Json<ClientResponse> {
    println!("[HTTP] Execute Command: {} key={}", cmd.op, cmd.key);

    // 1. Cek Leader (Mock: Asumsi kita Leader)
    // if !node.state.lock().await.is_leader() { ... redirect ... }

    // 2. Proses Logika
    let (success, data, error) = match cmd.op.as_str() {
        "set" => {
            let val = cmd.value.clone().unwrap_or_default();
            println!("Simulating SET {} = {}", cmd.key, val);
            // node.replicate_log("SET", key, val)...
            (true, None, None)
        },
        
        "del" => {
            println!("Simulating DEL {}", cmd.key);
            // node.replicate_log("DEL", key, "")...
            (true, None, None)
        },
        
        "append" => {
            let append_val = cmd.value.clone().unwrap_or_default();
            println!("Simulating APPEND {} += {}", cmd.key, append_val);
            // Logic: Read existing -> Concat -> Write new
            // node.replicate_log("APPEND", key, append_val)...
            (true, None, None)
        },
        
        "strln" => {
            println!("Simulating STRLN {}", cmd.key);
            // Logic: Read existing -> Calculate Len -> Return
            // let val = storage.get(key);
            let mock_val = format!("Mock-Value-{}", cmd.key);
            let len = mock_val.len();
            (true, Some(len.to_string()), None)
        },
        
        _ => (false, None, Some(format!("Unknown command: {}", cmd.op))),
    };

    Json(ClientResponse {
        success,
        data,
        error,
        leader_redirect: None, 
    })
}

/**
 * Handler Admin Join
 */
async fn handle_admin_join(
    Extension(node): Extension<Arc<RaftNode>>,
    Json(cmd): Json<AdminJoinCmd>,
) -> Json<serde_json::Value> {
    // Implementasi membership join logic
    // node.membership.handle_join_to_cluster(...)
    
    Json(json!({
        "status": "processing",
        "leader_target": cmd.leader_addr
    }))
}