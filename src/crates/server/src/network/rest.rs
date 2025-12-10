use axum::{
    extract::{State, Json},
    routing::{get, post},
    Router,
};
use std::net::SocketAddr;
use std::sync::Arc;
use common::dto::{ClientCommand, ClientRequestPayload, ClientResponse};
use crate::storage::log_store::DiskStorage;

pub struct AppState {
    pub storage: DiskStorage,
    pub node_id: u64,
}

pub async fn start_http_server(addr: SocketAddr, storage: DiskStorage, node_id: u64) {
    // Shared state utk setiap request
    let shared_state = Arc::new(AppState { storage, node_id });

    // Rute API
    let app = Router::new()
        // Endpoint cek health server
        .route("/health", get(|| async { "OK" }))
        // Main Endpoint 
        .route("/execute", post(handle_execute))
        .with_state(shared_state);

    println!("HTTP Server berjalan di http://{}", addr);

    axum::Server::bind(&addr)
        .serve(app.into_make_service())
        .await
        .unwrap();
}

async fn handle_execute(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<ClientRequestPayload>,
) -> Json<ClientResponse> {
    
    println!("HTTP Request diterima: {:?}", payload.command);

    // TODO (Integrasi Logic):
    // Disini nanti kita harus cek: Apakah node ini LEADER?
    // Jika BUKAN Leader -> Return redirect ke Leader.
    // Jika Leader -> Masukkan ke Log Raft (Proses Consensus).

    // --- MOCK LOGIC (Sementara) ---
    // Biar Lukas bisa tes koneksi, kita balas dummy dulu.
    
    let (success, data, error) = match payload.command {
        ClientCommand::Ping => (true, Some("PONG".to_string()), None),
        
        ClientCommand::Get { key } => {
            (true, Some(format!("Nilai dummy untuk {}", key)), None)
        },
        
        ClientCommand::Set { key, value } => {
            println!("Menyimpan (Mock): {} -> {}", key, value);
            (true, None, None)
        },

        _ => (true, Some("Perintah lain diterima".to_string()), None),
    };

    let response = ClientResponse {
        success,
        data,
        leader_hint: None, // nntinya isi sama alamat IP Leader kalau redirect
        error,
    };

    Json(response)
}