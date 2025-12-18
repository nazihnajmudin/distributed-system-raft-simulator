mod config;
mod error;
mod core;
mod storage;
mod consensus;
mod network;
mod utils;

use std::net::SocketAddr;
use clap::Parser; // Import Parser
use anyhow::Result;
use tokio::sync::mpsc;
use tonic::transport::Server;

use crate::config::{Config, Args}; // Import Args
use crate::core::node::RaftNode;
use crate::storage::sled_store::DiskStorage;
use crate::network::grpc::service::RaftServiceManager;
use crate::network::grpc::raft_proto::raft_service_server::RaftServiceServer;
use crate::network::monitor::MonitorClient;
use crate::core::events::InternalEvent;
// use crate::utils::chaos::{NetworkChaos, ChaosConfig}; // Chaos akan dipindah ke Manager (Task 4.1), di-disable sementara di sini

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Setup Logging & Config via CLI Args
    tracing_subscriber::fmt::init();
    
    // Parse argumen CLI
    let args = Args::parse();
    let config = Config::from_args(args);
    
    println!("Starting Raft Node {} at {}", config.node_id, config.node_addr);
    println!("Peers: {:?}", config.peers);
    println!("Data Dir: {}", config.data_dir);
    println!("Election Timeout Info: min: {}ms, max: {}ms", config.election_timeout_min, config.election_timeout_max);
    println!("Heartbeat Interval: {}ms", config.heartbeat_interval);

    // 2. Init Storage (Sled)
    let storage = Box::new(DiskStorage::new(&config.data_dir)?);

    // 3. Setup Channels
    // Channel untuk Raft Internal Event Loop (Buffer 100)
    let (event_tx, event_rx) = mpsc::channel::<InternalEvent>(100);
    // Channel untuk Monitor (Node -> Manager)
    let (monitor_tx, monitor_rx) = mpsc::channel(100);

    // 4. Init RaftNode
    // Kita butuh clone event_tx untuk diberikan ke Node
    let node = RaftNode::new(config.clone(), storage.clone(), event_tx.clone(), monitor_tx.clone()).await?;

    // 5. Apply Network Chaos (DIHAPUS/DISABLE sementara sesuai rencana Task 4.1)
    // Chaos logic akan dipindahkan terpusat ke Manager via Docker Exec.
    // Node harus boot clean.

    // 6. Spawn Monitor Client Task (Background)
    let monitor_client = MonitorClient::new(config.manager_addr.clone(), monitor_rx);
    tokio::spawn(async move {
        monitor_client.run().await;
    });

    // 7. Spawn gRPC Server Task (Background)
    let grpc_node = node.clone();
    let grpc_addr = config.node_addr.parse::<SocketAddr>()?;
    let raft_service = RaftServiceManager::new(grpc_node.clone()); 
    
    tokio::spawn(async move {
        println!("gRPC Server listening on {}", grpc_addr);
        Server::builder()
            .add_service(RaftServiceServer::new(raft_service))
            .serve(grpc_addr)
            .await
            .expect("gRPC Server failed");
    });

    // 8. Spawn HTTP Server Task (Background)
    let http_node = node.clone();
    let http_addr = config.http_addr.parse::<SocketAddr>()?;
    tokio::spawn(async move {
        println!("HTTP REST API listening on {}", http_addr);
        let app = network::rest::app(http_node);
        let listener = tokio::net::TcpListener::bind(http_addr).await.unwrap();
        axum::serve(listener, app).await.unwrap();
    });

    // 9. Run Main Raft Loop (Blocking Main Thread)
    // Node akan memproses timer dan event channel di sini
    if let Err(e) = node.run(event_rx).await {
        eprintln!("Raft Node Error: {}", e);
    }

    Ok(())
}