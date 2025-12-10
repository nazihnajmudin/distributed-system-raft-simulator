mod config;
mod network; 
mod storage;

use config::Config;
use storage::log_store::DiskStorage;
use network::grpc::{RaftServiceManager, raft_proto::raft_service_server::RaftServiceServer};
use network::rest::start_http_server;
use tonic::transport::Server;
use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let conf = Config::parse();

    println!("========================================");
    println!("BARRACUDA RAFT SERVER - NODE ID: {}", conf.node_id);
    println!("========================================");
    
    // setup storage
    let db_path = format!("data-node-{}", conf.node_id);
    let storage = DiskStorage::new(&db_path)?; 
    let storage_http = storage.clone(); 

    // setup http server
    let http_addr = conf.http_addr;
    let node_id = conf.node_id;
    
    tokio::spawn(async move {
        start_http_server(http_addr, storage_http, node_id).await;
    });

    // setup gRPC
    let rpc_addr = conf.rpc_addr;
    let raft_service = RaftServiceManager::default();

    println!("gRPC berjalan di {}", rpc_addr);

    Server::builder()
        .add_service(RaftServiceServer::new(raft_service))
        .serve(rpc_addr)
        .await?;

    Ok(())
}