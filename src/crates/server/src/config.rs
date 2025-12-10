use clap::Parser;
use std::net::SocketAddr;

#[derive(Parser, Debug, Clone)]
#[command(name = "Raft Server")]
#[command(version = "1.0")]
pub struct Config { 
    #[arg(long, default_value = "127.0.0.1:50051")]
    pub rpc_addr: SocketAddr,

    #[arg(long, default_value = "127.0.0.1:8080")]
    pub http_addr: SocketAddr,

    #[arg(long, default_value_t = 1)]
    pub node_id: u64, 
}