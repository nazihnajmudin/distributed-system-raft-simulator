pub mod service;
pub mod client;

// WAFI

pub mod raft_proto {
    tonic::include_proto!("raft"); 
}