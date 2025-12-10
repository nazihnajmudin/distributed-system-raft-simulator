pub mod service;
pub mod client;

pub mod raft_proto {
    tonic::include_proto!("raft"); 
}