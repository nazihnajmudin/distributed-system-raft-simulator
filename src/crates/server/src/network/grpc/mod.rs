pub mod service;
pub mod client;

/**
 * Modul Raft Proto hasil build dengan Tonic
 */
pub mod raft_proto {
    tonic::include_proto!("raft"); 
}