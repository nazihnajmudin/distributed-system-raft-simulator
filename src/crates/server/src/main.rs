mod config;
mod error;
mod core;
mod storage;
mod consensus;
mod network;
mod utils;

use tokio;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Load Config
    // 2. Init Storage (Sled)
    // 3. Init RaftNode
    // 4. Spawn gRPC Server Task
    // 5. Spawn HTTP Server Task
    // 6. Spawn Monitor Client Task
    // 7. Node Run Loop
    println!("Server Starting...");
    Ok(())
}