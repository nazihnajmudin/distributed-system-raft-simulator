mod http;
mod repl;

use clap::Parser;
use std::vec::Vec;
use crate::repl::ReplSession; // Import struct baru

#[derive(Parser, Debug)]
#[command(name = "raft-client")]
struct ClientArgs {
    #[arg(short = 's', long = "servers", value_delimiter = ',')]
    servers: Vec<String>,
    
    #[arg(short = 't', long = "timeout", default_value = "10")]
    timeout_secs: u64,
    
    #[arg(short = 'v', long = "verbose")]
    verbose: bool,
}

#[tokio::main]
async fn main() {
    let args = ClientArgs::parse();
    
    if args.servers.is_empty() {
        eprintln!("Error: Minimal satu server address harus diberikan");
        std::process::exit(1);
    }
    
    // [FIX] Menggunakan ReplSession
    match ReplSession::new(args.servers, args.timeout_secs, args.verbose) {
        Ok(mut session) => {
            session.run().await;
        }
        Err(e) => {
            eprintln!("Gagal memulai client: {}", e);
            std::process::exit(1);
        }
    }
}