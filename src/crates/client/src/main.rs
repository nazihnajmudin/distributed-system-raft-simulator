mod http;
mod repl;

use clap::Parser;
use std::vec::Vec;
use crate::repl::ReplSession;

/**
 * Command line arguments untuk Client
 */
#[derive(Parser, Debug)]
#[command(name = "raft-client")]
struct ClientArgs {
    /// Daftar server address dalam format http://host:port, dipisahkan koma
    #[arg(short = 's', long = "servers", value_delimiter = ',')]
    servers: Vec<String>,
    
    /// Timeout untuk request HTTP dalam detik
    #[arg(short = 't', long = "timeout", default_value = "10")]
    timeout_secs: u64,
    
    /// Mode verbose untuk logging detail
    #[arg(short = 'v', long = "verbose")]
    verbose: bool,
}

#[tokio::main]
async fn main() {
    // 1. Parse command line arguments
    let args = ClientArgs::parse();
    
    // 2. Validasi minimal satu server address
    if args.servers.is_empty() {
        eprintln!("Error: Minimal satu server address harus diberikan");
        std::process::exit(1);
    }
    
    // 3. Inisialisasi REPL session
    match ReplSession::new(args.servers, args.timeout_secs, args.verbose) {
        Ok(mut session) => {
            // 4. Jalankan REPL loop
            session.run().await;
        }
        Err(e) => {
            eprintln!("Gagal memulai client: {}", e);
            std::process::exit(1);
        }
    }
}