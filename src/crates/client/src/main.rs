mod http;
mod repl;

use clap::Parser;
use std::vec::Vec;

/// Client CLI untuk Raft distributed key-value storage
/// Menyediakan interface untuk berinteraksi dengan cluster melalui REST API
#[derive(Parser, Debug)]
#[command(name = "raft-client")]
#[command(about = "Client untuk berinteraksi dengan Raft key-value cluster")]
struct ClientArgs {
    /// Daftar alamat server nodes dalam format host:port
    /// Minimal satu node harus diberikan sebagai seed untuk auto-discovery cluster
    #[arg(short = 's', long = "servers", value_delimiter = ',')]
    servers: Vec<String>,
    
    /// Timeout untuk setiap HTTP request dalam detik
    #[arg(short = 't', long = "timeout", default_value = "10")]
    timeout_secs: u64,
    
    /// Mode verbose untuk menampilkan detail request dan response
    #[arg(short = 'v', long = "verbose")]
    verbose: bool,
}

#[tokio::main]
async fn main() {
    let args = ClientArgs::parse();
    
    // TODO: Validasi input - minimal satu server harus disediakan
    if args.servers.is_empty() {
        eprintln!("Error: Minimal satu server address harus diberikan");
        eprintln!("Contoh: --servers node-1:3000,node-2:3000");
        std::process::exit(1);
    }
    
    // TODO: Log konfigurasi jika verbose mode aktif
    if args.verbose {
        println!("Konfigurasi Client:");
        println!("  Servers: {:?}", args.servers);
        println!("  Timeout: {} detik", args.timeout_secs);
        println!("  Verbose: {}", args.verbose);
        println!();
    }
    
    // Start REPL dengan konfigurasi dari command line
    repl::run_repl(args.servers, args.timeout_secs, args.verbose).await;
}