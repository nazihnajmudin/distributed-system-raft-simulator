use crate::http::RaftHttpClient;
use common::dto::ClientCmd;
use std::io::{self, Write};
use std::vec::Vec;

/**
 * REPL (Read-Eval-Print Loop) session untuk interaksi dengan cluster Raft
 * Menyediakan command-line interface untuk mengirim command ke cluster
 */
pub struct ReplSession {
    /// HTTP client untuk berkomunikasi dengan cluster
    client: RaftHttpClient,
    /// Mode verbose untuk debugging
    verbose: bool,
}

impl ReplSession {
    /**
     * Membuat session REPL baru
     * @param servers Daftar server untuk koneksi awal
     * @param timeout_secs Timeout untuk request HTTP
     * @param verbose Mode verbose logging
     */
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self, Box<dyn std::error::Error>> {
        let client = RaftHttpClient::new(servers, timeout_secs, verbose)?;
        Ok(Self { client, verbose })
    }
    
    /**
     * Menjalankan loop utama REPL
     */
    pub async fn run(&mut self) {
        // 1. Tampilkan welcome message
        self.show_welcome();
        
        loop {
            // 2. Tampilkan prompt
            self.print_prompt();
            
            let mut input = String::new();
            match io::stdin().read_line(&mut input) {
                Ok(_) => {
                    let input = input.trim();
                    if input.is_empty() { continue; }
                    
                    // 3. Handle exit command
                    if input == "exit" || input == "quit" {
                        println!("Bye!");
                        break;
                    }

                    // 4. Handle status command
                    if input == "status" {
                        self.show_status();
                        continue;
                    }
                    
                    // 5. Parse dan eksekusi command
                    if let Some(cmd) = self.parse_command(input) {
                        match self.client.send_command(&cmd.op, &cmd.key, cmd.value).await {
                            Ok(data) => {
                                println!("✅ Success: {}", data);
                            },
                            Err(e) => {
                                println!("❌ Error: {}", e);
                            }
                        }
                    } else {
                        println!("Perintah tidak dikenali. Gunakan: GET <key>, SET <key> <val>, DEL <key>");
                    }
                }
                Err(error) => println!("Error reading input: {}", error),
            }
        }
    }
    
    /// Menampilkan welcome message dan command help
    fn show_welcome(&self) {
        println!("=== Raft KV Client ===");
        println!("Commands:");
        println!("  SET <key> <val>");
        println!("  GET <key>");
        println!("  DEL <key>");
        println!("  APPEND <key> <val>");
        println!("  STRLN <key>  (Check Length)");
        println!("  PING         (Health Check)");
        println!("  STATUS");
        println!("  EXIT");
        println!("Connected to cluster via: {:?}", self.client.get_known_servers());
    }
    
    /// Menampilkan command prompt dengan leader saat ini
    fn print_prompt(&self) {
        print!("raft-cli [{}]> ", self.client.get_current_leader());
        io::stdout().flush().unwrap();
    }
    
    /// Menampilkan status client saat ini
    fn show_status(&self) {
        println!("--- Client Status ---");
        println!("Current Leader: {}", self.client.get_current_leader());
        println!("Known Servers: {:?}", self.client.get_known_servers());
    }

    /**
     * Parse input string menjadi ClientCmd
     * @param input String input dari pengguna
     * @return ClientCmd jika parsing berhasil, None jika tidak valid
     */
    fn parse_command(&self, input: &str) -> Option<ClientCmd> {
        let parts: Vec<&str> = input.split_whitespace().collect();
        if parts.is_empty() { return None; }
        
        let op = parts[0].to_uppercase();
        
        match op.as_str() {
            // Command yang hanya membutuhkan key
            "GET" | "DEL" | "STRLN" => {
                if parts.len() < 2 { return None; }
                Some(ClientCmd {
                    op: op.to_lowercase(),
                    key: parts[1].to_string(),
                    value: None,
                })
            },
            
            // Command tanpa key/value
            "PING" => {
                Some(ClientCmd {
                    op: "ping".to_string(),
                    key: "".to_string(),
                    value: None,
                })
            },
            
            // Command yang membutuhkan key dan value
            "SET" | "APPEND" => {
                if parts.len() < 3 { return None; }
                let key = parts[1].to_string();
                let value = parts[2..].join(" "); 
                Some(ClientCmd {
                    op: op.to_lowercase(),
                    key,
                    value: Some(value),
                })
            },
            _ => None
        }
    }
}