use crate::http::RaftHttpClient;
use common::dto::{ClientCmd}; // Hapus ClientResponse dari import jika tidak dipakai lagi di logic display
use std::io::{self, Write};
use std::vec::Vec;

pub struct ReplSession {
    client: RaftHttpClient,
    verbose: bool,
}

impl ReplSession {
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self, Box<dyn std::error::Error>> {
        let client = RaftHttpClient::new(servers, timeout_secs, verbose)?;
        Ok(Self { client, verbose })
    }
    
    pub async fn run(&mut self) {
        self.show_welcome();
        
        loop {
            self.print_prompt();
            
            let mut input = String::new();
            match io::stdin().read_line(&mut input) {
                Ok(_) => {
                    let input = input.trim();
                    if input.is_empty() { continue; }
                    
                    if input == "exit" || input == "quit" {
                        println!("Bye!");
                        break;
                    }

                    if input == "status" {
                        self.show_status();
                        continue;
                    }
                    
                    if let Some(cmd) = self.parse_command(input) {
                        // [FIX] Menggunakan signature send_command yang baru
                        // Memecah struct cmd menjadi parameter terpisah
                        match self.client.send_command(&cmd.op, &cmd.key, cmd.value).await {
                            Ok(data) => {
                                // [FIX] Output sekarang langsung String datanya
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
    
    fn show_welcome(&self) {
        println!("=== Raft KV Client ===");
        println!("Commands:");
        println!("  SET <key> <val>");
        println!("  GET <key>");
        println!("  DEL <key>");
        println!("  APPEND <key> <val>");
        println!("  STRLN <key>  (Check Length)"); // [BARU]
        println!("  PING         (Health Check)");  // [BARU]
        println!("  STATUS");
        println!("  EXIT");
        println!("Connected to cluster via: {:?}", self.client.get_known_servers());
    }
    
    fn print_prompt(&self) {
        print!("raft-cli [{}]> ", self.client.get_current_leader());
        io::stdout().flush().unwrap();
    }
    
    fn show_status(&self) {
        println!("--- Client Status ---");
        println!("Current Leader: {}", self.client.get_current_leader());
        // [FIX] get_known_servers sekarang sudah ada
        println!("Known Servers: {:?}", self.client.get_known_servers());
    }

    fn parse_command(&self, input: &str) -> Option<ClientCmd> {
        let parts: Vec<&str> = input.split_whitespace().collect();
        if parts.is_empty() { return None; }
        
        let op = parts[0].to_uppercase();
        
        match op.as_str() {
            // Group 1: Butuh Key (GET, DEL, STRLN)
            "GET" | "DEL" | "STRLN" => {
                if parts.len() < 2 { return None; }
                Some(ClientCmd {
                    op: op.to_lowercase(),
                    key: parts[1].to_string(),
                    value: None,
                })
            },
            
            // Group 2: Tidak Butuh Key/Value (PING, STATUS)
            "PING" => {
                Some(ClientCmd {
                    op: "ping".to_string(),
                    key: "".to_string(), // Dummy key
                    value: None,
                })
            },
            
            // Group 3: Butuh Key & Value (SET, APPEND)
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