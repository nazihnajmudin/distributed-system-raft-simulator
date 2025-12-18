use common::dto::{ClientCmd, ClientResponse};
use anyhow::{Result, anyhow};
use reqwest::Client;
use std::time::Duration;
use std::vec::Vec;
use tokio::time::sleep;

pub struct RaftHttpClient {
    current_leader: String,
    known_servers: Vec<String>,
    http_client: Client,
    verbose: bool,
}

impl RaftHttpClient {
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self> {
        if servers.is_empty() {
            return Err(anyhow!("Daftar server tidak boleh kosong"));
        }
        
        let normalized_servers: Vec<String> = servers.iter().map(|s| {
            if s.starts_with("http") { s.clone() } else { format!("http://{}", s) }
        }).collect();

        let timeout = Duration::from_secs(timeout_secs);
        let http_client = Client::builder()
            .timeout(timeout)
            .user_agent("raft-client/1.0")
            .build()?;
            
        Ok(Self {
            current_leader: normalized_servers[0].clone(),
            known_servers: normalized_servers,
            http_client,
            verbose,
        })
    }
    
    pub async fn send_command(&mut self, op: &str, key: &str, value: Option<String>) -> Result<String> {
        let max_retries = 5;
        let mut attempt = 0;
        let mut current_delay = Duration::from_millis(50);
        
        let op_lower = op.to_lowercase();

        loop {
            attempt += 1;
            
            // [FIX] Routing Logic: Pisahkan Read (GET) dan Write (POST)
            let (url, method) = if op_lower == "get" {
                // Read Path: /kv/{key}
                (format!("{}/kv/{}", self.current_leader, key), reqwest::Method::GET)
            } else {
                // Write Path: /execute
                (format!("{}/execute", self.current_leader), reqwest::Method::POST)
            };
            
            if self.verbose {
                println!("[DEBUG] Mengirim {} ke {} (Percobaan {})", op, url, attempt);
            }
            
            // Build Request sesuai Method
            let request_builder = if method == reqwest::Method::GET {
                self.http_client.get(&url)
            } else {
                // Untuk POST, kita kirim Body JSON
                let cmd = ClientCmd {
                    op: op.to_string(),
                    key: key.to_string(),
                    value: value.clone(),
                };
                self.http_client.post(&url).json(&cmd)
            };

            // Kirim Request
            let response_result = request_builder.send().await;
                
            match response_result {
                Ok(resp) => {
                    if resp.status().is_success() {
                        match resp.json::<ClientResponse>().await {
                            Ok(client_resp) => {
                                // Redirect Handling
                                if let Some(leader_hint) = client_resp.leader_redirect {
                                    if self.verbose {
                                        println!("[Info] Redirect diterima. Leader baru: {}", leader_hint);
                                    }
                                    // Parse hint agar kompatibel dengan failover
                                    // Jika hint berupa "node-X", kita tidak bisa pakai langsung sebagai URL http.
                                    // Tapi untuk localhost testing (kita kirim full list), kita bisa failover saja.
                                    self.failover();
                                    continue; 
                                }

                                // Success
                                if client_resp.success {
                                    // [FIX] Untuk GET, data ada di sini.
                                    // Untuk SET/APPEND, data biasanya None (Ack).
                                    return Ok(client_resp.data.unwrap_or_default());
                                } 
                                
                                // Logic Error (misal Key Not Found)
                                if let Some(err_msg) = client_resp.error {
                                    return Err(anyhow!("Server Error: {}", err_msg));
                                }
                                
                                return Err(anyhow!("Unknown response state"));
                            },
                            Err(e) => {
                                if self.verbose { eprintln!("[Error] Gagal parse JSON: {}", e); }
                            }
                        }
                    } else {
                        if self.verbose { eprintln!("[Error] HTTP Status: {}", resp.status()); }
                    }
                },
                Err(e) => {
                    if self.verbose { eprintln!("[Error] Koneksi gagal: {}", e); }
                }
            }

            if attempt >= max_retries {
                return Err(anyhow!("Gagal mengirim command setelah {} percobaan. Cluster mungkin down.", max_retries));
            }

            self.failover();
            sleep(current_delay).await;
            current_delay = std::cmp::min(current_delay * 2, Duration::from_secs(2));
        }
    }
    
    fn failover(&mut self) {
        let index = self.known_servers.iter().position(|r| r == &self.current_leader).unwrap_or(0);
        let next_index = (index + 1) % self.known_servers.len();
        let next_server = self.known_servers[next_index].clone();
        
        if self.verbose {
            println!("[Failover] Beralih node: {} -> {}", self.current_leader, next_server);
        }
        self.current_leader = next_server;
    }

    pub fn get_current_leader(&self) -> &str {
        &self.current_leader
    }

    // [FIX] Ditambahkan kembali karena dibutuhkan repl.rs
    pub fn get_known_servers(&self) -> &Vec<String> {
        &self.known_servers
    }
}