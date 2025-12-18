use common::dto::{ClientCmd, ClientResponse};
use anyhow::{Result, anyhow};
use reqwest::Client;
use std::time::Duration;
use tokio::time::sleep;

pub struct RaftHttpClient {
    current_leader_url: String,
    // [FIX] Simpan daftar semua server untuk failover jika leader mati
    known_servers: Vec<String>, 
    http_client: Client,
    verbose: bool,
}

impl RaftHttpClient {
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self> {
        if servers.is_empty() {
            return Err(anyhow!("Butuh setidaknya satu seed server"));
        }
        
        // Normalisasi URL
        let normalized_servers: Vec<String> = servers.iter().map(|s| {
            if s.starts_with("http") { s.clone() } else { format!("http://{}", s) }
        }).collect();

        let timeout = Duration::from_secs(timeout_secs);
        let http_client = Client::builder()
            .timeout(timeout)
            .build()?;
            
        Ok(Self {
            current_leader_url: normalized_servers[0].clone(),
            known_servers: normalized_servers, // Simpan list
            http_client,
            verbose,
        })
    }
    
    pub async fn send_command(&mut self, op: &str, key: &str, value: Option<String>) -> Result<String> {
        let max_retries = 10; // Naikkan retry count
        let mut attempt = 0;
        let mut current_delay = Duration::from_millis(100); 
        
        let op_lower = op.to_lowercase();

        loop {
            attempt += 1;
            
            // Routing Logic
            let (url, method) = match op_lower.as_str() {
                "get" => (format!("{}/kv/{}", self.current_leader_url, key), reqwest::Method::GET),
                "strln" => (format!("{}/strln/{}", self.current_leader_url, key), reqwest::Method::GET),
                "ping" => (format!("{}/ping", self.current_leader_url), reqwest::Method::GET),
                _ => (format!("{}/execute", self.current_leader_url), reqwest::Method::POST)
            };
            
            if self.verbose {
                println!("[DEBUG] Request ke {} (Percobaan {})", url, attempt);
            }
            
            let request_builder = if method == reqwest::Method::GET {
                self.http_client.get(&url)
            } else {
                let cmd = ClientCmd { op: op.to_string(), key: key.to_string(), value: value.clone() };
                self.http_client.post(&url).json(&cmd)
            };

            match request_builder.send().await {
                Ok(resp) => {
                    if resp.status().is_success() {
                        match resp.json::<ClientResponse>().await {
                            Ok(client_resp) => {
                                // [CASE 1] Redirect dari Server (Node Hidup tapi bukan Leader)
                                if let Some(leader_hint) = client_resp.leader_redirect {
                                    let target_id = leader_hint.replace("node-", "").replace("raft-node-", "");
                                    
                                    // Construct URL baru untuk docker DNS
                                    let new_leader_url = format!("http://raft-node-{}:3000", target_id);
                                    
                                    if self.verbose {
                                        println!("[Redirect] Pindah ke Leader: {}", new_leader_url);
                                    }
                                    
                                    self.current_leader_url = new_leader_url;
                                    continue; // Retry langsung ke leader baru
                                }

                                if client_resp.success {
                                    return Ok(client_resp.data.unwrap_or_default());
                                } 
                                if let Some(err_msg) = client_resp.error {
                                    return Err(anyhow!("Server Error: {}", err_msg));
                                }
                            },
                            Err(_) => {}
                        }
                    } else {
                        // Server error (500), coba node lain
                        if self.verbose { eprintln!("[Error] HTTP {}", resp.status()); }
                    }
                },
                Err(e) => {
                    // [CASE 2] Network Error (Timeout/Refused) -> Node Mati!
                    if self.verbose { eprintln!("[Error] Network: {}", e); }
                }
            }

            if attempt >= max_retries {
                return Err(anyhow!("Gagal menghubungi cluster setelah {} percobaan.", max_retries));
            }

            // [FAILOVER] Jika sampai sini (Network Error atau HTTP Error), lakukan Round Robin
            self.failover_round_robin();
            
            sleep(current_delay).await;
            current_delay = std::cmp::min(current_delay * 2, Duration::from_secs(2));
        }
    }

    // Fungsi Failover: Pindah ke server berikutnya di daftar known_servers
    fn failover_round_robin(&mut self) {
        // Cari index server saat ini di daftar
        // Catatan: current_leader_url mungkin hasil redirect dinamis yang tidak ada di list awal.
        // Jika tidak ada di list, kita mulai dari awal (index 0).
        let index = self.known_servers.iter().position(|r| r == &self.current_leader_url).unwrap_or(0);
        
        let next_index = (index + 1) % self.known_servers.len();
        let next_server = self.known_servers[next_index].clone();
        
        if self.verbose {
            println!("[Failover] Node mati/error. Mencoba node lain: {}", next_server);
        }
        self.current_leader_url = next_server;
    }

    pub fn get_current_leader(&self) -> &str {
        &self.current_leader_url
    }
    
    // Kembalikan getter
    pub fn get_known_servers(&self) -> &Vec<String> {
        &self.known_servers
    }
}