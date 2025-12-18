use common::dto::{ClientCmd, ClientResponse};
use anyhow::{Result, anyhow};
use reqwest::Client;
use std::time::Duration;
use tokio::time::sleep;

pub struct RaftHttpClient {
    // Kita hanya perlu tahu URL leader saat ini
    current_leader_url: String,
    http_client: Client,
    verbose: bool,
}

impl RaftHttpClient {
    // Constructor jauh lebih simpel
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self> {
        if servers.is_empty() {
            return Err(anyhow!("Butuh setidaknya satu seed server"));
        }
        
        // Ambil server pertama saja sebagai Seed
        let seed_server = if servers[0].starts_with("http") {
            servers[0].clone()
        } else {
            format!("http://{}", servers[0])
        };

        let timeout = Duration::from_secs(timeout_secs);
        let http_client = Client::builder()
            .timeout(timeout)
            .build()?;
            
        Ok(Self {
            current_leader_url: seed_server,
            http_client,
            verbose,
        })
    }
    
    pub async fn send_command(&mut self, op: &str, key: &str, value: Option<String>) -> Result<String> {
        let max_retries = 5;
        let mut attempt = 0;
        // Backoff lebih cepat karena di jaringan lokal internal
        let mut current_delay = Duration::from_millis(50); 
        
        let op_lower = op.to_lowercase();

        loop {
            attempt += 1;
            
            // Routing Logic (GET/POST)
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
                                // [LOGIKA BARU] Smart Redirect via DNS Docker
                                if let Some(leader_hint) = client_resp.leader_redirect {
                                    // Hint dari server biasanya berupa ID: "4" atau "node-4"
                                    // Kita bersihkan dulu string-nya
                                    let target_id = leader_hint.replace("node-", "").replace("raft-node-", "");
                                    
                                    // KONSTRUKSI URL BARU
                                    // Di dalam docker, formatnya pasti: http://raft-node-{ID}:3000
                                    let new_leader_url = format!("http://raft-node-{}:3000", target_id);
                                    
                                    if self.verbose {
                                        println!("[Redirect] Leader adalah Node {}. Pindah ke: {}", target_id, new_leader_url);
                                    }
                                    
                                    self.current_leader_url = new_leader_url;
                                    continue; // Retry langsung ke alamat baru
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
                    }
                },
                Err(e) => {
                    if self.verbose { eprintln!("[Error] Network: {}", e); }
                }
            }

            if attempt >= max_retries {
                return Err(anyhow!("Gagal menghubungi cluster."));
            }

            // Jika timeout (misal node mati total), kita tidak punya failover list lagi.
            // Client akan terus mencoba seed awal atau leader terakhir.
            // Ini trade-off kesederhanaan.
            sleep(current_delay).await;
            current_delay = std::cmp::min(current_delay * 2, Duration::from_secs(1));
        }
    }

    pub fn get_current_leader(&self) -> &str {
        &self.current_leader_url
    }

    // Fungsi ini tidak relevan lagi, return list kosong atau dummy
    pub fn get_known_servers(&self) -> Vec<String> {
        vec![self.current_leader_url.clone()] 
    }
}