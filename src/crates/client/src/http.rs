use common::dto::{ClientCmd, ClientResponse};
use anyhow::{Result, anyhow};
use reqwest::Client;
use std::time::Duration;
use tokio::time::sleep;

/**
 * HTTP client untuk berkomunikasi dengan cluster Raft
 * Mengimplementasikan failover dan leader discovery otomatis
 */
pub struct RaftHttpClient {
    /// URL leader saat ini yang diketahui client
    current_leader_url: String,
    /// Daftar semua server yang diketahui untuk failover
    known_servers: Vec<String>, 
    /// HTTP client instance dengan timeout
    http_client: Client,
    /// Mode verbose untuk debugging
    verbose: bool,
}

impl RaftHttpClient {
    /**
     * Membuat instance baru RaftHttpClient
     * @param servers Daftar seed servers untuk koneksi awal
     * @param timeout_secs Timeout untuk request HTTP
     * @param verbose Mode verbose logging
     */
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self> {
        if servers.is_empty() {
            return Err(anyhow!("Butuh setidaknya satu seed server"));
        }
        
        // 1. Normalisasi URL (tambahkan http:// jika tidak ada)
        let normalized_servers: Vec<String> = servers.iter().map(|s| {
            if s.starts_with("http") { s.clone() } else { format!("http://{}", s) }
        }).collect();

        let timeout = Duration::from_secs(timeout_secs);
        let http_client = Client::builder()
            .timeout(timeout)
            .build()?;
            
        Ok(Self {
            current_leader_url: normalized_servers[0].clone(),
            known_servers: normalized_servers,
            http_client,
            verbose,
        })
    }
    
    /**
     * Mengirim command ke cluster Raft dengan retry dan failover otomatis
     * @param op Operasi yang akan dilakukan (set, get, del, append, config_add)
     * @param key Key untuk operasi
     * @param value Nilai opsional untuk operasi
     */
    pub async fn send_command(&mut self, op: &str, key: &str, value: Option<String>) -> Result<String> {
        let max_retries = 10;
        let mut attempt = 0;
        let mut current_delay = Duration::from_millis(100); 
        
        let op_lower = op.to_lowercase();

        loop {
            attempt += 1;
            
            // 1. Tentukan URL dan method berdasarkan operasi
            let (url, method) = match op_lower.as_str() {
                "get" => (format!("{}/kv/{}", self.current_leader_url, key), reqwest::Method::GET),
                "strln" => (format!("{}/strln/{}", self.current_leader_url, key), reqwest::Method::GET),
                "ping" => (format!("{}/ping", self.current_leader_url), reqwest::Method::GET),
                _ => (format!("{}/execute", self.current_leader_url), reqwest::Method::POST)
            };
            
            if self.verbose {
                println!("[DEBUG] Request ke {} (Percobaan {})", url, attempt);
            }
            
            // 2. Buat request builder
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
                                // 3. Handle leader redirect
                                if let Some(leader_hint) = client_resp.leader_redirect {
                                    let target_id = leader_hint.replace("node-", "").replace("raft-node-", "");
                                    let new_leader_url = format!("http://raft-node-{}:3000", target_id);
                                    
                                    if self.verbose {
                                        println!("[Redirect] Pindah ke Leader: {}", new_leader_url);
                                    }
                                    
                                    self.current_leader_url = new_leader_url;
                                    continue;
                                }

                                // 4. Handle response sukses atau error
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
                        // 5. HTTP error status
                        if self.verbose { eprintln!("[Error] HTTP {}", resp.status()); }
                    }
                },
                Err(e) => {
                    // 6. Network error (timeout, connection refused)
                    if self.verbose { eprintln!("[Error] Network: {}", e); }
                }
            }

            // 7. Cek maksimum retry
            if attempt >= max_retries {
                return Err(anyhow!("Gagal menghubungi cluster setelah {} percobaan.", max_retries));
            }

            // 8. Lakukan failover ke server lain
            self.failover_round_robin();
            
            // 9. Exponential backoff
            sleep(current_delay).await;
            current_delay = std::cmp::min(current_delay * 2, Duration::from_secs(2));
        }
    }

    /**
     * Melakukan failover round-robin ke server berikutnya
     * Dipanggil ketika server saat ini tidak merespon
     */
    fn failover_round_robin(&mut self) {
        let index = self.known_servers.iter().position(|r| r == &self.current_leader_url).unwrap_or(0);
        let next_index = (index + 1) % self.known_servers.len();
        let next_server = self.known_servers[next_index].clone();
        
        if self.verbose {
            println!("[Failover] Node mati/error. Mencoba node lain: {}", next_server);
        }
        self.current_leader_url = next_server;
    }

    /// Mendapatkan URL leader saat ini
    pub fn get_current_leader(&self) -> &str {
        &self.current_leader_url
    }
    
    /// Mendapatkan daftar semua server yang diketahui
    pub fn get_known_servers(&self) -> &Vec<String> {
        &self.known_servers
    }
}