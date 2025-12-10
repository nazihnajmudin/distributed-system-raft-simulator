use common::dto::{ClientCmd, ClientResponse};
use anyhow::{Result, anyhow};
use reqwest::Client;
use std::time::Duration;
use std::vec::Vec;

/// Client HTTP untuk komunikasi dengan Raft cluster
/// Menangani auto-redirect dan failover sesuai dengan leader-follower scheme
pub struct RaftHttpClient {
    /// Alamat node yang saat ini dianggap leader
    current_leader: String,
    /// Daftar semua alamat node yang diketahui untuk failover
    known_servers: Vec<String>,
    /// HTTP client dengan konfigurasi timeout
    http_client: Client,
    /// Mode verbose untuk debugging dan monitoring
    verbose: bool,
}

impl RaftHttpClient {
    /// Membuat instance baru RaftHttpClient
    /// param servers: Daftar alamat server dalam format "host:port"
    /// param timeoutSecs: Timeout untuk setiap HTTP request dalam detik
    /// param verbose: Flag untuk logging detail request/response
    /// return: Result berisi instance RaftHttpClient atau error
    pub fn new(servers: Vec<String>, timeout_secs: u64, verbose: bool) -> Result<Self> {
        // TODO: Validasi input - pastikan daftar server tidak kosong
        if servers.is_empty() {
            return Err(anyhow!("Daftar server tidak boleh kosong"));
        }
        
        let timeout = Duration::from_secs(timeout_secs);
        let http_client = Client::builder()
            .timeout(timeout)
            .user_agent("raft-client/1.0")
            .build()?;
            
        // TODO: Format alamat dengan http prefix jika belum ada
        let formatted_servers: Vec<String> = servers
            .iter()
            .map(|s| {
                if s.starts_with("http://") || s.starts_with("https://") {
                    s.clone()
                } else {
                    format!("http://{}", s)
                }
            })
            .collect();
            
        // Gunakan server pertama sebagai leader awal untuk bootstrap
        let current_leader = formatted_servers[0].clone();
        
        Ok(Self {
            current_leader,
            known_servers: formatted_servers,
            http_client,
            verbose,
        })
    }

    /**
     * Mengirim command ke cluster dengan auto-redirect logic
     * Mengikuti leader-follower scheme dari Raft Logic yang sudah diimplementasikan teman
     * @param cmd Command yang akan dikirim (ping/get/set/strln/del/append)
     * return: Result berisi ClientResponse atau error
     */
    pub async fn send_command(&mut self, cmd: ClientCmd) -> Result<ClientResponse> {
        let mut attempts = 0;
        let max_attempts = self.known_servers.len() * 3; // Coba semua node beberapa kali
        
        loop {
            attempts += 1;
            if attempts > max_attempts {
                return Err(anyhow!(
                    "Gagal menghubungi cluster setelah {} percobaan. Cluster mungkin tidak tersedia.", 
                    max_attempts
                ));
            }
            
            // TODO: Log attempt jika verbose mode
            if self.verbose {
                println!("[Percobaan {}] Mengirim {} ke: {}", attempts, cmd.op, self.current_leader);
            }
            
            // Logic sesuai komentar asli:
            // 1. POST to self.current_leader
            match self.try_request(&cmd).await {
                Ok(response) => {
                    // 2. If Success: return
                    // 3. If Redirect: update self.current_leader -> retry
                    if let Some(ref leader_addr) = response.leader_redirect {
                        if self.verbose {
                            println!("[Redirect] Node bukan leader, redirect ke: {}", leader_addr);
                        }
                        // Update current leader dari redirect response (terintegrasi dengan Raft Logic)
                        self.update_leader(leader_addr.clone());
                        continue;
                    }
                    
                    // Response berhasil tanpa redirect
                    if self.verbose {
                        println!("[Sukses] Response dari leader: {}", self.current_leader);
                    }
                    return Ok(response);
                }
                Err(e) => {
                    // 4. If Timeout/Error: pick random other node -> retry
                    if self.verbose {
                        println!("[Error] Gagal menghubungi {}: {}", self.current_leader, e);
                    }
                    self.try_next_server();
                }
            }
        }
    }
    
    /// Mencoba mengirim HTTP request ke current leader
    /// param cmd: Command yang akan dikirim
    /// return: Result berisi ClientResponse atau error
    async fn try_request(&self, cmd: &ClientCmd) -> Result<ClientResponse> {
        // TODO: Tentukan endpoint berdasarkan operasi (sesuai dengan REST API yang dibuat Wafi)
        let endpoint = match cmd.op.as_str() {
            "ping" => "/ping".to_string(),
            "get" => format!("/kv/{}", cmd.key),
            _ => "/execute".to_string(), // Endpoint untuk write operations sesuai dengan server/network/rest.rs
        };
        
        let url = format!("{}{}", self.current_leader, endpoint);
        
        // TODO: Pilih method HTTP berdasarkan operasi
        let response = match cmd.op.as_str() {
            "get" | "ping" => {
                // GET request untuk read operations
                self.http_client
                    .get(&url)
                    .send()
                    .await?
            }
            _ => {
                // POST request untuk write operations (terintegrasi dengan /execute endpoint)
                self.http_client
                    .post(&url)
                    .json(cmd)
                    .send()
                    .await?
            }
        };
        
        // TODO: Parse response dan handle status code
        if response.status().is_success() {
            let client_response: ClientResponse = response.json().await?;
            Ok(client_response)
        } else {
            Err(anyhow!(
                "Server merespons dengan status error: {} - {}", 
                response.status(),
                response.status().canonical_reason().unwrap_or("Unknown")
            ))
        }
    }
    
    /// Update alamat leader saat ini berdasarkan redirect response
    /// param leaderAddr: Alamat leader baru dari redirect
    fn update_leader(&mut self, leader_addr: String) {
        let original_addr = leader_addr.clone(); // Clone untuk logging nanti
        let formatted_addr = if leader_addr.starts_with("http://") {
            leader_addr
        } else {
            format!("http://{}", leader_addr)
        };
        
        self.current_leader = formatted_addr.clone();
        
        // TODO: Tambahkan ke known servers jika server baru (untuk membership change)
        if !self.known_servers.contains(&formatted_addr) {
            self.known_servers.push(formatted_addr);
            if self.verbose {
                println!("[Discovery] Menambahkan server baru: {}", original_addr);
            }
        }
    }
    
    /// Beralih ke server lain secara acak untuk failover
    fn try_next_server(&mut self) {
        if self.known_servers.len() <= 1 {
            return; // Tidak ada server lain untuk dicoba
        }
        
        // TODO: Ambil server selain current leader untuk failover
        let other_servers: Vec<String> = self.known_servers
            .iter()
            .filter(|&s| s != &self.current_leader)
            .cloned()
            .collect();
            
        if !other_servers.is_empty() {
            // Pilih server pertama yang tersedia (simple round robin)
            let next_server = &other_servers[0];
            if self.verbose {
                println!("[Failover] Beralih dari {} ke {}", self.current_leader, next_server);
            }
            self.current_leader = next_server.clone();
        }
    }
    
    /// Mendapatkan alamat leader saat ini
    /// return: String alamat leader yang sedang aktif
    pub fn get_current_leader(&self) -> &str {
        &self.current_leader
    }
    
    /// Mendapatkan daftar semua server yang diketahui
    /// return: Reference ke vector alamat server
    pub fn get_known_servers(&self) -> &Vec<String> {
        &self.known_servers
    }
    
    /// Menambahkan server baru ke daftar known servers (untuk membership change)
    /// param serverAddr: Alamat server baru yang akan ditambahkan
    pub fn add_server(&mut self, server_addr: String) {
        let original_addr = server_addr.clone(); // Clone untuk logging nanti
        let formatted_addr = if server_addr.starts_with("http://") {
            server_addr
        } else {
            format!("http://{}", server_addr)
        };
        
        // TODO: Validasi dan tambahkan server baru
        if !self.known_servers.contains(&formatted_addr) {
            self.known_servers.push(formatted_addr);
            if self.verbose {
                println!("[Config] Menambahkan server: {}", original_addr);
            }
        }
    }
}