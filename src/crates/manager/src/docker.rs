use bollard::Docker;
use bollard::container::{
    Config as ContainerConfig, CreateContainerOptions, ListContainersOptions, LogsOptions, RemoveContainerOptions, StartContainerOptions, StopContainerOptions
};
// [FIX] Import Exec Options
use bollard::exec::{CreateExecOptions, StartExecOptions}; 
// [FIX] Gunakan HostConfig dari models agar public
use bollard::models::{ContainerSummary, HostConfig, PortBinding}; 
use anyhow::{Result, anyhow};
use reqwest::Client;
use std::collections::HashMap;
use std::default::Default;
use std::env;
use std::time::Duration;

/**
 * Wrapper untuk interaksi dengan Docker API
 * Bertindak sebagai Orchestrator untuk Raft Nodes
 */
#[derive(Clone)]
pub struct DockerOps {
    /// Docker client
    client: Docker,
    /// Prefix nama container (default: "raft-node")
    node_prefix: String,
    /// Nama network docker (default: "raft-simulator_cluster-net" atau sesuai setup)
    network_name: String,
    /// Nama image docker yang digunakan untuk node
    image_name: String,
}

/// Status Node untuk Monitoring UI
#[derive(Debug, Clone)]
pub struct NodeStatus {
    pub container_id: String,
    pub name: String,
    pub status: String,
    pub ip_address: Option<String>,
    pub role: String,
    pub term: u64,
}

impl DockerOps {
    pub async fn new(node_prefix: &str, network_name: &str) -> Result<Self> {
        // Connect ke Docker Daemon (Socket lokal)
        let client = Docker::connect_with_local_defaults()?;
        
        // Verifikasi koneksi
        client.ping().await?;

        Ok(Self {
            client,
            node_prefix: node_prefix.to_string(),
            network_name: network_name.to_string(),
            image_name: "raft-simulator:latest".to_string(), // Asumsi image sudah dibuild
        })
    }

    /// Mendapatkan list node yang sedang aktif/exist
    pub async fn list_nodes(&self) -> Result<Vec<NodeStatus>> {
        let options = ListContainersOptions::<String> { all: true, ..Default::default() };
        let containers = self.client.list_containers(Some(options)).await?;
        
        let mut nodes = Vec::new();
        // Timeout sangat pendek agar UI responsif
        let http_client = Client::builder().timeout(Duration::from_millis(150)).build()?; 

        for container in containers {
            let name = container.names.as_ref().and_then(|n| n.first()).map(|n| n.trim_start_matches('/')).unwrap_or("");

            if name.starts_with(&self.node_prefix) {
                // Ambil ID dari nama (contoh: "raft-node-1" -> 1)
                let node_id_str = name.replace(&format!("{}-", self.node_prefix), "");
                let node_id: u64 = node_id_str.parse().unwrap_or(0);
                
                // [FIX] Gunakan Port Host (localhost:3000+ID)
                // Karena Manager berjalan di Host, kita harus tembak port forwarding-nya
                let host_port = 3000 + node_id;
                let url = format!("http://127.0.0.1:{}/status", host_port);

                // Fetch Raft Status via HTTP
                let (role, term) = match http_client.get(&url).send().await {
                    Ok(resp) => {
                        if let Ok(json) = resp.json::<serde_json::Value>().await {
                            (
                                json["role"].as_str().unwrap_or("Unknown").to_string(),
                                json["term"].as_u64().unwrap_or(0)
                            )
                        } else { ("Unknown".to_string(), 0) }
                    },
                    Err(_) => {
                        // Jika gagal connect ke localhost, berarti container mati atau hang
                        ("Unreachable".to_string(), 0)
                    }
                };
                
                // Ambil IP Internal hanya untuk display info saja
                let ip = if let Some(nets) = container.network_settings.as_ref().and_then(|n| n.networks.as_ref()) {
                    nets.get(&self.network_name).and_then(|endpoint| endpoint.ip_address.clone())
                } else { None };

                nodes.push(NodeStatus {
                    container_id: container.id.unwrap_or_default(),
                    name: name.to_string(),
                    status: container.state.unwrap_or("unknown".to_string()),
                    ip_address: ip,
                    role,
                    term,
                });
            }
        }
        
        nodes.sort_by_key(|n| n.name.replace(&format!("{}-", self.node_prefix), "").parse::<u64>().unwrap_or(0));
        Ok(nodes)
    }

    /// Spawn Node Baru (Create + Start)
    /// @param node_id: ID Node (u64)
    /// @param peers: Daftar ID peer yang sudah ada untuk bootstrapping
    pub async fn spawn_node(&self, node_id: u64, peers: Vec<u64>) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        
        // 1. Susun CLI Arguments (Sesuai Task 1.1)
        // CMD: ["server", "--node-id", "X", "--peer", "Y=addr", ...]
        let mut cmd = vec![
            "server".to_string(),
            "--node-id".to_string(), node_id.to_string(),
            "--grpc-addr".to_string(), "0.0.0.0:50051".to_string(),
            "--http-addr".to_string(), "0.0.0.0:3000".to_string(),
            "--data-dir".to_string(), "/app/data".to_string(),
            "--manager-addr".to_string(), "http://manager:8080".to_string(), // Asumsi container manager bernama 'manager'
        ];

        // Tambahkan peers args
        // Format Task 3.1: ID=ADDRESS
        // Address internal docker: raft-node-{id}:50051
        for peer_id in peers {
            let peer_addr = format!("{}-{}:50051", self.node_prefix, peer_id);
            let peer_arg = format!("{}={}", peer_id, peer_addr);
            cmd.push("--peer".to_string());
            cmd.push(peer_arg);
        }

        // 2. Konfigurasi Container
        // [FIX] Gunakan Absolute Path untuk Bind Mount
        let current_dir = env::current_dir()?;
        let data_dir = current_dir.join("data").join(&container_name);
        let bind_mount = format!("{}:/app/data", data_dir.to_string_lossy());


        // [BARU] Tentukan Port Host yang unik
        // Node 1 -> localhost:3001
        // Node 2 -> localhost:3002
        let host_port = (3000 + node_id).to_string();

        // [BARU] Konfigurasi Port Binding
        let mut port_bindings = HashMap::new();
        port_bindings.insert(
            "3000/tcp".to_string(), // Port di dalam container
            Some(vec![PortBinding {
                host_ip: Some("0.0.0.0".to_string()),
                host_port: Some(host_port.clone()), // Port di host laptop
            }]),
        );

        let config = ContainerConfig {
            image: Some(self.image_name.clone()),
            cmd: Some(cmd),
            hostname: Some(container_name.clone()),
            host_config: Some(HostConfig {
                binds: Some(vec![bind_mount]), 
                network_mode: Some(self.network_name.clone()),
                cap_add: Some(vec!["NET_ADMIN".to_string()]), 
                port_bindings: Some(port_bindings),
                
                // [FIX] Tambahkan mapping ini agar container bisa panggil 'manager'
                // "host-gateway" adalah magic string di Docker yang menunjuk ke IP Host
                extra_hosts: Some(vec!["manager:host-gateway".to_string()]),
                
                ..Default::default()
            }),
            ..Default::default()
        };

        // 3. Create Container
        println!("[Docker] Creating container {}...", container_name);
        // Hapus dulu jika sudah ada (cleanup old state)
        let _ = self.remove_node(node_id).await; 

        let options = CreateContainerOptions {
            name: container_name.clone(),
            ..Default::default()
        };

        self.client.create_container(Some(options), config).await?;

        // 4. Start Container
        println!("[Docker] Starting container {}...", container_name);
        self.client.start_container(&container_name, None::<StartContainerOptions<String>>).await?;

        Ok(())
    }

    /// Stop Node
    pub async fn stop_node(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        println!("[Docker] Stopping container {}...", container_name);
        
        let options = StopContainerOptions { t: 5 }; // Timeout 5 detik
        self.client.stop_container(&container_name, Some(options)).await?;
        Ok(())
    }

    /// Start Node (Existing Stopped Node)
    pub async fn start_node(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        println!("[Docker] Starting existing container {}...", container_name);
        self.client.start_container(&container_name, None::<StartContainerOptions<String>>).await?;
        Ok(())
    }

    /// Remove Node (Delete Container)
    pub async fn remove_node(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        let options = RemoveContainerOptions {
            force: true, // Force stop & remove
            ..Default::default()
        };
        
        match self.client.remove_container(&container_name, Some(options)).await {
            Ok(_) => Ok(()),
            Err(bollard::errors::Error::DockerResponseServerError { status_code: 404, .. }) => {
                // Container not found is OK
                Ok(())
            },
            Err(e) => Err(anyhow!(e)),
        }
    }

    // [BARU] Helper untuk menjalankan command di dalam container (Docker Exec)
    async fn exec_cmd(&self, container_name: &str, cmd: Vec<&str>) -> Result<()> {
        let config = CreateExecOptions {
            cmd: Some(cmd),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            ..Default::default()
        };

        let exec = self.client.create_exec(container_name, config).await?;
        self.client.start_exec(&exec.id, None::<StartExecOptions>).await?;
        Ok(())
    }

    // [BARU] Inject Network Latency (Chaos)
    pub async fn inject_latency(&self, node_id: u64, ms: u64) -> Result<()> {
        let container = format!("{}-{}", self.node_prefix, node_id);
        println!("[Chaos] Injecting {}ms latency to {}", ms, container);
        
        // 1. Reset dulu (ignore error jika belum ada rule)
        let _ = self.exec_cmd(&container, vec!["tc", "qdisc", "del", "dev", "eth0", "root"]).await;
        
        // 2. Add Latency Rule
        // Command: tc qdisc add dev eth0 root netem delay {ms}ms
        let ms_str = format!("{}ms", ms);
        self.exec_cmd(&container, vec!["tc", "qdisc", "add", "dev", "eth0", "root", "netem", "delay", &ms_str]).await
    }

    // [BARU] Reset Network Chaos
    pub async fn reset_chaos(&self, node_id: u64) -> Result<()> {
        let container = format!("{}-{}", self.node_prefix, node_id);
        println!("[Chaos] Resetting network rules for {}", container);
        self.exec_cmd(&container, vec!["tc", "qdisc", "del", "dev", "eth0", "root"]).await
    }

    // [BARU] Fungsi Streaming Logs
    // Mengembalikan Stream Log dari Docker (mirip docker logs -f)
    pub fn stream_logs(&self, node_id: u64) -> impl futures_util::Stream<Item = Result<bollard::container::LogOutput, bollard::errors::Error>> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        
        let options = LogsOptions::<String> {
            follow: true,      // Realtime (-f)
            stdout: true,
            stderr: true,
            tail: "50".to_string(), // Ambil 50 baris terakhir saat buka
            ..Default::default()
        };
        
        self.client.logs(&container_name, Some(options))
    }
}