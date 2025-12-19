use bollard::Docker;
use bollard::container::{
    Config as ContainerConfig, CreateContainerOptions, ListContainersOptions, LogsOptions, RemoveContainerOptions, StartContainerOptions, StopContainerOptions
};
use bollard::exec::{CreateExecOptions, StartExecOptions};
use bollard::models::{HostConfig, PortBinding};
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
    /// Docker client untuk berkomunikasi dengan Docker daemon
    client: Docker,
    /// Prefix nama container (default: "raft-node")
    node_prefix: String,
    /// Nama network docker untuk cluster Raft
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
    /**
     * Membuat instance baru DockerOps
     * @param node_prefix Prefix nama untuk container node
     * @param network_name Nama network docker
     */
    pub async fn new(node_prefix: &str, network_name: &str) -> Result<Self> {
        // 1. Koneksi ke Docker daemon lokal
        let client = Docker::connect_with_local_defaults()?;
        client.ping().await?;

        Ok(Self {
            client,
            node_prefix: node_prefix.to_string(),
            network_name: network_name.to_string(),
            image_name: "raft-simulator:latest".to_string(),
        })
    }

    /**
     * Mendapatkan list semua node yang sedang berjalan atau ada di sistem
     */
    pub async fn list_nodes(&self) -> Result<Vec<NodeStatus>> {
        let options = ListContainersOptions::<String> { all: true, ..Default::default() };
        let containers = self.client.list_containers(Some(options)).await?;
        
        let mut nodes = Vec::new();
        let http_client = Client::builder().timeout(Duration::from_millis(150)).build()?;

        for container in containers {
            let name = container.names.as_ref().and_then(|n| n.first()).map(|n| n.trim_start_matches('/')).unwrap_or("");

            if name.starts_with(&self.node_prefix) {
                // 1. Parse node ID dari nama container
                let node_id_str = name.replace(&format!("{}-", self.node_prefix), "");
                let node_id: u64 = node_id_str.parse().unwrap_or(0);
                
                // 2. Fetch status Raft dari HTTP endpoint
                let host_port = 3000 + node_id;
                let url = format!("http://127.0.0.1:{}/status", host_port);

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
                        ("Unreachable".to_string(), 0)
                    }
                };
                
                // 3. Ambil IP address internal dari network settings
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
        
        // 4. Sort nodes berdasarkan ID
        nodes.sort_by_key(|n| n.name.replace(&format!("{}-", self.node_prefix), "").parse::<u64>().unwrap_or(0));
        Ok(nodes)
    }

    /**
     * Membuat dan menjalankan node baru
     * @param node_id ID unik untuk node baru
     * @param peers Daftar ID peer yang sudah ada untuk bootstrapping
     */
    pub async fn spawn_node(&self, node_id: u64, peers: Vec<u64>) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        
        // 1. Susun command arguments untuk container
        let mut cmd = vec![
            "server".to_string(),
            "--node-id".to_string(), node_id.to_string(),
            "--grpc-addr".to_string(), "0.0.0.0:50051".to_string(),
            "--http-addr".to_string(), "0.0.0.0:3000".to_string(),
            "--data-dir".to_string(), "/app/data".to_string(),
            "--manager-addr".to_string(), "http://manager:8080".to_string(),
        ];

        // 2. Tambahkan peer arguments
        for peer_id in peers {
            let peer_addr = format!("{}-{}:50051", self.node_prefix, peer_id);
            let peer_arg = format!("{}={}", peer_id, peer_addr);
            cmd.push("--peer".to_string());
            cmd.push(peer_arg);
        }

        // 3. Setup bind mount untuk data persistence
        let current_dir = env::current_dir()?;
        let data_dir = current_dir.join("data").join(&container_name);
        let bind_mount = format!("{}:/app/data", data_dir.to_string_lossy());

        // 4. Konfigurasi port binding untuk akses HTTP dari host
        let host_port = (3000 + node_id).to_string();
        let mut port_bindings = HashMap::new();
        port_bindings.insert(
            "3000/tcp".to_string(),
            Some(vec![PortBinding {
                host_ip: Some("0.0.0.0".to_string()),
                host_port: Some(host_port.clone()),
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
                extra_hosts: Some(vec!["manager:host-gateway".to_string()]),
                ..Default::default()
            }),
            ..Default::default()
        };

        // 5. Hapus container lama jika ada
        let _ = self.remove_node(node_id).await;

        // 6. Buat container baru
        println!("[Docker] Creating container {}...", container_name);
        let options = CreateContainerOptions {
            name: container_name.clone(),
            ..Default::default()
        };
        self.client.create_container(Some(options), config).await?;

        // 7. Start container
        println!("[Docker] Starting container {}...", container_name);
        self.client.start_container(&container_name, None::<StartContainerOptions<String>>).await?;

        Ok(())
    }

    /// Menghentikan node yang sedang berjalan
    pub async fn stop_node(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        println!("[Docker] Stopping container {}...", container_name);
        
        let options = StopContainerOptions { t: 5 };
        self.client.stop_container(&container_name, Some(options)).await?;
        Ok(())
    }

    /// Menjalankan kembali node yang sudah ada (dalam state stopped)
    pub async fn start_node(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        println!("[Docker] Starting existing container {}...", container_name);
        self.client.start_container(&container_name, None::<StartContainerOptions<String>>).await?;
        Ok(())
    }

    /// Menghapus container node dari sistem
    pub async fn remove_node(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        let options = RemoveContainerOptions {
            force: true,
            ..Default::default()
        };
        
        match self.client.remove_container(&container_name, Some(options)).await {
            Ok(_) => Ok(()),
            Err(bollard::errors::Error::DockerResponseServerError { status_code: 404, .. }) => Ok(()),
            Err(e) => Err(anyhow!(e)),
        }
    }

    /// Menjalankan command di dalam container menggunakan Docker exec
    async fn exec_shell(&self, container_name: &str, command: &str) -> Result<()> {
        let config = CreateExecOptions {
            cmd: Some(vec!["sh", "-c", command]),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            privileged: Some(true),
            user: Some("root"),
            ..Default::default()
        };

        let exec = self.client.create_exec(container_name, config).await?;
        self.client.start_exec(&exec.id, None::<StartExecOptions>).await?;
        Ok(())
    }

    /// Menambahkan latency jaringan ke node untuk simulasi chaos engineering
    pub async fn inject_latency(&self, node_id: u64, ms: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        println!("[Chaos] Set latency delay {}ms untuk Node {} (Target Port 50051)", ms, node_id);

        // Skrip Shell untuk konfigurasi TC (Traffic Control)
        // 1. Hapus aturan lama (reset)
        // 2. Buat PRIO qdisc (antrian prioritas) dengan handle 1:
        //    - Band 0 (1:1): Default/Cepat
        //    - Band 1 (1:2): Lambat
        // 3. Tambahkan aturan Netem (Delay) di Band 1 (1:2)
        // 4. Tambahkan Filter: Semua paket ke port 50051 masuk ke Band 1 (Lambat)
        
        let script = format!(
            "tc qdisc del dev eth0 root || true && \
             tc qdisc add dev eth0 root handle 1: prio && \
             tc qdisc add dev eth0 parent 1:2 handle 20: netem delay {ms}ms && \
             tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dport 50051 0xffff flowid 1:2",
            ms = ms
        );

        // Eksekusi di dalam container
        self.exec_shell(&container_name, &script).await
    }

    // Menambahkan latency jaringan Chaos Komplit (Delay, Jitter, Loss, Dup, Corrupt, Reorder)
    pub async fn inject_extreme_chaos(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        println!("[Chaos] Menerapkan CHAOS pada Node {} (Target Port 50051)", node_id);

        // Komposisi Command Netem:
        // delay 100ms 50ms  -> Delay rata-rata 100ms, variasi (jitter) +-50ms
        // loss 5%           -> Paket hilang 5%
        // duplicate 2% 5%   -> Duplikasi 2%, korelasi dengan paket sebelumnya 5%
        // corrupt 5%        -> Paket rusak 5% (simulasi bad hardware/noise)
        // reorder 8%        -> Urutan paket tertukar 8% (butuh delay untuk bekerja)
        
        let netem_cmd = "netem delay 100ms 50ms reorder 8% corrupt 5% duplicate 2% 5% loss 5%";

        // Script TC:
        // 1. Reset
        // 2. Buat PRIO qdisc (3 jalur)
        // 3. Pasang NETEM di jalur 1:2 (Band 1) dengan parameter di atas
        // 4. Filter port 50051 masuk ke jalur 1:2
        let script = format!(
            "tc qdisc del dev eth0 root || true && \
             tc qdisc add dev eth0 root handle 1: prio && \
             tc qdisc add dev eth0 parent 1:2 handle 20: {} && \
             tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dport 50051 0xffff flowid 1:2",
            netem_cmd
        );

        self.exec_shell(&container_name, &script).await
    }

    /// Menghapus semua aturan chaos engineering dari node
    pub async fn reset_chaos(&self, node_id: u64) -> Result<()> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        println!("[Chaos] Reset latency Node {}", node_id);
        
        let script = "tc qdisc del dev eth0 root || true";
        self.exec_shell(&container_name, script).await
    }

    /// Mendapatkan stream logs real-time dari container
    pub fn stream_logs(&self, node_id: u64) -> impl futures_util::Stream<Item = Result<bollard::container::LogOutput, bollard::errors::Error>> {
        let container_name = format!("{}-{}", self.node_prefix, node_id);
        
        let options = LogsOptions::<String> {
            follow: true,
            stdout: true,
            stderr: true,
            tail: "50".to_string(),
            ..Default::default()
        };
        
        self.client.logs(&container_name, Some(options))
    }
}