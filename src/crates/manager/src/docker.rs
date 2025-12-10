use bollard::Docker;
use bollard::container::{StartContainerOptions, StopContainerOptions, ListContainersOptions};
use bollard::models::ContainerSummary;
use anyhow::{Result, anyhow};
use std::collections::HashMap;
use std::path::Path;

/**
 * Wrapper untuk interaksi dengan Docker API
 * Mengelola lifecycle containers untuk Raft nodes dan membership change
 */
#[derive(Clone)]
pub struct DockerOps {
    /// Docker client untuk API calls
    client: Docker,
    /// Path ke docker-compose file
    compose_file: String,
    /// Prefix nama container untuk identifikasi nodes
    node_prefix: String,
}

/// Informasi status container node untuk monitoring
#[derive(Debug, Clone)]
pub struct NodeStatus {
    /// ID container dari Docker
    pub container_id: String,
    /// Nama container (e.g., "raft-node-1")
    pub name: String,
    /// Status container (running, stopped, etc.)
    pub status: String,
    /// Port yang di-expose untuk komunikasi
    pub ports: Vec<String>,
    /// Timestamp saat container dibuat
    pub created: i64,
}

impl DockerOps {
    /// Membuat instance baru DockerOps dengan konfigurasi
    /// param composeFile: Path ke docker-compose.yml untuk cluster setup
    /// param nodePrefix: Prefix nama container nodes (e.g., "raft-node")
    /// return: Result berisi instance DockerOps atau error
    pub async fn new(compose_file: &str, node_prefix: &str) -> Result<Self> {
        // TODO: Connect to local docker socket
        let client = Docker::connect_with_local_defaults()?;
        
        // TODO: Validasi docker-compose file exists
        if !Path::new(compose_file).exists() {
            return Err(anyhow!("Docker compose file tidak ditemukan: {}", compose_file));
        }
        
        // TODO: Test connection dengan docker daemon
        client.ping().await?;
        
        Ok(Self {
            client,
            compose_file: compose_file.to_string(),
            node_prefix: node_prefix.to_string(),
        })
    }

    /**
     * Menyalakan container node tertentu (untuk membership change: add node)
     * @param nodeId Nama service/container (e.g., "node-5")
     * return: Result success atau error
     */
    pub async fn start_node(&self, node_id: &str) -> Result<()> {
        let container_name = self.build_container_name(node_id);
        
        // TODO: Cari container berdasarkan nama
        let container_id = self.find_container_id(&container_name).await?
            .ok_or_else(|| anyhow!("Container tidak ditemukan: {}", container_name))?;
            
        // TODO: Start container menggunakan Docker API
        let options: Option<StartContainerOptions<String>> = None;
        
        match self.client.start_container(&container_id, options).await {
            Ok(_) => {
                println!("Node {} berhasil dinyalakan", node_id);
                Ok(())
            }
            Err(e) => {
                Err(anyhow!("Gagal menyalakan node {}: {}", node_id, e))
            }
        }
    }

    /**
     * Mematikan container (Simulasi Crash atau membership change: remove node)
     * @param nodeId Nama service/container
     * return: Result success atau error
     */
    pub async fn stop_node(&self, node_id: &str) -> Result<()> {
        let container_name = self.build_container_name(node_id);
        
        // TODO: Cari container berdasarkan nama
        let container_id = self.find_container_id(&container_name).await?
            .ok_or_else(|| anyhow!("Container tidak ditemukan: {}", container_name))?;
            
        // TODO: Stop container dengan grace period
        let options = Some(StopContainerOptions { t: 10 }); // 10 detik grace period
        
        match self.client.stop_container(&container_id, options).await {
            Ok(_) => {
                println!("Node {} berhasil dimatikan", node_id);
                Ok(())
            }
            Err(e) => {
                Err(anyhow!("Gagal mematikan node {}: {}", node_id, e))
            }
        }
    }
    
    /// Restart container node (untuk recovery atau troubleshooting)
    /// param nodeId: Nama service/container
    /// return: Result success atau error
    pub async fn restart_node(&self, node_id: &str) -> Result<()> {
        println!("Merestart node {}", node_id);
        
        // TODO: Stop terlebih dahulu
        if let Err(e) = self.stop_node(node_id).await {
            // Jika gagal stop, mungkin container sudah mati
            println!("Gagal stop node {} (mungkin sudah mati): {}", node_id, e);
        }
        
        // TODO: Tunggu sebentar untuk cleanup
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
        
        // TODO: Start kembali
        self.start_node(node_id).await
    }
    
    /// Mendapatkan daftar semua node dan status mereka untuk monitoring
    /// return: Vector berisi informasi status semua nodes
    pub async fn list_nodes(&self) -> Result<Vec<NodeStatus>> {
        let mut filters = HashMap::new();
        // TODO: Filter hanya container dengan nama yang mengandung nodePrefix
        filters.insert("name".to_string(), vec![self.node_prefix.clone()]);
        
        let options = Some(ListContainersOptions::<String> {
            all: true, // Termasuk container yang stopped
            filters,
            ..Default::default()
        });
        
        let containers = self.client.list_containers(options).await?;
        
        let mut nodes = Vec::new();
        
        // TODO: Parse container information menjadi NodeStatus
        for container in containers {
            if let Some(names) = &container.names {
                for name in names {
                    // Skip jika nama tidak mengandung prefix yang benar
                    if !name.contains(&self.node_prefix) {
                        continue;
                    }
                    
                    let ports = self.extract_ports(&container);
                    let status = container.status.clone().unwrap_or("unknown".to_string());
                    
                    nodes.push(NodeStatus {
                        container_id: container.id.clone().unwrap_or_default(),
                        name: name.trim_start_matches('/').to_string(), // Remove leading slash
                        status,
                        ports,
                        created: container.created.unwrap_or(0),
                    });
                    
                    break; // Hanya ambil nama pertama
                }
            }
        }
        
        // TODO: Sort berdasarkan nama untuk konsistensi UI
        nodes.sort_by(|a, b| a.name.cmp(&b.name));
        
        Ok(nodes)
    }
    
    /// Menjalankan semua nodes dalam cluster (startup cluster)
    /// return: Result success atau error
    pub async fn start_all_nodes(&self) -> Result<()> {
        println!("Menjalankan semua nodes...");
        
        let nodes = self.list_nodes().await?;
        let mut errors = Vec::new();
        
        // TODO: Start semua container yang tidak running
        for node in nodes {
            if node.status.contains("Exited") || !node.status.contains("Up") {
                let node_id = self.extract_node_id(&node.name);
                if let Err(e) = self.start_node(&node_id).await {
                    errors.push(format!("Node {}: {}", node_id, e));
                }
            }
        }
        
        if !errors.is_empty() {
            return Err(anyhow!("Beberapa node gagal dijalankan: {}", errors.join(", ")));
        }
        
        println!("Semua nodes berhasil dijalankan");
        Ok(())
    }
    
    /// Menghentikan semua nodes dalam cluster (shutdown cluster)
    /// return: Result success atau error
    pub async fn stop_all_nodes(&self) -> Result<()> {
        println!("Menghentikan semua nodes...");
        
        let nodes = self.list_nodes().await?;
        let mut errors = Vec::new();
        
        // TODO: Stop semua container yang sedang running
        for node in nodes {
            if node.status.contains("Up") {
                let node_id = self.extract_node_id(&node.name);
                if let Err(e) = self.stop_node(&node_id).await {
                    errors.push(format!("Node {}: {}", node_id, e));
                }
            }
        }
        
        if !errors.is_empty() {
            return Err(anyhow!("Beberapa node gagal dihentikan: {}", errors.join(", ")));
        }
        
        println!("Semua nodes berhasil dihentikan");
        Ok(())
    }
    
    /// Membuat nama container lengkap dari node ID
    /// param nodeId: ID node (e.g., "1", "node-1")
    /// return: Nama container lengkap
    fn build_container_name(&self, node_id: &str) -> String {
        if node_id.starts_with(&self.node_prefix) {
            node_id.to_string()
        } else {
            format!("{}-{}", self.node_prefix, node_id)
        }
    }
    
    /// Mencari container ID berdasarkan nama container
    /// param name: Nama container
    /// return: Option berisi container ID
    async fn find_container_id(&self, name: &str) -> Result<Option<String>> {
        let options = Some(ListContainersOptions::<String> {
            all: true,
            ..Default::default()
        });
        
        let containers = self.client.list_containers(options).await?;
        
        // TODO: Cari container dengan nama yang cocok
        for container in containers {
            if let Some(names) = container.names {
                for container_name in names {
                    if container_name.trim_start_matches('/') == name {
                        return Ok(container.id);
                    }
                }
            }
        }
        
        Ok(None)
    }
    
    /// Extract ports dari container summary untuk monitoring
    /// param container: ContainerSummary dari Docker API
    /// return: Vector string berisi port mappings
    fn extract_ports(&self, container: &ContainerSummary) -> Vec<String> {
        let mut ports = Vec::new();
        
        if let Some(container_ports) = &container.ports {
            for port in container_ports {
                if let Some(public_port) = port.public_port {
                    ports.push(format!("{}:{}", public_port, port.private_port));
                } else {
                    ports.push(port.private_port.to_string());
                }
            }
        }
        
        ports
    }
    
    /// Extract node ID dari nama container lengkap
    /// param containerName: Nama container lengkap
    /// return: Node ID untuk operasi
    fn extract_node_id(&self, container_name: &str) -> String {
        container_name
            .trim_start_matches(&format!("{}-", self.node_prefix))
            .to_string()
    }
}