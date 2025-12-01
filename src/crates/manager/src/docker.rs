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
    composeFile: String,
    /// Prefix nama container untuk identifikasi nodes
    nodePrefix: String,
}

/// Informasi status container node untuk monitoring
#[derive(Debug, Clone)]
pub struct NodeStatus {
    /// ID container dari Docker
    pub containerId: String,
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
    pub async fn new(composeFile: &str, nodePrefix: &str) -> Result<Self> {
        // TODO: Connect to local docker socket
        let client = Docker::connect_with_local_defaults()?;
        
        // TODO: Validasi docker-compose file exists
        if !Path::new(composeFile).exists() {
            return Err(anyhow!("Docker compose file tidak ditemukan: {}", composeFile));
        }
        
        // TODO: Test connection dengan docker daemon
        client.ping().await?;
        
        Ok(Self {
            client,
            composeFile: composeFile.to_string(),
            nodePrefix: nodePrefix.to_string(),
        })
    }

    /**
     * Menyalakan container node tertentu (untuk membership change: add node)
     * @param nodeId Nama service/container (e.g., "node-5")
     * return: Result success atau error
     */
    pub async fn startNode(&self, nodeId: &str) -> Result<()> {
        let containerName = self.buildContainerName(nodeId);
        
        // TODO: Cari container berdasarkan nama
        let containerId = self.findContainerId(&containerName).await?
            .ok_or_else(|| anyhow!("Container tidak ditemukan: {}", containerName))?;
            
        // TODO: Start container menggunakan Docker API
        let options: Option<StartContainerOptions<String>> = None;
        
        match self.client.start_container(&containerId, options).await {
            Ok(_) => {
                println!("Node {} berhasil dinyalakan", nodeId);
                Ok(())
            }
            Err(e) => {
                Err(anyhow!("Gagal menyalakan node {}: {}", nodeId, e))
            }
        }
    }

    /**
     * Mematikan container (Simulasi Crash atau membership change: remove node)
     * @param nodeId Nama service/container
     * return: Result success atau error
     */
    pub async fn stopNode(&self, nodeId: &str) -> Result<()> {
        let containerName = self.buildContainerName(nodeId);
        
        // TODO: Cari container berdasarkan nama
        let containerId = self.findContainerId(&containerName).await?
            .ok_or_else(|| anyhow!("Container tidak ditemukan: {}", containerName))?;
            
        // TODO: Stop container dengan grace period
        let options = Some(StopContainerOptions { t: 10 }); // 10 detik grace period
        
        match self.client.stop_container(&containerId, options).await {
            Ok(_) => {
                println!("Node {} berhasil dimatikan", nodeId);
                Ok(())
            }
            Err(e) => {
                Err(anyhow!("Gagal mematikan node {}: {}", nodeId, e))
            }
        }
    }
    
    /// Restart container node (untuk recovery atau troubleshooting)
    /// param nodeId: Nama service/container
    /// return: Result success atau error
    pub async fn restartNode(&self, nodeId: &str) -> Result<()> {
        println!("Merestart node {}", nodeId);
        
        // TODO: Stop terlebih dahulu
        if let Err(e) = self.stopNode(nodeId).await {
            // Jika gagal stop, mungkin container sudah mati
            println!("Gagal stop node {} (mungkin sudah mati): {}", nodeId, e);
        }
        
        // TODO: Tunggu sebentar untuk cleanup
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
        
        // TODO: Start kembali
        self.startNode(nodeId).await
    }
    
    /// Mendapatkan daftar semua node dan status mereka untuk monitoring
    /// return: Vector berisi informasi status semua nodes
    pub async fn listNodes(&self) -> Result<Vec<NodeStatus>> {
        let mut filters = HashMap::new();
        // TODO: Filter hanya container dengan nama yang mengandung nodePrefix
        filters.insert("name".to_string(), vec![self.nodePrefix.clone()]);
        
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
                    if !name.contains(&self.nodePrefix) {
                        continue;
                    }
                    
                    let ports = self.extractPorts(&container);
                    let status = container.status.clone().unwrap_or("unknown".to_string());
                    
                    nodes.push(NodeStatus {
                        containerId: container.id.clone().unwrap_or_default(),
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
    pub async fn startAllNodes(&self) -> Result<()> {
        println!("Menjalankan semua nodes...");
        
        let nodes = self.listNodes().await?;
        let mut errors = Vec::new();
        
        // TODO: Start semua container yang tidak running
        for node in nodes {
            if node.status.contains("Exited") || !node.status.contains("Up") {
                let nodeId = self.extractNodeId(&node.name);
                if let Err(e) = self.startNode(&nodeId).await {
                    errors.push(format!("Node {}: {}", nodeId, e));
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
    pub async fn stopAllNodes(&self) -> Result<()> {
        println!("Menghentikan semua nodes...");
        
        let nodes = self.listNodes().await?;
        let mut errors = Vec::new();
        
        // TODO: Stop semua container yang sedang running
        for node in nodes {
            if node.status.contains("Up") {
                let nodeId = self.extractNodeId(&node.name);
                if let Err(e) = self.stopNode(&nodeId).await {
                    errors.push(format!("Node {}: {}", nodeId, e));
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
    fn buildContainerName(&self, nodeId: &str) -> String {
        if nodeId.starts_with(&self.nodePrefix) {
            nodeId.to_string()
        } else {
            format!("{}-{}", self.nodePrefix, nodeId)
        }
    }
    
    /// Mencari container ID berdasarkan nama container
    /// param name: Nama container
    /// return: Option berisi container ID
    async fn findContainerId(&self, name: &str) -> Result<Option<String>> {
        let options = Some(ListContainersOptions::<String> {
            all: true,
            ..Default::default()
        });
        
        let containers = self.client.list_containers(options).await?;
        
        // TODO: Cari container dengan nama yang cocok
        for container in containers {
            if let Some(names) = container.names {
                for containerName in names {
                    if containerName.trim_start_matches('/') == name {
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
    fn extractPorts(&self, container: &ContainerSummary) -> Vec<String> {
        let mut ports = Vec::new();
        
        if let Some(containerPorts) = &container.ports {
            for port in containerPorts {
                if let Some(publicPort) = port.public_port {
                    ports.push(format!("{}:{}", publicPort, port.private_port));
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
    fn extractNodeId(&self, containerName: &str) -> String {
        containerName
            .trim_start_matches(&format!("{}-", self.nodePrefix))
            .to_string()
    }
}