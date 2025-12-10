use std::process::Command;
use anyhow::Result;

/**
 * Wrapper untuk command `tc` (Traffic Control)
 * Mengaplikasikan network chaos ke semua protokol kecuali port manager monitoring
 */
pub struct NetworkChaos;

#[derive(Debug, Clone)]
pub struct ChaosConfig {
    pub delay_ms: u64,
    pub delay_jitter_ms: u64,
    pub reorder_percent: u8,
    pub corrupt_percent: u8,
    pub duplicate_percent: u8,
    pub duplicate_correlation_percent: u8,
    pub loss_percent: u8,
}

impl Default for ChaosConfig {
    fn default() -> Self {
        Self {
            delay_ms: 100,
            delay_jitter_ms: 50,
            reorder_percent: 8,
            corrupt_percent: 5,
            duplicate_percent: 2,
            duplicate_correlation_percent: 5,
            loss_percent: 5,
        }
    }
}

impl NetworkChaos {
    /**
     * Mengaplikasikan delay network dengan berbagai impairment
     * @param config ChaosConfig dengan berbagai parameter network impairment
     * @return Result success atau error
     */
    pub fn apply_chaos(config: ChaosConfig) -> Result<()> {
        let network_interface = Self::get_default_interface()?;
        
        let netem_args = format!(
            "delay {}ms {}ms reorder {}% corrupt {}% duplicate {}% {}% loss {}%",
            config.delay_ms,
            config.delay_jitter_ms,
            config.reorder_percent,
            config.corrupt_percent,
            config.duplicate_percent,
            config.duplicate_correlation_percent,
            config.loss_percent
        );
        
        // Add qdisc dengan netem discipline
        let output = Command::new("tc")
            .args(&["qdisc", "add", "dev", &network_interface, "root", "netem"])
            .args(netem_args.split_whitespace())
            .output()?;
        
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to apply network chaos: {}", stderr);
        }
        
        println!(
            "Network chaos applied to {} with config: {:?}",
            network_interface, config
        );
        Ok(())
    }

    /**
     * Mengaplikasikan delay network dengan parameter default
     * @param delay_ms Durasi delay dalam milidetik
     * @return Result success atau error
     */
    pub fn apply_delay(delay_ms: u64) -> Result<()> {
        let network_interface = Self::get_default_interface()?;
        
        let output = Command::new("tc")
            .args(&["qdisc", "add", "dev", &network_interface, "root", "netem", "delay"])
            .arg(format!("{}ms", delay_ms))
            .output()?;
        
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("Failed to apply network delay: {}", stderr);
        }
        
        println!("Network delay {}ms applied to {}", delay_ms, network_interface);
        Ok(())
    }

    /**
     * Reset semua aturan chaos (kembali normal)
     * @return Result success atau error
     */
    pub fn reset() -> Result<()> {
        let network_interface = Self::get_default_interface()?;
        
        let output = Command::new("tc")
            .args(&["qdisc", "del", "dev", &network_interface, "root"])
            .output()?;
        
        if !output.status.success() {
            // Ignore error if qdisc doesn't exist
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !stderr.contains("No such file") {
                anyhow::bail!("Failed to reset network chaos: {}", stderr);
            }
        }
        
        println!("Network chaos reset on {}", network_interface);
        Ok(())
    }
    
    /**
     * Mendapatkan default network interface (biasanya eth0 atau en0)
     * @return Nama interface atau error jika tidak ditemukan
     */
    fn get_default_interface() -> Result<String> {
        // Try common interface names
        let interfaces = vec!["eth0", "eth1", "en0", "en1", "lo"];
        
        for iface in interfaces {
            let output = Command::new("ip")
                .args(&["link", "show", iface])
                .output();
            
            if let Ok(out) = output {
                if out.status.success() {
                    return Ok(iface.to_string());
                }
            }
        }
        
        anyhow::bail!("Could not determine default network interface")
    }
}