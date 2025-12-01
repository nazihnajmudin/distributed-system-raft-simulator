use std::process::Command;
use anyhow::Result;

/**
 * Wrapper untuk command `tc` (Traffic Control)
 */
pub struct NetworkChaos;

impl NetworkChaos {
    /**
     * Mengaplikasikan delay network
     * @param delay_ms Durasi delay dalam milidetik
     */
    pub fn apply_delay(delay_ms: u64) -> Result<()> {
        // Command: tc qdisc add dev eth0 root netem delay {delay_ms}ms (lihat prototype)
        todo!()
    }

    /**
     * Reset semua aturan chaos (kembali normal)
     */
    pub fn reset() -> Result<()> {
        // Command: tc qdisc del dev eth0 root
        todo!()
    }
}