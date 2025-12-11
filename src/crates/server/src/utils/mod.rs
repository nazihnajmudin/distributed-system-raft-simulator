pub mod chaos;

pub fn parse_node_id(s: &str) -> u64 {
    // Hapus "node-" atau "node" jika ada, lalu parse angkanya
    let clean = s.replace("node-", "").replace("node", "");
    clean.trim().parse::<u64>().unwrap_or(0)
}