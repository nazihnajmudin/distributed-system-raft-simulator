use std::time::Duration;
use tokio::time::Instant;

/**
 * Trait untuk mengelola Raft Timers
 */
pub trait RaftTimer {
    /// Mereset election timeout dengan nilai random (antara min dan max)
    /// Dipanggil saat menerima heartbeat valid atau memulai election baru
    fn reset_election_timer(&mut self);

    /// Cek apakah election timeout sudah tercapai
    /// @return true jika timeout trigger
    fn election_expired(&self) -> bool;

    /// Mereset heartbeat timer (untuk Leader)
    fn reset_heartbeat_timer(&mut self);

    /// Cek apakah saatnya mengirim heartbeat
    fn heartbeat_expired(&self) -> bool;
}

pub struct TimerImpl {
    election_interval_range: (u64, u64),// ms (min, max)
    heartbeat_interval: u64,            // ms
    next_election_time: Instant,
    next_heartbeat_time: Instant,
}

impl RaftTimer for TimerImpl {
    fn reset_election_timer(&mut self) {
        // Logic: rng.gen_range(...) + Instant::now()
        todo!()
    }

    fn election_expired(&self) -> bool {
        Instant::now() >= self.next_election_time
    }

    fn reset_heartbeat_timer(&mut self) {
        // Logic: interval + Instant::now()
        todo!()
    }

    fn heartbeat_expired(&self) -> bool {
        Instant::now() >= self.next_heartbeat_time
    }
}