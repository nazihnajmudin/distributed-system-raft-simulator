use std::{fmt::Debug, time::Duration};
use rand::Rng;
use tokio::time::Instant;

/**
 * Trait untuk mengelola timer dalam algoritma Raft
 * Mengatur election timeout dan heartbeat interval
 */
pub trait RaftTimer: Send + Sync + Debug {
    /// Mereset election timeout dengan nilai random (antara min dan max)
    /// Dipanggil saat menerima heartbeat valid atau memulai election baru
    fn reset_election_timer(&mut self);

    /// Mengecek apakah election timeout sudah tercapai
    /// @return true jika timeout trigger
    fn election_expired(&self) -> bool;

    /// Mereset heartbeat timer (hanya untuk Leader)
    fn reset_heartbeat_timer(&mut self);

    /// Mengecek apakah saatnya mengirim heartbeat
    fn heartbeat_expired(&self) -> bool;
}

/**
 * Implementasi konkret RaftTimer
 * Menggunakan interval random untuk election timeout guna menghindari split vote
 */
#[derive(Debug)]
pub struct TimerImpl {
    election_interval_range: (u64, u64), // Rentang election timeout dalam ms (min, max)
    heartbeat_interval: u64,             // Interval heartbeat dalam ms
    next_election_time: Instant,         // Waktu election timeout berikutnya
    next_heartbeat_time: Instant,        // Waktu heartbeat berikutnya
}

impl TimerImpl {
    /**
     * Membuat instance TimerImpl baru
     * @param min_election Election timeout minimum dalam ms
     * @param max_election Election timeout maksimum dalam ms
     * @param heartbeat Heartbeat interval dalam ms
     */
    pub fn new(min_election: u64, max_election: u64, heartbeat: u64) -> Self {
        let mut timer = Self {
            election_interval_range: (min_election, max_election),
            heartbeat_interval: heartbeat,
            // Inisialisasi awal dengan waktu sekarang agar tidak langsung trigger
            next_election_time: Instant::now() + Duration::from_millis(max_election),
            next_heartbeat_time: Instant::now() + Duration::from_millis(heartbeat),
        };
        
        // Reset timer election dengan nilai random pertama
        timer.reset_election_timer();
        return timer;
    }
}

impl RaftTimer for TimerImpl {
    fn reset_election_timer(&mut self) {
        let (min, max) = self.election_interval_range;
        let random_ms = rand::thread_rng().gen_range(min..=max);
        self.next_election_time = Instant::now() + Duration::from_millis(random_ms);
        // Uncomment untuk debug timer
        // println!("Timer reset: {}ms", random_ms);
    }

    fn election_expired(&self) -> bool {
        return Instant::now() >= self.next_election_time;
    }

    fn reset_heartbeat_timer(&mut self) {
        self.next_heartbeat_time = Instant::now() + Duration::from_millis(self.heartbeat_interval);
    }

    fn heartbeat_expired(&self) -> bool {
        return Instant::now() >= self.next_heartbeat_time;
    }
}