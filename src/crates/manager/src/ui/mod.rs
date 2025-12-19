pub mod app;
pub mod widgets;

pub use app::App;

/**
 * Konfigurasi untuk User Interface
 * Mengatur perilaku visual dan performa tampilan
 */
#[derive(Clone)]
pub struct UIConfig {
    /// Interval refresh UI dalam milidetik
    pub refresh_rate_ms: u64,
    /// Jumlah maksimum events yang ditampilkan di log
    pub max_events_display: usize,
    /// Menggunakan warna dalam tampilan UI
    pub use_color: bool,
}

impl Default for UIConfig {
    fn default() -> Self {
        Self {
            refresh_rate_ms: 100,
            max_events_display: 50,
            use_color: true,
        }
    }
}