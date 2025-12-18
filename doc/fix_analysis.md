Berikut adalah analisis validasi terhadap ide perubahan desain Anda, dilanjutkan dengan daftar perbaikan yang disusun berdasarkan prioritas kategori yang Anda minta.

### I. Validasi Desain Baru: "Standalone Node & Manager Orchestrator"

**Status:** **Sangat Mungkin (Feasible) dan Sangat Direkomendasikan.**

Ide Anda untuk membuat node menerima konfigurasi via argumen (CLI Args) dan Manager bertindak sebagai penyimpan konfigurasi pusat (Source of Truth) adalah praktik standar dalam sistem terdistribusi yang matang (mirip pola Kubernetes Operator atau FoundationDB simulation).

**Mengapa ini lebih baik?**
1.  **Decoupling:** Node tidak lagi terikat keras dengan environment variable Docker. Anda bisa menjalankan `./target/release/server --id 1 --port 5000` di laptop tanpa Docker untuk debugging cepat.
2.  **Dynamic Topology:** Manager tidak perlu hardcode `docker-compose.yml`. Manager bisa menyimpan file JSON/TOML berisi topologi, lalu memanggil Docker API untuk menyalakan container dengan argumen yang spesifik (`CMD ["server", "--id", "2", ...]`).
3.  **Chaos Control:** Chaos menjadi terpusat. Manager dapat memilih node target dan menyuntikkan gangguan, alih-alih node merusak dirinya sendiri saat startup.

**Mekanisme Chaos (Refinement):**
Untuk chaos network, alih-alih Manager mengutak-atik jaringan host (yang rumit mapping-nya), Manager sebaiknya melakukan `docker exec` ke container target untuk menjalankan perintah `tc` (Traffic Control). Ini membutuhkan container tetap berjalan dengan capability `NET_ADMIN`, tapi kendalinya ada di Manager.

---

### II. Daftar Perbaikan Prioritas (Action Items)

Berikut adalah daftar perbaikan yang harus dilakukan, diurutkan dari desain arsitektur, persistensi, jaringan, hingga logika algoritma.

#### 1. Kesalahan Desain & Arsitektur (Termasuk Redesign)

* **[URGENT] Implementasi CLI Arguments (Pengganti Env Var):**
    * Gunakan crate `clap` di `main.rs`.
    * Ubah input config agar menerima flag: `--node-id`, `--grpc-addr`, `--http-addr`, `--peer-addr` (bisa multiple), dan `--data-dir`.
    * Konfigurasi Env Var dijadikan *fallback* atau dihapus sepenuhnya agar eksplisit.
* **[URGENT] Refactor `RaftNode.peers` menjadi Mutable:**
    * Ubah definisi struct: `peers: HashMap<u64, RaftClient>` menjadi `peers: RwLock<HashMap<u64, RaftClient>>` (gunakan `tokio::sync::RwLock` atau `DashMap`).
    * Ini krusial agar fitur **Add Node / Join Cluster** bisa berjalan tanpa restart node. Saat ini `peers` immutable, sehingga node baru tidak pernah bisa dikontak oleh node lama.
* **[REDESIGN] Manager sebagai Orchestrator:**
    * Manager harus menyimpan `ClusterConfig` (bisa struct di memori atau file config) yang memetakan `NodeID -> (IP, Port, State)`.
    * Manager `docker.rs` perlu diubah untuk menggunakan `create_container` dengan `Cmd` yang dinamis sesuai config di atas, bukan hanya mengandalkan service static di docker-compose.
* **[REDESIGN] Sentralisasi Chaos di Manager:**
    * Hapus pemanggilan `NetworkChaos::apply_chaos` di `main.rs` server. Node harus boot dalam keadaan bersih.
    * Pindahkan logika eksekusi `tc` ke Manager. Manager akan memanggil Docker API (Exec) untuk menjalankan perintah `tc qdisc ...` di dalam container target sesuai jadwal chaos.

#### 2. Kesalahan Persistensi Data (Integritas Data)

* **[CRITICAL] Namespace Isolation di Sled (Mencegah Key Collision):**
    * Jangan gunakan default tree untuk semua data. Gunakan `db.open_tree("logs")?`, `db.open_tree("state")?`, dan `db.open_tree("kv")?`.
    * Ini mencegah bug fatal di mana fungsi `last_log_index()` mengembalikan key metadata/KV alih-alih log index sebenarnya karena pengurutan byte.
* **[CRITICAL] Implementasi Log Truncation (Safety):**
    * Di `handle_append_entries`, saat terjadi konflik (`existing_term != entry.term`), Anda wajib menghapus semua log mulai dari index konflik ke depan.
    * Karena Sled tidak punya `delete_range`, lakukan iterasi: `tree.scan(conflict_index..).keys()` lalu hapus satu per satu sebelum melakukan append baru. **Tanpa ini, log lama yang corrupt akan muncul kembali saat restart.**
* **[MAJOR] Atomic Hard State Persistence:**
    * Pastikan `current_term` dan `voted_for` disimpan ke disk (`flush`) **SEBELUM** node mengirimkan `VoteResponse` atau pesan RPC apapun. Jika node crash setelah reply tapi sebelum save, ia bisa vote dua kali di term yang sama (melanggar Raft Safety).

#### 3. Kesalahan Jaringan dan Komunikasi

* **[MAJOR] Penghapusan "Guess ID from Address":**
    * Hapus fungsi `guess_id_from_addr`. Ini sangat rapuh.
    * Gunakan handshake gRPC atau sertakan `node_id` di setiap header RPC request agar penerima tahu pasti siapa pengirimnya tanpa menebak dari string IP.
* **[MEDIUM] Client Backoff Strategy:**
    * Di `client/http.rs`, tambahkan `tokio::time::sleep` di dalam loop retry.
    * Tanpa backoff, jika cluster down, client akan melakukan *spamming request* (DDOS diri sendiri) yang memperburuk kondisi recovery cluster.
* **[MEDIUM] Manager Monitoring Reconnect:**
    * Pastikan `MonitorClient` memiliki logika reconnect yang robust dengan exponential backoff. Jika Manager restart, semua Node tidak boleh panic atau hang, melainkan mencoba connect ulang secara silent.

#### 4. Kesalahan Logika Raft (Algoritma)

* **[CRITICAL] Linearizable Read (ReadIndex):**
    * Ubah endpoint `GET /kv/:key`. Jangan langsung baca Storage.
    * Implementasi minimal: Cek `state.is_leader()`. Jika Leader, kirim Heartbeat kosong ke quorum untuk memastikan dia *masih* Leader (tidak terpartisi), baru baca data.
    * Tanpa ini, client bisa membaca data basi (stale read) dari mantan Leader yang terisolasi.
* **[MAJOR] Fix Race Condition pada Commit Index:**
    * Di `on_append_entries_response`, Anda melakukan drop lock state sebelum notifikasi client, yang aman, tapi hati-hati saat update `commit_index`. Pastikan perhitungan `median` (quorum) menggunakan data `match_index` yang konsisten.
* **[FEATURE] Snapshotting Foundation:**
    * Log Raft di Sled akan tumbuh tak terbatas (`append_log`). Anda perlu mekanisme untuk menghapus log lama yang sudah di-apply (`compact_log`).
    * Tambahkan RPC `InstallSnapshot` (meski implementasinya dummy dulu) agar Leader bisa mengirim state penuh ke Follower yang tertinggal terlalu jauh (di mana log-nya sudah dihapus oleh Leader).

### Rekomendasi Langkah Selanjutnya

Saya sarankan Anda memulai dari **Poin 1 (Desain & Arsitektur)** terlebih dahulu, terutama implementasi `clap` dan refactor `peers`. Setelah Node bisa berjalan mandiri dengan parameter yang benar, barulah perbaiki **Poin 2 (Persistensi)** karena itu menyangkut core logic penyimpanan data.