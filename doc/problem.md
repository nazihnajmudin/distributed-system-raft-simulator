Berikut adalah analisis kritis terhadap seluruh kode yang Anda kirimkan. Analisis ini dibagi berdasarkan kategori keparahan dan area dampaknya (Algoritma, Concurrency, Logic, dan Interaksi).

### 1\. KESALAHAN KRITIS (Critical Flaws) - Menyebabkan Raft Gagal / Data Corrupt

**A. Log Truncation yang Tidak Aman (Storage/Replication)**

  * **Lokasi:** `crates/server/src/consensus/replication.rs` (fungsi `handle_append_entries`) dan `crates/server/src/storage/sled_store.rs`.
  * **Masalah:** Pada `handle_append_entries`, ketika terjadi konflik log (`existing_term != entry.term`), kode hanya melakukan overwrite (`append_log`). Komentar Anda menyebutkan: *"Sled tidak punya 'delete range', jadi kita overwrite saja nanti."*
  * **Dampak Fatal:** Raft mewajibkan penghapusan log **setelah** titik konflik. Jika Node memiliki log index [1, 2, 3, 4, 5] dan Leader baru menimpa index 3, log index 4 dan 5 yang lama (dari term berbeda) **masih ada di database Sled**.
      * Saat Node restart atau melakukan pembacaan log, ia akan melihat log [1, 2, 3(baru), 4(lama), 5(lama)]. Ini melanggar konsistensi log Raft dan akan menyebabkan State Machine divergensi antar node (data corrupt).

**B. Storage Key Namespace Collision (Storage)**

  * **Lokasi:** `crates/server/src/storage/sled_store.rs` (fungsi `last_log_index`)
  * **Masalah:** Anda menggunakan satu instance DB Sled untuk menyimpan:
    1.  `hard_state` (Key berupa string bytes "hard\_state")
    2.  KV Data (Key dimulai dengan "kv:")
    3.  Log Entry (Key berupa `u64` Big Endian bytes)
  * **Logic Failure:** Fungsi `last_log_index` menggunakan `self.db.last()`. Sled mengurutkan key secara leksikografis byte.
      * Jika ada key "kv:user", byte awalnya (ASCII 'k' = 0x6B) mungkin lebih besar daripada byte awal log index (misal index 1 = `0x00...01`).
      * `self.db.last()` sangat mungkin mengembalikan data KV atau `hard_state`, bukan log terakhir. Pengecekan `key.len() == 8` tidak menjamin keamanan karena key KV bisa saja kebetulan panjangnya 8 byte.
  * **Dampak:** Node akan mengira `last_log_index` salah, menyebabkan perhitungan `commit_index` kacau dan rejection pada `RequestVote` yang valid.

**C. Immutability pada Peer Connection (Membership)**

  * **Lokasi:** `crates/server/src/consensus/membership.rs` & `crates/server/src/core/node.rs`
  * **Masalah:** Di `RaftNode`, field `peers` didefinisikan sebagai `HashMap<u64, RaftClient>` tanpa pembungkus Mutex/RwLock (hanya `Arc<RaftNode>`).
  * **Analisis Kode:** Pada `handle_join_request`, Anda menulis: *"TODO IMPORTANT: Refactor RaftNode.peers agar dibungkus DashMap atau Mutex"*.
      * Kode saat ini hanya mengupdate `state.peers` (set ID), tapi **tidak pernah membuat koneksi gRPC client** ke node baru karena `self.peers` bersifat immutable setelah inisialisasi `new()`.
  * **Dampak:** Dynamic Membership (Add Node) **tidak berfungsi**. Leader tahu node baru ada (di logic consensus), tapi saat `send_append_entries`, ia tidak punya client gRPC untuk mengirim pesan ke node baru tersebut. Node baru tidak akan pernah menerima log.

-----

### 2\. KESALAHAN LOGIC & ALGORITMA RAFT (Major)

**A. Persistence Order Violation (Safety)**

  * **Lokasi:** `crates/server/src/consensus/election.rs` (fungsi `start_election`)
  * **Masalah:**
    ```rust
    state.voted_for = Some(self.id); // 1. Update Memory
    // ...
    self.storage.set_voted_for(Some(self.id))?; // 2. Persist Disk
    ```
  * **Analisis:** Meskipun selisih waktunya mikrodetik, jika Node crash tepat di antara langkah 1 dan 2, saat restart node bisa memberikan vote lagi ke orang lain di term yang sama (karena di disk belum tersimpan).
  * **Perbaikan:** Selalu persist ke disk **sebelum** menganggap state valid di memori atau merespons RPC.

**B. Potensi Deadlock pada `handle_timer_tick`**

  * **Lokasi:** `crates/server/src/core/node.rs`
  * **Masalah:** Anda melakukan lock `state` dan `timer`, lalu melakukan `drop(state)` dan `drop(timer)` sebelum `tokio::spawn`.
      * Meskipun ini menghindari deadlock langsung, logic `election_expired` dan `heartbeat_expired` ada di dalam `timer.lock()`. Namun, implementasi `TimerImpl` di `timer.rs` menggunakan `Instant::now()`.
      * Jika thread `run` loop terlalu sibuk memproses `rx.recv()` (event channel penuh), timer tick mungkin terlambat diproses. Ini bukan deadlock mutex, tapi *starvation*.

**C. Race Condition pada Commit Index**

  * **Lokasi:** `crates/server/src/consensus/replication.rs` (`on_append_entries_response`)
  * **Masalah:** Logika penghitungan median quorum (`match_indexes`) dilakukan setiap kali mendapat respons.
      * Anda melakukan `state.commit_index = n`. Lalu `drop(state)`. Lalu `apply_to_state_machine`.
      * Di `apply_to_state_machine`, Anda lock `state` lagi.
      * **Logic:** Antara `drop` dan `lock` kembali, `commit_index` di state bisa saja berubah (misal turun? tidak mungkin di Raft, tapi bisa naik lagi). Logic ini relatif aman, tapi pemisahan lock ini membuat `notify_pending_clients` bisa saja memberi notifikasi untuk index yang sebenarnya sudah "tertinggal" dari update concurrent lain.

-----

### 3\. MASALAH IMPLEMENTASI & INTERAKSI (Implementation Flaws)

**A. Kloning Data Log yang Mahal (Performance)**

  * **Lokasi:** `crates/server/src/consensus/replication.rs` (`send_append_entries`)
  * **Masalah:**
    ```rust
    let mut entries = Vec::new(); // Loading log dari disk
    // ...
    // Loop peers
    // Clone entries untuk setiap peer?
    let request = AppendEntriesRequest { entries, ... }; 
    ```
    ProtoBuf struct `AppendEntriesRequest` memiliki field `entries`. Saat Anda mengirim ke banyak follower, jika log entry besar (misal 1MB), dan ada 5 follower, Anda memuat dan menyalin data tersebut berkali-kali di memori.
  * **Dampak:** Memory spike tajam saat replikasi log besar.

**B. Client HTTP & Redirect Loop**

  * **Lokasi:** `crates/client/src/http.rs`
  * **Masalah:** Logic redirect bergantung pada `response.leader_redirect`.
      * Jika Cluster mengalami partisi atau pemilihan ulang yang cepat, `leader_redirect` bisa melempar client bolak-balik (Node A bilang Leader B, Node B bilang Leader A) tanpa henti sampai `max_attempts`.
      * Tidak ada backoff (jeda) di dalam loop retry client. Ini akan membanjiri jaringan (storming) saat cluster sedang tidak stabil.

**C. Hardcoded ID Parsing**

  * **Lokasi:** `crates/server/src/core/node.rs` (`guess_id_from_addr`)
  * **Masalah:** Logic parsing `node-2` -\> `2` sangat rapuh.
      * Jika deployment tidak menggunakan nama host `node-X` (misal menggunakan IP), fungsi ini return 0.
      * Node ID 0 dianggap invalid di banyak tempat kode Anda, menyebabkan node gagal join atau start.

**D. Network Chaos Global**

  * **Lokasi:** `crates/server/src/main.rs` dan `chaos.rs`
  * **Masalah:** `NetworkChaos` menggunakan command `tc` (Traffic Control) pada interface OS.
      * Karena Node dijalankan di Docker container, dan `main.rs` memanggil ini saat startup jika ENV diset:
      * Setiap container akan mencoba mengaplikasikan aturan `tc` ke `eth0` miliknya sendiri. Ini benar secara konsep simulasi, TAPI `tc` membutuhkan capability `NET_ADMIN`.
      * Jika `NET_ADMIN` lupa diberikan di production/kubernetes (selain docker-compose yg Anda buat), node akan panic/error saat startup.

### 4\. TODO & MISSING FEATURES YANG VITAL

1.  **Snapshotting:**

      * Tidak ada implementasi Log Compaction / Snapshotting. Log di Sled akan tumbuh selamanya (`append_log`). Waktu startup node akan semakin lama seiring waktu karena harus replay log dari index 0.

2.  **Pre-Vote (Optimasi):**

      * Belum diimplementasikan. Jika satu node terisolasi, term-nya akan naik drastis. Saat join kembali, ia akan memaksa leader asli turun jabatan (karena term tinggi), mengganggu cluster.

3.  **ReadIndex / Lease Read:**

      * Endpoint `GET /kv/:key` di `rest.rs` langsung membaca `storage.get_kv`.
      * **Bahaya:** Ini melanggar *Linearizability*. Node bisa saja terpartisi (bukan leader lagi tapi belum sadar), dan melayani data basi (stale read) ke client. Seharusnya Leader memastikan dia masih punya kontak dengan mayoritas sebelum melayani Read.

### Rangkuman untuk Perbaikan Segera:

1.  **Storage:** Gunakan `Tree` terpisah di Sled untuk Log, KV, dan Metadata untuk menghindari tabrakan key `last()`.
2.  **Log Truncation:** Implementasikan mekanisme `delete_range` manual (scan keys dari `conflict_index` sampai `last` lalu hapus) di Sled Store. **Ini wajib diperbaiki.**
3.  **Refactor Peers:** Ubah `peers: HashMap` menjadi `peers: Arc<RwLock<HashMap>>` atau `DashMap` agar Dynamic Membership bisa jalan.
4.  **Fix Parsing:** Jangan gunakan `guess_id_from_addr`. Gunakan konfigurasi eksplisit atau handshake.