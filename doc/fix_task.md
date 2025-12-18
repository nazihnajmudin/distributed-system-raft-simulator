Berikut adalah dekomposisi tugas (task breakdown) yang atomik, kritis, dan siap eksekusi. Saya telah memilih solusi teknis yang **pasti** (tidak ada opsi A/B) berdasarkan keandalan (*reliability*) dan kemudahan implementasi (*simplicity*) dalam ekosistem Rust.

-----

### KATEGORI 1: ARSITEKTUR & KEMAMPUAN STANDALONE

#### Task 1.1: Implementasi CLI Argument Parsing

**Keputusan Teknis:** Gunakan crate `clap` (versi derive) untuk parsing argumen. Ini standar industri di Rust, type-safe, dan otomatis menghasilkan `--help`. Hapus ketergantungan pada Environment Variable sebagai sumber utama konfigurasi.

  * **Kondisi Sebelum:** Konfigurasi dimuat via `Config::load()` yang membaca `std::env::var`. Node sulit dijalankan manual tanpa script setup env.
  * **Target (Goals):** Node dapat dijalankan dengan perintah: `./server --id 1 --grpc-port 50051 --http-port 3000 --peer 127.0.0.1:50052 --data-dir ./data/1`.

**Langkah Implementasi:**

1.  **Dependency:** Tambahkan `clap = { version = "4.4", features = ["derive"] }` pada `crates/server/Cargo.toml`.
2.  **Struct Definition:** Di `crates/server/src/config.rs`, definisikan struct `Args` dengan macro `#[derive(Parser)]`. Field mencakup: `node_id` (u64), `grpc_addr` (String), `http_addr` (String), `peers` (Vec\<String\>), `data_dir` (String).
3.  **Refactor Load:** Ubah `Config::load()` menjadi `Config::from_args(args: Args)`. Pindahkan logika default value ke dalam atribut `clap` (contoh: `#[arg(long, default_value = "0.0.0.0:50051")]`).
4.  **Main Update:** Di `crates/server/src/main.rs`, panggil `Args::parse()` di awal fungsi `main`, lalu oper ke `Config::from_args`.

#### Task 1.2: Mutable Peer Management (Dynamic Membership Support)

**Keputusan Teknis:** Ganti `HashMap` dengan `DashMap`. `DashMap` memungkinkan konkurensi tingkat tinggi (interior mutability) tanpa perlu membungkus seluruh map dengan `RwLock`, yang sering menyebabkan deadlock saat diakses di dalam blok `async`.

  * **Kondisi Sebelum:** `peers: HashMap<u64, RaftClient>` di dalam `RaftNode`. Bersifat immutable setelah inisialisasi. Node baru yang join tidak bisa dikontak karena client gRPC-nya tidak pernah dibuat.
  * **Target (Goals):** Node dapat menambah koneksi peer baru secara dinamis saat runtime (saat `JoinRequest` diterima).

**Langkah Implementasi:**

1.  **Dependency:** Tambahkan `dashmap = "5.5"` pada `crates/server/Cargo.toml`.
2.  **Struct Update:** Di `crates/server/src/core/node.rs`, ubah field `peers` menjadi `pub peers: DashMap<u64, RaftClient>`.
3.  **Initialization:** Di `RaftNode::new`, inisialisasi `peers` menggunakan `DashMap::new()`.
4.  **Logic Update (Looping):** Di `replication.rs` dan `election.rs`, ubah cara iterasi. Gunakan `self.peers.iter()` (DashMap iterator) alih-alih `for (id, client) in &self.peers`.
5.  **Logic Update (Membership):** Di `membership.rs` fungsi `handle_join_request`, tambahkan logika: `self.peers.insert(node_id, RaftClient::connect(address).await?)`.

-----

### KATEGORI 2: PERSISTENSI & INTEGRITAS DATA (CRITICAL)

#### Task 2.1: Isolasi Namespace Storage Sled

**Keputusan Teknis:** Gunakan fitur `Tree` pada Sled. Jangan gunakan default tree. Ini wajib untuk mencegah tabrakan data antara Log Index (u64) dengan Key-Value data atau Metadata.

  * **Kondisi Sebelum:** Semua data (Log, KV, HardState) disimpan di satu keyspace. Fungsi `last()` bisa mengembalikan data KV, bukan Log Index terakhir, menyebabkan korupsi state Raft.
  * **Target (Goals):** `last_log_index()` dijamin mengembalikan index log, bukan data lain.

**Langkah Implementasi:**

1.  **Struct Update:** Di `crates/server/src/storage/sled_store.rs`, ubah struct `DiskStorage` agar menyimpan 3 field `Tree`: `log_tree`, `state_tree`, `kv_tree`.
2.  **Constructor:** Di `DiskStorage::new`, inisialisasi tree: `db.open_tree("logs")?`, `db.open_tree("state")?`, `db.open_tree("kv")?`.
3.  **Refactor Methods:**
      * `append_log`, `get_log`, `last_log_index`: Gunakan `self.log_tree`.
      * `get_term`, `set_term` (HardState): Gunakan `self.state_tree`.
      * `apply_kv`, `get_kv`: Gunakan `self.kv_tree`.
4.  **Fix Last Index:** Implementasi `last_log_index` menjadi: `self.log_tree.last()?.map(|(k, _)| decode_u64(k)).unwrap_or(0)`.

#### Task 2.2: Implementasi Log Truncation (Safety Fix)

**Keputusan Teknis:** Implementasi manual "Delete Range". Sled tidak memiliki `del_range`. Kita harus scan key dari titik konflik sampai akhir, lalu hapus satu per satu.

  * **Kondisi Sebelum:** Konflik log hanya melakukan overwrite (`insert`). Log lama (ghost logs) di index masa depan tetap ada dan bisa muncul kembali saat restart.
  * **Target (Goals):** Saat Log Index 3 ditimpa, Log Index 4, 5, dst (jika ada) otomatis terhapus bersih.

**Langkah Implementasi:**

1.  **New Method:** Di trait `StorageEngine` dan implementasi `DiskStorage`, tambahkan fungsi `delete_logs_from(from_index: u64) -> Result<()>`.
2.  **Sled Implementation:** Gunakan `self.log_tree.scan(from_index..).keys()`. Kumpulkan keys ke dalam `Vec`, lalu loop `self.log_tree.remove(key)`. *Note: Jangan hapus saat iterasi (borrow checker), kumpulkan dulu keys-nya.*
3.  **Replication Update:** Di `crates/server/src/consensus/replication.rs` (fungsi `handle_append_entries`), deteksi konflik. Jika `existing_term != entry.term`, panggil `storage.delete_logs_from(entry.index)`.

#### Task 2.3: Atomic Hard State Persistence

**Keputusan Teknis:** Ubah urutan eksekusi. Persistensi Disk (IO) harus selesai sebelum update Memory/Variable.

  * **Kondisi Sebelum:** Variable `state.voted_for` diupdate di memori dulu, baru dipanggil `storage.save()`. Jika crash di tengah, node lupa sudah vote (Double Voting risk).
  * **Target (Goals):** Crash recovery aman. Node tidak akan pernah memberikan 2 vote pada term yang sama.

**Langkah Implementasi:**

1.  **Election Logic:** Di `crates/server/src/consensus/election.rs` (`handle_request_vote`):
      * Pindah baris `self.storage.set_voted_for(...)` dan `set_term` ke **atas**, sebelum mengubah `state.voted_for`.
      * Gunakan `?` operator. Jika disk fail, return Error segera, jangan update state memori.
2.  **Replication Logic:** Lakukan hal yang sama di `handle_append_entries` saat update term.

-----

### KATEGORI 3: JARINGAN & PROTOKOL

#### Task 3.1: Protokol Identitas Deterministik (Hapus Guess ID)

**Keputusan Teknis:** Tambahkan field `sender_id` pada Protobuf message. Parsing ID dari string alamat IP/Host adalah praktik buruk dan rentan error.

  * **Kondisi Sebelum:** Node menebak ID pengirim dengan parsing string alamat (`guess_id_from_addr`). Gagal jika alamat menggunakan IP raw atau format lain.
  * **Target (Goals):** Penerima pesan tahu pasti ID pengirim (Peer ID) tanpa ambiguitas.

**Langkah Implementasi:**

1.  **Proto Update:** Di `crates/server/proto/raft.proto`, tambahkan field `uint64 sender_id = 10;` pada message `AppendEntriesRequest` dan `VoteRequest`.
2.  **Sender Update:** Di `replication.rs` dan `election.rs`, saat membuat request, isi field `sender_id` dengan `self.id`.
3.  **Handler Update:** Di `node.rs` (`handle_append_entries`), gunakan `request.sender_id` untuk update `state.leader_id`.
4.  **Cleanup:** Hapus fungsi helper `guess_id_from_addr`.

-----

### KATEGORI 4: MANAGER & ORCHESTRATION

#### Task 4.1: Manager dengan Docker Exec (Centralized Chaos)

**Keputusan Teknis:** Manager menggunakan Docker API `Exec` command. Ini memusatkan logika Chaos di Manager, bukan di script startup Node.

  * **Kondisi Sebelum:** Node mencoba menjalankan `tc` pada dirinya sendiri saat startup (butuh priviledge `NET_ADMIN` di setiap container, logic chaos tersebar).
  * **Target (Goals):** Manager dapat menyuntikkan *latency* ke container tertentu kapan saja tanpa restart container.

**Langkah Implementasi:**

1.  **Dependency:** Pastikan crate `bollard` ada di `crates/manager`.
2.  **Method Exec:** Di `crates/manager/src/docker.rs`, tambahkan method `inject_latency(container_name: &str, ms: u64)`.
3.  **Implementation:**
      * Gunakan `docker.create_exec(...)` dengan cmd: `["tc", "qdisc", "add", "dev", "eth0", "root", "netem", "delay", format!("{}ms", ms)]`.
      * Lalu `docker.start_exec(...)`.
4.  **Cleanup Method:** Buat method `reset_latency` dengan cmd `["tc", "qdisc", "del", ...]`.
5.  **Main Loop:** Pindahkan logika chaos trigger dari `server/main.rs` ke `manager` UI/Logic.

#### Task 4.2: Dynamic Node Provisioning

**Keputusan Teknis:** Manager tidak lagi bergantung statis pada `docker-compose`. Manager akan memanggil `docker.create_container`.

  * **Kondisi Sebelum:** Node didefinisikan hardcoded di `docker-compose.yml`.
  * **Target (Goals):** Manager membaca file config JSON/TOML, lalu menyalakan container dengan parameter `--id X --peers Y` sesuai Task 1.1.

**Langkah Implementasi:**

1.  **Manager Config:** Buat struct `ClusterTopology` di Manager yang berisi list node configuration.
2.  **Docker Start:** Ubah `start_node` di `docker.rs` untuk menggunakan `bollard::container::CreateContainerOptions`.
3.  **Cmd Generation:** Set `Cmd` pada container config menjadi array string: `["server", "--id", "1", "--peers", "172.18.0.2:50051", ...]`. Ini menghubungkan hasil Task 1.1 dengan orkestrasi Manager.

---

### KATEGORI 5: KEANDALAN LOGIKA RAFT (RAFT RELIABILITY)

#### Task 5.1: Implementasi Linearizable Read (ReadIndex)
**Keputusan Teknis:** Ubah handler `GET` agar tidak langsung membaca storage. Leader harus mengonfirmasi kepemimpinannya (Quorum Check) sebelum melayani read. Ini mencegah *Stale Read* (membaca data lama dari node yang terisolasi).

* **Kondisi Sebelum:** Endpoint `GET /kv/:key` langsung memanggil `node.storage.get_kv()`. Node yang terpartisi (mantan leader) akan tetap melayani data lama ke client.
* **Target (Goals):** Client dijamin selalu membaca data terkini. Jika node terisolasi, request read akan timeout/gagal, bukan mengembalikan data salah.

**Langkah Implementasi:**
1.  **New Event:** Di `InternalEvent`, tambahkan variant `ClientRead { key: String, tx: oneshot::Sender<ClientResponse> }`.
2.  **Handler Update:** Di `rest.rs` (`handle_get_kv`), jangan baca storage langsung. Kirim event `ClientRead` ke main loop.
3.  **Node Logic:** Di `node.rs`, saat menerima `ClientRead`:
    * Cek apakah `state.role == Leader`. Jika tidak, redirect.
    * Jika Leader, kirim heartbeat kosong (`AppendEntries`) ke semua follower.
    * Jika mayoritas merespons sukses (Quorum tercapai), baru baca `storage.get_kv` dan kirim balasan ke `tx`.
    * *Simplifikasi:* Untuk tahap awal, cukup cek `state.last_contact_with_majority < election_timeout` (Lease Read mechanism) untuk performa lebih baik.

#### Task 5.2: Perbaikan Race Condition pada Commit Index
**Keputusan Teknis:** Hitung ulang `commit_index` secara sinkron saat memegang lock `state`, jangan andalkan asumsi di luar lock. Pastikan logika median menggunakan `match_index` yang *up-to-date*.

* **Kondisi Sebelum:** Logika `on_append_entries_response` menghitung median, update commit index, lalu drop lock, lalu acquire lock lagi untuk apply. Ada celah di mana state bisa berubah oleh event lain di antara drop dan acquire.
* **Target (Goals):** Transisi `commit_index` bersifat atomik dan akurat berdasarkan view terkini dari `match_index`.

**Langkah Implementasi:**
1.  **Refactor Method:** Di `replication.rs`, pindahkan logika penghitungan quorum (sorting `match_index` dan penentuan nilai N) ke dalam method private `recalculate_commit_index(&mut state)`.
2.  **Lock Scope:** Panggil method ini **sebelum** lock `state` dilepas (drop).
3.  **Notification:** Simpan nilai `old_commit_index` dan `new_commit_index`. Setelah lock dilepas, baru panggil `notify_pending_clients` dan `apply_to_state_machine`.

#### Task 5.3: Isolasi Timer Loop (Mencegah Starvation)
**Keputusan Teknis:** Gunakan pola `tokio::time::interval` di dalam loop `select!` dengan mode `MissedTickBehavior::Burst` atau pisahkan timer tick generator ke task terpisah yang mengirim event `Tick` ke channel utama. Kita gunakan opsi pertama (optimasi `select!`) untuk kesederhanaan namun tetap robust.

* **Kondisi Sebelum:** Timer tick bergantung pada eksekusi `handle_timer_tick` di dalam loop utama. Jika pemrosesan `rx.recv()` (event processing) berat atau antrian penuh, timer tick akan tertunda, menyebabkan Leader timeout palsu (step down).
* **Target (Goals):** Timer Raft tetap presisi meskipun beban request tinggi.

**Langkah Implementasi:**
1.  **Interval Config:** Di `node.rs` (`run`), set `tick_interval.set_missed_tick_behavior(MissedTickBehavior::Delay)`.
2.  **Priority:** Di dalam blok `select!`, pastikan cabang `tick_interval.tick()` ditangani dengan bias (tokio `select!` bersifat random by default, namun `biased;` bisa digunakan jika perlu prioritas).
3.  **Non-Blocking Logic:** Pastikan tidak ada operasi I/O blocking (seperti `storage.flush` sinkronus yang lama) di dalam main thread loop. Pindahkan operasi berat ke `tokio::spawn_blocking`.

---

### KATEGORI 6: STABILITAS CLIENT (CLIENT STABILITY)

#### Task 6.1: Implementasi Client Backoff Strategy
**Keputusan Teknis:** Tambahkan `sleep` eksponensial pada loop retry di Client.

* **Kondisi Sebelum:** Client melakukan retry `loop { attempts += 1 ... }` tanpa jeda (`sleep`). Jika cluster down (sedang election), client akan membanjiri jaringan dengan ratusan request per detik, memperlambat proses recovery cluster.
* **Target (Goals):** Client bersikap "sopan" saat terjadi kegagalan, memberi waktu cluster untuk pulih.

**Langkah Implementasi:**
1.  **Config:** Tambahkan konstanta `INITIAL_RETRY_DELAY = 100ms` dan `MAX_RETRY_DELAY = 2s`.
2.  **Logic Update:** Di `crates/client/src/http.rs` (`send_command` loop):
    * Jika request gagal (Err atau Timeout), hitung delay: `let delay = min(MAX_RETRY_DELAY, INITIAL_RETRY_DELAY * 2^attempts)`.
    * Panggil `tokio::time::sleep(delay).await`.

---

**Konfirmasi:**
Sekarang task breakdown sudah lengkap mencakup:
1.  Perbaikan Arsitektur & Standalone (Task 1.1, 1.2, 4.2)
2.  Perbaikan Persistensi & Namespace (Task 2.1, 2.2, 2.3)
3.  Perbaikan Identitas & Jaringan (Task 3.1)
4.  Perbaikan Logika Chaos (Task 4.1)
5.  Perbaikan Logika Raft & Concurrency (Task 5.1, 5.2, 5.3)
6.  Perbaikan Stabilitas Client (Task 6.1)

Seluruh poin analisis kritis (Critical, Major, Implementation Flaws) telah terwakili.

---

Berikut adalah urutan pengerjaan task secara linear yang disusun untuk memastikan tidak ada *mocking* atau asumsi kode yang belum ada (no-dependency blocking), serta memprioritaskan perubahan struktural sebelum perubahan logikal:

1. **Task 1.1:** Implementasi CLI Argument Parsing
2. **Task 2.1:** Isolasi Namespace Storage Sled
3. **Task 1.2:** Mutable Peer Management (Dynamic Membership Support)
4. **Task 3.1:** Protokol Identitas Deterministik (Hapus Guess ID)
5. **Task 2.2:** Implementasi Log Truncation (Safety Fix)
6. **Task 2.3:** Atomic Hard State Persistence
7. **Task 5.2:** Perbaikan Race Condition pada Commit Index
8. **Task 5.3:** Isolasi Timer Loop (Mencegah Starvation)
9. **Task 5.1:** Implementasi Linearizable Read (ReadIndex)
10. **Task 4.2:** Dynamic Node Provisioning
11. **Task 4.1:** Manager dengan Docker Exec (Centralized Chaos)
12. **Task 6.1:** Implementasi Client Backoff Strategy