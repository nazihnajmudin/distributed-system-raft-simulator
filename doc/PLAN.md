# Struktur Repositori

```bash
raft-simulator/
├── Cargo.toml                      # Workspace definition
├── proto/
│   └── raft.proto                  # Definisi gRPC (RequestVote, AppendEntries, dsb)
├── crates/
│   ├── common/                     # Shared Types & DTOs
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── dto.rs              # Struct untuk REST API (Client <-> Server)
│   │   │   └── events.rs           # Struct untuk Monitoring Stream (Server -> Manager)
│   │   ├── test/
│   │   └── Cargo.toml
│   ├── client/                     # CLI Tool
│   │   ├── src/
│   │   │   ├── main.rs
│   │   │   ├── http.rs             # Logika request & auto-redirect
│   │   │   └── repl.rs             # Read-Eval-Print Loop UI
│   │   ├── test/
│   │   └── Cargo.toml
│   ├── manager/                    # TUI Visualizer & Docker Orchestrator
│   │   ├── src/
│   │   │   ├── main.rs
│   │   │   ├── docker.rs           # Wrapper Bollard (Docker API)
│   │   │   ├── monitor.rs          # TCP Client listener
│   │   │   └── ui/                 # Modul TUI (Ratatui)
│   │   │       ├── mod.rs
│   │   │       ├── app.rs          # State management UI
│   │   │       └── widgets.rs      # Komponen gambar
│   │   ├── test/
│   │   └── Cargo.toml
│   └── server/                     # Raft Node Implementation
│       ├── src/
│       │   ├── main.rs             # Setup Tokio, Chaos, & Service Spawning
│       │   ├── config.rs           # Args parsing & Env vars
│       │   ├── error.rs            # Custom Server Errors
│       │   ├── core/               # State & Node Definition
│       │   │   ├── mod.rs
│       │   │   ├── node.rs         # Struct Utama Node
│       │   │   ├── state.rs        # Enum Role, Term, Volatile State
│       │   │   └── timer.rs        # Mengelola Tick Heartbeat & Timeout Election
│       │   ├── storage/            # Persistence Layer
│       │   │   ├── mod.rs
│       │   │   ├── sled_store.rs   # Persistent layer using Sled
│       │   ├── consensus/          # Raft Algorithms
│       │   │   ├── mod.rs
│       │   │   ├── election.rs     # Timeout & Voting Logic
│       │   │   ├── replication.rs  # Log Replication & Commit Logic
│       │   │   └── membership.rs   # Logika Membership request
│       │   ├── network/            # Communication Interfaces
│       │   │   ├── mod.rs
│       │   │   ├── grpc.rs         # Internal (Raft)
│       │   │   ├── rest.rs         # External (Client)
│       │   │   └── monitor.rs      # Monitoring (Visualizer)
│       │   └── utils/
│       │       ├── mod.rs
│       │       └── chaos.rs        # Wrapper `tc` command
│       ├── test/
│       └── Cargo.toml
└── docker-compose.yml
```

# Pembagian Tugas Role:

## A. Data and Network (Wafi)
- client-server rest API
- server-server gRPC !!!
- server-server heartbeat !!!
- format message !!!
- storage and log !!!

## B. Raft Logic (Nazih)
- consensus logic: election, replication
- membership change react: apa yang dilakukan node ketika baru bangun
- leader-follower scheme: kalau ada request ke follower, tolak dan kasih address leader. 

## C. Client and Manager (Lukas)
- client CLI, redirection logic
- manager-servers connection
- setup docker
- manager TUI
- membership change manipulation: add/remove node, activate/deactivate node

# Milestones

## Milestone 1 (4 hari)
Buat Todo Todo:
- arsitektur, rencana interaksi antar komponen sudah matang
- fungsi, parameter, struct, trait, dsb. sudah terdefinisi dengan jelas
- Todo Todo sudah dibuat

## Milestone 2 (7 hari)
Buat koneksi interaksi minimal:
- client-server: harus sudah selesai dibuat, termasuk skema redirecting
- server-server: at least bisa ping, heartbeat, dan test RPC
- server-manager: at least sudah bisa ping, dan real-time observernya jalan (minimal bisa menampilkan lognya server)
- docker untuk menjalankan server sudah siap
di titik ini, komunikasi interaksi client-server-manager tidak boleh diubah

## Milestone 3 (7 hari)
Implementasi raft:
- sudah selesai semua
- bonus sudah selesai beberapa
Implementasi manager:
- sudah selesai semua
- tampilan sudah oke

## Milsetone 4 (2 hari)
Laporan:
- laporan selesai dengan rapih dan tuntas