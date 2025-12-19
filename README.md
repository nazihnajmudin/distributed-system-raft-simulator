# Tugas Besar Sistem Paralel dan Terdistribusi 2025

# Kelompok barracuda - K03

## Overview

Implementasi algoritma Raft Consensus dengan simulator berbasis Rust yang mendukung:
- **Leader election** dengan timeout dan voting mechanism
- **Log replication** dengan consistency checking
- **Membership changes** dinamis dengan safety
- **Persistence** menggunakan Sled storage engine
- **Monitoring** real-time dengan TUI interface
- **Chaos engineering** dengan network latency injection
- **Multi-node cluster** dalam lingkungan Docker

## Desain Arsitektur

![Diagram Arsitektur](doc/diagram.jpg)
*Sumber: Dokumen Pengembang*

### Komponen Sistem
- **common**: Library shared definitions (DTO, events, protobuf)
- **server**: Implementasi node Raft dengan gRPC untuk komunikasi internal dan REST untuk client
- **client**: CLI client dengan failover dan leader discovery otomatis
- **manager**: Monitoring dashboard dengan kontrol cluster via Docker API

### Komunikasi
- **Server-server**: Async gRPC untuk Raft RPC (RequestVote, AppendEntries)
- **Client-server**: Sync REST API untuk operasi KV store
- **Manager-server**: Async TCP stream untuk real-time monitoring events
- **Manager-docker**: Docker API untuk orchestration container

### Storage
- **Persistent storage**: Sled embedded database untuk Raft log dan state machine
- **Data persistence**: Bind mount ke host filesystem untuk data durability
- **Snapshotting**: Log compaction (planned feature)

### Deployment
- **Containerized**: Semua node berjalan dalam Docker container
- **Network isolation**: Docker network `cluster-net` untuk komunikasi internal
- **Port mapping**: HTTP (3000+) untuk client access, gRPC (50051) untuk internal RPC

## How to Run

### 1. Setup Environment
```bash
# Buat virtual network Docker
docker network create cluster-net

# Build seluruh program
docker build -t raft-simulator:latest .
```

### 2. Jalankan Manager
```bash
cd src
cargo run -p manager
```

### 3. Jalankan Client
```bash
# Client dapat dikirim melalui Docker ke cluster
docker run -it --rm --network cluster-net raft-simulator \
  client --servers http://raft-node-1:3000,http://raft-node-2:3000,http://raft-node-3:3000,http://raft-node-4:3000 --verbose
```

### 4. Operasi Cleanup
```bash
# Hapus semua node container
docker rm -f raft-node-1 raft-node-2 raft-node-3 raft-node-4

# Hapus data store lokal
cd src
sudo rm -rf data
```

## Fitur Chaos Engineering

### Inject Network Latency
```bash
docker ps --filter "name=^raft-node-" --format "{{.Names}}" | while read container; do
  docker exec --privileged "$container" sh -c "
    # Reset qdisc dan persiapkan jalur
    tc qdisc del dev eth0 root 2>/dev/null || true && \
    
    # Membuat PRIO qdisc (3 jalur)
    tc qdisc add dev eth0 root handle 1: prio && \
    
    # Pasang netem dengan chaos untuk band 1:2 (delay, jitter, reorder, loss, duplikat, corrupt)
    tc qdisc add dev eth0 parent 1:2 handle 20: netem delay 100ms 50ms reorder 8% corrupt 5% duplicate 2% 5% loss 5% && \
    
    # Filter untuk port 50051 agar masuk ke jalur 1:2
    tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dport 50051 0xffff flowid 1:2 && \
    
    # Filter untuk ICMP (protocol 1) agar masuk ke jalur 1:2 juga
    tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip protocol 1 0xff flowid 1:2
  "
done

```

### Reset Network Configuration
```bash
docker ps --filter "name=^raft-node-" --format "{{.Names}}" | while read container; do
  docker exec --privileged "$container" tc qdisc del dev eth0 root
done
```

## Debugging dan Monitoring

### View Node Logs
```bash
# Lihat logs real-time dari node
docker logs raft-node-1 -f

# Test connectivity antar node
docker exec -it raft-node-1 ping raft-node-2
```

### Manager Control Shortcuts
| Shortcut | Action                                 |
|----------|----------------------------------------|
| `q`      | Quit manager                           |
| `n`      | Create new node                        |
| `s`      | Start stopped node                     |
| `x`      | Stop/down node                         |
| `l`      | Inject latency on selected node        |
| `d`      | Inject latency (delay only but 500ms)  |
| `r`      | Reset latency on selected node         |
| `v`      | View Docker logs                       |
| `K`      | View Key-Value store                   |
| `L`      | View Raft logs                         |

### Client Commands
```bash
SET <key> <val>      # Set key-value pair
GET <key>            # Get value by key
DEL <key>            # Delete key
APPEND <key> <val>   # Append to existing value
STRLN <key>          # Check string length
PING                 # Health check
STATUS               # Client status
EXIT                 | Exit client
```

## API Endpoints

### REST API (Client-facing)
```http
GET  /ping                    # Health check
GET  /kv/:key                 # Get value by key
GET  /strln/:key              # Get string length
POST /execute                 # Execute write operations
POST /admin/join              # Register new node (admin)
GET  /status                  # Get node status
GET  /debug/raft_logs         # Debug: view all raft logs
GET  /debug/kv                # Debug: view entire KV store
```

### gRPC Service (Internal)
```protobuf
service RaftService {
    rpc RequestVote(VoteRequest) returns (VoteResponse);
    rpc AppendEntries(AppendEntriesRequest) returns (AppendEntriesResponse);
    rpc JoinCluster(JoinRequest) returns (JoinResponse);
}
```

## Project Structure

```
raft-simulator/
├── README.md
├── Dockerfile
├── docker-compose.yml
└── src/
    ├── Cargo.toml
    └── crates/
        ├── client/              # CLI client with failover
        ├── common/              # Shared types and definitions
        ├── manager/             # Monitoring and orchestration UI
        └── server/              # Raft node implementation
            ├── consensus/       # Election, replication, membership
            ├── core/            # State machine and timers
            ├── network/         # gRPC and REST handlers
            └── storage/         # Persistent storage with Sled
```

## Fitur Implementasi

### Core Raft Features
- ✅ **Leader Election**: Timeout-based election with randomized timers
- ✅ **Log Replication**: AppendEntries with consistency checking and conflict resolution
- ✅ **Safety**: Election safety and log matching properties
- ✅ **Persistence**: Term, votedFor, and log persisted to disk
- ✅ **Membership Changes**: Dynamic cluster reconfiguration

### Extended Features
- ✅ **Monitoring**: Real-time event streaming to manager
- ✅ **Chaos Injection**: Network latency simulation
- ✅ **Docker Orchestration**: Automated node deployment
- ✅ **Failover Client**: Automatic leader discovery and retry

### Bonus Features (Planned)
- 🔄 **Log Compaction**: Snapshotting and log compression
- 🔄 **Unit Testing**: Comprehensive test coverage
- 🔄 **Transactions**: Multi-key atomic operations

## Status Fitur

| Fitur               | Status       |
|---------------------|--------------|
| Heartbeat           | ✅ Selesai   |
| Leader Election     | ✅ Selesai   |
| Log Replication     | ✅ Selesai   |
| Membership Change   | ✅ Selesai   |
| Unit Testing        | ⏳ Belum selesai |
| Transaction         | ⏳ Belum selesai |
| Log Compaction      | ⏳ Belum selesai |

## Anggota Kelompok

| Nama                      | NIM      |
|---------------------------|----------|
| Ahmad Wafi Idzharulhaqq   | 13523131 |
| Muhamad Nazih Najmudin    | 13523144 |
| Lukas Raja Agripa         | 13523158 |

## Tampilan Program
| Dashboard | Removed Node | Client REPL |
|-----------|--------------|-------------|
| ![Dashboard](doc/tampilan_awal.png) | ![Removed](doc/tampilan_down.png) | ![REPL](doc/tampilan_client.png) |

| KV Store Inspect | Raft Log Viewer | Log Viewer |
|------------------|-----------------|------------|
| ![KV Store](doc/tampilan_kv.png) | ![Raft Log](doc/tampilan_log.png) | ![Docker](doc/tampilan_docker_log.png) |

## Troubleshooting

### Common Issues
1. **Port conflicts**: Pastikan port 3000-3010 dan 50051 tidak terpakai
2. **Network issues**: Verifikasi `cluster-net` sudah dibuat dan container terhubung
3. **Permission errors**: Gunakan `sudo` untuk operasi Docker atau setup Docker group
4. **Build errors**: Pastikan Rust toolchain terinstall dengan `rustup`

### Debug Mode
- Jalankan manager dengan `-v` untuk verbose logging
- Gunakan `docker logs` untuk melihat output node
- Monitor network traffic dengan `docker network inspect cluster-net`

## Referensi
- [Raft Paper](https://raft.github.io/raft.pdf)
- [Raft Visualization](https://raft.github.io/)
- [Tonic gRPC](https://github.com/hyperium/tonic)
- [Sled Storage](https://github.com/spacejam/sled)

---
**Dikembangkan untuk Tugas Besar IF3130 - Sistem Paralel dan Terdistribusi 2025**
