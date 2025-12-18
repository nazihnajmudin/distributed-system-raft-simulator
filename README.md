# Tugas Besar Sistem Paralel dan Terdistribusi 2025

# barracuda - K03

## Anggota Kelompok

| Nama                      | NIM      |
|---------------------------|----------|
| Ahmad Wafi Idzharulhaqq   | 13523131 |
| Muhamad Nazih Najmudin    | 13523144 |
| Lukas Raja Agripa         | 13523158 |

## Status Fitur
<p>Note: status bisa (selesai, setengah jadi, blm selesai)</p><br/>

| Fitur               | Status       |
|---------------------|--------------|
| Heartbeat          | blm selesai  |
| Leader Election    | blm selesai  |
| Log Replication    | blm selesai  |
| Membership Change  | blm selesai  |
| Unit Testing (bonus)| blm selesai  |
| Transaction (bonus) | blm selesai  |
| Log Compaciton (bonus)| blm selesai  |


# How to Run
```bash
docker network create cluster-net
docker build -t raft-simulator:latest .
cd src
cargo run -p client -- --servers http://localhost:3001,http://localhost:3002,http://localhost:3003,http://localhost:3004 --verbose
cargo run -p manager

```

# Hapus node
```bash
docker rm -f raft-node-1 raft-node-2 raft-node-3 raft-node-4
```
