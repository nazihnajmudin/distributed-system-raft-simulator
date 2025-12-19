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
| Heartbeat          | selesai  |
| Leader Election    | selesai  |
| Log Replication    | selesai  |
| Membership Change  | selesai  |
| Unit Testing (bonus)| blm selesai  |
| Transaction (bonus) | blm selesai  |
| Log Compaciton (bonus)| blm selesai  |


# How to Run
1. buat virtual network di docker
```bash
docker network create cluster-net
```
2. build seluruh program
```bash
docker build -t raft-simulator:latest .
```
3. buka terminal baru, jalankan manager
```bash
cd src
cargo run -p manager
```
4. buka terminal baru, kembali ke root, jalankan client dalam docker
list server menunjukkan alternatif server kalau leader mati (minimal ada salah satu dalam list ini yang tidak pernah mati). 
tambahkan maksimal sampai raft-node-10. atau jika ingin lebih, tambahkan manual ke docker-compose.yml
```bash
docker run -it --rm --network cluster-net raft-simulator \
  client --servers http://raft-node-1:3000,http://raft-node-2:3000,http://raft-node-3:3000,http://raft-node-4:3000 --verbose
```

# Hapus node
```bash
docker rm -f raft-node-1 raft-node-2 raft-node-3 raft-node-4
```

# Hapus data store
```bash
cd src
sudo rm -rf data
```

# Buka node logging manual
```bash
docker logs raft-node-1
```