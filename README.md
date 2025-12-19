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
docker logs raft-node-1 -f
```

# ping antar node
```bash
docker exec -it raft-node-1 ping raft-node-2
```

# Inject latency manual
Menggunakan teknik Traffic Shaping dengan tc (Traffic Control) untuk memisahkan jalur:
1. Jalur Raft (Port 50051): Kita buat macet/lambat.
2. Jalur Lain (Port 3000, 8080, dll): Kita biarkan lancar (untuk Manager).
```bash
# Masuk ke shell container sebagai root (biasanya default sudah root)
docker exec -it --privileged raft-node-1 sh -c "
    # 1. Hapus aturan lama (reset agar bersih)
    tc qdisc del dev eth0 root 2> /dev/null || true

    # 2. Buat antrian Prioritas (PRIO) dengan 3 jalur (bands)
    # Band 0: Prioritas Tinggi (Default System)
    # Band 1: Prioritas Sedang
    # Band 2: Prioritas Rendah
    tc qdisc add dev eth0 root handle 1: prio

    # 3. Tambahkan Delay 500ms hanya di Band 2 (parent 1:3)
    tc qdisc add dev eth0 parent 1:3 handle 30: netem delay 500ms

    # 4. Buat Filter: Arahkan trafik tujuan Port 50051 (Raft RPC) ke Band 2 (Lambat)
    # 'ip dport 50051' artinya Destination Port 50051
    tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dport 50051 0xffff flowid 1:3
"
# Tambahkan filter untuk ICMP (protokol 1) ke jalur lambat
docker exec -it --privileged raft-node-1 tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip protocol 1 0xff flowid 1:3
```

reset ke normal
```bash
docker exec -it --privileged raft-node-1 tc qdisc del dev eth0 root
```