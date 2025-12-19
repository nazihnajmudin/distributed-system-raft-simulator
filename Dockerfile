# Stage 1: Builder
FROM rust:latest AS builder

WORKDIR /usr/src/app

# Install dependencies build
RUN apt-get update && apt-get install -y protobuf-compiler libprotobuf-dev

# Copy source code
COPY src/ .

# Build
RUN RUSTFLAGS="-A warnings" cargo build --release

# Stage 2: Runtime
FROM ubuntu:24.04

# Install utility (tc untuk chaos, ping, curl)
RUN apt-get update && apt-get install -y iproute2 iputils-ping curl ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/local/bin

# Copy binary
COPY --from=builder /usr/src/app/target/release/client ./client
COPY --from=builder /usr/src/app/target/release/server ./server
COPY --from=builder /usr/src/app/target/release/manager ./manager

RUN chmod +x client server manager

EXPOSE 3000 50051 8080 9000

CMD ["server"]