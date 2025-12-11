# Menggunakan base image Rust untuk build
FROM rust:1.83-slim-bookworm as builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/app
COPY src/ .

# Build workspace (bisa dioptimasi dengan caching dependency, tapi ini versi straight-forward)
RUN cargo build --release

# Runtime image
FROM debian:bookworm-slim

# Install dependencies untuk network chaos (tc) dan basic tools
RUN apt-get update && apt-get install -y \
    iproute2 \
    iputils-ping \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy binary dari builder
COPY --from=builder /usr/src/app/target/release/server /usr/local/bin/server
COPY --from=builder /usr/src/app/target/release/manager /usr/local/bin/manager
COPY --from=builder /usr/src/app/target/release/client /usr/local/bin/client

# Create data directory for persistence
RUN mkdir -p /app/data

# Default command (bisa di-override di docker-compose)
CMD ["server"]