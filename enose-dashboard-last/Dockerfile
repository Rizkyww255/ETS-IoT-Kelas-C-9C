# Multi-stage Dockerfile untuk deploy Backend Rust 5C + Dashboard ke Azure
FROM rust:1.85-bookworm AS builder
WORKDIR /app

COPY backend/Cargo.toml backend/Cargo.lock ./backend/
RUN mkdir -p backend/src && echo "fn main() {}" > backend/src/main.rs
RUN cd backend && cargo build --release && rm -rf src

COPY backend/src ./backend/src
RUN cd backend && touch src/main.rs && cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app

COPY --from=builder /app/backend/target/release/backend /usr/local/bin/enose-backend
COPY index.html styles.css data.js app.js ota.js platform5c.js ./dashboard/

ENV DASHBOARD_DIR=/app/dashboard
ENV BIND_HOST=0.0.0.0
ENV PORT=3000
EXPOSE 3000

CMD ["enose-backend"]
