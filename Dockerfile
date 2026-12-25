FROM rust:1.96-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --locked --release -p server

FROM debian:bookworm-slim
COPY --from=builder /app/target/release/server /usr/local/bin/server
EXPOSE 5141/tcp 5141/udp
CMD ["server", "5141", "--cert", "/run/tls/server.crt", "--key", "/run/tls/server.key"]
