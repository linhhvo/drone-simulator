# Build the Rust server application.
FROM rust:1.96 AS builder

# Set the working directory inside the container.
WORKDIR /usr/src/oscar-server

# Copy the source code from local machine to the container.
COPY ./ ./

# Build the server in release mode for better performance (inside the container).
# In this case, the server is located in a separate 'server' package under
# the Rust workspace. We do not need to include the client in the container.
RUN cargo build -p server --release


# Run the compiled server from a smaller runtime image.
FROM debian:bookworm-slim AS runtime

WORKDIR /usr/local/bin

# Copy the compiled server binary from the builder stage to the runtime stage.
COPY --from=builder /usr/src/oscar-server/target/release/server ./server

# Expose the port that the server will listen on.
EXPOSE 5141

# Set the command to run the server when the container starts.
CMD ["./server", "5141", "--cert", "/run/tls/server.crt", "--key", "/run/tls/server.key"]
