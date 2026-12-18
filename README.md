# Oscar

Oscar is a Rust networking project for coordinating simulated delivery drones. A single server assigns tasks and relays position updates between connected clients. The server and coordinator CLI run locally. Drone networking is available as a client library, with no standalone drone executable.

**Tech stack** — Rust, Tokio, rustls, Serde, Clap

## What I learned

- Read complete messages from a TCP stream when a frame arrives across several reads.
- Use Tokio tasks and bounded channels to handle clients that send and receive data at different rates.
- Establish a TLS connection and verify the server certificate against a local certificate authority.
- Associate a UDP endpoint with a TCP session and use sequence numbers to discard duplicate or out-of-order position updates.

## Features

**Server**

- **Task assignment.** The server picks a random destination and tracks one active task per drone.
- **Telemetry.** The server validates position reports and forwards them to other registered clients over UDP or TCP.
- **Metrics.** The `MET` message returns connection, message and error counters as JSON.

**Coordinator CLI**

- List connected drones and their current status.
- Assign a task to a drone and receive status updates.
- Send an echo request to check the connection.

**Drone client library**

- Send commands over TCP with TLS and exchange position reports over UDP after registration.
- Retry UDP registration until the server responds and send periodic keepalives.

## Build & Run

### Run locally

Use a Rust toolchain that supports the 2024 edition. Run the commands from the workspace root in separate terminals.

1. Prepare the following PEM files or adjust the paths in the commands.

   | File | Purpose |
   | --- | --- |
   | `server/cert/server.crt` | Server certificate valid for `localhost` |
   | `server/cert/server.key` | Matching private key. Keep this file private. |
   | `client/cert/local_rootCA.crt` | Root CA certificate the coordinator uses to verify the server |

2. Start the server. It listens for TCP and UDP traffic on the same port on all IPv4 interfaces.

   ```fish
   cargo run -p server -- 2000 --cert server/cert/server.crt --key server/cert/server.key
   ```

3. Start the coordinator. It registers automatically as `coordinator`.

   ```fish
   cargo run -p client --bin coordinator -- localhost:2000 --cert client/cert/local_rootCA.crt
   ```

4. Type `lst` in the coordinator terminal. With only the coordinator connected, the server returns `{}`. Type `tst hello` to see `[TST] echo: hello` in the log. Press Ctrl-C in each terminal to stop the processes.

### Run tests

```fish
cargo test --workspace
```

The unit tests cover frame and payload parsing. The integration tests use in-memory streams for TCP framing and loopback sockets for UDP forwarding. The local run above also checks the TLS handshake.

## Architecture

### Message flow

```text
TCP/TLS → Per-client reader → Frame parser ────────┐
                                                   ├→ Message handlers → In-memory state
UDP     → Shared UDP socket → Datagram parser ─────┘
```

Each TCP connection has a separate writer task with a queue of 64 messages. If a client's queue fills, the server drops broadcasts for that client. Direct replies wait for queue space.

For each position update, the server sends a UDP datagram to recipients it has heard from over UDP within the last 30 seconds. It queues the update over TCP for the remaining recipients.

### Project structure

```text
simulator/
├── common/src/                 # Frame format, payloads, tasks and drone statuses
├── server/
│   ├── src/                    # Sessions, message handlers, validation and metrics
│   └── tests/integration.rs    # TCP echo and UDP forwarding
└── client/src/
    ├── bin/coordinator.rs      # Interactive coordinator
    ├── connection.rs           # Certificate loading and TCP frame reading
    ├── network.rs              # Client event loop and transport selection
    └── udp.rs                  # UDP registration and sequence tracking
```

## Protocol Overview

### Frame format

TCP and UDP use the same 12-byte header followed by a UTF-8 payload. A frame can contain up to 4096 bytes including the header. Each UDP datagram carries one frame.

| Field | Encoding | Purpose |
| --- | --- | --- |
| Length | 4-byte unsigned integer, big-endian | Total frame size in bytes |
| Message ID | 4-byte unsigned integer, big-endian | Matches requests to replies or orders UDP position updates |
| Message type | Three ASCII letters and a trailing space | Identifies the payload format |

### Registration and access

TLS authenticates the server. Clients register with a unique username. The first client to register as `coordinator` can assign tasks without supplying any additional credentials. UDP traffic, including the registration token, is unencrypted.

### Message summary

| Type | Transport | Purpose |
| --- | --- | --- |
| `USR` | TCP/TLS | Register a username and receive a drone ID and UDP token |
| `UDP` | UDP | Register or refresh a UDP endpoint |
| `TSK` | TCP/TLS | Assign a task and send its coordinates to the drone |
| `STT` | TCP/TLS | Announce a drone status change |
| `POS` | UDP or TCP/TLS | Report or relay position and velocity |
| `LST` | TCP/TLS | Return a JSON object mapping drone IDs to statuses |
| `MET` | TCP/TLS | Return `connections_total`, `messages_received` and `errors` |
| `TST` | TCP/TLS | Echo the message ID and payload |
| `ERR` | TCP/TLS | Describe a request error |

## Drone Protocol

### Registration flow

1. After the TLS handshake, the client sends `USR <username>`. The server replies with `USR <username> <drone_id> <udp_token>`. The coordinator gets ID zero. Each other registered client gets an `Idle` drone at $(0, 0)$.
2. The client library sends `UDP <udp_token>` every two seconds until the server echoes it. Until then, outgoing position reports use TCP.
3. After the acknowledgement, the library sends positions over UDP and refreshes the registration about every ten seconds.

### Task lifecycle

1. The server sends `TSK <drone_id> <start_x> <start_y> <fin_x> <fin_y>` to the assigned drone and broadcasts its `Started` status and starting position.
2. The drone reports `POS <drone_id> <x> <y> <vx> <vy>`. The server checks ownership, finite values, coordinates in $[0, 100]$ and a maximum speed of $20$ units per second. It ignores reports from drones without an active task.
3. When the reported position is within $0.75$ units of the destination, the server broadcasts `Completed`. The next task starts at the drone's last reported position.

When a drone disconnects, the server broadcasts `Disconnected` and discards the drone and its task. Registering again creates a fresh session with a new drone ID and UDP token.

## Coordinator CLI

| Command | Result |
| --- | --- |
| `lst` | Prints the current fleet as JSON. |
| `tsk <drone_id>` | Requests a task for a connected drone. The server rejects unknown IDs and drones with an active task. |
| `tst [text]` | Logs the server's echo of the supplied text. |

The coordinator also logs incoming registration replies, status changes, task confirmations and errors. The server's task confirmation means it queued the assignment for the drone. The drone does not acknowledge receipt.
