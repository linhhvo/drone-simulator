# Drone Simulator

A networking project for coordinating simulated delivery drones. This project is part of course ELEC-C7260 - Programming Networked Systems at Aalto University.

**Tech stack** — Rust, Tokio, rustls, Serde, Clap

## What I learned

- Build networked applications in Rust using ownership, borrowing and explicit error handling.
- Establish TCP connections for reliable commands and exchange UDP datagrams for frequent telemetry.
- Configure the server to present its TLS certificate and the client to verify it to secure TCP connections.
- Decode messages from raw bytes, assemble partial TCP frames and reject malformed input.
- Handle concurrent client connections with asynchronous, non-blocking I/O.
- Send and receive messages between tasks through multi-producer, single-consumer (`mpsc`) channels.
- Share ownership with atomic reference counting (`Arc`) and protect shared data with mutexes to prevent data races. Keep lock scopes short to reduce the risk of deadlocks.
- Detect silent connection failures, decide when to reconnect and handle duplicate or out-of-order UDP messages.

## Features

**Server**

- Pick a random destination and tracks one active task per drone.
- Release a silent client's username, task and UDP endpoint when its TCP session expires.
- Validate position reports and tracks task completion 
- `MET` message returns connection, message and error counters as JSON.

**Coordinator client**

- List connected drones and their current status.
- Assign a task to a drone and receive status updates.
- Send an echo request to check the connection.

**Supervisor client**

- List status and last received positions of connected drones.

**Drone client**

- Run one or more drones. Each has its own username, TCP/TLS connection, UDP socket and task.
- Keep other drones running if one fails to register or loses its connection.
- Retry temporary failures at startup and during flights. Each successful registration starts a fresh, idle drone.
- Fly directly to the destination at 10 units per second and report position and velocity every 50 milliseconds.
- Send reports over UDP while registration is active. Use TCP before the first acknowledgement and if acknowledgements stop.
- Stop reporting when the server confirms completion and wait for the next task.

## Build & Run

Use a Rust toolchain that supports the 2024 edition. Run the commands from the workspace root in separate terminals.

1. Prepare the following PEM files or adjust the paths in the commands.
    - `server/cert/server.crt`: Server certificate valid for `localhost` 
    - `server/cert/server.key`: Matching private key 
    - `client/cert/local_rootCA.crt`: Root CA certificate used by all clients to verify the server 

2. Start the server on port `2000` for both TCP and UDP. Omitting `--cert` and `--key` parameters uses the default file paths above.

   ```fish
   cargo run -p server -- 2000 --cert server/cert/server.crt --key server/cert/server.key
   ```

3. Start the coordinator. It registers automatically as `coordinator`.

   ```fish
   cargo run -p client --bin coordinator -- localhost:2000 --cert client/cert/local_rootCA.crt
   ```

4. Start a drone in a third terminal. The default `--count 1` uses the supplied username unchanged. Username including any suffix must be at most 32 bytes. 

   ```fish
   cargo run -p client --bin drone -- localhost:2000 --username drone01 --cert client/cert/local_rootCA.crt
   ```

   To run three drones in one process with automatic reconnection, use a shared username prefix and specify a positive count.

   ```fish
   cargo run -p client --bin drone -- localhost:2000 --username drone --count 3 --reconnect --cert client/cert/local_rootCA.crt
   ```

   This registers `drone-1`, `drone-2` and `drone-3`. The server assigns IDs in registration order, so a username suffix may differ from the drone ID.

5. Optionally start the supervisor in another terminal. It can join before or after the drones.

   ```fish
   cargo run -p client --bin supervisor -- localhost:2000 --cert client/cert/local_rootCA.crt
   ```

6. In the coordinator terminal, type `lst` to find the connected drones. type `tsk <drone_id>` to assign a task to the drone. 

7. In the supervisor terminal, type `lst` to display a list of connected drones with their current status and last received positions. Type `show <drone_id>` to display information for a single drone. 

Press Ctrl-C in the drone terminal to stop all drones in that process. The coordinator logs `Disconnected` for each registered drone. Stop the supervisor, coordinator and server with Ctrl-C when finished.

## Protocol Implementation

### Frame format

TCP and UDP use the same 12-byte header followed by a UTF-8 payload. A frame can contain up to 4096 bytes including the header. Each UDP datagram carries one frame.

| Field | Encoding | Purpose |
| --- | --- | --- |
| Length | 4-byte unsigned integer, big-endian | Total frame size in bytes including header fields |
| Message ID | 4-byte unsigned integer, big-endian | Matches request IDs or acts as a sequence number for UDP position updates |
| Message type | Three ASCII letters and a trailing space | Identifies the payload format |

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
| `TST` | TCP/TLS | Echo the message ID and payload. An empty payload with ID zero is a heartbeat. |
| `ERR` | TCP/TLS | Describe a request error |

## Drone Protocol

### Registration flow

1. After the TLS handshake, the client sends `USR <username>`. The server replies with `USR <username> <drone_id> <udp_token>`. The coordinator and supervisor get ID zero and are omitted from `LST`. Each drone client gets an `Idle` drone at (0, 0).
2. The drone sends `UDP <udp_token>` every two seconds until the server echoes the token. Until then, position reports use TCP/TLS.
3. Each matching acknowledgement enables UDP for 30 seconds and schedules a refresh in 10 seconds. The drone retries unanswered refreshes every 2 seconds.
4. If the acknowledgement expires, the drone sends positions over the existing TCP/TLS connection. The next matching acknowledgement restores UDP without restarting the task or resetting the sequence number.

### Task lifecycle

1. The server sends `TSK <drone_id> <start_x> <start_y> <fin_x> <fin_y>` to the assigned drone and reports `Started` to the drone, coordinator and supervisor. The supervisor also receives the starting position.
2. The drone reports `POS <drone_id> <x> <y> <vx> <vy>`. The server checks ownership, finite values, coordinates within range [0, 100] and a maximum speed of 20 units per second. It ignores reports from drones without an active task.
3. When the reported position is within 0.75 units of the destination, the server sends `Completed` to the drone, coordinator and supervisor. If the drone reaches the destination before it receives that status, it keeps reporting the final position with zero velocity. This lets a later report replace a lost UDP datagram.
4. On `Completed`, the drone stops sending position reports. The next task starts at the last position the server accepted.

When a drone disconnects, the server sends `Disconnected` to the coordinator and supervisor and discards the drone and its task. A reconnecting drone registers with the same username, uses the ID and UDP token from the new reply and starts idle at (0, 0). It creates a new UDP socket, resets its sequence counters and discards queued messages. The coordinator must assign a new task before telemetry resumes.

## Coordinator CLI

| Command | Result |
| --- | --- |
| `lst` | List drone IDs and statuses received from the server. |
| `tsk <drone_id>` | Request a task for a connected drone. The server rejects unknown IDs and drones with an active task. |
| `tst [text]` | Log the server's echo of the supplied text. |

The coordinator also logs incoming registration replies, status changes, task confirmations and errors. The server's task confirmation means it queued the assignment message for the drone. The drone does not acknowledge receipt.

## Supervisor CLI

The supervisor requests `LST` once after registration. It applies status changes and keeps the newest position per connected drone across both transports. Both commands read this local data.

| Command | Result |
| --- | --- |
| `lst` | List connected drones in ID order, or prints `No drones connected` if the fleet is empty. |
| `show <id>` | Show the same table with one row for the requested drone. |

Example output from `lst`

```text
ID          STATUS     POSITION          LAST UPDATE
1           Idle       unknown           -
2           Started    (12.45, 37.82)    43 ms ago
3           Started    (85.20, 64.19)    2 s ago
4           Completed  (50.00, 25.00)    15 min ago
5           Completed  (20.00, 30.00)    3 h ago
```

`POSITION` shows coordinates to two decimal places. Until the first position arrives, the row shows `unknown` and `-`.

`LAST UPDATE` measures time since the supervisor received the latest position. Completed drones stop reporting so their last position stays visible while the elapsed time grows. Disconnecting removes the row. A late datagram cannot bring it back.
