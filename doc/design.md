**Project Name: Oscar**

# Features

This project simulates delivery drones moving from a "store" to deliver goods to a "buyer". The simulator has a 2D top-down map with obstacles that drones cannot move through. When a client connects to the server, its drone is in the Idle state and is not shown on the map until a delivery task is received. The finish position of the task is also marked on the map.

Drones are controlled manually through a GUI with the keyboard. Multiple clients can connect at the same time and control multiple drones on the same map. When a client disconnects, its drone disappears from the map. If the client reconnects, a new drone is assigned and has to wait for a new task. After registering, users can also talk to each other in a chat panel.

## Implementation scope

- Initialize simulation field -- Server sends MAP and one OBS per obstacle to every new connection
- Add drone at position -- `USR` creates an `Idle` drone. When a `TSK` is assigned, the server broadcasts `STT` (`Started`) and `POS` at the task start position, and the drone appears on the map 
- Update drone velocity -- GUI client sends `POS` (position and velocity) 20 times per second. Server validates it and relays it to the other clients 
- Drone controller left -- Server broadcasts `STT` with `Disconnected`. The drone is removed. Drone IDs are never reused 
- End simulation -- The server runs until it is stopped. When a client disconnects, it is removed from the server state. 
- Real-time element over UDP -- `POS` messages are sent over UDP after a token handshake. TCP is used as a fallback 

Other implemented features: chat (`MSG`), server metrics (`MET`), drone list (`LST`), echo test (`TST`), TLS for all TCP traffic.

## Connection sequence
 
1. The client opens a TCP connection and completes the TLS handshake.
2. The server sends `MAP` and then `OBS` messages (one for each obstacle).
3. The client sends `USR <username>`. The server replies with `USR <username> <drone_id> <udp_token>`. If a coordinator is already connected, the coordinator receives `STT <drone_id> Idle` of the new client.
4. The client opens a UDP socket and sends `UDP <token>` every 2 seconds until the server echoes it back. The client then sends its `POS` messages over UDP. After the acknowledgement, the client keeps re-sending `UDP <token>` about every 10 seconds as a keepalive. The server echoes it each time and refreshes the client's UDP "last seen" time.
5. The coordinator sends `TSK <drone_id>`. The server creates a task, sends `TSK` to the drone's client, and broadcasts `STT <drone_id> Started` and the start `POS` to everyone.
6. The GUI client controls the drone and sends `POS` messages. When the server sees a position within the finish threshold, it sets the status to `Completed` and broadcasts `STT <drone_id> Completed`.
7. When the client disconnects, the server broadcasts `STT <drone_id> Disconnected`.

## Client types

There are two kinds of clients:
 
- **Coordinator client**: a CLI client that assigns tasks to drones. It registers itself automatically with `USR coordinator` when it starts. Any later `USR` message from the same client returns an error. The user types commands on standard input:
  - `tsk <drone_id>` sends `TSK`. The server creates a task with a random finish position and assigns it to the drone.
  - `lst` sends `LST` and prints the drone list.
  - `tst [text]` sends `TST` and logs the echo.
  The coordinator also logs the `STT`, `TSK` and `ERR` messages it receives. Only `TST`, `LST`, `TSK` and `USR` are sent by this client.
- **GUI client**: a graphical client for user interaction. It shows the map, the obstacles, the drones, and the finish position of the user's own task. The arrow keys control the drone. The client handles collision logic against obstacles. There is no drone-to-drone collision and a collision does not disconnect a drone. This client also allows user to send chat messages. The user can press `Enter` to focus on the chat input and press `Enter` again to send a message. Press `Esc` to leave the chat input and focus on the map. Arrow keys input is not recorded while focusing on the chat panel.

## Drone life cycle

- When a user is registered with `USR`, a drone is created with status `Idle`. The client receives its drone ID in the reply, but the drone is not shown on the map yet.
- When the coordinator assigns a task, the status changes to `Started`. The server sends `TSK` to the drone's client and broadcasts `STT` and `POS` to all registered clients. The drone appears at the start position of the task. A drone that already has a task cannot be assigned a new one (the coordinator gets an `ERR`).
- When the reported drone position is within `FINISH_THRESHOLD` of the finish position, the status changes to `Completed`. The drone stays on the map where it finished for the clients that are connected at that moment. The next task starts from its current position. A client that connects later does not see a `Completed` drone. A completed drone becomes visible for a newly connected client when it is assigned a new task.
- When a client disconnects, it is removed from the server's `clients` map. Its drone is also removed and the server broadcasts `STT <drone_id> Disconnected`.

## Program logic
 
- Task finish positions are random. They keep a clearance of 6 map units from every obstacle centre (3 obstacle radius + 2 drone collision radius + 1 buffer) and at least 3 map units from every drone's current position and every other drone's finish position. The server gives up generating random finish positions after 100 attempts and replies with `ERR` if cannot find valid coordinates.
- The map has 5 random obstacles. Obstacles can overlap each other.
- Obstacle collision is simulated on the client. The server does not check it.
- The first task of every drone starts at the corner (3, 3), which is `EDGE_MARGIN`, because the server creates drones there. `EDGE_MARGIN` is used to prevent object sprite to be rendered outside of the map boundary. If the corner is close to an obstacle, the drone starts overlapping it and can still fly out.

### Simulation parameters
 
| Parameter | Value |
| --------- | ----- |
| Map size (default / allowed range) | 100 x 100 / 100 to 1000 per side (`--map-height`, `--map-width`) |
| Obstacle radius | 3 |
| `EDGE_MARGIN` (keep-out distance from the map edge) | 3 |
| Drone-obstacle minimum distance | 5 |
| Maximum drone speed (server limit) | 20 units/s |
| Client drone speed | 0.8 x 20 = 16 units/s, so rounding can never exceed the server limit |
| `POS` send rate | every 0.05 s, i.e. 20 Hz |

## Protocol

- The server opens one TCP port and uses TLS for all TCP traffic. The UDP socket is bound to the same port number. All message types are sent through TCP except the two UDP cases below.
- The client sends its `POS` over UDP after the UDP registration has been acknowledged and over TCP before that. The server sends `POS` to a client over UDP while that client has a live UDP registration and over TCP otherwise.
- When a client sends `USR`, the server replies with a UDP token. The client sends the token in a `UDP` message to the server as a "handshake". The server then knows the UDP address of that client and its drone and echoes the message back as an acknowledgement. `UDP` messages are only valid over UDP.
- Every UDP `POS` datagram carries a sequence number in the message ID field. Datagrams that are not newer than the last accepted one are dropped so drone positions do not jump back and forth. The sequence is checked per client at the server and per drone at the client.
- If the server has not received any UDP datagram from a client for 30 seconds, it sends `POS` to that client over TCP instead. This also happens while a client is idle even though its UDP path still works. As soon as the client sends a UDP datagram again, the server returns to UDP.
- TLS is not used for UDP.
- TLS uses `rustls` with the `ring` crypto provider and no client certificates. The clients only trust the root CA from the given file and check the server name against the certificate. The server gives each TLS handshake 5 seconds.


# Project Structure

The project contains three main crates: `server`, `client`, `common` with their source files shown in the tree format below. 
```bash
server
├── Cargo.toml
├── cert
│   ├── server.crt
│   └── server.key
├── src
│   ├── client.rs            # per-client state: username, channels, drone, UDP token and address
│   ├── client_task.rs       # tokio task that reads, parses and dispatches messages of one connection
│   ├── drone.rs             # drone state, task assignment, position update and task completion check
│   ├── helpers.rs           # position update, POS broadcast grouping, coordinator lookup, force disconnect
│   ├── lib.rs
│   ├── main.rs              # argument parsing, TLS setup, TCP accept loop, UDP task startup
│   ├── map.rs               # map and obstacle structs, random free position, map initialization
│   ├── message_handlers.rs  # handler function for each message type that the server accepts
│   ├── metric.rs            # server metrics struct
│   ├── protocol.rs          # send, broadcast and timed frame-read functions
│   ├── shared_state.rs      # server state shared by all tasks, mutex helper
│   ├── udp.rs               # UDP receive task, token registration and UDP POS handling
│   └── validators.rs        # username, position, velocity and map-size validation
└── tests
    ├── integration.rs       # integration tests with multiple concurrent clients
```

```bash
client
├── Cargo.toml
├── assets                  # textures 
├── cert
│   ├── local_rootCA.crt
└── src
    ├── bin
    │   ├── coordinator.rs  # CLI coordinator client for task assignment
    ├── chat_panel.rs       # chat state and drawing of the chat panel
    ├── input.rs            # keyboard input (arrow keys and chat keys)
    ├── lib.rs
    ├── main.rs             # GUI client: window, game loop, starts the network thread
    ├── network.rs          # TCP/TLS and UDP communication with the server (network thread)
    ├── render.rs           # drawing of map, obstacles, drones and HUD
    ├── connection.rs       # functions used by both GUI and coordinator for server connection
    ├── udp.rs              # UDP socket wrapper (register, send POS, receive) and sequence-number check
    └── world.rs            # world and drone state, client-side movement, collision and smoothing
```

`common` crate stores constants, structs and functions used by both server and client. 

```bash
common
├── Cargo.toml
└── src
    ├── lib.rs
    ├── logic.rs    # simulation constants, drone status and task
    ├── message.rs  # frame format, message types, frame and datagram parsing
    └── payload.rs  # message payload structs with parsing and formatting
```

`http-client` crate is a special crate used only to deploy the project server container to the course server.

# Libraries

- `macroquad`: graphical interface of the GUI client (window, drawing, keyboard input).
- `serde` and `serde_json`: serializing the `LST` and `MET` JSON payloads and the drone status.
- `tokio`: asynchronous runtime for concurrent clients, TCP, UDP, timers and channels.
- `tokio-util`: `CancellationToken` to stop the tasks of a client that the server disconnects.
- `rustls` and `tokio-rustls`: TLS for TCP streams (`ring` crypto provider). `rustls` loads the certificates, `tokio-rustls` wraps the streams.
- `clap`: command-line argument parsing.
- `tracing` and `tracing-subscriber`: logging with the `RUST_LOG` filter.
- `rand` and `stdrandom`: random obstacle and finish positions, message IDs and UDP tokens.


# Handling concurrent clients

## Server

Tokio runtime is used to handle concurrent clients asynchronously.
 
- **One task per connection** -- The accept loop spawns a task for each client. The TLS handshake runs inside that task with a 5 second deadline so a slow client cannot block the accept loop. The socket is split into a read half and a write half and the write half has its own task. Other tasks never write to a socket. They push messages to the client's bounded channel (64 messages) and the writer task sends them, with a 5 second timeout per write.
- **Reading** -- The read loop waits for the first byte without timeout (an idle client is fine) then reads the rest of the frame. The whole frame must arrive within 5 seconds. One deadline covers the whole frame so a trickle of bytes cannot keep extending it. The server then validates and parses the frame into a `ProtocolMessage` and calls the handler for its type.
- **UDP** -- One dedicated task receives all datagrams on the shared UDP socket. Registration looks up the client by token and `POS` looks up the client by source address. Broadcasts use non-blocking `try_send_to` so a slow receiver cannot block the sender.
- **Shared state** -- `SharedState` holds the clients, map, metrics and channel list behind `std::sync::Mutex` and the client and drone ID counters as atomics. A helper (`lock_or_recover`) logs and recovers from a poisoned mutex so one panicking task does not bring down the others.
- **Slow or broken clients** -- Broadcasts use `try_send`. If a client's channel is full, the message is dropped, a warning is logged and the error metric is increased. If the channel is closed (for example, the writer task ended after a write error or timeout), the server cancels the client's token. The read loop of that client stops, the client is removed from the state and `STT Disconnected` is broadcast. This happens even if that client is not the sender of the message that was being processed.
- **Cleanup** -- Any error that requires dropping a connection breaks out of the read loop. The server then removes the client from the shared state and if the client had a drone, broadcasts `STT <drone_id> Disconnected`.

## GUI Client

- Macroquad owns the main thread. The network runs on a second OS thread with a single-threaded Tokio runtime, so a network delay cannot freeze the window.
- The game loop sends commands (`USR`, `MSG`, `POS`) to the network thread over an unbounded channel. The network thread sends events (received messages, disconnect) back over a bounded channel (64). Every frame the game loop drains all pending events, handles the keyboard, updates the world and draws. `POS` is sent at 20 Hz, not every frame.
- The network thread uses one `select!` loop over: commands from the GUI, the UDP token from the TCP reader task, the 2 second UDP registration retry timer, incoming UDP datagrams, and the end of the TCP reader task. A separate task reads TCP frames. The client also checks the UDP sequence numbers per drone.
- Remote drones are extrapolated from their last velocity for at most 0.25 s without an update, and corrections are smoothed (time constant $0.1$ s). Large corrections (more than 5 map units) are shown immediately.

## Coordinator client
 
The coordinator uses a single-threaded Tokio runtime. One `select!` loop waits for operator input on stdin, the end of the TCP reader task, and Ctrl-C. On exit it sends a TLS close notification and gives the server up to 2 seconds to answer.

# Protocol Messages

The protocol messages use a common format: Message length - Message ID - Message Type - Payload. 

The 12-byte header include a 4-byte big-endian length (including the header itself), a 4-byte big-endian ID, and a 4-byte type (3 letters plus a space). The message maximum length is 4096 bytes and the payload is in UTF-8. Over UDP, one datagram holds exactly one message.

**Message IDs**
 
- A reply to a request uses the ID of the request message.
- Server-initiated messages use a random ID or a per-client counter for broadcasts.
- In `POS` messages sent by the server, the ID is a sequence number per source drone. In `POS` messages sent by the client over UDP, the ID is the client's datagram sequence number (starting from 1).
- `UDP` registration messages use ID 0.

## Server -> Client

| Message Type | Payload | Description | 
| ------------ | ------- | ----------- | 
| TST          | optional \<payload> | echo the `TST` message sent from the client |
| MET | {"connections_total":0,"messages_received":0,"errors":0} | reply to MET with the server metrics as a JSON string|
|USR| \<username> \<drone_id> \<udp_token>| reply to a successful registration. `drone_id` is `0` for the coordinator, which has no drone|
|MSG| \<sender> \<channel> \<chat_content>| chat message broadcast to all registered clients in the channel including the sender|
|TSK| \<drone_id> \<start_x> \<start_y> \<finish_x> \<finish_y>| sent to the client of the assigned drone. The coordinator gets an echo of its own request (`TSK <drone_id>` only)|
|POS| \<drone_id> \<position_x> \<position_y> \<velocity_x> \<velocity_y>| position update of a drone, sent to all registered clients except the source client (over UDP if the receiver has a live UDP registration, otherwise over TCP). When a task starts, the first `POS` at the start position is sent over TCP to every client including the assigned drone's client|
|STT| \<drone_id> \<status> |status of a drone: `Idle`, `Started`, `Completed` or `Disconnected`. `Started`, `Completed` and `Disconnected` are broadcast to all registered clients. `Idle` is sent only to the coordinator when a new drone registers while the coordinator is connected |
|LST| {"\<drone_id>":"\<drone_status>"}|JSON object with all connected drones and their status, for example `{"1":"Idle","2":"Started"}`|
|MAP| \<height> \<width> \<number_of_obstacles> | map details, sent to every new connection|
|OBS| \<position_x> \<position_y> |position of one obstacle, sent to every new connection|
|UDP| \<token>|echo of the client's `UDP` message as acknowledgement that the UDP registration succeeded (sent over UDP)|
|ERR| \<error_message> | the server could not process the request of the client |

## Drone GUI Client -> Server

| Message Type | Payload | Description | 
| ------------ | ------- | ----------- | 
| USR | \<username> | register the username|
|MSG| \<channel> \<chat_content> | send a chat message to all clients in the channel|
|POS| \<drone_id> \<position_x> \<position_y> \<velocity_x> \<velocity_y> |position of the client's own drone. Sent over UDP after the registration is acknowledged, over TCP before that|
|UDP| \<token>| register the UDP address with the token from the `USR` reply. Sent over UDP and repeated every 2 seconds until the echo arrives then about every 10 seconds as a keepalive|

## Coordinator Client -> Server

| Message Type | Payload | Description | 
| ------------ | ------- | ----------- | 
| TST | optional \<payload> | ping the server to test connection|
| USR | \<username> |register as `coordinator` (done automatically at startup)| 
| TSK | \<drone_id> |assign a new task with a random finish position to the drone|
| LST | none | request the list of connected drones| 


`TST`, `LST` and `MET` are handled by the server for any client without registration. `MET` is supported by the server but the two included clients do not send it.

## Input validation

- `USR`: the username must not be empty or contain whitespace, must not be taken and the client must not be registered already. `coordinator` is a reserved name. The client that registers with it becomes the coordinator and gets no drone.
- `MSG`: the sender must be registered, the payload needs both a channel and content and the only channel available for this project scope is `general`.
- `TSK`: only the coordinator can send it. The drone ID must belong to a connected drone that has no active task and the server must generate a free finish position.
- `POS`:
  - All fields must be present and parse and the floating-point values must be finite (no `NaN` or infinity).
  - The position must stay inside the map with the edge margin: 3 <= x <= map_width - 3 and 3 <= y <= map_height - 3. This keeps drone and obstacle sprites rendering inside the map.
  - The drone ID must be the ID of the sender's own drone.
  - A `POS` from a drone without a task is ignored.

## Error handling
 
| Situation | Response | Connection |
| --------- | -------- | ---------- |
| Length field outside 12...4096 | `ERR` | closed |
| Unknown message type or payload that is not valid UTF-8 | `ERR` with the request ID | closed |
| Frame not completed within 5 s or client disconnects in the middle of a frame | none (logged, add error metric) | closed |
| Message type the server does not accept from clients | none (logged) | closed |
| Invalid `USR`, `MSG`, `TSK` or `POS` (over TCP) | `ERR` with the request ID | kept open |
| Invalid `POS` over UDP | none, the datagram is dropped (debug log) | not applicable |
| Unknown token in `UDP` | none (warning log) | not applicable |

# Testing

- **Unit tests** are in `common/message.rs` and `common/payload.rs`.
- **Integration tests** are in `server/tests/integration.rs`. They run `client_task` on in-memory streams so TLS is not part of these tests.
- **Manual tests**: the server and clients were run together and messages were sent by hand. The GUI client was tested with several clients running at the same time to check the drone position updates. TLS was tested only manually with the local root CA. Wireshark was used to verify that the UDP handshake succeeds and that `POS` messages travel over UDP.

# Development Practice
 
The program was developed and tested on Linux with `Cargo` version 1.99.0 and requires edition 2024 (Rust 1.90 or newer).
 
AI (specifically Claude chat) was used for programming the GUI client and the simulation logic including geometry, physics and graphic rendering. AI was also used for refactoring and for writing tests. Code generated by AI was reviewed before adding to the codebase.

# Run the program

Add the required TLS certificate files and keys to `cert` folder:
- Follow [the course instruction](https://pasisa.github.io/pronets/security/) to create a local root CA and a server certificate. In `server.cnf`, `aternative_names` should include `localhost` as a DNS and `0.0.0.0` and `127.0.0.1` as IP addresses. The host in the client's `HOST:PORT` argument is checked against this list.
- In `client` folder, create a new directory `cert` and add `local_rootCA.crt` file there. 
- In `server` folder, create a new directory `cert` and add `server.crt` and `server.key` files there. 

Start the server first, then the coordinator, then the GUI clients. Run the client commands from the `client` folder because the default certificate path and the `assets` folder are relative to it.

## Run the server
```bash
cd server
cargo run -- <PORT> # start server with default map size and default certificate and key file paths
```

If the file names or paths to `server.crt` and `server.key` files are different, use the arguments `--cert <CERT_FILE_PATH>` and `--key <KEY_FILE_PATH>` to override the default paths when staring the server. `map-height` and `map-width` arguments override the default map size.

```bash
cargo run -- <PORT> --map-height <HEIGHT> --map-width <WIDTH> --cert <CERT_FILE_PATH> --key <KEY_FILE_PATH> 
```

## Run the coordinator client
```bash
cd client
cargo run -p client --bin coordinator -- localhost:<SERVER_PORT>
```

If the file name or path of CA file is different, use the argument `--cert \<CA_FILE_PATH>` to override the default path when starting a client.

```bash
cargo run -p client --bin coordinator -- localhost:<SERVER_PORT> --cert <CERT_FILE_PATH>
```
When the client is running, type `tsk <drone_id>`, `lst` or `tst [text]` and press Enter. Use Ctrl-C to quit.

## Run the GUI client
```bash
cargo run -p client --bin client -- localhost:<SERVER_PORT> --username <USERNAME>
```

If the file name or path of CA file is different, use the argument `--cert \<CA_FILE_PATH>` to override the default path when starting a client.

```bash
cargo run -p client --bin client -- localhost:<SERVER_PORT> --username <USERNAME> --cert <CERT_FILE_PATH>
```
The server address defaults to `localhost:2000` for both clients. The drone shows up on the map after the coordinator has assigned a task to it (`lst` shows its ID).

## Run tests
```bash
cargo test
```

# Reflections

## What I learnt

- Rust programming
- How TCP and UDP connections are established and how TLS is applied to TCP for client and server
- How to send and receive messages through mpsc channels
- How to read bytes from network frames and handle cases like partial frames or invalid bytes
- How to handle concurrent client connections with asynchronous and non-blocking I/O
- How to handle shared data with mutexes and atomic reference counters to avoid data races and deadlocks

## What can be improved in the project

- UDP does not use TLS or DTLS so messages including the UDP token are sent in plain text. 
- The server trusts the position that a client reports. It checks the bounds, the speed value and the ownership but not obstacle collisions or how far the drone jumped so a modified client can teleport to the finish. The server could simulate more of the logic to prevent cheating.
- All first tasks start in the corner (3, 3) so several new drones can start on top of each other. 
- There is no authentication. The first client that registers with the name `coordinator` becomes the coordinator. A GUI client started with this username still renders the map but cannot assign tasks to itself and no real coordinator can register while it is connected.
- The map always has 5 random obstacles and there is only one chat channel with no implementation for adding more channels.
- More unit tests are needed for the server (`validators`, `drone`, handlers) and for the client's world logic.
- If I started the project again, I would write more tests during the implementation based on the bugs that appeared in the process.

# Self Evaluation

- **Documentation**: this document describes the scope, structure, libraries, concurrency, all protocol messages, testing, tools and how to run the project and it lists the known shortcomings.
- **Code clarity and structure**: the code is split into modules by responsibility (state, handlers, validation, protocol, UDP, rendering, input), shared code is in `common` and each message type has its own handler function. 
- **Functionality**: the server handles multiple simultaneous clients with one task per client and bounded queues. Errors from clients are answered with `ERR` or lead to the disconnection of that client only and a poisoned mutex is recovered instead of stopping the server. The main weaknesses are the trusted client positions and a small number of tests for the server logic.
- **Communication**: all TCP traffic uses TLS. UDP is used for the real-time `POS` updates with a token handshake, sequence numbers and a TCP fallback.

