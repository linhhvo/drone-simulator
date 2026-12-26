use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use common::{
    logic::{DroneStatus, Task},
    message::{
        HEADER_LENGTH, MAX_MSG_LENGTH, MsgType, ProtocolMessage, parse_datagram, parse_message,
    },
    payload::{TskPayload, UsrReply},
};
use server::{
    client_task::client_task, message_handlers::handle_pos, shared_state::SharedState,
    udp::udp_task,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, Interest, duplex},
    net::UdpSocket,
    task::JoinSet,
    time::{Instant, timeout},
};

const WAIT: Duration = Duration::from_secs(2);
const QUIET: Duration = Duration::from_millis(50);
const BUFFER: usize = 256;

#[derive(Default)]
struct Server {
    state: Arc<SharedState>,
    sessions: JoinSet<(u64, io::Result<()>)>,
    udp: JoinSet<()>,
}

async fn scenario(run: impl AsyncFnOnce(&mut Server)) {
    timeout(Duration::from_secs(10), async {
        let mut server = Server::default();
        run(&mut server).await;
        while !server.sessions.is_empty() {
            server.next_closed().await;
        }
        assert!(server.state.clients.lock().unwrap().is_empty());
        server.udp.abort_all();
        while let Some(result) = server.udp.join_next().await {
            assert!(result.unwrap_err().is_cancelled(), "UDP task panicked");
        }
    })
    .await
    .expect("scenario exceeded its deadline");
}

impl Server {
    fn open(&mut self, id: u64) -> DuplexStream {
        let (tcp, server_end) = duplex(BUFFER);
        let addr = format!("127.0.0.1:{}", 40_000 + id).parse().unwrap();
        self.state.metrics.lock().unwrap().add_connection();
        let state = self.state.clone();
        self.sessions
            .spawn(async move { (id, client_task(id, state, server_end, addr).await) });
        tcp
    }

    async fn register(&mut self, id: u64, name: &str) -> (DuplexStream, UsrReply) {
        let mut tcp = self.open(id);
        send_tcp(&mut tcp, MsgType::Usr, 1, name).await;
        let reply = reply(&mut tcp, MsgType::Usr, 1)
            .await
            .payload
            .parse::<UsrReply>()
            .unwrap();
        assert_eq!(reply.username, name);
        (tcp, reply)
    }

    async fn next_closed(&mut self) -> u64 {
        let (id, result) = within("session cleanup", self.sessions.join_next())
            .await
            .unwrap()
            .expect("session panicked");
        result.unwrap();
        assert!(!self.state.clients.lock().unwrap().contains_key(&id));
        id
    }

    fn assign(&self, id: u64) {
        self.state
            .clients
            .lock()
            .unwrap()
            .get_mut(&id)
            .unwrap()
            .assign_task(Task::new(0.0, 0.0, 90.0, 90.0))
            .unwrap();
    }

    fn assert_progress(&self, id: u64, x: f32, y: f32) {
        let drone = self.state.clients.lock().unwrap()[&id].drone.unwrap();
        assert_eq!(
            (drone.x, drone.y, drone.status),
            (x, y, DroneStatus::Started)
        );
        assert!(drone.current_task.is_some());
    }

    async fn start_udp(&mut self) -> SocketAddr {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let addr = socket.local_addr().unwrap();
        self.state.udp_socket.set(socket.clone()).unwrap();
        self.udp.spawn(udp_task(socket, self.state.clone()));
        addr
    }
}

async fn within<T>(operation: &str, future: impl Future<Output = T>) -> T {
    timeout(WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {operation}"))
}

async fn read_frame(s: &mut DuplexStream) -> ProtocolMessage {
    within("TCP frame", async {
        let mut len = [0u8; 4];
        s.read_exact(&mut len).await.unwrap();
        let n = u32::from_be_bytes(len) as usize;
        assert!(
            (HEADER_LENGTH..=MAX_MSG_LENGTH).contains(&n),
            "invalid frame length {n}"
        );
        let mut buf = vec![0u8; n];
        buf[..4].copy_from_slice(&len);
        s.read_exact(&mut buf[4..]).await.unwrap();
        parse_message(&buf).unwrap()
    })
    .await
}

async fn send_tcp(s: &mut DuplexStream, t: MsgType, id: u32, payload: &str) {
    let m = ProtocolMessage::new(t, id, payload).unwrap();
    within("TCP write", s.write_all(&m.to_bytes()))
        .await
        .unwrap();
}

async fn bind_udp(server: SocketAddr, token: u64) -> UdpSocket {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    sock.connect(server).await.unwrap();
    register_udp(&sock, token).await;
    sock
}

async fn register_udp(sock: &UdpSocket, token: u64) {
    let reg = ProtocolMessage::new(MsgType::Udp, 0, token.to_string()).unwrap();
    within("UDP registration", sock.send(&reg.to_bytes()))
        .await
        .unwrap();
    let ack = recv_udp(sock).await;
    assert_eq!(
        (ack.message_type, ack.payload),
        (MsgType::Udp, token.to_string())
    );
}

async fn recv_udp(sock: &UdpSocket) -> ProtocolMessage {
    let mut buf = [0u8; MAX_MSG_LENGTH];
    let n = within("UDP datagram", sock.recv(&mut buf)).await.unwrap();
    parse_datagram(&buf[..n]).unwrap()
}

async fn reply(tcp: &mut DuplexStream, kind: MsgType, id: u32) -> ProtocolMessage {
    let msg = read_frame(tcp).await;
    assert_eq!((msg.message_type, msg.id), (kind, id), "{}", msg.payload);
    msg
}

async fn expect(tcp: &mut DuplexStream, kind: MsgType, payload: &str) {
    let msg = read_frame(tcp).await;
    assert_eq!((msg.message_type, msg.payload.as_str()), (kind, payload));
}

async fn echo(tcp: &mut DuplexStream) {
    send_tcp(tcp, MsgType::Tst, 99, "alive").await;
    assert_eq!(reply(tcp, MsgType::Tst, 99).await.payload, "alive");
}

async fn quiet_and_alive(tcp: &mut DuplexStream) {
    if let Ok(result) = timeout(QUIET, tcp.read(&mut [0])).await {
        panic!("expected a quiet, open TCP session, read returned {result:?}");
    }
    echo(tcp).await;
}

async fn quiet_udp(socket: &UdpSocket) {
    if let Ok(frame) = timeout(QUIET, recv_udp(socket)).await {
        panic!("unexpected UDP frame {frame:?}");
    }
}

async fn send_pos(socket: &UdpSocket, seq: u32, payload: &str) {
    let frame = ProtocolMessage::new(MsgType::Pos, seq, payload)
        .unwrap()
        .to_bytes();
    assert_eq!(
        within("send POS", socket.send(&frame)).await.unwrap(),
        frame.len()
    );
}

#[tokio::test]
async fn tst_echo_is_exact_and_keeps_framing() {
    scenario(async |server| {
        let (mut tcp, _) = server.register(1, "cookie").await;
        let first = ProtocolMessage::new(MsgType::Tst, 5, "hi hi   ").unwrap();
        let second = ProtocolMessage::new(MsgType::Tst, 6, "second").unwrap();
        let bytes = first.to_bytes();
        for part in [&bytes[..2], &bytes[2..13], &bytes[13..]] {
            within("partial write", tcp.write_all(part)).await.unwrap();
            tokio::task::yield_now().await;
        }
        within("second frame", tcp.write_all(&second.to_bytes()))
            .await
            .unwrap();
        assert_eq!(read_frame(&mut tcp).await, first);
        assert_eq!(read_frame(&mut tcp).await, second);
    })
    .await;
}

#[tokio::test]
async fn malformed_frame_disconnects_only_the_offender() {
    scenario(async |server| {
        let (mut bad, _) = server.register(1, "bad").await;
        let (mut healthy, _) = server.register(2, "healthy").await;
        let mut frame = ProtocolMessage::new(MsgType::Tst, 7, "")
            .unwrap()
            .to_bytes();
        frame[8..12].copy_from_slice(b"BAD ");
        within("malformed frame write", bad.write_all(&frame))
            .await
            .unwrap();
        reply(&mut bad, MsgType::Err, 7).await;
        assert_eq!(server.next_closed().await, 1);
        assert_eq!(within("TCP EOF", bad.read(&mut [0])).await.unwrap(), 0);
        quiet_and_alive(&mut healthy).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn incomplete_frame_times_out_even_when_the_peer_stays_connected() {
    scenario(async |server| {
        let (mut idle, _) = server.register(2, "idle").await;
        let (mut tcp, _) = server.register(1, "coordinator").await;
        let frame = ProtocolMessage::new(MsgType::Tst, 2, "unfinished")
            .unwrap()
            .to_bytes();
        let start = Instant::now();
        within("first byte", tcp.write_all(&frame[..1]))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        within("trickle", tcp.write_all(&frame[1..4]))
            .await
            .unwrap();
        let n = timeout(Duration::from_secs(4), tcp.read(&mut [0]))
            .await
            .expect("server left an incomplete frame open")
            .unwrap();
        assert_eq!(n, 0, "expected EOF");
        assert!(
            start.elapsed() >= Duration::from_secs(5),
            "premature disconnect"
        );
        assert_eq!(server.next_closed().await, 1);
        echo(&mut idle).await;
    })
    .await;
}

#[tokio::test]
async fn repeated_disconnects_release_the_username_and_client_state() {
    scenario(async |server| {
        let mut previous = 0;
        for id in 1..=3 {
            let (mut tcp, _) = server.register(id, "pilot").await;
            send_tcp(&mut tcp, MsgType::Met, 2, "").await;
            let response = reply(&mut tcp, MsgType::Met, 2).await;
            let snapshot: server::metric::Metric = serde_json::from_str(&response.payload).unwrap();
            assert_eq!(snapshot.connections_total, id as u32);
            assert!(snapshot.messages_received >= previous + 2);
            previous = snapshot.messages_received;
            if id == 2 {
                stall_writer(&mut tcp).await;
            } else if id == 3 {
                quiet_and_alive(&mut tcp).await;
            }
            drop(tcp);
            assert_eq!(server.next_closed().await, id);
            assert!(server.state.clients.lock().unwrap().is_empty());
        }
    })
    .await;
}

#[tokio::test]
async fn mid_flight_disconnect_leaves_the_other_drone_free_to_finish() {
    scenario(async |server| {
        let (mut a, first) = server.register(1, "first").await;
        let (mut b, second) = server.register(2, "second").await;
        server.assign(1);
        server.assign(2);
        send_tcp(
            &mut a,
            MsgType::Pos,
            2,
            &format!("{} 12 20 0 0", first.drone_id),
        )
        .await;
        echo(&mut a).await;
        server.assert_progress(1, 12.0, 20.0);
        drop(a);
        assert_eq!(server.next_closed().await, 1);
        quiet_and_alive(&mut b).await;

        let id = second.drone_id;
        send_tcp(&mut b, MsgType::Pos, 3, &format!("{id} 90 90 0 0")).await;
        expect(&mut b, MsgType::Stt, &format!("{id} Completed")).await;
        quiet_and_alive(&mut b).await;
    })
    .await;
}

#[tokio::test]
async fn only_supervisor_receives_udp_and_fallback_telemetry() {
    scenario(async |server| {
        let (mut a, first) = server.register(1, "first").await;
        let (mut b, second) = server.register(2, "second").await;
        let (mut monitor, supervisor) = server.register(3, "supervisor").await;
        let (mut control, _) = server.register(4, "coordinator").await;
        server.assign(1);
        let id = first.drone_id;

        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let addr = socket.local_addr().unwrap();
        let reader = UdpSocket::from_std(socket.try_clone().unwrap()).unwrap();
        server
            .udp
            .spawn(udp_task(Arc::new(reader), server.state.clone()));
        let source = bind_udp(addr, first.udp_token).await;
        let other = bind_udp(addr, second.udp_token).await;
        let destination = bind_udp(addr, supervisor.udp_token).await;

        let writer = Arc::new(UdpSocket::from_std(socket).unwrap());
        server.state.udp_socket.set(writer.clone()).unwrap();
        let readiness = writer.try_io(Interest::WRITABLE, || Ok(()));
        assert_eq!(readiness.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        let blocked = ProtocolMessage::new(MsgType::Pos, 1, format!("{id} 10 20 0 0")).unwrap();
        let tx = server.state.clients.lock().unwrap()[&1].tx();
        // Poll once before the reactor can make the socket writable.
        let mut send = std::pin::pin!(handle_pos(&server.state, blocked, &tx, 1));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert_eq!(send.as_mut().poll(&mut cx), std::task::Poll::Ready(Ok(())));
        server.assert_progress(1, 10.0, 20.0);
        within("UDP writable", writer.writable()).await.unwrap();

        let live = format!("{id} 12 20 0 0");
        send_pos(&source, 2, &live).await;
        let received = recv_udp(&destination).await;
        assert_eq!(
            (received.message_type, received.payload),
            (MsgType::Pos, live)
        );
        quiet_and_alive(&mut monitor).await;

        server
            .state
            .clients
            .lock()
            .unwrap()
            .get_mut(&3)
            .unwrap()
            .udp_last_seen = Some(std::time::Instant::now() - Duration::from_secs(31));
        let fallback = format!("{id} 13 20 0 0");
        send_pos(&source, 3, &fallback).await;
        expect(&mut monitor, MsgType::Pos, &fallback).await;
        for socket in [&source, &other, &destination] {
            quiet_udp(socket).await;
        }
        for tcp in [&mut a, &mut b, &mut control, &mut monitor] {
            quiet_and_alive(tcp).await;
        }
    })
    .await;
}

async fn status_and_position(tcp: &mut DuplexStream, status: &str, position: &str) {
    let a = read_frame(tcp).await;
    let b = read_frame(tcp).await;
    let (stt, pos) = if a.message_type == MsgType::Stt {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(
        (stt.message_type, stt.payload.as_str()),
        (MsgType::Stt, status)
    );
    assert_eq!(
        (pos.message_type, pos.payload.as_str()),
        (MsgType::Pos, position)
    );
}

#[tokio::test]
async fn task_lifecycle_routes_messages_to_the_correct_roles() {
    async fn assign_task(
        control: &mut DuplexStream,
        drone: &mut DuplexStream,
        monitor: &mut DuplexStream,
        id: u32,
        request: u32,
        start: (f32, f32),
    ) -> Task {
        send_tcp(control, MsgType::Tsk, request, &id.to_string()).await;
        let assignment = read_frame(drone).await;
        assert_eq!(assignment.message_type, MsgType::Tsk);
        let delivery = assignment.payload.parse::<TskPayload>().unwrap();
        assert_eq!(delivery.drone_id, id);
        let task = delivery.task;
        assert_eq!((task.start_x, task.start_y), start);
        let started = format!("{id} Started");
        expect(drone, MsgType::Stt, &started).await;
        expect(control, MsgType::Stt, &started).await;
        let accepted = reply(control, MsgType::Tsk, request).await;
        assert_eq!(accepted.payload, id.to_string());
        status_and_position(
            monitor,
            &started,
            &format!("{id} {} {} 0 0", start.0, start.1),
        )
        .await;
        task
    }

    scenario(async |server| {
        let (mut unrelated, other) = server.register(1, "observer_drone").await;
        let (mut monitor, _) = server.register(2, "supervisor").await;
        let (mut control, _) = server.register(3, "coordinator").await;
        let (mut drone, pilot) = server.register(4, "pilot").await;
        let id = pilot.drone_id;
        for tcp in [&mut control, &mut monitor] {
            expect(tcp, MsgType::Stt, &format!("{id} Idle pilot")).await;
        }
        send_tcp(&mut control, MsgType::Tsk, 7, "9999").await;
        reply(&mut control, MsgType::Err, 7).await;

        let task = assign_task(&mut control, &mut drone, &mut monitor, id, 2, (0.0, 0.0)).await;
        send_tcp(&mut control, MsgType::Tsk, 3, &id.to_string()).await;
        reply(&mut control, MsgType::Err, 3).await;

        let arrival = format!("{id} {} {} 0 0", task.fin_x, task.fin_y);
        send_tcp(&mut drone, MsgType::Pos, 4, &arrival).await;
        let completed = format!("{id} Completed");
        expect(&mut drone, MsgType::Stt, &completed).await;
        expect(&mut control, MsgType::Stt, &completed).await;
        status_and_position(&mut monitor, &completed, &arrival).await;

        let parked = (task.fin_x, task.fin_y);
        assign_task(&mut control, &mut drone, &mut monitor, id, 5, parked).await;
        quiet_and_alive(&mut drone).await;
        drop(drone);
        assert_eq!(server.next_closed().await, 4);
        for tcp in [&mut control, &mut monitor] {
            expect(tcp, MsgType::Stt, &format!("{id} Disconnected")).await;
        }
        send_tcp(&mut control, MsgType::Lst, 6, "").await;
        let list = reply(&mut control, MsgType::Lst, 6).await;
        let fleet: serde_json::Value = serde_json::from_str(&list.payload).unwrap();
        assert_eq!(
            fleet,
            serde_json::json!({ (other.drone_id.to_string()): ["observer_drone", "Idle"] })
        );
        for tcp in [&mut control, &mut monitor, &mut unrelated] {
            quiet_and_alive(tcp).await;
        }
    })
    .await;
}

async fn stall_writer(tcp: &mut DuplexStream) -> Vec<u8> {
    let frame = ProtocolMessage::new(MsgType::Tst, 51, "x".repeat(BUFFER * 2))
        .unwrap()
        .to_bytes();
    within("start echo", tcp.write_all(&frame)).await.unwrap();
    let mut prefix = [0; 4];
    within("echo prefix", tcp.read_exact(&mut prefix))
        .await
        .unwrap();
    assert_eq!(prefix, frame[..4]);
    frame[4..].to_vec()
}

#[tokio::test]
async fn slow_supervisor_keeps_latest_positions_and_prioritizes_control() {
    scenario(async |server| {
        let (mut a, first) = server.register(1, "first").await;
        let (mut b, second) = server.register(2, "second").await;
        let (mut monitor, _) = server.register(3, "supervisor").await;
        let (mut control, _) = server.register(4, "coordinator").await;
        server.assign(1);
        server.assign(2);
        let tail = stall_writer(&mut monitor).await;
        for i in 1..=100 {
            send_tcp(
                &mut a,
                MsgType::Pos,
                i,
                &format!("{} {i} 10 0 0", first.drone_id),
            )
            .await;
            send_tcp(
                &mut b,
                MsgType::Pos,
                i,
                &format!("{} {i} 20 0 0", second.drone_id),
            )
            .await;
        }
        echo(&mut a).await;
        echo(&mut b).await;
        server.assert_progress(1, 100.0, 10.0);
        server.assert_progress(2, 100.0, 20.0);
        drop(a);
        assert_eq!(server.next_closed().await, 1);
        let left = format!("{} Disconnected", first.drone_id);
        expect(&mut control, MsgType::Stt, &left).await;
        send_tcp(&mut control, MsgType::Lst, 8, "").await;
        let list = reply(&mut control, MsgType::Lst, 8).await;
        let fleet: serde_json::Value = serde_json::from_str(&list.payload).unwrap();
        assert_eq!(
            fleet,
            serde_json::json!({ (second.drone_id.to_string()): ["second", "Started"] })
        );

        let arrival = format!("{} 90 90 0 0", second.drone_id);
        send_tcp(&mut b, MsgType::Pos, 101, &arrival).await;
        let done = format!("{} Completed", second.drone_id);
        expect(&mut b, MsgType::Stt, &done).await;
        expect(&mut control, MsgType::Stt, &done).await;

        // Sending another large request forces the reader to handle the small one first.
        send_tcp(&mut monitor, MsgType::Tst, 52, "query").await;
        let padding = "y".repeat(BUFFER);
        send_tcp(&mut monitor, MsgType::Tst, 53, &padding).await;
        let mut rest = vec![0; tail.len()];
        within("finish echo", monitor.read_exact(&mut rest))
            .await
            .unwrap();
        assert_eq!(rest, tail);
        expect(&mut monitor, MsgType::Stt, &left).await;
        expect(&mut monitor, MsgType::Stt, &done).await;
        assert_eq!(reply(&mut monitor, MsgType::Tst, 52).await.payload, "query");
        let next = read_frame(&mut monitor).await;
        let last = read_frame(&mut monitor).await;
        let (pos, echo) = if next.message_type == MsgType::Pos {
            (next, last)
        } else {
            (last, next)
        };
        assert_eq!(
            (echo.message_type, echo.id, echo.payload),
            (MsgType::Tst, 53, padding)
        );
        assert_eq!((pos.message_type, pos.payload), (MsgType::Pos, arrival));
        quiet_and_alive(&mut monitor).await;
    })
    .await;
}

#[tokio::test]
async fn supervisor_is_unique_read_only_and_absent_from_the_fleet() {
    scenario(async |server| {
        let (mut drone, pilot) = server.register(1, "pilot").await;
        let (mut control, _) = server.register(2, "coordinator").await;
        let (mut monitor, supervisor) = server.register(3, "supervisor").await;
        assert_eq!(supervisor.drone_id, 0);
        let mut duplicate = server.open(4);
        send_tcp(&mut duplicate, MsgType::Usr, 2, "supervisor").await;
        reply(&mut duplicate, MsgType::Err, 2).await;

        let id = pilot.drone_id;
        send_tcp(&mut monitor, MsgType::Lst, 3, "").await;
        let list = reply(&mut monitor, MsgType::Lst, 3).await;
        let fleet: serde_json::Value = serde_json::from_str(&list.payload).unwrap();
        assert_eq!(
            fleet,
            serde_json::json!({ (id.to_string()): ["pilot", "Idle"] })
        );
        send_tcp(&mut monitor, MsgType::Tsk, 4, &id.to_string()).await;
        reply(&mut monitor, MsgType::Err, 4).await;
        server.assign(1);

        let forged = format!("{id} 90 90 0 0");
        send_tcp(&mut monitor, MsgType::Pos, 5, &forged).await;
        reply(&mut monitor, MsgType::Err, 5).await;
        let udp = bind_udp(server.start_udp().await, supervisor.udp_token).await;
        send_pos(&udp, 1, &forged).await;
        register_udp(&udp, supervisor.udp_token).await;
        server.assert_progress(1, 0.0, 0.0);
        let live = format!("{id} 8 9 0 0");
        send_tcp(&mut drone, MsgType::Pos, 6, &live).await;
        let update = recv_udp(&udp).await;
        assert_eq!((update.message_type, update.payload), (MsgType::Pos, live));
        for tcp in [&mut drone, &mut control, &mut monitor] {
            quiet_and_alive(tcp).await;
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn stalled_supervisor_times_out_and_replacement_gets_only_fresh_samples() {
    scenario(async |server| {
        let (mut drone, pilot) = server.register(1, "pilot").await;
        let (mut monitor, _) = server.register(2, "supervisor").await;
        let (mut control, _) = server.register(3, "coordinator").await;
        server.assign(1);
        let id = pilot.drone_id;
        let start = Instant::now();
        let tail = stall_writer(&mut monitor).await;
        send_tcp(&mut drone, MsgType::Pos, 2, &format!("{id} 10 20 0 0")).await;
        echo(&mut drone).await;
        server.assert_progress(1, 10.0, 20.0);

        let (closed, result) = timeout(Duration::from_secs(6), server.sessions.join_next())
            .await
            .expect("stalled session did not close")
            .unwrap()
            .unwrap();
        result.unwrap();
        assert_eq!(closed, 2);
        assert!(
            start.elapsed() >= Duration::from_secs(5),
            "premature disconnect"
        );
        assert!(!server.state.clients.lock().unwrap().contains_key(&2));
        let mut remaining = Vec::new();
        within("writer EOF", monitor.read_to_end(&mut remaining))
            .await
            .unwrap();
        assert!(remaining.len() < tail.len() && tail.starts_with(&remaining));
        quiet_and_alive(&mut control).await;
        quiet_and_alive(&mut drone).await;

        let (mut replacement, _) = server.register(4, "supervisor").await;
        quiet_and_alive(&mut replacement).await;
        let fresh = format!("{id} 11 22 0 0");
        send_tcp(&mut drone, MsgType::Pos, 3, &fresh).await;
        expect(&mut replacement, MsgType::Pos, &fresh).await;
        quiet_and_alive(&mut replacement).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn silent_session_expires_without_disrupting_healthy_session() {
    let mut server = Server::default();
    let (mut healthy, _) = server.register(1, "healthy").await;
    let (mut silent, original) = server.register(2, "silent").await;
    let start = Instant::now();

    for _ in 0..2 {
        tokio::time::sleep(Duration::from_secs(5)).await;
        send_tcp(&mut healthy, MsgType::Tst, 0, "").await;
        let heartbeat = reply(&mut healthy, MsgType::Tst, 0).await;
        assert!(heartbeat.payload.is_empty());
    }

    let eof = timeout(Duration::from_secs(6), silent.read(&mut [0]))
        .await
        .expect("silent session stayed open")
        .unwrap();
    assert_eq!(eof, 0);
    assert!(
        start.elapsed() >= Duration::from_secs(15),
        "premature disconnect"
    );
    assert_eq!(server.next_closed().await, 2);

    let (mut replacement, fresh) = server.register(3, "silent").await;
    assert_ne!(fresh.drone_id, original.drone_id);
    assert_ne!(fresh.udp_token, original.udp_token);
    echo(&mut healthy).await;
    echo(&mut replacement).await;
    drop((healthy, replacement));
    while !server.sessions.is_empty() {
        server.next_closed().await;
    }
    assert!(server.state.clients.lock().unwrap().is_empty());
}

#[tokio::test]
async fn invalid_positions_cannot_move_or_complete_tasks_or_reach_supervisor() {
    scenario(async |server| {
        let (mut drone, pilot) = server.register(1, "pilot").await;
        let (_other, second) = server.register(2, "second").await;
        let (mut monitor, _) = server.register(3, "supervisor").await;
        server.assign(1);
        server.assign(2);
        let id = pilot.drone_id;
        for payload in [
            format!("{} 90 90 0 0", second.drone_id),
            format!("{id} -1 50 0 0"),
            format!("{id} 50 101 0 0"),
            format!("{id} 90 90 15 15"),
        ] {
            send_tcp(&mut drone, MsgType::Pos, 2, &payload).await;
            reply(&mut drone, MsgType::Err, 2).await;
            server.assert_progress(1, 0.0, 0.0);
            server.assert_progress(2, 0.0, 0.0);
        }
        quiet_and_alive(&mut monitor).await;

        let addr = server.start_udp().await;
        let udp = bind_udp(addr, pilot.udp_token).await;
        let valid = format!("{id} 0 100 12 16");
        send_pos(&udp, 10, &valid).await;
        expect(&mut monitor, MsgType::Pos, &valid).await;
        server.assert_progress(1, 0.0, 100.0);

        let finish = format!("{id} 90 90 0 0");
        let unknown = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        unknown.connect(addr).await.unwrap();
        send_pos(&unknown, 11, &finish).await;
        register_udp(&unknown, second.udp_token).await;
        for seq in [10, 9] {
            send_pos(&udp, seq, &finish).await;
        }
        register_udp(&udp, pilot.udp_token).await;
        server.assert_progress(1, 0.0, 100.0);
        quiet_and_alive(&mut monitor).await;
        quiet_and_alive(&mut drone).await;

        let fresh = format!("{id} 100 0 0 20");
        send_pos(&udp, 11, &fresh).await;
        expect(&mut monitor, MsgType::Pos, &fresh).await;
        server.assert_progress(1, 100.0, 0.0);
    })
    .await;
}
