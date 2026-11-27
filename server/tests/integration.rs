use std::{collections::BTreeSet, net::SocketAddr, sync::Arc, time::Duration};

use common::{
    logic::Task,
    message::{MsgType, ProtocolMessage, parse_datagram, parse_message},
    payload::{PosPayload, UsrReply},
};
use server::{client_task::client_task, shared_state::SharedState, udp::udp_task};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
    net::UdpSocket,
    time::timeout,
};

fn new_state() -> Arc<SharedState> {
    Arc::new(SharedState::new(100.0, 100.0))
}

/// Read one TCP frame: 4-byte length prefix, then the rest of the message.
async fn read_frame(s: &mut DuplexStream) -> ProtocolMessage {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).await.unwrap();
    let n = u32::from_be_bytes(len) as usize;
    let mut buf = vec![0u8; n];
    buf[..4].copy_from_slice(&len);
    s.read_exact(&mut buf[4..]).await.unwrap();
    parse_message(&buf).unwrap()
}

async fn send_tcp(s: &mut DuplexStream, t: MsgType, id: u32, payload: &str) {
    let m = ProtocolMessage::new(t, id, payload).unwrap();
    s.write_all(&m.to_bytes()).await.unwrap();
}

/// Connect a `client_task`, skip the MAP/OBS greeting, send USR and return the parsed reply.
/// The returned stream must stay alive, or the server drops the client.
async fn register_over_tcp(
    state: &Arc<SharedState>,
    client_id: u64,
    name: &str,
) -> (DuplexStream, UsrReply) {
    let (mut tcp, server_end) = duplex(64 * 1024);
    let addr: SocketAddr = format!("127.0.0.1:{}", 40_000 + client_id).parse().unwrap();
    tokio::spawn(client_task(client_id, Arc::clone(state), server_end, addr));

    assert_eq!(read_frame(&mut tcp).await.message_type, MsgType::Map);
    for _ in 0..state.map.lock().unwrap().obstacles.len() {
        assert_eq!(read_frame(&mut tcp).await.message_type, MsgType::Obs);
    }

    send_tcp(&mut tcp, MsgType::Usr, 1, name).await;
    let reply = read_frame(&mut tcp).await;
    assert_eq!(reply.message_type, MsgType::Usr);
    (tcp, reply.payload.parse().unwrap())
}

/// Start the server's UDP side on a free loopback port and return its address.
async fn start_udp_server(state: &Arc<SharedState>) -> SocketAddr {
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let addr = socket.local_addr().unwrap();
    state.udp_socket.set(Arc::clone(&socket)).unwrap();
    tokio::spawn(udp_task(socket, Arc::clone(state)));
    addr
}

/// Bind a UDP socket, send the token, and wait for the server's echo (the ack).
async fn bind_udp(server: SocketAddr, token: u64) -> UdpSocket {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    sock.connect(server).await.unwrap();
    let reg = ProtocolMessage::new(MsgType::Udp, 0, token.to_string()).unwrap();
    sock.send(&reg.to_bytes()).await.unwrap();
    let ack = recv_udp(&sock).await;
    assert_eq!(
        (ack.message_type, ack.payload),
        (MsgType::Udp, token.to_string())
    );
    sock
}

async fn recv_udp(sock: &UdpSocket) -> ProtocolMessage {
    let mut buf = [0u8; 4096];
    let n = timeout(Duration::from_secs(2), sock.recv(&mut buf))
        .await
        .expect("timed out waiting for a datagram")
        .unwrap();
    parse_datagram(&buf[..n]).unwrap()
}

#[tokio::test]
async fn chat_from_one_client_reaches_every_client() {
    let state = new_state();
    let (mut cookie, _) = register_over_tcp(&state, 1, "cookie").await;
    let (mut eous, _) = register_over_tcp(&state, 2, "eous").await;

    send_tcp(&mut cookie, MsgType::Msg, 2, "general hi eous").await;

    // Both clients (sender included) get the broadcast
    for client in [&mut cookie, &mut eous] {
        let m = read_frame(client).await;
        assert_eq!(m.message_type, MsgType::Msg);
        assert_eq!(m.payload, "cookie general hi eous");
    }
}

const UDP_CLIENTS: u64 = 5;

#[tokio::test]
async fn every_client_receives_the_other_clients_pos_over_udp() {
    let state = new_state();
    let server_addr = start_udp_server(&state).await;

    // Register every client over TCP, then bind its UDP endpoint using the token.
    let mut tcp_streams = Vec::new(); // must stay alive, or the server drops the clients
    let mut clients = Vec::new(); // (drone_id, udp socket)
    for id in 1..=UDP_CLIENTS {
        let (tcp, reply) = register_over_tcp(&state, id, &format!("pilot{id}")).await;
        let udp = bind_udp(server_addr, reply.udp_token).await;
        tcp_streams.push(tcp);
        clients.push((reply.drone_id, udp));
    }

    // manually assign a task to each drone
    for c in state.clients.lock().unwrap().values_mut() {
        c.assign_task(Task::new(3.0, 3.0, 90.0, 90.0)).unwrap();
    }

    // Every drone reports a position that encodes its own id: x = 10 + id.
    for (drone_id, udp) in &clients {
        let payload = format!("{drone_id} {} 20 0 0", 10 + drone_id);
        let pos = ProtocolMessage::new(MsgType::Pos, 1, &payload).unwrap();
        udp.send(&pos.to_bytes()).await.unwrap();
    }

    // Each client gets one POS from each of the other drones
    let all_ids: BTreeSet<u32> = clients.iter().map(|(id, _)| *id).collect();
    for (drone_id, udp) in &clients {
        let mut seen = BTreeSet::new();
        for _ in 0..UDP_CLIENTS - 1 {
            let got = recv_udp(udp).await;
            assert_eq!(got.message_type, MsgType::Pos);
            let p: PosPayload = got.payload.parse().unwrap();
            assert_eq!(
                p.x,
                10.0 + p.drone_id as f32,
                "payload does not match its sender"
            );
            seen.insert(p.drone_id);
        }
        let expected: BTreeSet<u32> = all_ids
            .iter()
            .copied()
            .filter(|id| id != drone_id)
            .collect();
        assert_eq!(
            seen, expected,
            "drone {drone_id} got the wrong set of updates"
        );
    }
}

#[tokio::test]
async fn tst_echo_is_exact_and_keeps_framing() {
    let state = new_state();
    let (mut tcp, _) = register_over_tcp(&state, 1, "cookie").await;

    // ProtocolMessage::new does not trim, so this puts real padding on the wire.
    send_tcp(&mut tcp, MsgType::Tst, 5, "hi hi   ").await;
    send_tcp(&mut tcp, MsgType::Tst, 6, "second").await;

    let a = read_frame(&mut tcp).await;
    let b = read_frame(&mut tcp).await;
    assert_eq!((a.id, a.payload.as_str()), (5, "hi hi   "));
    assert_eq!((b.id, b.payload.as_str()), (6, "second"));
}
