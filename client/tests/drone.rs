mod support;

use std::time::Duration;

use client::{
    connection::read_message,
    network::{Args, NetworkEvent, run_network},
};
use common::{
    message::{MsgType, ProtocolMessage},
    payload::PosPayload,
};
use support::{Peer, WAIT, assert_normal_exit, receive, send};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpSocket, TcpStream, UdpSocket},
    sync::mpsc,
    time::{Instant, timeout},
};
use tokio_rustls::server::TlsStream;

const QUIET: Duration = Duration::from_millis(300);

impl Peer {
    async fn stall_handshake(&self) -> TcpStream {
        let (mut tcp, _) = timeout(WAIT, self.tcp.accept()).await.unwrap().unwrap();
        // 0x16 marks a TLS handshake record.
        assert_eq!(timeout(WAIT, tcp.read_u8()).await.unwrap().unwrap(), 0x16);
        tcp
    }

    async fn pending_registration(&self) -> (TlsStream<TcpStream>, u32) {
        let mut tcp = self.accept().await;
        let request = receive(&mut tcp, MsgType::Usr).await;
        assert_eq!(request.payload, "pilot");
        (tcp, request.id)
    }

    async fn register(&self) -> TlsStream<TcpStream> {
        let (mut tcp, id) = self.pending_registration().await;
        send(&mut tcp, MsgType::Usr, id, "pilot 37 9876543210").await;
        tcp
    }

    async fn assert_idle(&self, tcp: &mut TlsStream<TcpStream>) {
        let control_only = async {
            loop {
                self.datagram(MsgType::Udp).await;
            }
        };
        tokio::select! {
            msg = read_message(tcp) => panic!("expected idle TCP connection, got {msg:?}"),
            _ = control_only => unreachable!(),
            _ = tokio::time::sleep(QUIET) => {}
        }
    }
}

fn position(msg: &ProtocolMessage) -> PosPayload {
    let pos = msg.payload.parse::<PosPayload>().unwrap();
    assert_eq!(pos.drone_id, 37, "wrong reporting drone");
    pos
}

fn assert_retry_delay(start: Instant, base: Duration) {
    let elapsed = start.elapsed();
    assert!(
        (base * 3 / 4..=base + Duration::from_millis(300)).contains(&elapsed),
        "retry with base {base:?} took {elapsed:?}"
    );
}

#[tokio::test]
async fn unavailable_server_backs_off_until_registration_then_resets() {
    let mut peer = Peer::new().await;
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();
    peer.udp = UdpSocket::bind(addr).await.unwrap();
    let start = Instant::now();
    let mut child = peer.launch_at(&addr.to_string(), &["--reconnect"]);
    if let Ok(status) = timeout(QUIET, child.wait()).await {
        panic!(
            "drone exited while server was unavailable: {:?}",
            status.unwrap()
        );
    }
    peer.tcp = socket.listen(8).unwrap();
    let mut first = peer.accept().await;
    assert_retry_delay(start, Duration::from_secs(1));
    assert_eq!(receive(&mut first, MsgType::Usr).await.payload, "pilot");

    let start = Instant::now();
    timeout(WAIT, first.shutdown()).await.unwrap().unwrap();
    drop(first);
    let mut second = peer.register().await;
    assert_retry_delay(start, Duration::from_secs(2));
    peer.datagram(MsgType::Udp).await;

    let start = Instant::now();
    timeout(WAIT, second.shutdown()).await.unwrap().unwrap();
    drop(second);
    let _third = peer.register().await;
    assert_retry_delay(start, Duration::from_secs(1));
    peer.datagram(MsgType::Udp).await;
}

#[cfg(unix)]
#[tokio::test]
async fn ctrl_c_interrupts_backoff_without_another_connection() {
    async fn interrupt_pending(peer: &Peer, mut child: tokio::process::Child) {
        assert!(
            child.try_wait().unwrap().is_none(),
            "drone exited before Ctrl-C"
        );
        timeout(Duration::from_millis(500), support::interrupt(child))
            .await
            .expect("Ctrl-C did not stop the drone promptly");
        assert!(timeout(QUIET, peer.tcp.accept()).await.is_err());
    }

    let peer = Peer::new().await;
    let child = peer.launch(&["--reconnect"]);
    let handshake = peer.stall_handshake().await;
    interrupt_pending(&peer, child).await;
    drop(handshake);

    let child = peer.launch(&["--reconnect"]);
    let (pending, _) = peer.pending_registration().await;
    interrupt_pending(&peer, child).await;
    drop(pending);

    let child = peer.launch(&["--reconnect"]);
    let mut tcp = peer.register().await;
    peer.datagram(MsgType::Udp).await;
    timeout(WAIT, tcp.shutdown()).await.unwrap().unwrap();
    assert!(
        timeout(WAIT, read_message(&mut tcp))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert!(
        timeout(Duration::from_millis(100), peer.tcp.accept())
            .await
            .is_err()
    );
    interrupt_pending(&peer, child).await;
}

#[tokio::test]
async fn stalled_handshake_and_registration_trigger_retries() {
    let peer = Peer::new().await;
    let mut child = peer.launch(&["--reconnect"]);

    let mut handshake = peer.stall_handshake().await;
    let start = Instant::now();
    timeout(
        Duration::from_secs(6),
        handshake.read_to_end(&mut Vec::new()),
    )
    .await
    .expect("TLS handshake never timed out")
    .unwrap();
    assert!(
        start.elapsed() >= Duration::from_millis(4750),
        "early TLS timeout"
    );

    let (mut pending, _) = peer.pending_registration().await;
    let start = Instant::now();
    let closed = timeout(Duration::from_secs(6), read_message(&mut pending))
        .await
        .expect("registration never timed out")
        .unwrap();
    assert!(closed.is_none(), "sent a command before registration");
    assert!(
        start.elapsed() >= Duration::from_millis(4750),
        "early registration timeout"
    );

    let (mut retry, id) = peer.pending_registration().await;
    assert!(
        timeout(QUIET, peer.udp.recv_from(&mut [0])).await.is_err(),
        "sent UDP before registration succeeded"
    );
    send(&mut retry, MsgType::Usr, id, "pilot 37 9876543210").await;
    let (hello, _) = peer.datagram(MsgType::Udp).await;
    assert_eq!(hello.payload, "9876543210");
    child.kill().await.unwrap();
}

#[tokio::test]
async fn invalid_credentials_or_registration_identity_stop_retries() {
    async fn assert_fatal(peer: &Peer, mut child: tokio::process::Child) {
        let exit = timeout(WAIT, child.wait())
            .await
            .expect("drone did not exit")
            .unwrap();
        assert_normal_exit(exit);
        assert!(!exit.success(), "invalid registration succeeded");
        let mut byte = [0];
        tokio::select! {
            _ = peer.tcp.accept() => panic!("retried a fatal error"),
            _ = peer.udp.recv_from(&mut byte) => panic!("used unverified UDP credentials"),
            _ = tokio::time::sleep(QUIET) => {}
        }
    }

    let peer = Peer::new().await;
    let untrusted = Peer::new().await;
    let child = untrusted.launch_at(&peer.address(), &["--reconnect"]);
    let (tcp, _) = timeout(WAIT, peer.tcp.accept()).await.unwrap().unwrap();
    assert!(
        timeout(WAIT, peer.tls.accept(tcp)).await.unwrap().is_err(),
        "drone trusted the wrong server certificate"
    );
    assert_fatal(&peer, child).await;

    for (offset, payload) in [(1, "pilot 37 123"), (0, "other 37 123"), (0, "pilot 0 123")] {
        let child = peer.launch(&["--reconnect"]);
        let (mut tcp, id) = peer.pending_registration().await;
        send(&mut tcp, MsgType::Usr, id.wrapping_add(offset), payload).await;
        assert_fatal(&peer, child).await;
    }
}

#[tokio::test]
async fn network_retries_lost_registration_and_uses_tcp_until_udp_ack() {
    let peer = Peer::new().await;
    let (commands, rx) = mpsc::unbounded_channel();
    let (events, mut incoming) = mpsc::channel(8);
    let args = Args {
        username: "pilot".into(),
        addr: peer.address(),
        cert: peer.cert.clone(),
    };
    let task = tokio::spawn(run_network(args, rx, events));
    let mut tcp = peer.register().await;
    assert!(matches!(
        timeout(WAIT, incoming.recv()).await.unwrap(),
        Some(NetworkEvent::Registered(37))
    ));
    let (hello, addr) = peer.datagram(MsgType::Udp).await;
    assert_eq!(hello.payload, "9876543210");
    commands.send((MsgType::Pos, "37 1 2 3 4".into())).unwrap();
    assert_eq!(receive(&mut tcp, MsgType::Pos).await.payload, "37 1 2 3 4");

    peer.send_datagram(&ProtocolMessage::new(MsgType::Udp, 0, "123").unwrap(), addr)
        .await;
    peer.send_datagram(
        &ProtocolMessage::new(MsgType::Pos, 3, "8 1 1 0 0").unwrap(),
        addr,
    )
    .await;
    let (retry, src) = peer.datagram(MsgType::Udp).await;
    assert_eq!(src, addr);
    assert_eq!(retry.payload, hello.payload);
    send(&mut tcp, MsgType::Pos, 4, "8 2 2 0 0").await;
    send(&mut tcp, MsgType::Tst, 5, "alive").await;
    assert!(matches!(
        timeout(WAIT, incoming.recv()).await.unwrap(),
        Some(NetworkEvent::Message(msg)) if msg.message_type == MsgType::Tst && msg.id == 5
    ));

    peer.send_datagram(&retry, addr).await;
    // The first report can race the UDP acknowledgement.
    let (msg, src) = timeout(WAIT, async {
        loop {
            commands.send((MsgType::Pos, "37 2 3 3 4".into())).unwrap();
            tokio::select! {
                msg = receive(&mut tcp, MsgType::Pos) => assert_eq!(msg.payload, "37 2 3 3 4"),
                report = peer.datagram(MsgType::Pos) => break report,
            }
        }
    })
    .await
    .expect("positions never switched to UDP");
    assert_eq!(src, addr);
    assert_eq!(msg.id, 1);
    assert_eq!(msg.payload, "37 2 3 3 4");
    commands.send((MsgType::Pos, "37 3 4 3 4".into())).unwrap();
    let (next, src) = peer.datagram(MsgType::Pos).await;
    assert_eq!(
        (src, next.id, next.payload.as_str()),
        (addr, 2, "37 3 4 3 4")
    );
    drop(commands);
    timeout(WAIT, task)
        .await
        .expect("network task did not stop")
        .unwrap();
    assert!(
        timeout(WAIT, read_message(&mut tcp))
            .await
            .expect("network task did not close TCP")
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn drone_only_moves_for_its_own_task_and_exits_on_disconnect() {
    let peer = Peer::new().await;
    let mut child = peer.launch(&[]);
    let mut tcp = peer.register().await;
    peer.datagram(MsgType::Udp).await;
    send(&mut tcp, MsgType::Tsk, 1, "9 0 0 70 80").await;
    peer.assert_idle(&mut tcp).await;

    send(&mut tcp, MsgType::Tsk, 2, "37 10 20 40 60").await;
    let mut previous = position(&receive(&mut tcp, MsgType::Pos).await);
    let start = Instant::now();
    send(&mut tcp, MsgType::Stt, 3, "9 Completed").await;
    timeout(Duration::from_millis(750), async {
        for _ in 0..10 {
            let next = position(&receive(&mut tcp, MsgType::Pos).await);
            assert!(next.x > previous.x && next.y > previous.y);
            assert!((next.vx - 6.0).abs() < 0.01 && (next.vy - 8.0).abs() < 0.01);
            previous = next;
        }
    })
    .await
    .expect("fewer than ten reports in 750 ms");
    let elapsed = start.elapsed();
    assert!(
        elapsed >= Duration::from_millis(350),
        "telemetry flood: ten reports in {elapsed:?}"
    );

    timeout(WAIT, tcp.shutdown())
        .await
        .expect("TLS shutdown stalled")
        .unwrap();
    drop(tcp);
    let status = timeout(WAIT, child.wait())
        .await
        .expect("drone did not exit after disconnect")
        .unwrap();
    assert_normal_exit(status);
    assert!(timeout(QUIET, peer.tcp.accept()).await.is_err());
}

#[tokio::test]
async fn reconnecting_mid_flight_registers_a_fresh_idle_drone() {
    let peer = Peer::new().await;
    let _child = peer.launch(&["--reconnect"]);
    let mut first = peer.register().await;
    let (hello, addr) = peer.datagram(MsgType::Udp).await;
    peer.send_datagram(&hello, addr).await;
    send(&mut first, MsgType::Tsk, 1, "37 0 0 90 0").await;
    let (moving, _) = peer.datagram(MsgType::Pos).await;
    assert!(position(&moving).vx > 0.0);
    timeout(WAIT, first.shutdown()).await.unwrap().unwrap();
    drop(first);

    let (mut second, id) = peer.pending_registration().await;
    send(&mut second, MsgType::Usr, id, "pilot 58 4321").await;
    let (hello, addr) = peer.datagram(MsgType::Udp).await;
    assert_eq!(hello.payload, "4321");
    peer.assert_idle(&mut second).await;

    send(&mut second, MsgType::Tsk, 2, "58 0 0 0 90").await;
    let report = receive(&mut second, MsgType::Pos).await;
    let pos = report.payload.parse::<PosPayload>().unwrap();
    assert_eq!((pos.drone_id, pos.x), (58, 0.0));
    assert!(pos.y > 0.0 && pos.vy > 0.0);
    peer.send_datagram(&hello, addr).await;
    let (report, src) = peer.datagram(MsgType::Pos).await;
    assert_eq!(src, addr);
    assert_eq!(report.id, 1, "UDP sequence did not restart");
    assert_eq!(report.payload.parse::<PosPayload>().unwrap().drone_id, 58);
}

#[tokio::test]
async fn drone_repeats_final_position_until_completion_then_accepts_another_task() {
    let peer = Peer::new().await;
    let _child = peer.launch(&[]);
    let mut tcp = peer.register().await;
    let (hello, addr) = peer.datagram(MsgType::Udp).await;
    peer.send_datagram(&hello, addr).await;
    peer.assert_idle(&mut tcp).await;

    send(&mut tcp, MsgType::Tsk, 1, "37 15 10 12 10").await;
    timeout(WAIT, async {
        loop {
            let (msg, _) = peer.datagram(MsgType::Pos).await;
            let p = position(&msg);
            if p.x == 12.0 {
                break;
            }
            assert!(p.x > 12.0 && p.vx < 0.0);
        }
    })
    .await
    .expect("drone did not arrive");
    let (retry, _) = peer.datagram(MsgType::Pos).await;
    let p = position(&retry);
    assert_eq!((p.x, p.y, p.vx, p.vy), (12.0, 10.0, 0.0, 0.0));

    send(&mut tcp, MsgType::Stt, 2, "37 Completed").await;
    // Allow one in-flight report before checking that telemetry stopped.
    let mut buf = [0; 4096];
    let _ = timeout(Duration::from_millis(100), peer.udp.recv(&mut buf)).await;
    peer.assert_idle(&mut tcp).await;
    send(&mut tcp, MsgType::Tsk, 3, "37 12 10 12 40").await;
    let (msg, _) = peer.datagram(MsgType::Pos).await;
    assert!(position(&msg).vy > 0.0);
}
