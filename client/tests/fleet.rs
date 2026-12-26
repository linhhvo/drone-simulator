#![cfg(unix)]

mod support;

use std::{collections::HashMap, time::Duration};

use client::connection::read_message;
use common::{message::MsgType, payload::PosPayload};
use support::{Peer, WAIT, interrupt, receive, send};
use tokio::{
    net::TcpStream,
    process::Child,
    time::{Instant, timeout},
};
use tokio_rustls::server::TlsStream;

type Stream = TlsStream<TcpStream>;

async fn launch_pair(peer: &Peer, args: &[&str]) -> (Child, Stream, Stream) {
    let mut child = peer.launch(args);
    let mut sessions = Vec::new();
    for _ in 0..2 {
        let mut tcp = tokio::select! {
            tcp = peer.accept() => tcp,
            status = child.wait() => panic!("fleet exited before registering: {:?}", status.unwrap()),
        };
        let request = receive(&mut tcp, MsgType::Usr).await;
        sessions.push((request.payload, tcp, request.id));
    }
    sessions.sort_by(|a, b| a.0.cmp(&b.0));
    let [(first, mut a, ar), (second, mut b, br)] = sessions.try_into().unwrap();
    assert_eq!(first, "pilot-1");
    assert_eq!(second, "pilot-2");
    send(&mut a, MsgType::Usr, ar, "pilot-1 35 771").await;
    send(&mut b, MsgType::Usr, br, "pilot-2 17 772").await;
    (child, a, b)
}

async fn register_replacement(tcp: &mut Stream) {
    let request = receive(tcp, MsgType::Usr).await;
    assert_eq!(request.payload, "pilot-1");
    send(tcp, MsgType::Usr, request.id, "pilot-1 42 773").await;
}

#[tokio::test]
async fn drones_use_independent_udp_endpoints_and_execute_their_own_tasks() {
    let peer = Peer::new().await;
    let (child, mut a, mut b) = launch_pair(&peer, &["--count", "2"]).await;

    let mut endpoints = HashMap::new();
    for _ in 0..2 {
        let (msg, addr) = peer.datagram(MsgType::Udp).await;
        peer.send_datagram(&msg, addr).await;
        endpoints.insert(msg.payload, addr);
    }
    assert_ne!(endpoints["771"], endpoints["772"]);

    send(&mut a, MsgType::Tsk, 1, "35 0 6 80 6").await;
    send(&mut b, MsgType::Tsk, 2, "17 40 0 40 95").await;
    let mut last = HashMap::new();
    timeout(WAIT, async {
        while last.len() < 2 || last.values().any(|&seq| seq < 2) {
            let (msg, addr) = peer.datagram(MsgType::Pos).await;
            let p = msg.payload.parse::<PosPayload>().unwrap();
            match p.drone_id {
                35 => {
                    assert_eq!(addr, endpoints["771"]);
                    assert!(p.x > 0.0 && p.y == 6.0);
                }
                17 => {
                    assert_eq!(addr, endpoints["772"]);
                    assert!(p.x == 40.0 && p.y > 0.0);
                }
                id => panic!("unknown drone {id}"),
            }
            let seq = last.entry(p.drone_id).or_insert(0);
            *seq += 1;
            assert_eq!(msg.id, *seq);
        }
    })
    .await
    .expect("missing telemetry from one or both drones");
    interrupt(child).await;
}

#[tokio::test]
async fn reconnecting_one_drone_does_not_pause_its_peer() {
    let peer = Peer::new().await;
    let (child, a, mut b) = launch_pair(&peer, &["--count", "2", "--reconnect"]).await;
    for _ in 0..2 {
        peer.datagram(MsgType::Udp).await;
    }

    send(&mut b, MsgType::Tsk, 1, "17 0 0 0 95").await;
    let first = receive(&mut b, MsgType::Pos).await;
    let mut y = first.payload.parse::<PosPayload>().unwrap().y;
    drop(a);

    let reconnect = peer.accept();
    tokio::pin!(reconnect);
    let mut reports = 0;
    let mut replacement = loop {
        tokio::select! {
            tcp = &mut reconnect => break tcp,
            report = timeout(Duration::from_millis(350), receive(&mut b, MsgType::Pos)) => {
                let pos = report.expect("healthy drone stopped reporting").payload.parse::<PosPayload>().unwrap();
                assert_eq!(pos.drone_id, 17);
                assert!(pos.y > y);
                y = pos.y;
                reports += 1;
            }
        }
    };
    assert!(reports >= 3, "missing progress during backoff");
    register_replacement(&mut replacement).await;
    send(&mut replacement, MsgType::Tsk, 2, "42 0 0 50 0").await;
    let resumed = receive(&mut replacement, MsgType::Pos).await;
    assert_eq!(resumed.payload.parse::<PosPayload>().unwrap().drone_id, 42);
    interrupt(child).await;
}

#[tokio::test]
async fn silent_server_triggers_reconnection_only_for_affected_drone() {
    let peer = Peer::new().await;
    let (child, mut silent, mut healthy) =
        launch_pair(&peer, &["--count", "2", "--reconnect"]).await;
    let start = Instant::now();

    let udp = async {
        loop {
            let (msg, addr) = peer.datagram(MsgType::Udp).await;
            if msg.payload == "771" {
                peer.send_datagram(&msg, addr).await;
            }
        }
    };
    let heartbeats = async |tcp: &mut Stream, respond: bool| {
        let mut count = 0;
        loop {
            let frame = timeout(Duration::from_secs(6), read_message(tcp))
                .await
                .expect("missing heartbeat or disconnect")
                .unwrap();
            let Some(msg) = frame else {
                assert!(!respond, "healthy drone disconnected");
                assert!(count >= 2, "missing heartbeats before disconnect");
                assert!((14.75..=16.0).contains(&start.elapsed().as_secs_f64()));
                break;
            };
            assert_eq!(
                (msg.message_type, msg.id, msg.payload.as_str()),
                (MsgType::Tst, 0, "")
            );
            count += 1;
            assert!((start.elapsed().as_secs_f64() - 5.0 * count as f64).abs() < 1.0);
            if respond {
                send(tcp, msg.message_type, msg.id, &msg.payload).await;
                if count == 3 {
                    break;
                }
            }
        }
    };
    // The third heartbeat can race the silent session's deadline.
    tokio::select! {
        _ = udp => unreachable!(),
        _ = async { tokio::join!(heartbeats(&mut silent, false), heartbeats(&mut healthy, true)); } => {}
        _ = tokio::time::sleep(Duration::from_secs(17)) => panic!("silent drone did not disconnect"),
    }

    let mut replacement = peer.accept().await;
    register_replacement(&mut replacement).await;
    for (tcp, id) in [(&mut healthy, 17), (&mut replacement, 42)] {
        send(tcp, MsgType::Tsk, 1, &format!("{id} 0 0 50 0")).await;
        let msg = receive(tcp, MsgType::Pos).await;
        assert_eq!(msg.payload.parse::<PosPayload>().unwrap().drone_id, id);
    }
    interrupt(child).await;
}
