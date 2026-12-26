#[allow(dead_code)]
mod support;

use std::{process::Stdio, time::Duration};

use common::message::{MsgType, ProtocolMessage};
use support::{Peer, WAIT, receive, send};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    process::{ChildStdin, ChildStdout, Command},
    time::timeout,
};

struct Console {
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Console {
    // Terminal input can arrive before the network update.
    async fn query(&mut self, command: &str, ready: impl Fn(&str) -> bool) -> String {
        timeout(WAIT, async {
            loop {
                self.input
                    .write_all(format!("{command}\n").as_bytes())
                    .await
                    .unwrap();
                let mut reply = String::new();
                while let Ok(line) =
                    timeout(Duration::from_millis(75), self.output.next_line()).await
                {
                    let line = line.unwrap().expect("supervisor exited during a query");
                    reply.push_str(&line);
                    reply.push('\n');
                }
                if ready(&reply) {
                    return reply;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing response to {command}"))
    }
}

struct Row<'a> {
    username: &'a str,
    status: &'a str,
    position: Option<(f32, f32)>,
}

fn row(text: &str, id: u32) -> Option<Row<'_>> {
    let mut rows = text.lines().filter_map(|line| {
        let mut fields = line.split_whitespace();
        (fields.next()?.parse::<u32>().ok()? == id).then_some(fields)
    });
    let mut fields = rows.next()?;
    assert!(rows.next().is_none(), "multiple rows for {id} in {text}");
    let username = fields.next().unwrap();
    let status = fields.next().unwrap();
    let position = match fields.next().unwrap() {
        "unknown" => None,
        x => {
            let x = x.trim_matches(['(', ',']).parse().unwrap();
            let y = fields
                .next()
                .unwrap()
                .trim_end_matches(')')
                .parse()
                .unwrap();
            Some((x, y))
        }
    };
    Some(Row {
        username,
        status,
        position,
    })
}

fn at(id: u32, x: f32, y: f32) -> impl Fn(&str) -> bool {
    move |text| row(text, id).is_some_and(|d| d.position == Some((x, y)))
}

#[tokio::test]
async fn supervisor_seeds_once_and_tracks_only_current_drones_locally() {
    let peer = Peer::new().await;
    let mut child = Command::new(env!("CARGO_BIN_EXE_supervisor"))
        .arg(peer.address())
        .arg("--cert")
        .arg(&peer.cert)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut cli = Console {
        input: child.stdin.take().unwrap(),
        output: BufReader::new(child.stdout.take().unwrap()).lines(),
    };

    let mut exercise = tokio::spawn(async move {
        let mut tcp = peer.accept().await;
        let usr = receive(&mut tcp, MsgType::Usr).await;
        assert_eq!(usr.payload, "supervisor");
        send(&mut tcp, MsgType::Usr, usr.id, "supervisor 0 123").await;
        let (_, addr) = tokio::join!(
            async {
                let list = receive(&mut tcp, MsgType::Lst).await;
                send(
                    &mut tcp,
                    MsgType::Lst,
                    list.id,
                    r#"{"11":["alpha","Idle"],"22":["bravo-2","Started"]}"#,
                )
                .await;
            },
            async {
                let (reg, addr) = peer.datagram(MsgType::Udp).await;
                assert_eq!(reg.payload, "123");
                peer.send_datagram(&reg, addr).await;
                addr
            }
        );

        let initial = cli.query("lst", |s| row(s, 22).is_some()).await;
        for (id, name, status) in [(11, "alpha", "Idle"), (22, "bravo-2", "Started")] {
            let drone = row(&initial, id).unwrap();
            assert_eq!((drone.username, drone.status), (name, status));
            assert_eq!(drone.position, None);
        }

        send(&mut tcp, MsgType::Stt, 0, "33 Idle charlie").await;
        send(&mut tcp, MsgType::Pos, 1, "22 12 13 0 0").await;
        let first = cli.query("show 22", at(22, 12.0, 13.0)).await;
        assert!(row(&first, 11).is_none() && row(&first, 33).is_none());

        let send_pos = async |seq, payload: &str| {
            let msg = ProtocolMessage::new(MsgType::Pos, seq, payload).unwrap();
            peer.send_datagram(&msg, addr).await;
        };
        send_pos(3, "22 37 48 0 0").await;
        let latest = at(22, 37.0, 48.0);
        let fleet = cli.query("lst", &latest).await;
        let joined = row(&fleet, 33).unwrap();
        assert_eq!((joined.username, joined.status), ("charlie", "Idle"));
        assert_eq!(joined.position, None);

        send(&mut tcp, MsgType::Stt, 0, "33 Started").await;
        cli.query("show 33", |s| {
            row(s, 33).is_some_and(|d| d.status == "Started")
        })
        .await;
        send_pos(3, "22 60 61 0 0").await;
        send_pos(2, "22 62 63 0 0").await;
        send_pos(1, "33 64 65 0 0").await;
        let ordered = cli.query("lst", at(33, 64.0, 65.0)).await;
        assert!(latest(&ordered));

        send(&mut tcp, MsgType::Pos, 2, "22 10 11 0 0").await;
        send(&mut tcp, MsgType::Stt, 0, "22 Completed").await;
        let completed = cli
            .query("lst", |s| {
                row(s, 22).is_some_and(|d| d.status == "Completed")
            })
            .await;
        assert!(latest(&completed));
        assert_eq!(row(&completed, 22).unwrap().username, "bravo-2");
        send_pos(4, "22 50 51 0 0").await;
        let updated = cli.query("show 22", at(22, 50.0, 51.0)).await;
        assert_eq!(row(&updated, 22).unwrap().status, "Completed");
        send(&mut tcp, MsgType::Stt, 0, "22 Disconnected").await;
        cli.query("lst", |s| row(s, 33).is_some() && row(s, 22).is_none())
            .await;
        send_pos(5, "22 65 66 0 0").await;
        send_pos(2, "33 70 71 0 0").await;
        let final_view = cli.query("lst", at(33, 70.0, 71.0)).await;
        assert!(row(&final_view, 11).is_some() && row(&final_view, 22).is_none());
        let mut byte = [0];
        tokio::select! {
            result = tcp.read(&mut byte) => panic!("expected no more TCP requests or EOF, got {result:?}"),
            _ = async { loop { peer.datagram(MsgType::Udp).await; } } => unreachable!(),
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
        drop(cli.input);
        assert!(
            timeout(WAIT, client::connection::read_message(&mut tcp))
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
    });

    let result = timeout(WAIT * 3, &mut exercise).await;
    if !matches!(result, Ok(Ok(()))) {
        exercise.abort();
        let _ = child.kill().await;
    }
    result.expect("supervisor scenario stalled").unwrap();
    let exit = timeout(WAIT, child.wait())
        .await
        .expect("supervisor failed to exit")
        .unwrap();
    assert!(exit.success(), "supervisor exited with {exit}");
}
