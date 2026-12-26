use std::{net::SocketAddr, path::PathBuf, process::Command, sync::Arc, time::Duration};

use client::connection::read_message;
use common::message::{MsgType, ProtocolMessage, parse_datagram};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    process::Child,
    time::timeout,
};
use tokio_rustls::rustls::{
    ServerConfig,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

pub const WAIT: Duration = Duration::from_secs(5);

pub struct Peer {
    pub tcp: TcpListener,
    pub udp: UdpSocket,
    pub(super) tls: TlsAcceptor,
    pub cert: PathBuf,
}

impl Peer {
    pub async fn new() -> Self {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let udp = UdpSocket::bind(tcp.local_addr().unwrap()).await.unwrap();

        let cert = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("test-cert-{}.pem", stdrandom::random_u64()));
        let pem = Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
            ])
            .args(["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"])
            .args(["-addext", "subjectAltName=IP:127.0.0.1"])
            .args(["-addext", "basicConstraints=critical,CA:FALSE"])
            .args(["-keyout", "-", "-out"])
            .arg(&cert)
            .output()
            .unwrap();
        assert!(
            pem.status.success(),
            "{}",
            String::from_utf8_lossy(&pem.stderr)
        );
        let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_file(&cert).unwrap()],
                PrivateKeyDer::from_pem_slice(&pem.stdout).unwrap(),
            )
            .unwrap();

        Self {
            tcp,
            udp,
            tls: TlsAcceptor::from(Arc::new(config)),
            cert,
        }
    }

    pub fn address(&self) -> String {
        self.tcp.local_addr().unwrap().to_string()
    }

    pub fn launch(&self, args: &[&str]) -> Child {
        self.launch_at(&self.address(), args)
    }

    pub fn launch_at(&self, address: &str, args: &[&str]) -> Child {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_drone"))
            .arg(address)
            .args(["--username", "pilot", "--cert"])
            .arg(&self.cert)
            .args(args)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    pub async fn accept(&self) -> TlsStream<TcpStream> {
        let (tcp, _) = timeout(WAIT, self.tcp.accept())
            .await
            .expect("no TCP connection")
            .unwrap();
        timeout(WAIT, self.tls.accept(tcp))
            .await
            .expect("TLS handshake stalled")
            .unwrap()
    }

    pub async fn send_datagram(&self, msg: &ProtocolMessage, addr: SocketAddr) {
        timeout(WAIT, self.udp.send_to(&msg.to_bytes(), addr))
            .await
            .expect("UDP send stalled")
            .unwrap();
    }

    pub async fn datagram(&self, kind: MsgType) -> (ProtocolMessage, SocketAddr) {
        let mut buf = [0; 4097];
        let (n, src) = timeout(WAIT, self.udp.recv_from(&mut buf))
            .await
            .unwrap_or_else(|_| panic!("missing {kind} datagram"))
            .unwrap();
        let msg = parse_datagram(&buf[..n]).unwrap();
        assert_eq!(msg.message_type, kind);
        (msg, src)
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.cert);
    }
}

pub async fn send(stream: &mut (impl AsyncWrite + Unpin), kind: MsgType, id: u32, payload: &str) {
    let frame = ProtocolMessage::new(kind, id, payload).unwrap();
    timeout(WAIT, stream.write_all(&frame.to_bytes()))
        .await
        .unwrap_or_else(|_| panic!("timed out sending {kind}"))
        .unwrap();
}

pub async fn receive(stream: &mut (impl AsyncRead + Unpin), kind: MsgType) -> ProtocolMessage {
    let msg = timeout(WAIT, read_message(stream))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {kind}"))
        .unwrap()
        .expect("unexpected disconnect");
    assert_eq!(msg.message_type, kind, "{}", msg.payload);
    msg
}

pub fn assert_normal_exit(status: std::process::ExitStatus) {
    let code = status.code().expect("drone was terminated by a signal");
    assert_ne!(code, 101, "drone panicked");
}

#[cfg(unix)]
pub async fn interrupt(mut child: Child) {
    let pid = child.id().unwrap();
    assert!(
        Command::new("kill")
            .arg("-INT")
            .arg(pid.to_string())
            .status()
            .unwrap()
            .success()
    );
    let exit = timeout(WAIT, child.wait())
        .await
        .expect("drone did not exit after SIGINT")
        .unwrap();
    assert_normal_exit(exit);
    assert!(exit.success(), "drone exited with {exit}");
}
