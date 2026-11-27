use std::{
    io::{self, Error, ErrorKind::NotFound, Read, Write},
    net::TcpStream,
    sync::Arc,
};

use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned, pki_types::ServerName};

fn main() -> io::Result<()> {
    dotenvy::dotenv().ok();

    let jwt = match std::env::var("JWT") {
        Ok(t) => t,
        Err(e) => {
            println!("error reading JWT env: {:?}", e);
            return Err(Error::new(NotFound, e));
        }
    };
    let pronet_url = String::from("pronets1.dice.aalto.fi");

    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();

    let server_name = ServerName::try_from(pronet_url.clone())
        .map_err(|e| Error::new(io::ErrorKind::InvalidInput, e))?;
    let conn = ClientConnection::new(Arc::new(config), server_name).map_err(Error::other)?;

    let tcp = TcpStream::connect(format!("{pronet_url}:443"))?;
    let mut socket = StreamOwned::new(conn, tcp);

    let body = String::from(
        "{\"secure\":true,\"git-repo\":\"git@version.aalto.fi:vol1/c7260-project.git\",\"ports\": \"5141\", \"protocol\": \"drone-1\"}",
    );
    let length = body.len();

    let request = format!(
        "POST /run-docker-secure HTTP/1.1\r\n\
        Host: {pronet_url}\r\n\
        Authorization: Bearer {jwt}\r\n\
        Content-Type: application/json\r\n\
        Content-Length: {length}\r\n\
        Connection: close\r\n\r\n\
        {body}"
    );
    socket.write_all(request.as_bytes())?;

    let mut res = Vec::new();
    match socket.read_to_end(&mut res) {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {}
        Err(e) => return Err(e),
    }
    println!("{}", String::from_utf8_lossy(&res));

    Ok(())
}
