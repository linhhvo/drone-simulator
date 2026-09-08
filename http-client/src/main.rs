use std::{
    io::{self, Read, Write, stdin},
    net::TcpStream,
};

fn main() -> io::Result<()> {
    let address = String::from("www.spotify.com");

    let mut socket = TcpStream::connect(format!("{address}:80"))?;

    let request =
        format!("GET /index.html HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");

    let mut input = String::new();
    stdin().read_line(&mut input)?;

    socket.write_all(request.as_bytes())?;

    let mut res = String::new();
    socket.read_to_string(&mut res)?;
    println!("{res}");

    Ok(())
}
