use std::{
    io::{self, Read, Write, stdin},
    net::TcpStream,
};

fn main() -> io::Result<()> {
    println!("-------------------------------PART 1-------------------------------------");
    let address = String::from("www.spotify.com");

    let mut socket = TcpStream::connect(format!("{address}:80"))?;

    let request = format!(
        "GET /index.html HTTP/1.1\r\n\
        Host: {address}\r\n\
        Connection: close\r\n\r\n"
    );

    let mut input = String::new();
    stdin().read_line(&mut input)?;

    socket.write_all(request.as_bytes())?;

    let mut res = String::new();
    socket.read_to_string(&mut res)?;
    println!("{res}");

    println!("-------------------------------PART 2-------------------------------------");
    let pronet_url = String::from("pronets1.dice.aalto.fi");

    let mut pronet_socket = TcpStream::connect(format!("{pronet_url}:80"))?;

    let body = String::from(
        "{\"name\":\"Oscar\",\"git-repo\":\"git@version.aalto.fi:vol1/c7260-project.git\"}\r\n",
    );
    let length = body.len();

    let pronet_request = format!(
        "POST /fetch-git HTTP/1.1\r\n\
        Host: {pronet_url}\r\n\
        Content-Type: application/json\r\n\
        Content-Length: {length}\r\n\
        Connection: close\r\n\r\n\
        {body}"
    );

    pronet_socket.write_all(pronet_request.as_bytes())?;

    let mut pronet_res = String::new();
    pronet_socket.read_to_string(&mut pronet_res)?;
    println!("{pronet_res}");

    Ok(())
}
