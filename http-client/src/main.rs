use std::{
    io::{self, Read, Write},
    net::TcpStream,
};

fn main() -> io::Result<()> {
    let pronet_url = String::from("pronets1.dice.aalto.fi");

    let mut pronet_socket = TcpStream::connect(format!("{pronet_url}:80"))?;

    let body = String::from(
        "{\"name\":\"Oscar\",\"git-repo\":\"git@version.aalto.fi:vol1/c7260-project.git\",\"ports\": \"5141\", \"protocol\": \"base-2\"}\r\n",
    );
    println!("{body}");

    let length = body.len();

    let pronet_request = format!(
        "POST /run-docker HTTP/1.1\r\n\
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
