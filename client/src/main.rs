use std::{
    env,
    io::{self, Read, Write},
    net::TcpStream,
};

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();

    let payload = String::from(&args[2]);
    let length = 12 + payload.len();
    let id = stdrandom::random_u32();
    let tst = String::from("TST ");

    let mut message: Vec<u8> = Vec::new();

    message.extend(&(length as u32).to_be_bytes());
    message.extend(&id.to_be_bytes());
    message.extend(tst.as_bytes());
    message.extend(payload.as_bytes());

    println!("sent message bytes: {:?}", message);
    let mut socket = TcpStream::connect(&args[1])?;
    socket.write_all(&message)?;

    let mut res_buf: [u8; 160] = [0; 160];
    let readn = socket.read(&mut res_buf)?;

    println!("received message bytes: {:?}", &res_buf[..readn]);

    Ok(())
}
