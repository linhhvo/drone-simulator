use std::{
    env,
    io::{self, Read, Write},
    net::TcpStream as StdTcpStream,
};

use std::os::fd::AsRawFd;

use mio::net::TcpStream as MioTcpStream;
use mio::unix::SourceFd;
use mio::{Events, Interest, Poll, Token};

const SERVER: Token = Token(0);
const STDIN: Token = Token(1);

fn build_message(msg_type: String, msg_payload: String) -> Vec<u8> {
    let channel = String::from("general ");
    let mut length = 12 + msg_payload.len();
    if msg_type == "MSG" {
        length = length + channel.len();
    }
    let id = stdrandom::random_u32();

    let mut message: Vec<u8> = Vec::new();

    message.extend(&(length as u32).to_be_bytes());
    message.extend(&id.to_be_bytes());
    message.extend(String::from(msg_type.to_uppercase() + " ").as_bytes());
    if msg_type == "MSG" {
        message.extend(channel.as_bytes());
    }
    message.extend(msg_payload.trim().as_bytes());

    return message;
}

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("Invalid command arguments. Requires arguments: <host>:<port>");
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid command",
        ));
    }

    let mut std_socket = StdTcpStream::connect(&args[1])?;

    // send TST message to ping the server
    let tst_message = build_message(String::from("TST"), String::from("test connection"));
    if let Err(e) = std_socket.write_all(&tst_message) {
        eprintln!("Error writing TST message to server: {}", e);
        return Err(e);
    };
    let mut res_buf: [u8; 160] = [0; 160];
    match std_socket.read(&mut res_buf) {
        Ok(n) => {
            if res_buf[..n] == tst_message {
                println!("Test connection successfully!");
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "failed to received echoed TST message",
                ));
            }
        }
        Err(e) => {
            eprintln!("Failed to read echoed TST message from server: {}", e);
            return Err(e);
        }
    };

    // send USR message to register user with server
    let mut username = String::new();
    println!("Registering user...");

    loop {
        println!("\nEnter username:");
        match io::stdin().read_line(&mut username) {
            Ok(n) => {
                if n > 0 && username.trim().len() > 0 {
                    break;
                } else {
                    username.clear();
                    continue;
                }
            }
            Err(e) => {
                username.clear();
                eprintln!("Failed to read input: {e}\nTry again.")
            }
        };
    }

    let usr_message = build_message(String::from("USR"), username);

    if let Err(e) = std_socket.write_all(&usr_message) {
        eprintln!("Error writing USR message to server: {}", e);
        return Err(e);
    };
    match std_socket.read(&mut res_buf) {
        Ok(n) if n < 12 => {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "failed to read echoed USR message: Invalid message length",
            ));
        }
        Ok(n) => {
            let message_type = str::from_utf8(res_buf[8..11].try_into().unwrap()).unwrap();
            let payload = str::from_utf8(res_buf[12..n].try_into().unwrap()).unwrap();

            if res_buf[..n] == usr_message {
                println!("User registration successfully!\n");
            } else if message_type == "ERR" {
                return Err(io::Error::new(io::ErrorKind::ConnectionRefused, payload));
            }
        }
        Err(e) => {
            eprintln!("Failed to read echoed message from server: {}", e);
            return Err(e);
        }
    };

    // convert standard socket to non-blocking socket
    std_socket.set_nonblocking(true)?;
    let mut socket = MioTcpStream::from_std(std_socket);

    let mut poll = Poll::new()?;
    let mut events = Events::with_capacity(128);

    poll.registry()
        .register(&mut socket, SERVER, Interest::READABLE | Interest::WRITABLE)?;

    // register stdin for events
    let stdin = io::stdin();
    let stdin_fd = stdin.as_raw_fd();
    let mut stdin_source = SourceFd(&stdin_fd);
    poll.registry()
        .register(&mut stdin_source, STDIN, Interest::READABLE)?;

    let mut input = String::new();
    println!("Type message to send... Type 'q' to quit.");

    loop {
        poll.poll(&mut events, None)?;

        // send and receive MSG messages
        for event in events.iter() {
            match event.token() {
                STDIN => {
                    input.clear();
                    io::stdin().read_line(&mut input)?;

                    if input.trim().len() > 0 {
                        let msg_message = build_message(String::from("MSG"), input.clone());

                        if let Err(e) = socket.write_all(&msg_message) {
                            eprintln!("Error writing MSG message to server: {}", e);
                            return Err(e);
                        }
                    }
                }
                SERVER => {
                    if event.is_readable() {
                        match socket.read(&mut res_buf) {
                            Ok(n) if n < 12 => {
                                return Err(io::Error::new(
                                    io::ErrorKind::ConnectionRefused,
                                    "failed to read MSG message: Invalid message length",
                                ));
                            }
                            Ok(n) => {
                                let message_type =
                                    str::from_utf8(res_buf[8..11].try_into().unwrap()).unwrap();
                                let payload =
                                    str::from_utf8(res_buf[12..n].try_into().unwrap()).unwrap();

                                if message_type == "ERR" {
                                    eprintln!("{payload}");
                                } else {
                                    let parts: Vec<&str> = payload.splitn(3, ' ').collect();
                                    let username = String::from(parts[0]);
                                    let channel = String::from(parts[1]);
                                    let content = String::from(parts[2]);
                                    println!("({username} - {channel}) {content}")
                                }
                            }
                            Err(e) => {
                                eprintln!("Failed to read echoed message from server: {}", e);
                                return Err(e);
                            }
                        };
                    }
                }
                _ => unreachable!(),
            }
        }
    }
}
