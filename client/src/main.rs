use std::{
    env,
    io::{self, Read, Write},
    net::TcpStream,
};

fn build_message(msg_type: String, msg_payload: String) -> Vec<u8> {
    let length = 12 + msg_payload.len();
    let id = stdrandom::random_u32();

    let mut message: Vec<u8> = Vec::new();

    message.extend(&(length as u32).to_be_bytes());
    message.extend(&id.to_be_bytes());
    message.extend(String::from(msg_type.to_uppercase() + " ").as_bytes());
    message.extend(msg_payload.as_bytes());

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

    let tst_message = build_message(String::from("tst"), String::from("test connection"));

    let mut socket = TcpStream::connect(&args[1])?;

    // send TST message to ping the server
    if let Err(e) = socket.write_all(&tst_message) {
        eprintln!("Error writing to server: {}", e);
        return Err(e);
    };
    let mut res_buf: [u8; 160] = [0; 160];
    match socket.read(&mut res_buf) {
        Ok(n) => {
            // println!("res_buf: {:?}", &res_buf[..n]);
            // println!("tst_message: {:?}", tst_message);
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

    let usr_message = build_message(String::from("usr"), username);

    if let Err(e) = socket.write_all(&usr_message) {
        eprintln!("Error writing to server: {}", e);
        return Err(e);
    };
    match socket.read(&mut res_buf) {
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

    let mut input = String::new();
    loop {
        println!("Receiving messages... Type 'q' to quit.");
        io::stdin().read_line(&mut input)?;
        if input.trim() == "q" {
            break;
        }
        input.clear();
    }

    Ok(())
}
