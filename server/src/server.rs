use std::{
    io::{BufRead, BufReader, Write},
    net::TcpStream,
};

pub fn handle_client(stream: TcpStream) {
    let mut writer = stream.try_clone().expect("Error while cloning");
    let mut reader = BufReader::new(stream);

    let _ = writer.write_all(b"Welcome\n");
    let _ = writer.flush();

    let mut line = String::new();

    loop {
        line.clear();

        match reader.read_line(&mut line) {
            Ok(0) => {
                return;
            }
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }

                let response = format!("Your command: {}", trimmed);
                let _ = writer.write_all(response.as_bytes());
                let _ = writer.flush();
            }
            Err(_) => {
                return;
            }
        }
    }
}
