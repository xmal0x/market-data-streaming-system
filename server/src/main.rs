mod server;
mod stock;

use std::{net::TcpListener, thread};

use crate::server::handle_client;

const ADDR: &str = "127.0.0.1:7878";

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind(ADDR)?;
    println!("Server listened {}", ADDR);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                thread::spawn(move || handle_client(stream));
            }
            Err(e) => eprintln!("Connection error: {}", e),
        }
    }

    Ok(())
}
