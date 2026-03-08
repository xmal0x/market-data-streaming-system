mod dispatcher;
mod generator;
mod server;
mod stock_sender;
mod types;

use crate::{dispatcher::dispatcher, generator::generator, server::handle_client};
use log::error;
use std::{net::TcpListener, sync::mpsc, thread};

const TCP_SERVER_ADDR: &str = "127.0.0.1:7878";

fn main() -> std::io::Result<()> {
    env_logger::init();

    let (sender, receiver) = mpsc::channel();

    let gen_sender = sender.clone();

    thread::spawn(move || generator(gen_sender));
    thread::spawn(move || dispatcher(receiver));

    let listener = TcpListener::bind(TCP_SERVER_ADDR)?;
    println!("Server listening {}", TCP_SERVER_ADDR);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let client_sender = sender.clone();
                thread::spawn(move || handle_client(stream, client_sender));
            }
            Err(e) => error!("Connection error: {}", e),
        }
    }

    Ok(())
}
