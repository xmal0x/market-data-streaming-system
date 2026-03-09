mod dispatcher;
mod error;
mod generator;
mod server;
mod stock_sender;
mod types;

use crate::{dispatcher::run_dispatcher, generator::run_generator, server::handle_client};
use log::{error, info};
use std::{net::TcpListener, sync::mpsc, thread};

const TCP_SERVER_ADDR: &str = "127.0.0.1:7878";
const ALL_TICKERS_FILE: &str = "tickers.txt";

fn main() -> std::io::Result<()> {
    env_logger::init();

    let (sender, receiver) = mpsc::channel();

    let gen_sender = sender.clone();

    thread::spawn(move || {
        if let Err(e) = run_generator(gen_sender, ALL_TICKERS_FILE) {
            error!("Generator error: {e}");
        }
    });
    thread::spawn(move || {
        if let Err(e) = run_dispatcher(receiver) {
            error!("Dispatcher error: {e}");
        }
    });

    let listener = TcpListener::bind(TCP_SERVER_ADDR)?;
    info!("Server listening {}", TCP_SERVER_ADDR);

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
