mod server;

use crate::server::{DispatcherMessage, handle_client};
use log::{debug, error};
use market_data::StockQuote;
use std::{net::TcpListener, sync::mpsc, thread, time::Duration};

fn main() -> std::io::Result<()> {
    let addr = "127.0.0.1:7878";
    env_logger::init();

    let (sender, receiver) = mpsc::channel();

    let gen_sender = sender.clone();

    thread::spawn(move || generator(gen_sender));
    thread::spawn(move || dispatcher(receiver));

    let listener = TcpListener::bind(addr)?;
    println!("Server listened {}", addr);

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

fn generator(sender: mpsc::Sender<DispatcherMessage>) {
    let tickers = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA"];
    loop {
        let mut quotes: Vec<StockQuote> = Vec::new();
        for ticker in tickers {
            match StockQuote::generate(ticker) {
                Ok(quote) => quotes.push(quote),
                Err(e) => {
                    error!("GENERATE QUOTE ERROR {e}");
                    return;
                }
            }
        }

        match sender.send(DispatcherMessage::Quotes(quotes)) {
            Ok(_) => debug!("STOCS GENERATED and sended"),
            Err(e) => {
                error!("GENERATOR ERROR {e}");
                return;
            }
        }
        thread::sleep(Duration::from_millis(1000));
    }
}

fn dispatcher(receiver: mpsc::Receiver<DispatcherMessage>) {
    let mut clients: Vec<mpsc::Sender<Vec<StockQuote>>> = Vec::new();
    while let Ok(msg) = receiver.recv() {
        match msg {
            DispatcherMessage::AddClient(client) => {
                clients.push(client);
            }
            DispatcherMessage::Quotes(quotes) => {
                clients.retain(|client| client.send(quotes.clone()).is_ok());
            }
        }
    }
}
