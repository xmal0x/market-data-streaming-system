use log::error;
use std::{
    collections::HashSet,
    io::{BufRead, BufReader, Write},
    net::TcpStream,
    sync::mpsc,
    thread,
};

use crate::{stock_sender::StockSender, types::DispatcherMessage};

const SENDER_ADDR: &str = "127.0.0.1:0";
const BROADCAST_INTERVAL_MS: u64 = 1000;

pub fn handle_client(mut stream: TcpStream, channel_sender: mpsc::Sender<DispatcherMessage>) {
    let mut reader = BufReader::new(&stream);

    let mut line = String::new();

    match reader.read_line(&mut line) {
        Ok(0) => {}
        Ok(_) => {
            let mut parts = line.split_whitespace();

            let response = match parts.next() {
                Some("STREAM") => {
                    let addr = parts.next();
                    let tickers = parts.next();

                    if let (Some(addr), Some(tickers)) = (addr, tickers) {
                        let tickers: HashSet<String> = tickers
                            .split(',')
                            .map(|t| t.trim().to_string())
                            .filter(|t| !t.is_empty())
                            .collect();

                        if !tickers.is_empty() {
                            let addr = addr.to_string();

                            match StockSender::new(SENDER_ADDR) {
                                Ok(sender) => {
                                    let (dispatch_sender, dispatch_receiver) = mpsc::channel();
                                    match channel_sender
                                        .send(DispatcherMessage::AddClient(dispatch_sender))
                                    {
                                        Ok(_) => {
                                            let _ = thread::spawn(move || {
                                                println!("UDP broadcast thread started");
                                                sender.start_broadcasting(
                                                    addr,
                                                    BROADCAST_INTERVAL_MS,
                                                    &tickers,
                                                    dispatch_receiver,
                                                );
                                            });
                                            "OK\n".to_string()
                                        }
                                        Err(e) => {
                                            error!("Message for add client error: {e}");
                                            "ERR: dispatcher unavailable\n".to_string()
                                        }
                                    }
                                }
                                Err(e) => {
                                    error!("Sending error: {e}\n");
                                    "ERR: failed to create udp sender\n".to_string()
                                }
                            }
                        } else {
                            "ERR: Empty tickers!\n".to_string()
                        }
                    } else {
                        "ERR: usage STREAM <address> <ticker1,ticker2>\n".to_string()
                    }
                }
                _ => "Unknown command\n".to_string(),
            };

            if let Err(e) = stream.write_all(response.as_bytes()) {
                error!("Error: {e}");
            };

            if let Err(e) = stream.flush() {
                error!("Error: {e}");
            }
        }
        Err(e) => {
            error!("Error: {e}");
        }
    }
}
