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
            let mut chunks = line.split_whitespace();

            let Some("STREAM") = chunks.next() else {
                write_all(&mut stream, "ERR: unknown command");
                return;
            };

            let Some(addr) = chunks.next() else {
                write_all(&mut stream, "ERR: usage STREAM <address> <ticker1,ticker2>");
                return;
            };

            let Some(tickers) = chunks.next() else {
                write_all(&mut stream, "ERR: usage STREAM <address> <ticker1,ticker2>");
                return;
            };

            let tickers: HashSet<String> = tickers
                .split(',')
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect();

            if tickers.is_empty() {
                write_all(&mut stream, "ERR: Empty tickers");
                return;
            }

            let addr = addr.to_string();

            match StockSender::new(SENDER_ADDR) {
                Ok(sender) => {
                    let (dispatch_sender, dispatch_receiver) = mpsc::channel();
                    match channel_sender.send(DispatcherMessage::AddClient(dispatch_sender)) {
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
                            write_all(&mut stream, "OK");
                        }
                        Err(e) => {
                            error!("Message for add client error: {e}");
                            write_all(&mut stream, "ERR: dispatcher unavailable");
                            return;
                        }
                    }
                }
                Err(e) => {
                    error!("Sending error: {e}\n");
                    write_all(&mut stream, "ERR: failed to create udp sender");
                    return;
                }
            }
        }
        Err(e) => {
            error!("Error: {e}");
        }
    }
}

fn write_all(stream: &mut TcpStream, msg: &str) {
    let _ = stream.write_all(format!("{}\n", msg).as_bytes());
    let _ = stream.flush();
}
