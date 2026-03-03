use crate::stock::StockQuote;
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpStream, UdpSocket},
    thread,
    time::Duration,
};

pub fn handle_client(stream: TcpStream) {
    let sender_addr = "127.0.0.1:0";

    let mut writer = stream.try_clone().expect("Error while cloning");
    let mut reader = BufReader::new(stream);

    let _ = writer.write_all(b"Welcome to market data streaming system\n");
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

                let mut parts = trimmed.split_whitespace();

                let response = match parts.next() {
                    Some("STREAM") => {
                        let addr = parts.next();
                        let tickers = parts.next();

                        if let (Some(addr), Some(tickers)) = (addr, tickers) {
                            println!("Stream data started to {} for {}", addr, tickers);
                            let tickers: Vec<&str> = tickers.split(',').collect();

                            match StockSender::new(sender_addr) {
                                Ok(sender) => {
                                    let _ = sender.start_broadcasting(addr, 1000, &tickers);
                                }
                                Err(e) => eprintln!("Sending error: {e}\n"),
                            }

                            format!("Your data: {} {:?}\n", addr, tickers)
                        } else {
                            "Error: usage STREAM <address> <ticker1,ticker2>".to_string()
                        }
                    }
                    _ => "Unknown command\n".to_string(),
                };

                let _ = writer.write_all(response.as_bytes());
                let _ = writer.flush();
            }
            Err(_) => {
                return;
            }
        }
    }
}

struct StockSender {
    socket: UdpSocket,
}

impl StockSender {
    pub fn new(bind_addr: &str) -> Result<Self, std::io::Error> {
        let socket = UdpSocket::bind(bind_addr)?;
        Ok(Self { socket })
    }

    fn send_to(
        &self,
        quotes: &Vec<StockQuote>,
        target_addr: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut prepared_data = String::new();
        for quote in quotes {
            let quote = quote.to_string();
            prepared_data.push_str(&format!("{},", quote));
        }
        self.socket.send_to(prepared_data.as_bytes(), target_addr)?;
        Ok(())
    }

    pub fn start_broadcasting(
        &self,
        target_addr: &str,
        interval_ms: u64,
        tickers: &Vec<&str>,
    ) -> Result<Self, std::io::Error> {
        println!("Broadcasting started: {} {}", target_addr, interval_ms);

        loop {
            let mut quotes: Vec<StockQuote> = Vec::new();
            for ticker in tickers {
                let quote = StockQuote::generate(ticker);
                quotes.push(quote);
            }
            match self.send_to(&quotes, target_addr) {
                Ok(_) => {
                    println!("Data sended: {:?}\n", quotes);
                }
                Err(e) => eprintln!("Sending error: {}", e),
            }
            thread::sleep(Duration::from_millis(interval_ms));
        }
    }
}
