use std::{
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpStream, UdpSocket},
    str::FromStr,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use market_data::StockQuote;

pub fn handle_client(mut stream: TcpStream) {
    let sender_addr = "127.0.0.1:0";

    let mut reader = BufReader::new(&stream);

    let mut line = String::new();

    match reader.read_line(&mut line) {
        Ok(0) => {
            return;
        }
        Ok(_) => {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return;
            }

            let mut parts = trimmed.split_whitespace();

            let response = match parts.next() {
                Some("STREAM") => {
                    let addr = parts.next();
                    let tickers = parts.next();

                    if let (Some(addr), Some(tickers)) = (addr, tickers) {
                        let tickers: Vec<String> = tickers
                            .split(",")
                            .map(|t| t.trim().to_string())
                            .filter(|t| !t.is_empty())
                            .collect();

                        if !tickers.is_empty() {
                            let addr = addr.to_string();

                            match StockSender::new(sender_addr) {
                                Ok(sender) => {
                                    let _ = thread::spawn(move || {
                                        println!("UDP broadcast thread started");
                                        sender.start_broadcasting(addr, 1000, tickers);
                                    });
                                }
                                Err(e) => eprintln!("Sending error: {e}\n"),
                            }
                            format!("OK\n")
                        } else {
                            eprintln!("Empty tickers!\n");
                            "ERROR: Empty tickers!".to_string()
                        }
                    } else {
                        "Error: usage STREAM <address> <ticker1,ticker2>".to_string()
                    }
                }
                _ => "Unknown command\n".to_string(),
            };

            if let Err(e) = stream.write_all(response.as_bytes()) {
                eprintln!("write_all Error: {e}");
            };

            if let Err(e) = stream.flush() {
                eprintln!("flush Error: {e}");
            }
        }
        Err(_) => {
            return;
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

        // remove last ','
        if !prepared_data.is_empty() {
            prepared_data.pop();
        }

        self.socket.send_to(prepared_data.as_bytes(), target_addr)?;
        Ok(())
    }

    pub fn start_broadcasting(
        &self,
        target_addr: String,
        interval_ms: u64,
        tickers: Vec<String>,
    ) -> () {
        println!("Broadcasting started: {} {}", target_addr, interval_ms);

        let mut last_ping = Instant::now();
        let mut last_send = Instant::now();
        let ping_timeout = Duration::from_secs(10);
        self.socket
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();

        loop {
            let mut buf = [0u8; 1024];

            match self.socket.recv_from(&mut buf) {
                Ok((number_of_bytes, sender_addr)) => {
                    if sender_addr == SocketAddr::from_str(&target_addr).unwrap() {
                        let data = str::from_utf8(&buf[..number_of_bytes]).unwrap();
                        if data == "PING" {
                            println!("PING RECEVED from {}", sender_addr);
                            last_ping = Instant::now();
                        }
                    }
                }
                Err(_) => {}
            }

            if Instant::now() - last_ping > ping_timeout {
                eprintln!("Client not send PING");
                return;
            }

            if Instant::now() - last_send < Duration::from_millis(interval_ms) {
                continue;
            }

            let mut quotes: Vec<StockQuote> = Vec::new();
            for ticker in &tickers {
                let quote = StockQuote::generate(&ticker);
                quotes.push(quote);
            }
            match self.send_to(&quotes, &target_addr) {
                Ok(_) => {
                    last_send = Instant::now();
                    println!("Data sended: {:?}\n", quotes);
                }
                Err(e) => eprintln!("Sending error: {}", e),
            }
        }
    }
}
