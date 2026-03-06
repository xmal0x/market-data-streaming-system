use log::{debug, error};
use market_data::StockQuote;
use std::{
    net::UdpSocket,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub struct StockReceiver {
    socket: UdpSocket,
}

impl StockReceiver {
    pub fn new(bind_addr: &str) -> Result<Self, std::io::Error> {
        let socket = UdpSocket::bind(bind_addr)?;
        Ok(Self { socket })
    }

    pub fn start_in_thread(self) -> JoinHandle<()> {
        thread::spawn(move || {
            if let Err(e) = self.receive_loop() {
                error!("Error in receive_loop {}", e);
            }
        })
    }

    fn receive_loop(self) -> Result<(), Box<dyn std::error::Error>> {
        let mut buf = [0u8; 1024];
        let mut last_ping = Instant::now();
        let ping_timeout = Duration::from_secs(2);
        let mut server_addr = String::new();

        self.socket
            .set_read_timeout(Some(Duration::from_millis(200)))?;

        println!("Waiting data...");

        loop {
            if !&server_addr.is_empty() && Instant::now() - last_ping >= ping_timeout {
                self.socket.send_to(b"PING", &server_addr)?;
                debug!("PING SENDED to {}", &server_addr);
                last_ping = Instant::now();
            }

            match self.socket.recv_from(&mut buf) {
                Ok((number_of_bytes, srv_addr)) => {
                    if server_addr.is_empty() {
                        server_addr = srv_addr.to_string();
                    }
                    let data = str::from_utf8(&buf[..number_of_bytes])?;
                    let data = data.split(",");
                    for quote in data {
                        match StockQuote::from_string(quote) {
                            Some(quote) => {
                                println!(
                                    "Ticker:{} Price:{} Volume:{} Timestamp:{}",
                                    quote.ticker, quote.price, quote.volume, quote.timestamp
                                );
                            }
                            None => error!("Parsing stock error"),
                        }
                    }
                    println!("\n");
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(e) => return Err(Box::new(e)),
            }
        }
    }
}
