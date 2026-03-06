use std::{
    net::UdpSocket,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use market_data::StockQuote;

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
                eprintln!("Error in receive_loop {}", e);
            }
        })
    }

    fn receive_loop(self) -> Result<(), Box<dyn std::error::Error>> {
        let mut buf = [0u8; 1024];
        let mut last_ping = Instant::now();
        let ping_timeout = Duration::from_secs(2);
        let mut server_addr = String::new();

        self.socket
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();

        println!("Waiting data...");

        loop {
            if !&server_addr.is_empty() && Instant::now() - last_ping >= ping_timeout {
                self.socket.send_to(b"PING", &server_addr)?;
                println!("PING SENDED to {}", &server_addr);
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
                        let quote = StockQuote::from_string(quote).unwrap();
                        println!(
                            "T:{} P:{} V:{} T:{}",
                            quote.ticker, quote.price, quote.volume, quote.timestamp
                        );
                    }
                    println!("\n");
                }
                Err(e) => {
                    // eprintln!("Error data receving: {}", e)
                }
            }
        }
    }
}
