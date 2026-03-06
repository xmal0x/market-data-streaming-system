use log::{debug, error};
use market_data::StockQuote;
use std::{
    collections::HashSet,
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpStream, UdpSocket},
    str::FromStr,
    sync::mpsc::{self, TryRecvError},
    thread::{self},
    time::{Duration, Instant},
};

pub enum DispatcherMessage {
    Quotes(Vec<StockQuote>),
    AddClient(mpsc::Sender<Vec<StockQuote>>),
}

pub fn handle_client(mut stream: TcpStream, channel_sender: mpsc::Sender<DispatcherMessage>) {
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
                        let tickers: HashSet<String> = tickers
                            .split(',')
                            .map(|t| t.trim().to_string())
                            .filter(|t| !t.is_empty())
                            .collect();

                        if !tickers.is_empty() {
                            let addr = addr.to_string();

                            match StockSender::new(sender_addr) {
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
                                                    1000,
                                                    tickers,
                                                    dispatch_receiver,
                                                );
                                            });
                                            format!("OK\n").to_string()
                                        }
                                        Err(e) => {
                                            error!("AddClient send error: {e}");
                                            "ERROR: dispatcher unavailable\n".to_string()
                                        }
                                    }
                                }
                                Err(e) => {
                                    error!("Sending error: {e}\n");
                                    "ERROR: failed to create udp sender\n".to_string()
                                }
                            }
                        } else {
                            "ERROR: Empty tickers!".to_string()
                        }
                    } else {
                        "Error: usage STREAM <address> <ticker1,ticker2>".to_string()
                    }
                }
                _ => "Unknown command\n".to_string(),
            };

            if let Err(e) = stream.write_all(response.as_bytes()) {
                error!("write_all Error: {e}");
            };

            if let Err(e) = stream.flush() {
                error!("flush Error: {e}");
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
        tickers: HashSet<String>,
        data_receiver: mpsc::Receiver<Vec<StockQuote>>,
    ) -> () {
        println!("Broadcasting started: {} {}", target_addr, interval_ms);

        let mut last_ping = Instant::now();
        let ping_timeout = Duration::from_secs(10);
        if let Err(e) = self
            .socket
            .set_read_timeout(Some(Duration::from_millis(200)))
        {
            error!("Set timeout error {}", e);
            return;
        }

        loop {
            match data_receiver.try_recv() {
                Ok(data) => {
                    let filtered = data
                        .into_iter()
                        .filter(|quote| tickers.contains(&quote.ticker))
                        .collect();

                    match self.send_to(&filtered, &target_addr) {
                        Ok(_) => {
                            debug!("Data sended: {:?}\n", filtered);
                        }
                        Err(e) => error!("Sending error: {}", e),
                    }
                }
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => {
                    error!("Disconnected");
                    return;
                }
            };

            let mut buf = [0u8; 1024];

            match self.socket.recv_from(&mut buf) {
                Ok((number_of_bytes, sender_addr)) => {
                    if let Ok(target_addr) = SocketAddr::from_str(&target_addr) {
                        // PING must be from same address that was provided in STREAM command
                        if sender_addr == target_addr {
                            if let Ok(data) = str::from_utf8(&buf[..number_of_bytes]) {
                                if data == "PING" {
                                    debug!("PING RECEVED from {}", sender_addr);
                                    last_ping = Instant::now();
                                }
                            }
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(e) => error!("Receving data error {}", e),
            }

            if Instant::now() - last_ping > ping_timeout {
                error!("Client not send PING");
                return;
            }
        }
    }
}
