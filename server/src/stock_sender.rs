use log::{debug, error, info};
use market_data::StockQuote;
use std::{
    collections::HashSet,
    net::{SocketAddr, UdpSocket},
    str::FromStr,
    sync::{
        Arc,
        mpsc::{self, TryRecvError},
    },
    time::{Duration, Instant},
};

const PING_CHECK_TIMEOUT: u64 = 5;
const READ_TIMEOUT: u64 = 200;

pub struct StockSender {
    socket: UdpSocket,
}

impl StockSender {
    pub fn new(bind_addr: &str) -> Result<Self, std::io::Error> {
        let socket = UdpSocket::bind(bind_addr)?;
        Ok(Self { socket })
    }

    pub fn start_broadcasting(
        &self,
        target_addr: String,
        interval_ms: u64,
        tickers: &HashSet<String>,
        data_receiver: mpsc::Receiver<Arc<Vec<StockQuote>>>,
    ) {
        info!("Start broadcasting: {} {}", target_addr, interval_ms);

        let mut last_ping = Instant::now();
        let ping_timeout = Duration::from_secs(PING_CHECK_TIMEOUT);
        if let Err(e) = self
            .socket
            .set_read_timeout(Some(Duration::from_millis(READ_TIMEOUT)))
        {
            error!("Set timeout error {}", e);
            return;
        }

        if let Ok(target_addr) = SocketAddr::from_str(&target_addr) {
            loop {
                match data_receiver.try_recv() {
                    Ok(data) => {
                        let filtered: Vec<StockQuote> = data
                            .iter()
                            .filter(|quote| tickers.contains(&quote.ticker))
                            .cloned()
                            .collect();

                        if filtered.is_empty() {
                            continue;
                        }

                        match self.send_to(&filtered, target_addr) {
                            Ok(_) => {
                                debug!("Data sent: {:?}", filtered);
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
                        // PING must be from same address that was provided in STREAM command
                        if sender_addr == target_addr
                            && let Ok(data) = str::from_utf8(&buf[..number_of_bytes])
                            && data == "PING"
                        {
                            debug!("Ping received from {}", sender_addr);
                            last_ping = Instant::now();
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(e) => error!("Receiving data error {}", e),
                }

                if last_ping.elapsed() > ping_timeout {
                    info!(
                        "Client not send Ping for last {}s, disconnected",
                        PING_CHECK_TIMEOUT
                    );
                    info!("Client not send PING");
                    return;
                }
            }
        } else {
            error!("Parsing address error {}", target_addr)
        }
    }

    fn send_to(
        &self,
        quotes: &[StockQuote],
        target_addr: SocketAddr,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut prepared_data: Vec<String> = Vec::new();
        for quote in quotes {
            let quote = quote.to_string();
            prepared_data.push(quote);
        }

        self.socket
            .send_to(prepared_data.join(",").as_bytes(), target_addr)?;
        Ok(())
    }
}
