use std::{
    net::UdpSocket,
    thread::{self, JoinHandle},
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
                eprintln!("Error in receive_loop {}", e);
            }
        })
    }

    fn receive_loop(self) -> Result<(), Box<dyn std::error::Error>> {
        let mut buf = [0u8; 1024];

        println!("Waiting data...");

        loop {
            match self.socket.recv_from(&mut buf) {
                Ok((number_of_bytes, src_addr)) => {
                    println!(
                        "DATA RECEIVED!: {} {} {:?}",
                        number_of_bytes,
                        src_addr,
                        str::from_utf8(&buf[..number_of_bytes])
                    )
                }
                Err(e) => {
                    eprintln!("Error data receving: {}", e)
                }
            }
        }
    }
}
