mod client;

use crate::client::StockReceiver;
use clap::Parser;
use log::{debug, error, info};
use market_data::get_tickers_from_file;
use std::{
    io::{BufRead, BufReader, Write},
    net::TcpStream,
};

#[derive(Parser)]
#[command(name = "StockClient")]
#[command(version = "1.0")]
#[command(about = "Client for market data streaming system", long_about = None)]
pub struct ClientCli {
    #[arg(long, short)]
    pub server: String,
    #[arg(long, short)]
    pub udp: String,
    #[arg(long, short)]
    pub file: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    let ClientCli { server, udp, file } = ClientCli::parse();

    debug!("CLI params: {} {} {}", server, udp, file);

    connect(&server, &file, &udp)?;

    info!("Command accepted, starting UDP receiver");

    let receiver = StockReceiver::new(&udp)?;
    let handle = receiver.start_in_thread();
    debug!("Start receiving data...");

    let _ = handle
        .join()
        .map_err(|e| format!("Received thread error: {:?}", e))?;

    Ok(())
}

fn connect(server: &str, file: &str, bind_addr: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(server)?;

    let tickers = get_tickers_from_file(file)?;
    if tickers.is_empty() {
        return Err("Error whyle reading tickers file".into());
    }

    stream.write_all(format!("STREAM {} {}\n", bind_addr, tickers.join(",")).as_bytes())?;
    stream.flush()?;

    let mut line = String::new();
    let mut reader = BufReader::new(stream);
    reader.read_line(&mut line)?;
    if !line.starts_with("OK") {
        error!("Server rejected command: {}", line.trim());
        return Err(format!("Server rejected command: {}", line.trim()).into());
    }

    Ok(())
}
