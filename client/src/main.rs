mod client;

use crate::client::StockReceiver;
use clap::Parser;
use log::{debug, error};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Write},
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
    let cli = ClientCli::parse();

    let server = cli.server;
    let bind_addr = cli.udp;
    let file = cli.file;
    debug!("CLI params: {} {} {}\n\n", server, bind_addr, file);

    {
        let mut stream = TcpStream::connect(server)?;

        let tickers = read_tikers(&file).map_err(Box::new)?;
        if tickers.is_empty() {
            return Err("Incorrect tickers file".into());
        }

        stream.write_all(format!("STREAM {} {}\n", bind_addr, tickers.join(",")).as_bytes())?;
        // stream.write_all(b"\n")?;
        stream.flush()?;

        let mut line = String::new();
        let mut reader = BufReader::new(stream);
        reader.read_line(&mut line)?;
        if !line.starts_with("OK") {
            error!("Server rejected command: {}", line.trim());
            return Err(format!("Server rejected command: {}", line.trim()).into());
        }
    }

    println!("Command accepted, starting UDP receiver");

    let receiver = StockReceiver::new(&bind_addr)?;
    let handle = receiver.start_in_thread();
    debug!("Start receving data...");

    handle
        .join()
        .map_err(|e| format!("Received thread error: {:?}", e))?;

    Ok(())
}

fn read_tikers(filename: &str) -> Result<Vec<String>, std::io::Error> {
    let f = File::open(filename)?;
    let reader = io::BufReader::new(f);

    let mut data: Vec<String> = Vec::new();

    for line in reader.lines() {
        let line = line?;
        let line = line.trim();

        if line.is_empty() {
            continue;
        }

        data.push(line.to_string());
    }

    Ok(data)
}
