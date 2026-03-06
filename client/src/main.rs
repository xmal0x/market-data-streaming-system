use std::{
    fs::File,
    io::{self, BufRead, BufReader, Write},
    net::TcpStream,
};

use crate::client::StockReceiver;
use clap::Parser;

mod client;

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
    let cli = ClientCli::parse();

    let server = cli.server;
    let bind_addr = cli.udp;
    let file = cli.file;

    println!("params: {} {} {}\n\n", server, bind_addr, file);
    {
        let mut stream = TcpStream::connect(server)?;

        let tickers = read_tikers(&file).map_err(Box::new)?;

        stream.write_all(format!("STREAM {} {}", bind_addr, tickers.join(",")).as_bytes())?;
        stream.write_all(b"\n")?;
        stream.flush()?;

        let mut line = String::new();
        let mut reader = BufReader::new(stream);
        reader.read_line(&mut line)?;
        if !line.starts_with("OK") {
            return Err(format!("Server rejected command: {}", line.trim()).into());
        }
        print!("FROM SERVER: {}", line);
    }

    println!("Command accepted, starting UDP receiver");

    let receiver = StockReceiver::new(&bind_addr)?;
    let handle = receiver.start_in_thread();
    println!("Start receving data...");

    let _ = handle.join();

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
