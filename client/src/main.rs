use std::{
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

    let (mut stream, _) = connect(&server)?;

    let stdin = io::stdin();
    print!("system>");
    io::stdout().flush()?;

    let mut input = String::new();
    stdin.read_line(&mut input)?;
    let trimmed = input.trim();

    stream.write_all(trimmed.as_bytes())?;
    stream.write_all(b"\n")?;
    stream.flush()?;

    let receiver = StockReceiver::new(&bind_addr)?;
    let handle = receiver.start_in_thread();

    println!("Start receving data...");
    let _ = handle.join();

    Ok(())
}

fn connect(addr: &str) -> io::Result<(TcpStream, BufReader<TcpStream>)> {
    let stream = TcpStream::connect(addr)?;
    let mut reader = BufReader::new(stream.try_clone()?);

    let mut line = String::new();
    reader.read_line(&mut line)?;
    println!("{}", line);

    Ok((stream, reader))
}
