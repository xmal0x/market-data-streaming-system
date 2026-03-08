use crate::{error::DispatcherError, types::DispatcherMessage};
use log::debug;
use market_data::StockQuote;
use std::sync::{Arc, mpsc};

pub fn run_dispatcher(receiver: mpsc::Receiver<DispatcherMessage>) -> Result<(), DispatcherError> {
    let mut clients: Vec<mpsc::Sender<Arc<Vec<StockQuote>>>> = Vec::new();
    loop {
        match receiver.recv() {
            Ok(msg) => match msg {
                DispatcherMessage::AddClient(client) => {
                    debug!("Added new client to dispatcher");
                    clients.push(client);
                }
                DispatcherMessage::Quotes(quotes) => {
                    debug!("Received new quotes in dispatcher");
                    let quotes = Arc::new(quotes);
                    clients.retain(|client| client.send(Arc::clone(&quotes)).is_ok());
                }
            },
            Err(e) => return Err(DispatcherError::RecvError(e)),
        }
    }
}
