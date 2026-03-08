use crate::types::DispatcherMessage;
use market_data::StockQuote;
use std::sync::mpsc;

pub fn dispatcher(receiver: mpsc::Receiver<DispatcherMessage>) {
    let mut clients: Vec<mpsc::Sender<Vec<StockQuote>>> = Vec::new();
    while let Ok(msg) = receiver.recv() {
        match msg {
            DispatcherMessage::AddClient(client) => {
                clients.push(client);
            }
            DispatcherMessage::Quotes(quotes) => {
                clients.retain(|client| client.send(quotes.clone()).is_ok());
            }
        }
    }
}
