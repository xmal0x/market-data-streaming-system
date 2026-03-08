use market_data::StockQuote;
use std::sync::{Arc, mpsc};

pub enum DispatcherMessage {
    Quotes(Vec<StockQuote>),
    AddClient(mpsc::Sender<Arc<Vec<StockQuote>>>),
}
