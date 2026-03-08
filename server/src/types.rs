use market_data::StockQuote;
use std::sync::mpsc;

pub enum DispatcherMessage {
    Quotes(Vec<StockQuote>),
    AddClient(mpsc::Sender<Vec<StockQuote>>),
}
