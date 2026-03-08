use crate::types::DispatcherMessage;
use log::{debug, error};
use market_data::StockQuote;
use std::{sync::mpsc, thread, time::Duration};

pub fn generator(sender: mpsc::Sender<DispatcherMessage>) {
    // TODO read from file
    let tickers = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA"];
    loop {
        let mut quotes: Vec<StockQuote> = Vec::new();
        for ticker in tickers {
            match StockQuote::generate(ticker) {
                Ok(quote) => quotes.push(quote),
                Err(e) => {
                    error!("Generate quote data error {e}");
                    return;
                }
            }
        }

        match sender.send(DispatcherMessage::Quotes(quotes)) {
            Ok(_) => debug!("Stocks generated and sended to dispatcher"),
            Err(e) => {
                error!("Generator send error {e}");
                return;
            }
        }
        thread::sleep(Duration::from_millis(1000));
    }
}
