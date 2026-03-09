use crate::{error::GeneratorError, types::DispatcherMessage};
use log::{debug, error};
use market_data::{StockQuote, get_tickers_from_file};
use std::{sync::mpsc, thread, time::Duration};

const GENERATE_INTERVAL: u64 = 1000;

pub fn run_generator(
    sender: mpsc::Sender<DispatcherMessage>,
    tickers_file: &str,
) -> Result<(), GeneratorError> {
    let tickers = match get_tickers_from_file(tickers_file) {
        Ok(t) => t,
        Err(e) => {
            error!("Read tickers data error {e}");
            return Err(GeneratorError::ReadFile(e));
        }
    };

    loop {
        let mut quotes = Vec::with_capacity(tickers.len());
        for ticker in &tickers {
            match StockQuote::generate(ticker) {
                Ok(quote) => quotes.push(quote),
                Err(e) => {
                    error!("Generate quote data error {e}");
                    return Err(GeneratorError::GenerateQuote(e));
                }
            }
        }

        match sender.send(DispatcherMessage::Quotes(quotes)) {
            Ok(_) => debug!("Stocks generated and sent to dispatcher"),
            Err(e) => {
                error!("Generator send error {e}");
                return Err(GeneratorError::SendError(e));
            }
        }
        thread::sleep(Duration::from_millis(GENERATE_INTERVAL));
    }
}
