use std::{
    fmt::Display,
    time::{SystemTime, SystemTimeError, UNIX_EPOCH},
};

#[derive(Clone, Debug)]
pub struct StockQuote {
    pub ticker: String,
    pub price: f64,
    pub volume: u32,
    pub timestamp: u64,
}

const LOWER_PRICE: f64 = 0.0;
const UPPER_PRICE: f64 = 100.0;
const LOWER_VOLUME: u32 = 0;
const UPPER_VOLUME: u32 = 30;

impl Display for StockQuote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}|{}|{}|{}",
            self.ticker, self.price, self.volume, self.timestamp
        )
    }
}

impl StockQuote {
    pub fn parse(quote: &str) -> Option<Self> {
        let mut parts = quote.split('|');
        if let (Some(ticker), Some(price), Some(volume), Some(timestamp)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        {
            if parts.next().is_some() {
                return None;
            }

            Some(Self {
                ticker: ticker.to_string(),
                price: price.parse().ok()?,
                volume: volume.parse().ok()?,
                timestamp: timestamp.parse().ok()?,
            })
        } else {
            None
        }
    }

    // MOCK generator
    pub fn generate(ticker: &str) -> Result<Self, SystemTimeError> {
        use rand::Rng;
        let mut rng = rand::rng();

        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();

        Ok(Self {
            ticker: ticker.to_string(),
            price: rng.random_range(LOWER_PRICE..UPPER_PRICE),
            volume: rng.random_range(LOWER_VOLUME..UPPER_VOLUME),
            timestamp,
        })
    }
}
