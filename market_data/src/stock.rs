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
    pub fn from_string(quote: &str) -> Option<Self> {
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

    pub fn generate(ticker: &str) -> Result<Self, SystemTimeError> {
        use rand::Rng;
        let mut rng = rand::rng();

        let price_range = 0.0..1000.0;
        let volume_range = 0..30;

        let timestamp = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(t) => t.as_secs(),
            Err(e) => return Err(e),
        };

        Ok(Self {
            ticker: ticker.to_string(),
            price: rng.random_range(price_range),
            volume: rng.random_range(volume_range),
            timestamp,
        })
    }
}
