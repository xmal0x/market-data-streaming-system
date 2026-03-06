use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug)]
pub struct StockQuote {
    pub ticker: String,
    pub price: f64,
    pub volume: u32,
    pub timestamp: u64,
}

impl StockQuote {
    pub fn to_string(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.ticker, self.price, self.volume, self.timestamp
        )
    }

    pub fn from_string(quote: &str) -> Option<Self> {
        let mut parts = quote.split('|');
        if let (Some(ticker), Some(price), Some(volume), Some(timestamp)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        {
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

    pub fn generate(ticker: &str) -> Self {
        use rand::Rng;
        let mut rng = rand::rng();

        let timestamp = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(t) => t.as_secs(),
            Err(_) => panic!("SystemTime before UNIX EPOCH!"),
        };

        Self {
            ticker: ticker.to_string(),
            price: rng.random_range(0.0..1000.0),
            volume: rng.random_range(0..30),
            timestamp,
        }
    }
}
