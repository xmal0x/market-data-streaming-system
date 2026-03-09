## Market data streaming system
### Usage

**Server**

Example

`cargo run -p server`

`RUST_LOG=debug cargo run -p server` // for debug logs

**Clients**

Example

`cargo run -p client -- --server 127.0.0.1:7878 --udp 127.0.0.1:8080 --file tickers1.txt`

`RUST_LOG=debug cargo run -p client -- --server 127.0.0.1:7878 --udp 127.0.0.1:8080 --file tickers1.txt` // for debug logs


### Contains

- `client` client logic
- `server` server logic
- `market_data` shared lib
