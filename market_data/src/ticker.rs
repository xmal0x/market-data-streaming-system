use std::{
    fs::File,
    io::{self, BufRead},
};

pub fn get_tickers_from_file(filename: &str) -> Result<Vec<String>, std::io::Error> {
    let f = File::open(filename)?;
    let reader = io::BufReader::new(f);

    let mut data: Vec<String> = Vec::new();

    for line in reader.lines() {
        let line = line?;
        let line = line.trim();

        if line.is_empty() {
            continue;
        }

        data.push(line.to_string());
    }

    Ok(data)
}
