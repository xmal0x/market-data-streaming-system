use std::{
    fmt::Display,
    sync::mpsc::{RecvError, SendError},
    time::SystemTimeError,
};

use crate::types::DispatcherMessage;

pub enum GeneratorError {
    ReadFile(std::io::Error),
    GenerateQuote(SystemTimeError),
    SendError(SendError<DispatcherMessage>),
}

impl Display for GeneratorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self {
            GeneratorError::GenerateQuote(e) => write!(f, "Generate quote error: {e}"),
            GeneratorError::ReadFile(e) => write!(f, "Read file error: {e}"),
            GeneratorError::SendError(e) => write!(f, "Send data error: {e}"),
        }
    }
}

pub enum DispatcherError {
    RecvError(RecvError),
}

impl Display for DispatcherError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self {
            DispatcherError::RecvError(e) => write!(f, "Receiving data error: {e}"),
        }
    }
}
