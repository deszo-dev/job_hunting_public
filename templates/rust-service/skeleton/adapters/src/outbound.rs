use __crate___application::{Input, ReadError};

pub struct Stdin;

impl Input for Stdin {
    fn read_line(&self) -> Result<String, ReadError> {
        let mut line = String::new();
        std::io::stdin()
            .read_line(&mut line)
            .map_err(|_| ReadError)?;
        Ok(line)
    }
}
