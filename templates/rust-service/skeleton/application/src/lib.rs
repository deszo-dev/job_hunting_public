#[derive(Debug, PartialEq, Eq)]
pub struct ReadError;

pub trait Input {
    fn read_line(&self) -> Result<String, ReadError>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum CheckError {
    Empty,
    Unavailable,
}

pub struct CheckInput<I>(I);

impl<I: Input> CheckInput<I> {
    pub fn new(input: I) -> Self {
        Self(input)
    }

    pub fn run(&self) -> Result<(), CheckError> {
        let line = self.0.read_line().map_err(|_| CheckError::Unavailable)?;
        if !__crate___domain::has_text(&line) {
            return Err(CheckError::Empty);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Sample(Option<&'static str>);

    impl Input for Sample {
        fn read_line(&self) -> Result<String, ReadError> {
            self.0.map(str::to_owned).ok_or(ReadError)
        }
    }

    #[test]
    fn accepts_repeated_valid_input() {
        let check = CheckInput::new(Sample(Some("hello")));
        assert_eq!(check.run(), Ok(()));
        assert_eq!(check.run(), Ok(()));
    }

    #[test]
    fn distinguishes_blank_input_from_read_failure() {
        assert_eq!(
            CheckInput::new(Sample(Some(" "))).run(),
            Err(CheckError::Empty)
        );
        assert_eq!(
            CheckInput::new(Sample(None)).run(),
            Err(CheckError::Unavailable)
        );
    }
}
