pub fn has_text(line: &str) -> bool {
    !line.trim().is_empty()
}

#[cfg(test)]
mod tests {
    #[test]
    fn whitespace_alone_is_not_text() {
        assert!(!super::has_text(" \t\n"));
        assert!(super::has_text(" x "));
    }
}
