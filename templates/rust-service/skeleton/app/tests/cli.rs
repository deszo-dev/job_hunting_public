use std::{
    io::Write,
    process::{Command, Output, Stdio},
};

fn invoke(input: &str, config: &str) -> std::io::Result<Output> {
    let mut child = Command::new(env!("CARGO_BIN_EXE___service__-app"))
        .env("__PREFIX___CONFIG", config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(input.as_bytes())?;
    }
    child.wait_with_output()
}

#[test]
fn accepts_nonblank_input_without_logging_it() -> std::io::Result<()> {
    let output = invoke("private-example\n", "example.toml")?;
    assert!(output.status.success());
    let log = String::from_utf8_lossy(&output.stdout);
    assert!(log.contains("example_completed"));
    assert!(!log.contains("private-example"));
    assert!(output.stderr.is_empty());
    Ok(())
}

#[test]
fn rejects_blank_input_and_missing_config() -> std::io::Result<()> {
    for (input, config, reason) in [
        ("  \n", "example.toml", "empty input"),
        ("", "private-missing.toml", "invalid configuration"),
    ] {
        let output = invoke(input, config)?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains(reason));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("private"));
    }
    Ok(())
}
