use std::{
    error::Error,
    fs,
    io::Read,
    process::{Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

fn app() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_sources-app"));
    command
        .env_remove("SOURCES_LOG_LEVEL")
        .env_remove("SOURCES_LOG_FORMAT")
        .env_remove("SOURCES_CONFIG")
        .env_remove("SOURCES_READINESS_ADDR")
        .env_remove("SOURCES_DATABASE_URL")
        .env_remove("SOURCES_NATS_URL")
        .env_remove("SOURCES_RPC_PLATFORM");
    command
}

fn run_expect_failure(mut command: Command) -> Result<(String, String), Box<dyn Error>> {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err("process did not exit on invalid settings".into());
        }
        sleep(Duration::from_millis(20));
    };
    assert!(!status.success());
    let mut stdout = String::new();
    let mut stderr = String::new();
    if let Some(mut out) = child.stdout.take() {
        out.read_to_string(&mut stdout)?;
    }
    if let Some(mut err) = child.stderr.take() {
        err.read_to_string(&mut stderr)?;
    }
    assert!(!stdout.contains("secret-test"));
    assert!(!stderr.contains("secret-test"));
    assert!(!stdout.contains("\"ready\""));
    assert!(!stderr.contains("\"ready\""));
    Ok((stdout, stderr))
}

#[test]
fn rejects_invalid_cli_and_settings_without_echoing_secrets() -> Result<(), Box<dyn Error>> {
    let path = std::env::temp_dir().join(format!("sources-{}-bad.toml", std::process::id()));
    fs::write(&path, "unknown_key = 'secret-test'\n")?;

    let mut bad_arg = app();
    bad_arg.arg("unknown");
    let mut missing_import_path = app();
    missing_import_path.arg("import");
    let mut extra_import_arg = app();
    extra_import_arg.args(["import", "a.json", "b.json"]);
    let mut bad_file = app();
    bad_file.env("SOURCES_CONFIG", &path);
    let mut bad_level = app();
    bad_level
        .env("SOURCES_LOG_LEVEL", "secret-test")
        .env(
            "SOURCES_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:1/db",
        )
        .env("SOURCES_NATS_URL", "nats://127.0.0.1:1");
    let mut bad_addr = app();
    bad_addr
        .env("SOURCES_READINESS_ADDR", "secret-test")
        .env(
            "SOURCES_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:1/db",
        )
        .env("SOURCES_NATS_URL", "nats://127.0.0.1:1");
    let mut zero_port = app();
    zero_port
        .env("SOURCES_READINESS_ADDR", "127.0.0.1:0")
        .env(
            "SOURCES_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:1/db",
        )
        .env("SOURCES_NATS_URL", "nats://127.0.0.1:1");
    let mut missing_db = app();
    missing_db.env("SOURCES_NATS_URL", "nats://secret-test@127.0.0.1:1");
    let mut missing_nats = app();
    missing_nats.env(
        "SOURCES_DATABASE_URL",
        "postgres://u:secret-test@127.0.0.1:1/db",
    );
    let mut import_missing_db = app();
    import_missing_db.args(["import", "-"]);
    let mut blank_platform = app();
    blank_platform
        .env("SOURCES_RPC_PLATFORM", "  ")
        .env(
            "SOURCES_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:1/db",
        )
        .env("SOURCES_NATS_URL", "nats://127.0.0.1:1");

    for cmd in [
        bad_arg,
        missing_import_path,
        extra_import_arg,
        bad_file,
        bad_level,
        bad_addr,
        zero_port,
        missing_db,
        missing_nats,
        import_missing_db,
        blank_platform,
    ] {
        run_expect_failure(cmd)?;
    }

    let mut unavailable_db = app();
    unavailable_db
        .env("SOURCES_LOG_FORMAT", "json")
        .env(
            "SOURCES_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:1/db",
        )
        .env("SOURCES_NATS_URL", "nats://secret-test@127.0.0.1:1");
    let (_, stderr) = run_expect_failure(unavailable_db)?;
    assert!(stderr.contains("PostgreSQL"));

    let mut import_unavailable_db = app();
    import_unavailable_db
        .args(["import", "-"])
        .env("SOURCES_LOG_FORMAT", "json")
        .env(
            "SOURCES_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:1/db",
        );
    let (_, import_stderr) = run_expect_failure(import_unavailable_db)?;
    assert!(import_stderr.contains("PostgreSQL"));

    fs::remove_file(path)?;
    Ok(())
}
