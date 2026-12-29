use std::{error::Error, fs, process::Command};

fn app() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_operations-app"));
    command
        .env_remove("OPERATIONS_LOG_LEVEL")
        .env_remove("OPERATIONS_LOG_FORMAT")
        .env_remove("OPERATIONS_CONFIG")
        .env_remove("OPERATIONS_READINESS_ADDR")
        .env_remove("OPERATIONS_DATABASE_URL")
        .env_remove("OPERATIONS_NATS_URL")
        .env_remove("OPERATIONS_PUBLISH_RETRY_INTERVAL_MS")
        .env_remove("OPERATIONS_EVENTS_STREAM")
        .env_remove("OPERATIONS_EVENTS_CONSUMER");
    command
}

fn run_expect_failure(mut command: Command) -> Result<(String, String), Box<dyn Error>> {
    use std::{
        io::Read,
        process::Stdio,
        thread::sleep,
        time::{Duration, Instant},
    };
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
fn rejects_invalid_settings_without_echoing_secrets() -> Result<(), Box<dyn Error>> {
    let path = std::env::temp_dir().join(format!("operations-{}-bad.toml", std::process::id()));
    fs::write(&path, "readiness_addr = 'secret-test")?;
    let mut bad_level = app();
    bad_level.env("OPERATIONS_LOG_LEVEL", "secret-test");
    let mut bad_file = app();
    bad_file.env("OPERATIONS_CONFIG", &path);
    let mut bad_addr = app();
    bad_addr.env("OPERATIONS_READINESS_ADDR", "secret-test");
    let mut zero_port = app();
    zero_port.env("OPERATIONS_READINESS_ADDR", "127.0.0.1:0");
    let mut only_db = app();
    only_db.env(
        "OPERATIONS_DATABASE_URL",
        "postgres://u:secret-test@127.0.0.1:5432/db",
    );
    let mut only_nats = app();
    only_nats.env("OPERATIONS_NATS_URL", "nats://secret-test:4222");
    let mut blank_nats = app();
    blank_nats
        .env(
            "OPERATIONS_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:5432/db",
        )
        .env("OPERATIONS_NATS_URL", " ");
    for value in ["0", "secret-test"] {
        let mut invalid = app();
        invalid.env("OPERATIONS_PUBLISH_RETRY_INTERVAL_MS", value);
        run_expect_failure(invalid)?;
    }
    let mut blank_stream = app();
    blank_stream.env("OPERATIONS_EVENTS_STREAM", " ");
    let mut empty_consumer = app();
    empty_consumer.env("OPERATIONS_EVENTS_CONSUMER", "");
    for cmd in [
        bad_level,
        bad_file,
        bad_addr,
        zero_port,
        only_db,
        only_nats,
        blank_nats,
        blank_stream,
        empty_consumer,
    ] {
        run_expect_failure(cmd)?;
    }
    let mut unavailable_db = app();
    unavailable_db
        .env("OPERATIONS_LOG_FORMAT", "json")
        .env(
            "OPERATIONS_DATABASE_URL",
            "postgres://u:secret-test@127.0.0.1:1/db",
        )
        .env("OPERATIONS_NATS_URL", "nats://secret-test@127.0.0.1:1");
    let (_, stderr) = run_expect_failure(unavailable_db)?;
    assert!(stderr.contains("PostgreSQL"));
    fs::remove_file(path)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn startup_and_shutdown() -> Result<(), Box<dyn Error>> {
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
        process::Child,
        thread::sleep,
        time::{Duration, Instant},
    };

    struct Service(Child);
    impl Drop for Service {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    for signal in ["-TERM", "-INT"] {
        let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let path = std::env::temp_dir().join(format!("operations-{}-ok.toml", std::process::id()));
        let mut cmd = app();
        cmd.env("OPERATIONS_CONFIG", &path);
        if signal == "-TERM" {
            fs::write(&path, format!("readiness_addr = '{address}'"))?;
        } else {
            fs::write(&path, "readiness_addr = '127.0.0.1:0'")?;
            cmd.env("OPERATIONS_READINESS_ADDR", address.to_string());
        }
        let mut service = Service(cmd.spawn()?);
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut socket = loop {
            if let Ok(stream) = TcpStream::connect(address) {
                break stream;
            }
            assert!(service.0.try_wait()?.is_none() && Instant::now() < deadline);
            sleep(Duration::from_millis(20));
        };
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;
        let mut response = [0; 6];
        socket.read_exact(&mut response)?;
        assert_eq!(&response, b"ready\n");
        assert!(
            Command::new("kill")
                .args([signal, &service.0.id().to_string()])
                .status()?
                .success()
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while service.0.try_wait()?.is_none() {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(20));
        }
        assert!(service.0.wait()?.success());
        assert!(TcpStream::connect(address).is_err());
        fs::remove_file(path)?;
    }
    Ok(())
}
