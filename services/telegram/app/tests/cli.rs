use std::{env, fs, process::Command};

#[test]
fn reject_invalid_configuration_without_disclosure() -> std::io::Result<()> {
    for args in [
        vec!["check"],
        vec!["login", "secret-argument"],
        vec!["unknown"],
    ] {
        let mut cli = Command::new(env!("CARGO_BIN_EXE_telegram-app"));
        cli.env_remove("TG_API_ID")
            .env("TG_API_HASH", "secret-hash");
        if args.len() > 1 {
            cli.env("TG_API_ID", "1").env("TG_API_HASH", "a".repeat(32));
        }
        let output = cli.args(args).output()?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_eq!(output.stderr, b"FAILED Configuration\n");
    }
    Ok(())
}

#[test]
fn prepare_registry_parses_markdown_without_telegram_credentials()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = env::temp_dir().join(format!("tg57-cli-prep-{}", std::process::id()));
    fs::create_dir_all(&dir)?;
    let md_path = dir.join("channels.md");
    let out_path = dir.join("registry.json");
    fs::write(
        &md_path,
        concat!(
            "# Demo\n\n",
            "## Реестр\n\n",
            "### Оба типа (1)\n\n",
            "| Канал | Вакансия | Проект | Тематика | Проход | Проверка |\n",
            "| --- | ---: | ---: | --- | ---: | --- |\n",
            "| [Alpha](https://t.me/synth_alpha) | [42](https://t.me/synth_alpha/42) | — | x | 0 | y |\n\n",
            "## Кандидаты вне выгрузки\n\n",
            "| [Excluded](https://t.me/excluded) | — | — | x | 0 | y |\n"
        ),
    )?;
    let output = Command::new(env!("CARGO_BIN_EXE_telegram-app"))
        .args(["prepare-registry", "--from-markdown"])
        .arg(&md_path)
        .args(["--version", "tg-cli-v1", "--output"])
        .arg(&out_path)
        .env_remove("TG_API_ID")
        .env_remove("TG_API_HASH")
        .output()?;
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("entries=1"));
    let parsed: serde_json::Value = serde_json::from_str(&fs::read_to_string(&out_path)?)?;
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["version"], "tg-cli-v1");
    assert_eq!(parsed["entries"].as_array().map(Vec::len), Some(1));
    assert_eq!(parsed["entries"][0]["address"], "https://t.me/synth_alpha");
    assert!(parsed["entries"][0].get("expected_channel_id").is_none());
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn resolve_registry_rejects_input_exceeding_default_max_entries_before_credentials()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = env::temp_dir().join(format!("tg57-cli-limit-{}", std::process::id()));
    fs::create_dir_all(&dir)?;
    let manifest_out = dir.join("manifest.json");
    let sample = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("registry")
        .join("synthetic-sample.json");
    let output = Command::new(env!("CARGO_BIN_EXE_telegram-app"))
        .args(["resolve-registry", "--input"])
        .arg(&sample)
        .args(["--manifest-out"])
        .arg(&manifest_out)
        .env_remove("TG_API_ID")
        .env_remove("TG_API_HASH")
        .output()?;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(output.stderr, b"FAILED Configuration\n");
    assert!(!manifest_out.exists());
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

#[test]
fn production_worker_is_explicit_and_has_no_synthetic_fallback() {
    use telegram_adapters::inbound::parse_command;
    assert!(parse_command(["serve".into()]).is_ok());
    assert!(parse_command(["serve".into(), "--synthetic".into()]).is_err());
}

#[test]
fn reject_invalid_attachments_mode_without_disclosure() -> std::io::Result<()> {
    for mode in ["serve", "serve-synthetic"] {
        let output = Command::new(env!("CARGO_BIN_EXE_telegram-app"))
            .arg(mode)
            .env("TELEGRAM_DATABASE_URL", "x")
            .env("TELEGRAM_NATS_URL", "x")
            .env("TELEGRAM_READINESS_ADDR", "127.0.0.1:9083")
            .env("TELEGRAM_ATTACHMENTS_MODE", "bogus-secret-value")
            .env_remove("TG_API_ID")
            .env_remove("TG_API_HASH")
            .output()?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_eq!(output.stderr, b"FAILED Configuration\n");
    }
    Ok(())
}
