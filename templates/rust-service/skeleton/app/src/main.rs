use config::{Config, File, FileFormat};
use std::{env, path::PathBuf, process::ExitCode};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    log_level: String,
}

fn load() -> Result<Settings, config::ConfigError> {
    let mut builder = Config::builder().set_default("log_level", "info")?;
    if let Some(path) = env::var_os("__PREFIX___CONFIG") {
        builder = builder.add_source(File::from(PathBuf::from(path)).format(FileFormat::Toml));
    }
    builder.build()?.try_deserialize()
}

fn run() -> Result<(), &'static str> {
    let settings = load().map_err(|_| "invalid configuration")?;
    observability::init(
        "__service__",
        &settings.log_level,
        observability::Format::Json,
    )
    .map_err(|_| "invalid logging configuration")?;

    let check = __crate___application::CheckInput::new(__crate___adapters::outbound::Stdin);
    check.run().map_err(|error| match error {
        __crate___application::CheckError::Empty => "empty input",
        __crate___application::CheckError::Unavailable => "input unavailable",
    })?;
    tracing::info!(event = "example_completed");
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}
