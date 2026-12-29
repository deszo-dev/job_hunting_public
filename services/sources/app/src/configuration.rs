use config::{Config, File, FileFormat};
use serde::Deserialize;
use std::{env, net::SocketAddr, path::PathBuf};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Serve,
    Import,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub log_level: String,
    pub log_format: LogFormat,
    pub readiness_addr: SocketAddr,
    pub database_url: Option<String>,
    pub nats_url: Option<String>,
    pub rpc_platform: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    Console,
    Json,
}

pub fn load(mode: Mode) -> Result<Settings, &'static str> {
    let mut builder = Config::builder()
        .set_default("readiness_addr", "127.0.0.1:9081")
        .map_err(|_| "Ошибка настроек по умолчанию")?;
    builder = builder
        .set_default("log_level", "info")
        .and_then(|b| b.set_default("log_format", "console"))
        .and_then(|b| b.set_default("rpc_platform", "telegram"))
        .map_err(|_| "Ошибка настроек по умолчанию")?;
    if let Some(path) = env::var_os("SOURCES_CONFIG") {
        builder = builder.add_source(File::from(PathBuf::from(path)).format(FileFormat::Toml));
    }
    for (key, var) in [
        ("readiness_addr", "SOURCES_READINESS_ADDR"),
        ("log_level", "SOURCES_LOG_LEVEL"),
        ("log_format", "SOURCES_LOG_FORMAT"),
        ("database_url", "SOURCES_DATABASE_URL"),
        ("nats_url", "SOURCES_NATS_URL"),
        ("rpc_platform", "SOURCES_RPC_PLATFORM"),
    ] {
        if let Some(value) = env::var_os(var) {
            builder = builder
                .set_override(
                    key,
                    value
                        .into_string()
                        .map_err(|_| "Неверная кодировка переменной")?,
                )
                .map_err(|_| "Ошибка настройки окружения")?;
        }
    }
    let settings: Settings = builder
        .build()
        .map_err(|_| "Ошибка чтения TOML")?
        .try_deserialize()
        .map_err(|_| "Проверьте поля конфигурации и readiness_addr")?;
    if settings.readiness_addr.port() == 0 {
        return Err("Порт readiness_addr должен быть ненулевым");
    }
    if settings.rpc_platform.trim().is_empty() {
        return Err("Поле rpc_platform не должно быть пустым");
    }
    match settings.database_url.as_deref() {
        Some(db) if !db.trim().is_empty() => {}
        _ => return Err("Укажите непустой database_url"),
    }
    if mode == Mode::Serve {
        match settings.nats_url.as_deref() {
            Some(nats) if !nats.trim().is_empty() => {}
            _ => return Err("Укажите непустой nats_url для режима serve"),
        }
    }
    Ok(settings)
}
