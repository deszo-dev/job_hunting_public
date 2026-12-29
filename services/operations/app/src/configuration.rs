use config::{Config, File, FileFormat};
use serde::Deserialize;
use std::{env, net::SocketAddr, path::PathBuf};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub log_level: String,
    pub log_format: LogFormat,
    pub readiness_addr: SocketAddr,
    pub database_url: Option<String>,
    pub events_stream: String,
    pub events_consumer: String,
    pub nats_url: Option<String>,
    pub publish_retry_interval_ms: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    Console,
    Json,
}

pub fn load() -> Result<Settings, &'static str> {
    let mut builder = Config::builder()
        .set_default("readiness_addr", "127.0.0.1:9080")
        .map_err(|_| "Ошибка настроек по умолчанию")?;
    builder = builder
        .set_default("log_level", "info")
        .and_then(|b| b.set_default("log_format", "console"))
        .and_then(|b| b.set_default("events_stream", "EVENTS"))
        .and_then(|b| b.set_default("events_consumer", "operations"))
        .and_then(|b| b.set_default("publish_retry_interval_ms", 2000_i64))
        .map_err(|_| "Ошибка настроек по умолчанию")?;
    if let Some(path) = env::var_os("OPERATIONS_CONFIG") {
        builder = builder.add_source(File::from(PathBuf::from(path)).format(FileFormat::Toml));
    }
    for (key, var) in [
        ("readiness_addr", "OPERATIONS_READINESS_ADDR"),
        ("log_level", "OPERATIONS_LOG_LEVEL"),
        ("log_format", "OPERATIONS_LOG_FORMAT"),
        ("database_url", "OPERATIONS_DATABASE_URL"),
        ("events_stream", "OPERATIONS_EVENTS_STREAM"),
        ("events_consumer", "OPERATIONS_EVENTS_CONSUMER"),
        ("nats_url", "OPERATIONS_NATS_URL"),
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
    if let Some(value) = env::var_os("OPERATIONS_PUBLISH_RETRY_INTERVAL_MS") {
        let raw = value
            .into_string()
            .map_err(|_| "Неверная кодировка переменной")?;
        let parsed: i64 = raw
            .parse()
            .map_err(|_| "Проверьте publish_retry_interval_ms")?;
        builder = builder
            .set_override("publish_retry_interval_ms", parsed)
            .map_err(|_| "Ошибка настройки окружения")?;
    }
    let settings: Settings = builder
        .build()
        .map_err(|_| "Ошибка чтения TOML")?
        .try_deserialize()
        .map_err(|_| "Проверьте поля конфигурации и readiness_addr")?;
    if settings.readiness_addr.port() == 0 {
        return Err("Порт readiness_addr должен быть ненулевым");
    }
    if settings.publish_retry_interval_ms == 0 {
        return Err("Интервал publish_retry_interval_ms должен быть положительным");
    }
    match (
        settings.database_url.as_deref(),
        settings.nats_url.as_deref(),
    ) {
        (Some(db), Some(nats)) if !db.trim().is_empty() && !nats.trim().is_empty() => {}
        (None, None) => {}
        _ => return Err("Укажите непустые database_url и nats_url одновременно"),
    }
    if settings.events_stream.trim().is_empty() {
        return Err("Поле events_stream не должно быть пустым");
    }
    if settings.events_consumer.trim().is_empty() {
        return Err("Поле events_consumer не должно быть пустым");
    }
    Ok(settings)
}
