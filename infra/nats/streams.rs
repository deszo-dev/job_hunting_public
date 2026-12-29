use async_nats::jetstream::{
    self,
    stream::{Config, RetentionPolicy, StorageType},
};
use std::{env, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let url = env::var("NATS_URL")?;
    let limit: i64 = env::var("NATS_STREAM_BYTES")
        .unwrap_or_else(|_| "67108864".into())
        .parse()?;
    if limit <= 0 {
        return Err("NATS_STREAM_BYTES должен быть положительным".into());
    }
    let connection = messaging::connect(&url).await?;
    let js = jetstream::new(connection.client());
    for (name, subject) in [("COMMANDS", "cmd.>"), ("EVENTS", "event.>")] {
        let config = Config {
            name: name.into(),
            subjects: vec![subject.into()],
            storage: StorageType::File,
            retention: RetentionPolicy::Limits,
            num_replicas: 1,
            max_age: Duration::from_secs(86400),
            max_bytes: limit,
            ..Default::default()
        };
        let stream = js.get_or_create_stream(config.clone()).await?;
        let current = &stream.cached_info().config;
        if current.subjects != config.subjects
            || current.storage != config.storage
            || current.retention != config.retention
            || current.num_replicas != 1
            || current.max_age != config.max_age
            || current.max_bytes != limit
        {
            return Err(format!("Поток {name} уже существует с другими настройками").into());
        }
        println!("{name} {subject} {limit} B");
    }
    messaging::shutdown(connection).await?;
    Ok(())
}
