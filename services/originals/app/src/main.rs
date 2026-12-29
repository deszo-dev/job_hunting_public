use originals_adapters::{Files, Store, serve};
use std::env;

fn files() -> Result<Option<Files>, Box<dyn std::error::Error + Send + Sync>> {
    const ENDPOINT: &str = "ORIGINALS_S3_ENDPOINT";
    const BUCKET: &str = "ORIGINALS_S3_BUCKET";
    const ACCESS: &str = "ORIGINALS_S3_ACCESS_KEY";
    const SECRET: &str = "ORIGINALS_S3_SECRET_KEY";
    const TTL: &str = "ORIGINALS_S3_TTL_SECONDS";
    if [ENDPOINT, BUCKET, ACCESS, SECRET, TTL]
        .iter()
        .all(|k| env::var_os(k).is_none())
    {
        return Ok(None);
    }
    let required = |key| env::var(key).map_err(|_| "invalid originals S3 configuration");
    let ttl = if env::var_os(TTL).is_some() {
        required(TTL)?.parse()?
    } else {
        60
    };
    Ok(Some(Files::new(
        &required(ENDPOINT)?,
        &required(BUCKET)?,
        &required(ACCESS)?,
        &required(SECRET)?,
        ttl,
    )?))
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    observability::init("originals", "info", observability::Format::Json)?;
    let store = Store::connect(&std::env::var("ORIGINALS_DATABASE_URL")?).await?;
    let files = files()?;
    let bus = messaging::connect(&std::env::var("ORIGINALS_NATS_URL")?).await?;
    let result = serve(&bus.client(), &store, files.as_ref(), async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await;
    messaging::shutdown(bus).await?;
    Ok(result?)
}
