use file_storage::{Error, FileStorage, SignedRequest, check_put};
use reqwest::Client;
use s3::{Bucket, BucketConfiguration, Region, creds::Credentials};
use std::{
    env,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

async fn upload(client: &Client, ticket: &SignedRequest, body: &str) -> Result<(), Error> {
    let response = client
        .put(&ticket.url)
        .headers(ticket.headers.clone())
        .body(body.to_owned())
        .send()
        .await
        .map_err(|_| Error::Transport)?;
    check_put(response.status().as_u16())
}

async fn read(client: &Client, ticket: &SignedRequest) -> Result<Vec<u8>, Error> {
    let response = client
        .get(&ticket.url)
        .send()
        .await
        .map_err(|_| Error::Transport)?;
    if !response.status().is_success() {
        return Err(Error::Http(response.status().as_u16()));
    }
    Ok(response
        .bytes()
        .await
        .map_err(|_| Error::Transport)?
        .to_vec())
}

fn client() -> Result<Client, Error> {
    Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| Error::Configuration)
}

#[tokio::test]
async fn unavailable() -> Result<(), Error> {
    let socket = tokio::net::TcpSocket::new_v4().map_err(|_| Error::Transport)?;
    socket
        .bind(([127, 0, 0, 1], 0).into())
        .map_err(|_| Error::Transport)?;
    let endpoint = format!(
        "http://{}",
        socket.local_addr().map_err(|_| Error::Transport)?
    );
    let storage = FileStorage::new(&endpoint, "test-30", "sample", "synthetic")?;
    let ticket = storage.presign_put("a", 60).await?;
    assert_eq!(
        upload(&client()?, &ticket, "test").await,
        Err(Error::Transport)
    );
    assert_eq!(storage.delete("a").await, Err(Error::Transport));
    Ok(())
}

#[tokio::test]
#[ignore = "нужен отдельный RustFS 1.1.0"]
async fn rustfs() -> Result<(), Error> {
    let config = |key| env::var(key).map_err(|_| Error::Configuration);
    let endpoint = config("TEST_S3_ENDPOINT")?;
    let access = config("RUSTFS_ACCESS_KEY")?;
    let secret = config("RUSTFS_SECRET_KEY")?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Configuration)?
        .as_nanos();
    let name = format!("file-storage-30-{nonce}-{}", std::process::id());
    let storage = FileStorage::new(&endpoint, &name, &access, &secret)?;
    let credentials = Credentials::new(Some(&access), Some(&secret), None, None, None)
        .map_err(|_| Error::Configuration)?;
    let created = Bucket::create_with_path_style(
        &name,
        Region::Custom {
            region: "us-east-1".into(),
            endpoint,
        },
        credentials,
        BucketConfiguration::default(),
    )
    .await
    .map_err(|_| Error::Transport)?;
    assert_eq!(created.response_code, 200);
    let http = client()?;
    let a = "тест/файл А";
    let b = "тест/файл Б";
    let put = storage.presign_put(a, 120).await?;
    let get = storage.presign_get(a, 120).await?;
    let get_b = storage.presign_get(b, 120).await?;
    let missing = http
        .put(&put.url)
        .body("нет условия")
        .send()
        .await
        .map_err(|_| Error::Transport)?;
    assert_eq!(missing.status().as_u16(), 403);
    upload(&http, &put, "Работа в ИТ").await?;
    upload(&http, &storage.presign_put(b, 120).await?, "Б").await?;
    assert_eq!(
        upload(&http, &put, "замена").await,
        Err(Error::PreconditionFailed)
    );
    assert_eq!(read(&http, &get).await?, "Работа в ИТ".as_bytes());
    let short = storage.presign_get(a, 2).await?;
    let short_put = storage.presign_put("expired", 2).await?;
    assert_eq!(read(&http, &short).await?, "Работа в ИТ".as_bytes());
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(read(&http, &short).await, Err(Error::Http(403)));
    assert_eq!(
        upload(&http, &short_put, "expired").await,
        Err(Error::Http(403))
    );
    storage.delete(a).await?;
    assert_eq!(read(&http, &get).await, Err(Error::Http(404)));
    assert_eq!(read(&http, &get_b).await?, "Б".as_bytes());
    upload(&http, &put, "поздний PUT").await?;
    assert_eq!(read(&http, &get).await?, "поздний PUT".as_bytes());
    storage.delete(a).await?;
    storage.delete(b).await?;
    created
        .bucket
        .delete()
        .await
        .map_err(|_| Error::Transport)?;
    Ok(())
}
