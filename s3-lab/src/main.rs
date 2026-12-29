use reqwest::{
    Client,
    header::{HeaderMap, IF_NONE_MATCH},
};
use s3::{Bucket, BucketConfiguration, Region, creds::Credentials};
use sha2::{Digest, Sha256};
use std::{
    env,
    io::Write,
    process::{Command, Stdio},
    time::Duration,
};

const LIMIT: usize = 20_000_000;
const A: &str = "originals/a/вакансия 1.txt";
const B: &str = "originals/b/file.txt";

fn config(name: &str) -> String {
    env::var(name).expect("Запустите run.ps1")
}
fn region(endpoint: String) -> Region {
    Region::Custom {
        region: "us-east-1".into(),
        endpoint,
    }
}

#[derive(Clone)]
struct Ticket {
    url: String,
    headers: HeaderMap,
}

async fn sign(bucket: &Bucket, key: &str, ttl: u32, conditional: bool) -> Ticket {
    let mut headers = HeaderMap::new();
    if conditional {
        headers.insert(IF_NONE_MATCH, "*".parse().unwrap());
    }
    let url = bucket
        .presign_put(key, ttl, Some(headers.clone()), None)
        .await
        .expect("Подпись PUT");
    Ticket { url, headers }
}

#[derive(Debug, PartialEq)]
enum Failure {
    Limit,
    Http(u16),
    Transport,
}

// Только этот результат позволяет отправить подтверждение владельцу.
#[derive(Debug, PartialEq)]
struct Receipt {
    size: usize,
    sha256: [u8; 32],
}

async fn upload(http: &Client, ticket: &Ticket, data: Vec<u8>) -> Result<Receipt, Failure> {
    if data.len() > LIMIT {
        return Err(Failure::Limit);
    }
    let receipt = Receipt {
        size: data.len(),
        sha256: Sha256::digest(&data).into(),
    };
    let response = http
        .put(&ticket.url)
        .headers(ticket.headers.clone())
        .body(data)
        .send()
        .await
        .map_err(|_| Failure::Transport)?;
    let status = response.status();
    if !status.is_success() {
        return Err(Failure::Http(status.as_u16()));
    }
    Ok(receipt)
}

async fn get(http: &Client, url: &str, status: u16) -> Vec<u8> {
    let r = http
        .get(url)
        .send()
        .await
        .unwrap_or_else(|_| panic!("Ошибка GET"));
    assert_eq!(r.status(), status);
    r.bytes()
        .await
        .unwrap_or_else(|_| panic!("Обрыв GET"))
        .to_vec()
}

fn container_request(url: &str, put: bool) -> Vec<u8> {
    let mut child = Command::new("docker")
        .args([
            "run",
            "--rm",
            "-i",
            "--network",
            &config("LAB_NETWORK"),
            "--log-driver",
            "none",
            &config("LAB_CURL"),
            "-fs",
            "--max-time",
            "10",
            "--config",
            "-",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    if put {
        writeln!(
            input,
            "request = PUT\nheader = \"If-None-Match: *\"\ndata = sample"
        )
        .unwrap();
    }
    writeln!(input, "url = \"{url}\"").unwrap();
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "Ошибка curl");
    output.stdout
}

#[tokio::main]
async fn main() {
    let http = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let credentials = Credentials::new(
        Some(&config("RUSTFS_ACCESS_KEY")),
        Some(&config("RUSTFS_SECRET_KEY")),
        None,
        None,
        None,
    )
    .unwrap();
    let name = "p5-lab";
    if env::args().nth(1).as_deref() == Some("outage") {
        let stopped = Bucket::new(name, region(config("LAB_ENDPOINT")), credentials)
            .unwrap()
            .with_path_style();
        let ticket = sign(&stopped, A, 60, true).await;
        assert_eq!(
            upload(&http, &ticket, vec![1]).await,
            Err(Failure::Transport)
        );
        assert!(stopped.delete_object(A).await.is_err());
        println!("OK S3 остановлен, PUT без подтверждения, DELETE не выполнен");
        return;
    }
    let created = Bucket::create_with_path_style(
        name,
        region(config("LAB_ENDPOINT")),
        credentials.clone(),
        BucketConfiguration::default(),
    )
    .await
    .unwrap_or_else(|_| panic!("Ошибка создания бакета"));
    assert_eq!(created.response_code, 200);
    let host = created.bucket;
    let inside = Bucket::new(name, region("http://store:9000".into()), credentials)
        .unwrap()
        .with_path_style();
    let read = host.presign_get(A, 300, None).await.unwrap();
    let put = sign(&host, A, 300, true).await;
    let data = "Работа в ИТ".as_bytes().to_vec();
    let receipt = upload(&http, &put, data.clone()).await.unwrap();
    assert_eq!(receipt.size, data.len());
    assert_eq!(get(&http, &read, 200).await, data);
    println!("OK UTF-8, PUT + GET");
    let other = b"other".to_vec();
    let replay = upload(&http, &put, other.clone()).await;
    println!("Повтор с условием {replay:?}");
    assert_eq!(replay, Err(Failure::Http(412)));
    let mut stripped = put.clone();
    stripped.headers.clear();
    let result = upload(&http, &stripped, other.clone()).await;
    println!("Без заголовка {result:?}");
    assert!(matches!(result, Err(Failure::Http(403))));
    assert_eq!(get(&http, &read, 200).await, data);
    let open = sign(&host, B, 300, false).await;
    upload(&http, &open, data.clone()).await.unwrap();
    upload(&http, &open, other.clone()).await.unwrap();
    let read_b = host.presign_get(B, 300, None).await.unwrap();
    assert_eq!(get(&http, &read_b, 200).await, other);
    assert_eq!(
        container_request(&inside.presign_get(B, 300, None).await.unwrap(), false),
        other
    );
    println!("OK замена без условия, GET из контейнера");
    let internal = sign(&inside, "originals/internal", 300, true).await;
    container_request(&internal.url, true);
    assert_eq!(
        get(
            &http,
            &host
                .presign_get("originals/internal", 300, None)
                .await
                .unwrap(),
            200
        )
        .await,
        b"sample"
    );
    println!("OK PUT из контейнера");
    let broken = sign(&host, "originals/broken", 60, true).await;
    let address = config("LAB_ENDPOINT");
    let authority = address.strip_prefix("http://").unwrap();
    let path = broken.url.strip_prefix(&address).unwrap();
    let mut socket = std::net::TcpStream::connect(authority).unwrap();
    write!(socket,"PUT {path} HTTP/1.1\r\nHost: {authority}\r\nIf-None-Match: *\r\nContent-Length: 10000\r\n\r\nabc").unwrap();
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    get(
        &http,
        &host
            .presign_get("originals/broken", 60, None)
            .await
            .unwrap(),
        404,
    )
    .await;
    println!("OK обрыв PUT, GET 404");
    let race = sign(&host, "originals/race", 60, true).await;
    let (first, second) = tokio::join!(
        upload(&http, &race, data.clone()),
        upload(&http, &race, other.clone())
    );
    let winner = match (first, second) {
        (Ok(_), Err(Failure::Http(412))) => &data,
        (Err(Failure::Http(412)), Ok(_)) => &other,
        result => panic!("Одновременные PUT {result:?}"),
    };
    assert_eq!(
        &get(
            &http,
            &host.presign_get("originals/race", 60, None).await.unwrap(),
            200
        )
        .await,
        winner
    );
    println!("OK одновременные PUT, один победитель и 412");
    let large = sign(&host, "originals/large", 300, true).await;
    assert_eq!(
        upload(&http, &large, vec![9; LIMIT + 1]).await,
        Err(Failure::Limit)
    );
    let bytes = vec![9; LIMIT];
    let meta = upload(&http, &large, bytes.clone()).await.unwrap();
    let saved = get(
        &http,
        &host
            .presign_get("originals/large", 300, None)
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(meta.size, LIMIT);
    assert_eq!(meta.sha256, <[u8; 32]>::from(Sha256::digest(&saved)));
    assert!(saved == bytes);
    println!("OK лимит, SHA-256 и полное сравнение");
    let short = sign(&host, "originals/expired", 2, true).await;
    let short_get = host.presign_get(A, 2, None).await.unwrap();
    assert_eq!(get(&http, &short_get, 200).await, data);
    tokio::time::sleep(Duration::from_secs(4)).await;
    let expired = upload(&http, &short, other.clone()).await;
    println!("TTL PUT {expired:?}");
    assert_eq!(expired, Err(Failure::Http(403)));
    get(&http, &short_get, 403).await;
    let mut invalid = put.clone();
    invalid.url = put.url.replace("originals/a/", "originals/x/");
    assert_eq!(
        upload(&http, &invalid, other.clone()).await,
        Err(Failure::Http(403))
    );
    println!("OK TTL GET и подмена ключа");
    assert_eq!(host.delete_object(A).await.unwrap().status_code(), 204);
    get(&http, &read, 404).await;
    assert_eq!(get(&http, &read_b, 200).await, other);
    assert_eq!(host.delete_object(A).await.unwrap().status_code(), 204);
    upload(&http, &put, other.clone()).await.unwrap();
    assert_eq!(get(&http, &read, 200).await, other);
    println!("OK DELETE A дважды, B цел, поздний PUT снова создал A");
}
