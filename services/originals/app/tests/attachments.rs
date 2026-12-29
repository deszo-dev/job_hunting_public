use contracts::{common::v1::ErrorCode, originals::v1::*};
use file_storage::{FileStorage, check_put};
use messaging::request;
use originals_adapters::{Files, Store};
use originals_application::{
    Failure,
    delete::{Target, delete},
    read::{Filter, Reader},
};
use originals_domain::{Key, OriginalId};
use reqwest::{Client, Method};
use s3::{Bucket, BucketConfiguration, Region, creds::Credentials};
use sha2::{Digest, Sha256};
use std::{
    env,
    process::{Child, Command},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

type Test<T> = Result<T, Box<dyn std::error::Error>>;
const PREPARE: &str = "rpc.originals.v1.prepare_upload";
const CONFIRM: &str = "rpc.originals.v1.confirm_attachment";
const GET: &str = "rpc.originals.v1.get_attachment";
const SUMMARY: &str = "rpc.originals.v1.get_summary";
const PUT: &str = "rpc.originals.v1.put";

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// Ни отладочное представление SignedLink, ни ошибка reqwest с URL не должны попасть в журнал.
async fn transfer(
    http: &Client,
    link: &SignedLink,
    body: Option<&[u8]>,
    expected: u16,
) -> Test<Vec<u8>> {
    let method = if body.is_some() {
        Method::PUT
    } else {
        Method::GET
    };
    let mut request = http.request(method, &link.url);
    for (name, value) in &link.headers {
        request = request.header(name, value);
    }
    if let Some(bytes) = body {
        request = request.body(bytes.to_vec())
    }
    let response = request.send().await.map_err(|_| "S3 transport")?;
    let status = response.status().as_u16();
    assert_eq!(status, expected);
    if body.is_some() && expected == 200 {
        check_put(status)?
    }
    Ok(response.bytes().await.map_err(|_| "S3 response")?.to_vec())
}

// Начинаем настоящий подписанный PUT и закрываем соединение до конца тела.
fn interrupt(endpoint: &str, link: &SignedLink) -> Test<()> {
    use std::{
        io::Write,
        net::{Shutdown, TcpStream},
    };
    let address = endpoint.strip_prefix("http://").ok_or("test endpoint")?;
    let path = link.url.strip_prefix(endpoint).ok_or("signed endpoint")?;
    let mut stream = TcpStream::connect(address)?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    write!(
        stream,
        "PUT {path} HTTP/1.1\r\nHost: {address}\r\nContent-Length: 1024\r\n"
    )?;
    for (name, value) in &link.headers {
        write!(stream, "{name}: {value}\r\n")?
    }
    stream.write_all(b"\r\npartial")?;
    stream.shutdown(Shutdown::Write)?;
    Ok(())
}

fn original(id: &str) -> PutRequest {
    PutRequest {
        key: Some(OriginalKey {
            platform: "telegram".into(),
            source: "1001".into(),
            external_id: Some(id.into()),
            url: None,
        }),
        r#type: "message".into(),
        content_type: "application/json".into(),
        content: br#"{"format_version":1}"#.to_vec(),
        ..Default::default()
    }
}

fn confirmation(owner: &str, file: &str, bytes: &[u8]) -> ConfirmAttachmentRequest {
    ConfirmAttachmentRequest {
        original_id: owner.into(),
        file_id: file.into(),
        size: bytes.len() as u64,
        sha256: Sha256::digest(bytes).to_vec(),
        filename: Some("Условия.txt".into()),
        content_type: Some("text/plain".into()),
    }
}

// Состав выборки меняется, но count остаётся равным единице.
// Отпускаем блокировку лишь когда второй сеанс действительно ждёт её.
async fn changed_membership(db: &tokio_postgres::Client, store: &Store, files: &Files) -> Test<()> {
    db.batch_execute("UPDATE originals SET type='selected' WHERE external_id='42'")
        .await?;
    let filter = Filter {
        kinds: vec!["selected".into()],
        ..Default::default()
    };
    let expected = store.count(&filter).await?;
    assert_eq!(expected, 1);
    db.batch_execute(
        "BEGIN;
        UPDATE originals SET type=CASE WHEN external_id='42' THEN 'message' ELSE 'selected' END
        WHERE external_id IN ('42','43')",
    )
    .await?;
    let release = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = db
                    .query_one(
                        "SELECT EXISTS(
                    SELECT 1 FROM pg_locks WHERE NOT granted
                    AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
                        &[],
                    )
                    .await?;
                if row.get::<_, bool>(0) {
                    break Ok::<_, tokio_postgres::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        db.batch_execute("COMMIT").await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let remove = async {
        Ok::<_, Box<dyn std::error::Error>>(
            delete(store, files, Target::ByFilter { filter, expected }).await,
        )
    };
    let (_, result) = tokio::try_join!(release, remove)?;
    if let Ok(report) = result {
        return Err(format!("stale filter removed {} originals", report.originals).into());
    }
    assert!(matches!(result, Err(Failure::Conflict)));
    let rows = db
        .query(
            "SELECT external_id,type FROM originals ORDER BY external_id",
            &[],
        )
        .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(1), "message");
    assert_eq!(rows[1].get::<_, String>(1), "selected");
    db.batch_execute("UPDATE originals SET type='message' WHERE external_id='43'")
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "отдельный чистый стенд PostgreSQL, NATS и RustFS"]
async fn st05_st06() -> Test<()> {
    let port = |name, default| -> Test<u16> {
        Ok(env::var(name)
            .ok()
            .map(|p| p.parse())
            .transpose()?
            .unwrap_or(default))
    };
    let db_url = format!(
        "postgres://postgres@127.0.0.1:{}/originals_test",
        port("ORIGINALS_TEST_DB_PORT", 55453)?
    );
    let nats = format!(
        "nats://127.0.0.1:{}",
        port("ORIGINALS_TEST_NATS_PORT", 54253)?
    );
    let (db, conn) = tokio_postgres::connect(&db_url, tokio_postgres::NoTls).await?;
    tokio::spawn(conn);
    let store = Store::connect(&db_url).await?;
    assert_eq!(store.count(&Filter::default()).await?, 0);
    let endpoint = env::var("TEST_S3_ENDPOINT")?;
    let port = endpoint
        .strip_prefix("http://127.0.0.1:")
        .ok_or("expected loopback")?
        .parse::<u16>()?;
    assert_ne!(port, 0);
    let access = env::var("RUSTFS_ACCESS_KEY")?;
    let secret = env::var("RUSTFS_SECRET_KEY")?;
    let bucket = format!("originals-{}", Uuid::new_v4());
    let created = Bucket::create_with_path_style(
        &bucket,
        Region::Custom {
            region: "us-east-1".into(),
            endpoint: endpoint.clone(),
        },
        Credentials::new(Some(&access), Some(&secret), None, None, None)
            .map_err(|_| "test configuration")?,
        BucketConfiguration::default(),
    )
    .await
    .map_err(|_| "create bucket")?;
    assert_eq!(created.response_code, 200);
    let files = Files::new(&endpoint, &bucket, &access, &secret, 60)?;
    let cleanup = FileStorage::new(&endpoint, &bucket, &access, &secret)?;
    let http = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let bus = messaging::connect(&nats).await?;
    let c = &bus.client();
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_originals-app"))
            .env("ORIGINALS_DATABASE_URL", &db_url)
            .env("ORIGINALS_NATS_URL", &nats)
            .env("ORIGINALS_S3_ENDPOINT", &endpoint)
            .env("ORIGINALS_S3_BUCKET", &bucket)
            .env("ORIGINALS_S3_ACCESS_KEY", &access)
            .env("ORIGINALS_S3_SECRET_KEY", &secret)
            .env("ORIGINALS_S3_TTL_SECONDS", "10")
            .spawn()?,
    );
    let summary = || request::<GetSummaryResponse>(c, SUMMARY, &GetSummaryRequest {}, None);
    let ready = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match summary().await {
                Err(messaging::Error::NoResponders) => {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
                r => break r,
            }
        }
    })
    .await??;
    assert_eq!(ready, GetSummaryResponse::default());

    macro_rules! prepare {
        ($id:expr) => {
            request::<PrepareUploadResponse>(
                c,
                PREPARE,
                &PrepareUploadRequest {
                    original_id: $id.to_string(),
                },
                None,
            )
            .await?
        };
    }
    macro_rules! get {
        ($id:expr) => {
            request::<GetAttachmentResponse>(
                c,
                GET,
                &GetAttachmentRequest {
                    attachment_id: $id.to_string(),
                },
                None,
            )
            .await?
        };
    }
    let a = request::<PutResponse>(c, PUT, &original("42"), None)
        .await?
        .original_id;
    let b = request::<PutResponse>(c, PUT, &original("43"), None)
        .await?
        .original_id;
    let owner = OriginalId(a.parse()?);
    let baseline = summary().await?;
    assert_eq!(
        (baseline.originals, baseline.sources, baseline.attachments),
        (2, 1, 0)
    );
    assert_eq!(
        prepare!(Uuid::new_v4()).error.map(|e| e.code()),
        Some(ErrorCode::NotFound)
    );
    assert_eq!(
        prepare!("?").error.map(|e| e.code()),
        Some(ErrorCode::InvalidArgument)
    );
    let unused = prepare!(a);
    interrupt(&endpoint, unused.put.as_ref().ok_or("interrupted PUT")?)?;
    let probe = cleanup.presign_get(&unused.file_id, 60).await?;
    let status = http
        .get(probe.url)
        .send()
        .await
        .map_err(|_| "probe")?
        .status();
    assert_eq!(status.as_u16(), 404);
    assert_eq!(summary().await?, baseline);
    let orphan = prepare!(a);
    assert_ne!(unused.file_id, orphan.file_id);
    let link = orphan.put.ok_or("orphan PUT")?;
    transfer(&http, &link, Some(b"lost confirmation"), 200).await?;
    let missing = get!(orphan.file_id.rsplit('/').next().ok_or("copy")?);
    assert!(missing.get.is_none());
    assert_eq!(missing.error.map(|e| e.code()), Some(ErrorCode::NotFound));
    assert_eq!(summary().await?, baseline);

    let bytes = "Работа в ИТ".as_bytes();
    let prepared = prepare!(a);
    let put = prepared.put.ok_or("PUT")?;
    assert_eq!(
        put.headers.get("if-none-match").map(String::as_str),
        Some("*")
    );
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
    assert!((now..=now + 10).contains(&put.expires_at.ok_or("expiry")?.seconds));
    let mut bad = put.clone();
    bad.headers.clear();
    transfer(&http, &bad, Some(bytes), 403).await?;
    let mut bad = put.clone();
    bad.url = bad.url.replace(&prepared.file_id, &unused.file_id);
    assert!(bad.url != put.url);
    transfer(&http, &bad, Some(bytes), 403).await?;
    transfer(&http, &put, Some(bytes), 200).await?;
    assert_eq!(summary().await?, baseline);
    let item = confirmation(&a, &prepared.file_id, bytes);
    let mut invalid = item.clone();
    invalid.sha256.pop();
    assert_eq!(
        request::<ConfirmAttachmentResponse>(c, CONFIRM, &invalid, None)
            .await?
            .error
            .map(|e| e.code()),
        Some(ErrorCode::InvalidArgument)
    );
    let (x, y) = tokio::try_join!(
        request::<ConfirmAttachmentResponse>(c, CONFIRM, &item, None),
        request::<ConfirmAttachmentResponse>(c, CONFIRM, &item, None)
    )?;
    assert_eq!(x, y);
    assert!(x.error.is_none());
    let id = x.attachment_id;
    let mut retry = item.clone();
    retry.filename = None;
    assert_eq!(
        request::<ConfirmAttachmentResponse>(c, CONFIRM, &retry, None)
            .await?
            .attachment_id,
        id
    );
    for change in 0..3 {
        let mut conflict = item.clone();
        match change {
            0 => conflict.original_id = b.clone(),
            1 => conflict.size += 1,
            _ => conflict.sha256[0] ^= 1,
        }
        let result = request::<ConfirmAttachmentResponse>(c, CONFIRM, &conflict, None).await?;
        assert_eq!(
            result.error.map(|e| e.code()),
            Some(ErrorCode::AlreadyExists)
        );
    }
    let row=db.query_one("SELECT original_id::text,file_id,size,hash,filename,content_type FROM original_attachments WHERE id::text=$1",&[&id]).await?;
    assert_eq!(row.get::<_, String>(0), a);
    assert_eq!(row.get::<_, String>(1), item.file_id);
    assert_eq!(row.get::<_, i64>(2), bytes.len() as i64);
    assert_eq!(row.get::<_, Vec<u8>>(3), item.sha256);
    assert_eq!(row.get::<_, Option<String>>(4), item.filename);
    assert_eq!(row.get::<_, Option<String>>(5), item.content_type);
    transfer(&http, &put, Some(b"overwrite"), 412).await?;
    let get_a = get!(id).get.ok_or("GET A")?;
    assert!(get_a.expires_at.is_some());
    assert_eq!(transfer(&http, &get_a, None, 200).await?, bytes);
    assert_eq!(
        request::<PutResponse>(c, PUT, &original("42"), None)
            .await?
            .outcome(),
        PutOutcome::Unchanged
    );
    assert_eq!(
        summary().await?,
        GetSummaryResponse {
            attachments: 1,
            attachment_bytes: item.size,
            ..baseline.clone()
        }
    );

    // Две новые копии. Фильтр размера и типа принадлежит загрузчику.
    let mut others = Vec::new();
    for (original, data) in [(&a, vec![0, 255]), (&b, vec![42; 20_000_000])] {
        let upload = prepare!(original);
        transfer(&http, &upload.put.ok_or("next PUT")?, Some(&data), 200).await?;
        let confirm = confirmation(original, &upload.file_id, &data);
        let saved = request::<ConfirmAttachmentResponse>(c, CONFIRM, &confirm, None).await?;
        assert!(saved.error.is_none());
        others.push((saved.attachment_id, upload.file_id));
    }
    let totals = GetSummaryResponse {
        attachments: 3,
        attachment_bytes: item.size + 2 + 20_000_000,
        ..baseline.clone()
    };
    assert_eq!(summary().await?, totals);
    changed_membership(&db, &store, &files).await?;
    assert_eq!(summary().await?, totals);
    let expired = unused.put.ok_or("unused PUT")?;
    tokio::time::sleep(Duration::from_secs(12)).await;
    transfer(&http, &expired, Some(b"late"), 403).await?;
    transfer(&http, &get_a, None, 403).await?;
    assert_eq!(
        request::<ConfirmAttachmentResponse>(c, CONFIRM, &item, None)
            .await?
            .attachment_id,
        id
    );
    let fresh = get!(id).get.ok_or("refresh")?;
    assert_eq!(transfer(&http, &fresh, None, 200).await?, bytes);

    // Отложенный FK запрещает COMMIT после удаления строк.
    db.batch_execute("CREATE TABLE block_commit (id uuid REFERENCES originals(id) DEFERRABLE INITIALLY DEFERRED);
        INSERT INTO block_commit SELECT id FROM originals WHERE external_id='42'").await?;
    assert!(matches!(
        delete(&store, &files, Target::Id(owner)).await,
        Err(Failure::Unavailable)
    ));
    db.batch_execute("DROP TABLE block_commit").await?;
    assert_eq!(summary().await?, totals);
    assert_eq!(transfer(&http, &fresh, None, 200).await?, bytes);
    let second = get!(others[0].0).get.ok_or("second copy")?;
    let remaining = get!(others[1].0).get.ok_or("B")?;
    // При одновременном повторе Confirm либо читает прежний ID до удаления,
    // либо видит отсутствие владельца после него. Связь не воскресает.
    let (confirmation_result, removed) = tokio::join!(
        request::<ConfirmAttachmentResponse>(c, CONFIRM, &item, None),
        delete(&store, &files, Target::Id(owner))
    );
    let concurrent = confirmation_result?;
    match concurrent.error {
        Some(error) => assert_eq!(error.code(), ErrorCode::NotFound),
        None => assert_eq!(concurrent.attachment_id, id),
    }
    let removed = removed?;
    assert_eq!(removed.originals, 1);
    assert!(removed.failed_keys.is_empty());
    transfer(&http, &fresh, None, 404).await?;
    transfer(&http, &second, None, 404).await?;
    assert_eq!(
        transfer(&http, &remaining, None, 200).await?,
        vec![42; 20_000_000]
    );
    assert_eq!(get!(id).error.map(|e| e.code()), Some(ErrorCode::NotFound));
    assert_eq!(
        request::<ConfirmAttachmentResponse>(c, CONFIRM, &item, None)
            .await?
            .error
            .map(|e| e.code()),
        Some(ErrorCode::NotFound)
    );
    assert_eq!(
        delete(&store, &files, Target::Id(owner)).await?.originals,
        0
    );
    let left = summary().await?;
    assert_eq!(
        (left.originals, left.attachments, left.attachment_bytes),
        (1, 1, 20_000_000)
    );
    let new = request::<PutResponse>(c, PUT, &original("42"), None).await?;
    assert_eq!(new.outcome(), PutOutcome::Created);
    assert_ne!(new.original_id, a);
    assert_eq!(summary().await?.updates, 0);

    // Поздний PUT может вернуть объект, но не связь.
    let copy = prepare!(new.original_id);
    let link = copy.put.ok_or("late PUT")?;
    transfer(&http, &link, Some(bytes), 200).await?;
    let late = confirmation(&new.original_id, &copy.file_id, bytes);
    let saved = request::<ConfirmAttachmentResponse>(c, CONFIRM, &late, None).await?;
    let old = get!(saved.attachment_id).get.ok_or("old GET")?;
    let key = Key::new("telegram", "1001", Some("42"), None).ok_or("key")?;
    assert_eq!(delete(&store, &files, Target::Key(key)).await?.originals, 1);
    transfer(&http, &link, Some(b"late"), 200).await?;
    assert_eq!(transfer(&http, &old, None, 200).await?, b"late");
    assert_eq!(summary().await?, left);
    assert_eq!(
        get!(saved.attachment_id).error.map(|e| e.code()),
        Some(ErrorCode::NotFound)
    );

    let filter = Filter {
        sources: vec!["1001".into()],
        ..Default::default()
    };
    let expected = store.count(&filter).await?;
    assert!(matches!(
        delete(
            &store,
            &files,
            Target::ByFilter {
                filter: filter.clone(),
                expected: expected + 1
            }
        )
        .await,
        Err(Failure::Conflict)
    ));
    assert_eq!(summary().await?, left);
    // Отказ S3 после COMMIT оставляет ключ для диагностики.
    observability::init("originals", "warn", observability::Format::Json).map_err(|_| "logging")?;
    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.bind(([127, 0, 0, 1], 0).into())?;
    let offline = Files::new(
        &format!("http://{}", socket.local_addr()?),
        &bucket,
        &access,
        &secret,
        60,
    )?;
    // Подпись локальна. При недоступном S3 загрузчик не подтверждает попытку.
    let (key, put) =
        originals_application::attachments::prepare(&store, &offline, OriginalId(b.parse()?))
            .await?;
    let mut transfer = http.put(put.url).body("offline");
    for (name, value) in put.headers {
        transfer = transfer.header(name, value)
    }
    assert!(matches!(transfer.send().await,Err(e) if e.is_connect()));
    assert!(
        db.query(
            "SELECT id FROM original_attachments WHERE file_id=$1",
            &[&key]
        )
        .await?
        .is_empty()
    );
    assert_eq!(summary().await?, left);

    let report = delete(&store, &offline, Target::ByFilter { filter, expected }).await?;
    assert_eq!(report.originals, 1);
    assert_eq!(report.failed_keys, vec![others[1].1.clone()]);
    assert!(get!(others[1].0).get.is_none());
    let leftover = cleanup.presign_get(&others[1].1, 60).await?;
    assert_eq!(
        http.get(leftover.url)
            .send()
            .await
            .map_err(|_| "leftover")?
            .status()
            .as_u16(),
        200
    );
    assert_eq!(
        get!(others[1].0).error.map(|e| e.code()),
        Some(ErrorCode::NotFound)
    );
    assert_eq!(summary().await?, ready);
    let mut batch = Vec::new();
    for id in ["44", "45"] {
        let r = request::<PutResponse>(c, PUT, &original(id), None).await?;
        batch.push(OriginalId(r.original_id.parse()?));
    }
    assert_eq!(
        delete(&store, &files, Target::Batch(batch))
            .await?
            .originals,
        2
    );
    assert_eq!(summary().await?, ready);
    // Только тестовый стенд удаляет остатки без владельца.
    for key in [&orphan.file_id, &copy.file_id, &others[1].1] {
        cleanup.delete(key).await?
    }
    created.bucket.delete().await.map_err(|_| "delete bucket")?;
    messaging::shutdown(bus).await?;
    Ok(())
}
