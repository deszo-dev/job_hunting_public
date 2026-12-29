mod read;
use contracts::{common::v1::ErrorCode, originals::v1::*};
use messaging::request;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    process::{Child, Command},
    time::Duration,
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
const SUMMARY: &str = "rpc.originals.v1.get_summary";
const PUT: &str = "rpc.originals.v1.put";
const CHECK: &str = "rpc.originals.v1.check";

#[tokio::test]
#[ignore = "только отдельный compose.test.yaml с чистой БД"]
async fn st01_to_st04() -> Result<(), Box<dyn std::error::Error>> {
    let port = |name, default| -> Result<u16, std::num::ParseIntError> {
        std::env::var(name)
            .ok()
            .map(|v| v.parse())
            .transpose()
            .map(|p| p.unwrap_or(default))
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
    let bus = messaging::connect(&nats).await?;
    let c = &bus.client();
    // Пустой search_path моделирует БД до применения миграций.
    let mut unmigrated = Server(
        Command::new(env!("CARGO_BIN_EXE_originals-app"))
            .env(
                "ORIGINALS_DATABASE_URL",
                format!("{db_url}?options=-csearch_path%3Dmissing"),
            )
            .env("ORIGINALS_NATS_URL", &nats)
            .stderr(std::process::Stdio::piped())
            .spawn()?,
    );
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = unmigrated.0.try_wait()? {
                break Ok::<_, std::io::Error>(status);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    assert!(!status.success());
    let mut diagnostic = String::new();
    std::io::Read::read_to_string(
        &mut unmigrated.0.stderr.take().ok_or("stderr")?,
        &mut diagnostic,
    )?;
    assert!(diagnostic.contains("originals schema") && !diagnostic.contains(&db_url));
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_originals-app"))
            .env("ORIGINALS_DATABASE_URL", &db_url)
            .env("ORIGINALS_NATS_URL", &nats)
            .spawn()?,
    );
    let key = OriginalKey {
        platform: "telegram".into(),
        source: "1001".into(),
        external_id: Some("42".into()),
        url: None,
    };
    let mut a = PutRequest {
        key: Some(key.clone()),
        r#type: "message".into(),
        content_type: "application/json".into(),
        content: br#"{"format_version":1,"message":{"text":"Backend: Rust. QA: SQL."}}"#.to_vec(),
        published_at: Some(prost_types::Timestamp {
            seconds: 123,
            nanos: 0,
        }),
        source_updated_at: None,
    };
    let mut probe = CheckRequest {
        key: a.key.clone(),
        sha256: Sha256::digest(&a.content).to_vec(),
    };
    let missing = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match request::<CheckResponse>(c, CHECK, &probe, None).await {
                Err(messaging::Error::NoResponders) => {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
                r => break r,
            }
        }
    })
    .await??;
    assert_eq!(missing.error.map(|e| e.code()), Some(ErrorCode::NotFound));
    let summary = || request::<GetSummaryResponse>(c, SUMMARY, &GetSummaryRequest {}, None);
    assert_eq!(summary().await?, GetSummaryResponse::default());
    let no_id = c.request(SUMMARY, Vec::new().into()).await?;
    let invalid = GetSummaryResponse::decode(no_id.payload)?
        .error
        .ok_or("missing error")?;
    assert_eq!(invalid.code(), ErrorCode::InvalidArgument);
    assert_eq!(invalid.message, ErrorCode::InvalidArgument.as_str_name());
    let corrupt = c
        .request_with_headers(
            SUMMARY,
            messaging::MessageId::generate().headers(),
            vec![0xff].into(),
        )
        .await?;
    let invalid = GetSummaryResponse::decode(corrupt.payload)?
        .error
        .ok_or("corrupt input")?;
    assert_eq!(invalid.code(), ErrorCode::InvalidArgument);
    assert_eq!(invalid.message, ErrorCode::InvalidArgument.as_str_name());
    macro_rules! put {
        ($p:expr) => {
            request::<PutResponse>(c, PUT, &$p, None)
        };
    }
    let mut malformed = a.clone();
    malformed.key.as_mut().ok_or("key")?.source.push('\0');
    let rejected = put!(malformed).await?.error.ok_or("expected rejection")?;
    assert_eq!(rejected.code(), ErrorCode::InvalidArgument);
    assert_eq!(rejected.message, ErrorCode::InvalidArgument.as_str_name());
    let mut bad_probe = probe.clone();
    bad_probe.key = malformed.key;
    let bad_check: CheckResponse = request(c, CHECK, &bad_probe, None).await?;
    assert_eq!(
        bad_check.error.map(|e| e.code()),
        Some(ErrorCode::InvalidArgument)
    );
    let first = put!(a).await?;
    assert_eq!(first.outcome(), PutOutcome::Created);
    let id = first.original_id;
    let first_total = summary().await?;
    assert_eq!(
        first_total,
        GetSummaryResponse {
            sources: 1,
            originals: 1,
            content_bytes: a.content.len() as u64,
            ..Default::default()
        }
    );
    assert_eq!(put!(a).await?.outcome(), PutOutcome::Unchanged);
    assert_eq!(summary().await?, first_total);
    let initial = db
        .query_one(
            "SELECT update_count,created_at=updated_at FROM originals",
            &[],
        )
        .await?;
    assert_eq!(initial.get::<_, i64>(0), 0);
    assert!(initial.get::<_, bool>(1));
    let store = originals_adapters::Store::connect(&db_url).await?;
    read::provenance(&store, &id, &a.content).await?;
    a.published_at = None;
    a.key.as_mut().ok_or("key")?.url = Some("https://example.org/42".into());
    let mut b = a.clone();
    b.published_at = Some(prost_types::Timestamp {
        seconds: 123,
        nanos: 0,
    });
    b.key.as_mut().ok_or("key")?.external_id = Some("43".into());
    let invalid = PutRequest::default();
    let batch = [put!(a).await?, put!(b).await?, put!(invalid).await?];
    assert_eq!(batch[0].outcome(), PutOutcome::Unchanged);
    assert_eq!(batch[0].original_id, id);
    assert_eq!(batch[1].outcome(), PutOutcome::Created);
    assert_eq!(
        batch[2].error.as_ref().map(|e| e.code()),
        Some(ErrorCode::InvalidArgument)
    );
    a.content = br#"{"format_version":1,"message":{"text":"Backend: Go. QA: SQL."}}"#.to_vec();
    a.source_updated_at = Some(prost_types::Timestamp {
        seconds: 124,
        nanos: 0,
    });
    let updated = put!(a).await?;
    assert_eq!(updated.outcome(), PutOutcome::Updated);
    assert_eq!(updated.original_id, id);
    let mismatch: CheckResponse = request(c, CHECK, &probe, None).await?;
    assert!(!mismatch.hash_matches);
    assert_eq!(mismatch.original_id, id);
    // Сбой второго оператора записи после изменения метаданных.
    db.batch_execute(&format!(
        "ALTER TABLE original_contents ADD CONSTRAINT inject_failure
             CHECK (octet_length(content) <> {}) NOT VALID",
        a.content.len() + 1
    ))
    .await?;
    let mut failed = a.clone();
    failed.content.push(b' ');
    failed.key.as_mut().ok_or("key")?.url = None;
    assert_eq!(
        put!(failed).await?.error.map(|e| e.code()),
        Some(ErrorCode::InvalidArgument)
    );
    assert_eq!(put!(a).await?.outcome(), PutOutcome::Unchanged);
    db.batch_execute("ALTER TABLE original_contents DROP CONSTRAINT inject_failure")
        .await?;

    db.batch_execute("ALTER TABLE originals RENAME TO offline_originals")
        .await?;
    let outage = put!(a).await;
    let unavailable = summary().await?.error.ok_or("missing error")?;
    assert_eq!(unavailable.code(), ErrorCode::Unavailable);
    assert_eq!(unavailable.message, ErrorCode::Unavailable.as_str_name());
    db.batch_execute("ALTER TABLE offline_originals RENAME TO originals")
        .await?;
    let err = outage?.error.ok_or("expected unavailable")?;
    assert_eq!(err.code(), ErrorCode::Unavailable);
    assert_eq!(err.message, ErrorCode::Unavailable.as_str_name());
    let recovered = put!(a).await?;
    assert_eq!(recovered.outcome(), PutOutcome::Unchanged);
    assert_eq!(recovered.original_id, id);
    // ST-03/04: проверяем сохранённые данные до добавления других источников.
    let row=db.query_one("SELECT content,hash,size,update_count,url,extract(epoch from published_at)::bigint FROM originals JOIN original_contents ON id=original_id WHERE id::text=$1",&[&id]).await?;
    assert_eq!(row.get::<_, Vec<u8>>(0), a.content);
    assert_eq!(
        row.get::<_, Vec<u8>>(1),
        Sha256::digest(&a.content).to_vec()
    );
    assert_eq!(row.get::<_, i64>(2), a.content.len() as i64);
    assert_eq!(row.get::<_, i64>(3), 1);
    assert_eq!(row.get::<_, String>(4), "https://example.org/42");
    assert_eq!(row.get::<_, i64>(5), 123);
    let stats=db.query_one("SELECT count(*),count(distinct (platform,source)),sum(update_count)::bigint FROM originals",&[]).await?;
    assert_eq!(
        (
            stats.get::<_, i64>(0),
            stats.get::<_, i64>(1),
            stats.get::<_, i64>(2)
        ),
        (2, 1, 1)
    );
    let current = GetSummaryResponse {
        sources: 1,
        originals: 2,
        content_bytes: (a.content.len() + b.content.len()) as u64,
        updates: 1,
        ..Default::default()
    };
    assert_eq!(summary().await?, current);
    // ST-04. Три подтверждённые связи у двух оригиналов не размножают тела.
    db.execute(
        "INSERT INTO original_attachments (original_id,file_id,size,hash)
        SELECT id,id::text || '-' || n,n,hash FROM originals CROSS JOIN generate_series(1,2) n
        WHERE external_id='42' OR n=1",
        &[],
    )
    .await?;
    assert_eq!(
        summary().await?,
        GetSummaryResponse {
            attachments: 3,
            attachment_bytes: 4,
            ..current
        }
    );
    a.source_updated_at = None;
    a.key.as_mut().ok_or("key")?.source = "1002".into();
    let (x, y) = tokio::try_join!(put!(a), put!(a))?;
    assert_ne!(x.original_id, id);
    assert_eq!(x.original_id, y.original_id);
    assert!(matches!(
        (x.outcome(), y.outcome()),
        (PutOutcome::Created, PutOutcome::Unchanged) | (PutOutcome::Unchanged, PutOutcome::Created)
    ));
    a.key = Some(OriginalKey {
        platform: "web".into(),
        source: "1001".into(),
        external_id: None,
        url: Some("https://example.org/a".into()),
    });
    let mut bad_metadata = a.clone();
    bad_metadata.content_type.push('\0');
    assert_eq!(
        put!(bad_metadata).await?.error.map(|e| e.code()),
        Some(ErrorCode::InvalidArgument)
    );
    // Отправка с одноразовым inbox без подписчика имитирует потерю ответа.
    c.publish_with_reply_and_headers(
        PUT,
        c.new_inbox(),
        messaging::MessageId::generate().headers(),
        a.encode_to_vec().into(),
    )
    .await?;
    probe.key = a.key.clone();
    probe.sha256 = Sha256::digest(&a.content).to_vec();
    let found = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let r: CheckResponse = request(c, CHECK, &probe, None).await?;
            if r.error.is_none() {
                break Ok::<_, messaging::Error>(r);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    assert!(found.hash_matches);
    assert_eq!(put!(a).await?.original_id, found.original_id);
    // Фиксируем порядок тестовых дат независимо от точности и коррекции часов стенда.
    db.batch_execute(
        "UPDATE originals SET
        created_at = '2026-12-21 00:00:00+00'::timestamptz,
        updated_at = CASE WHEN update_count > 0 THEN '2026-12-23 00:00:00+00'::timestamptz
            WHEN source='1002' THEN '2026-12-24 00:00:00+00'::timestamptz
            ELSE '2026-12-21 00:00:00+00'::timestamptz END",
    )
    .await?;
    read::pages(
        &store,
        [
            &id,
            &batch[1].original_id,
            &x.original_id,
            &found.original_id,
        ],
        &a.content,
        &b.content,
    )
    .await?;
    let totals = summary().await?;
    assert_eq!(
        (totals.sources, totals.originals, totals.updates),
        (3, 4, 1)
    );
    let actual = db
        .query_one(
            "SELECT count(*),count(distinct (platform,source)),sum(octet_length(content)),
        sum(update_count)::bigint FROM originals JOIN original_contents ON original_id=id",
            &[],
        )
        .await?;
    for (i, value) in [
        totals.originals,
        totals.sources,
        totals.content_bytes,
        totals.updates,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(value, u64::try_from(actual.get::<_, i64>(i))?);
    }
    db.batch_execute("UPDATE originals SET update_count=9223372036854775807 WHERE source='1001' AND platform='telegram';
        UPDATE originals SET update_count=1 WHERE source='1002'").await?;
    assert_eq!(summary().await?.updates, u64::MAX);
    db.batch_execute("UPDATE originals SET update_count=2 WHERE source='1002'")
        .await?;
    assert_eq!(
        summary().await?.error.map(|e| e.code()),
        Some(ErrorCode::Unavailable)
    );
    read::stats::grouped(&db, &db_url).await?;
    messaging::shutdown(bus).await?;
    Ok(())
}
