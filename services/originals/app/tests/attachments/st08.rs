use super::*;
use originals_application::{
    put,
    read::{Mode, Selection, list},
};
use originals_domain::{Original, Outcome};
use std::{collections::HashSet, time::Instant};

#[test]
fn nearest_rank() {
    let mut samples = [7, 1, 4, 8, 5, 6, 3, 9, 2, 10];
    assert_eq!(percentiles(&mut samples), (5, 10));
    let mut samples = [1; 100];
    samples[..5].fill(2);
    assert_eq!(percentiles(&mut samples), (1, 1));
}

fn percentiles(samples: &mut [u128]) -> (u128, u128) {
    samples.sort_unstable();
    let rank = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    (rank(50), rank(95))
}

fn report(label: &str, rows: usize, start: Instant, samples: &mut [u128]) -> u128 {
    let seconds = start.elapsed().as_secs_f64();
    let (p50, p95) = percentiles(samples);
    println!(
        "T8 {label} calls={} seconds={seconds:.3} rows_s={:.1} p50_us={p50} p95_us={p95}",
        samples.len(),
        rows as f64 / seconds
    );
    p95
}

async fn scan(store: &Store, size: usize, mode: Mode) -> Test<()> {
    let mut selection = Selection::new(Filter::default(), mode, 100)?;
    let mut times = Vec::new();
    let mut seen = HashSet::new();
    let start = Instant::now();
    loop {
        let now = Instant::now();
        let page = list(store, selection).await?;
        times.push(now.elapsed().as_micros());
        for row in page.items {
            let id: usize = row.key.external_id.ok_or("key")?.parse()?;
            assert!((1..=size).contains(&id) && seen.insert(id));
            assert_eq!(row.update_count, 0);
            assert_eq!(row.content.is_some(), mode == Mode::Content);
            if let Some(body) = row.content {
                assert_eq!(Sha256::digest(&body).as_slice(), row.hash);
                assert_eq!(row.size, body.len() as u64);
            }
        }
        let Some(next) = page.next else { break };
        selection = next;
    }
    assert_eq!(seen.len(), size);
    report(
        if mode == Mode::Metadata {
            "metadata"
        } else {
            "content"
        },
        size,
        start,
        &mut times,
    );
    Ok(())
}

// Обработчик NATS последовательный. Нагружаем непосредственно пул хранилища.
async fn race(store: &Store, id: OriginalId) -> Test<()> {
    let start = Instant::now();
    for round in 0..32 {
        let item = |writer| -> Test<Original> {
            Ok(Original {
                key: Key::new("telegram", "1001", Some("1"), None).ok_or("key")?,
                kind: "message".into(),
                content_type: "application/json".into(),
                content: format!(r#"{{"format_version":1,"writer":{writer},"round":{round}}}"#)
                    .into_bytes(),
                published_at: None,
                source_updated_at: None,
            })
        };
        let (a, b, read) = tokio::try_join!(
            put(store, item(1)?),
            put(store, item(2)?),
            store.get(id, Mode::Content)
        )?;
        assert_eq!((a.0, b.0), (id, id));
        assert!(matches!((a.1, b.1), (Outcome::Updated, Outcome::Updated)));
        assert_eq!(
            Sha256::digest(read.content.ok_or("body")?).as_slice(),
            read.hash
        );
    }
    assert_eq!(store.get(id, Mode::Content).await?.update_count, 64);
    println!(
        "T8 race writes=64 reads=32 seconds={:.3}",
        start.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn files(bucket: &Bucket, db: &tokio_postgres::Client, size: usize) -> Test<()> {
    let rows = db
        .query("SELECT file_id, size, hash FROM original_attachments", &[])
        .await?;
    assert_eq!(rows.len(), size / 100);
    let mut backup = Vec::new();
    let start = Instant::now();
    for row in rows {
        let key: String = row.get(0);
        let bytes = bucket.get_object(&key).await.map_err(|_| "backup GET")?;
        assert_eq!(bytes.status_code(), 200);
        assert_eq!(bytes.as_slice().len() as i64, row.get::<_, i64>(1));
        assert_eq!(
            Sha256::digest(bytes.as_slice()).as_slice(),
            row.get::<_, Vec<u8>>(2)
        );
        backup.push((key, bytes));
    }
    let saved = start.elapsed();
    let restored = Bucket::create_with_path_style(
        &format!("restore-{}", Uuid::new_v4()),
        Region::Custom {
            region: "us-east-1".into(),
            endpoint: env::var("TEST_S3_ENDPOINT")?,
        },
        Credentials::new(
            Some(&env::var("RUSTFS_ACCESS_KEY")?),
            Some(&env::var("RUSTFS_SECRET_KEY")?),
            None,
            None,
            None,
        )
        .map_err(|_| "credentials")?,
        BucketConfiguration::default(),
    )
    .await
    .map_err(|_| "restore bucket")?
    .bucket;
    for (key, bytes) in &backup {
        let response = restored
            .put_object(key, bytes.as_slice())
            .await
            .map_err(|_| "restore PUT")?;
        assert_eq!(response.status_code(), 200);
    }
    let elapsed = start.elapsed() - saved;
    for (key, bytes) in &backup {
        let response = restored.get_object(key).await.map_err(|_| "verify GET")?;
        assert_eq!(response.status_code(), 200);
        assert_eq!(response.as_slice(), bytes.as_slice());
    }
    println!(
        "S3 files={} bytes={} backup_s={:.3} restore_s={:.3}",
        backup.len(),
        backup
            .iter()
            .map(|(_, v)| v.as_slice().len())
            .sum::<usize>(),
        saved.as_secs_f64(),
        elapsed.as_secs_f64()
    );
    Ok(())
}

pub(super) async fn measure(
    size: usize,
    bus: &messaging::Connection,
    store: &Store,
    db: &tokio_postgres::Client,
    bucket: &Bucket,
    http: &Client,
) -> Test<()> {
    let c = &bus.client();
    let mut owners = Vec::new();
    for outcome in [PutOutcome::Created, PutOutcome::Unchanged] {
        let mut times = Vec::with_capacity(size);
        let start = Instant::now();
        for i in 1..=size {
            let mut body = original(&i.to_string());
            body.content = format!(
                r#"{{"format_version":1,"message":{{"id":{i},"text":"{}"}}}}"#,
                "x".repeat(960)
            )
            .into_bytes();
            let now = Instant::now();
            let r: PutResponse = request(c, PUT, &body, None).await?;
            times.push(now.elapsed().as_micros());
            assert!(r.error.is_none());
            assert_eq!(r.outcome(), outcome);
            if outcome == PutOutcome::Created {
                owners.push(r.original_id)
            } else {
                assert_eq!(r.original_id, owners[i - 1]);
            }
        }
        assert!(
            report(outcome.as_str_name(), size, start, &mut times)
                < messaging::DEFAULT_TIMEOUT.as_micros()
        );
        for mode in [Mode::Metadata, Mode::Content] {
            scan(store, size, mode).await?;
        }
    }
    for (i, owner) in owners.iter().skip(99).step_by(100).enumerate() {
        let p: PrepareUploadResponse = request(
            c,
            PREPARE,
            &PrepareUploadRequest {
                original_id: owner.clone(),
            },
            None,
        )
        .await?;
        let data = vec![u8::try_from(i)?; 65536];
        transfer(http, &p.put.ok_or("PUT")?, Some(&data), 200).await?;
        let r: ConfirmAttachmentResponse =
            request(c, CONFIRM, &confirmation(owner, &p.file_id, &data), None).await?;
        assert!(r.error.is_none() && !r.attachment_id.is_empty());
    }
    race(store, OriginalId(owners[0].parse()?)).await?;
    let mut times = Vec::new();
    let start = Instant::now();
    for _ in 0..100 {
        let now = Instant::now();
        let totals: GetSummaryResponse = request(c, SUMMARY, &GetSummaryRequest {}, None).await?;
        times.push(now.elapsed().as_micros());
        assert!(totals.error.is_none());
        assert_eq!(
            (
                totals.originals,
                totals.sources,
                totals.updates,
                totals.attachments,
                totals.attachment_bytes
            ),
            (
                size as u64,
                1,
                64,
                size as u64 / 100,
                size as u64 / 100 * 65536
            )
        );
    }
    assert!(report("summary", 100, start, &mut times) < messaging::DEFAULT_TIMEOUT.as_micros());
    let sizes = db
        .query_one(
            "SELECT sum(pg_table_size(oid))::bigint, sum(pg_indexes_size(oid))::bigint
             FROM pg_class WHERE oid IN (
                'originals'::regclass, 'original_contents'::regclass, 'original_attachments'::regclass
             )",
            &[],
        )
        .await?;
    println!(
        "PG tables={} indexes={}",
        sizes.get::<_, i64>(0),
        sizes.get::<_, i64>(1)
    );
    files(bucket, db, size).await
}
