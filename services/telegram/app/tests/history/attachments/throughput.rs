//! Изолированный стенд run_t4.py. Тестовые идентификаторы, никаких сессий.
use super::*;
use std::io::{BufRead, BufReader};
use std::time::Instant;

const N: i32 = 10_000;
fn mid(i: i32) -> i32 {
    i + (i - 1) / 7
}
fn corpus() -> Value {
    let rows = (1..=N)
        .rev()
        .map(|i| {
            json!([
                mid(i),
                if i == N { 2_000_000_000 } else { 1_700_000_000 },
                "x".repeat([0, 64, 512, 2048][i as usize % 4])
            ])
        })
        .collect::<Vec<_>>();
    let mut data = json!({"names":{"one":1001},"channels":{"1001":rows},"documents":{"1001":{}}});
    for (i, size) in [(1, 7), (5000, 524288), (9900, 1048577)] {
        data["documents"]["1001"][mid(i).to_string()] =
            json!({"id":i,"name":"file.md","mime":"text/plain","size":size});
    }
    data
}

fn bodies(data: &Value) -> Test<Vec<Vec<u8>>> {
    let mut result = Vec::new();
    for row in data["channels"]["1001"].as_array().ok_or("rows")? {
        let mut msg = json!({"id":row[0],"date":row[1],"text":row[2]});
        let doc = &data["documents"]["1001"][row[0].to_string()];
        if !doc.is_null() {
            msg["document"] = doc.clone();
        }
        result.push(serde_json::to_vec(
            &json!({"format_version":1,"message":msg}),
        )?);
    }
    Ok(result)
}

// Тест сравнивает фактические байты с независимой сборкой ожидаемых тел.
fn audit(expected: &[Vec<u8>]) -> Test<Vec<String>> {
    let rows = sql(
        "originals",
        "SELECT external_id,id,encode(sha256(content),'hex')
        FROM originals JOIN original_contents ON original_id=id
        WHERE platform='telegram' AND source='1001' AND hash=sha256(content)
        AND size=octet_length(content) AND update_count=0 ORDER BY external_id::int DESC",
    )?;
    assert_eq!(rows.lines().count(), N as usize);
    let mut ids = Vec::new();
    for ((line, body), i) in rows.lines().zip(expected).zip((1..=N).rev()) {
        let mut fields = line.split('|');
        assert_eq!(fields.next().ok_or("key")?, mid(i).to_string());
        ids.push(fields.next().ok_or("uuid")?.to_owned());
        assert_eq!(
            fields.next().ok_or("digest")?,
            format!("{:x}", Sha256::digest(body))
        );
    }
    Ok(ids)
}

fn emit(sample: Value) -> Test {
    let mut log = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(env::var("BENCH_LOG")?)?;
    writeln!(log, "{sample}")?;
    log.sync_all()?;
    println!("bench {sample}");
    Ok(())
}

async fn measure(c: &Client, data: Value, label: &str) -> Test<LoadSummary> {
    let mut svc = worker(data).await?;
    let stderr = svc.0.stderr.take().ok_or("stderr")?;
    let read = tokio::task::spawn_blocking(move || {
        BufReader::new(stderr)
            .lines()
            .map_while(Result::ok)
            .find_map(|line| line.strip_prefix("load_metrics ").map(str::to_owned))
    });
    let id = create(c).await?;
    let line = timeout(Duration::from_secs(1200), read)
        .await??
        .ok_or("load_metrics")?;
    let mut m: Value = serde_json::from_str(&line)?;
    m["pass"] = json!(label);
    emit(m.clone())?;
    let status = wait_status(c, &id, Completed).await?;
    let s = LoadSummary::decode(status.details.ok_or("details")?.value.as_slice())?;
    assert_eq!(
        (
            s.messages_failed,
            s.messages_outcome_unknown,
            s.attachments_failed
        ),
        (0, 0, 0)
    );
    assert_eq!(m["put"]["count"], s.messages_received);
    assert_eq!(m["confirm"]["count"], s.attachments_saved);
    assert_eq!(m["s3"]["count"], s.attachments_saved);
    assert_eq!(m["flood"]["count"], 0);
    Ok(s)
}

#[tokio::test]
#[ignore = "Только TEST_THROUGHPUT из run_t4.py"]
async fn bulk() -> Test {
    let bus = messaging::connect(&env::var("NATS_URL")?).await?;
    let c = &bus.client();
    let name = env::var("T4_SERVER")?;
    assert!(name.starts_with("telegram-t4-") && c.server_info().server_name == name);
    let bucket = create_bucket().await?;
    let _sources = service("sources", "").await?;
    let _operations = service("operations", "").await?;
    let _originals = storage(c).await?;
    import(
        r#"{"schema_version":1,"version":"bulk","entries":[{"platform":"telegram","address":"@one","source":"1001"}]}"#,
    )?;
    let data = corpus();
    let t = Instant::now();
    let expected = bodies(&data)?;
    emit(
        json!({"serialize_us":t.elapsed().as_micros(),"bytes":expected.iter().map(Vec::len).sum::<usize>()}),
    )?;
    stream_json(&expected)?;
    let mode = env::var("TEST_THROUGHPUT")?;
    if mode == "serial" || mode == "window" {
        return storage_only(c, &expected, if mode == "serial" { 1 } else { 4 }).await;
    }
    let mut confirmations = c.subscribe("rpc.originals.v1.confirm_attachment").await?;
    c.flush().await?;
    let (label, count, files) = if mode == "restart" {
        interrupt_bulk(c, data.clone()).await?;
        ("resume", 9899, 2)
    } else {
        ("clean", 10000, 3)
    };
    let first = measure(c, data.clone(), label).await?;
    assert_eq!(
        (
            first.messages_received,
            first.messages_created,
            first.attachments_saved
        ),
        (count, count, files)
    );
    assert_eq!(totals(c).await?, (10000, 3, 1572872));
    let ids = audit(&expected)?;
    for i in [9900, 5000, 1] {
        let file = ConfirmAttachmentRequest::decode(next(&mut confirmations).await?.payload)?;
        assert_eq!(file.original_id, ids[(N - i) as usize]);
        let bytes = bucket.get_object(&file.file_id).await.map_err(|_| "GET")?;
        assert_eq!(bytes.status_code(), 200);
        assert_eq!(bytes.as_slice().len() as u64, file.size);
        assert!(bytes.as_slice().iter().all(|&b| b == 42));
        assert_eq!(file.sha256, Sha256::digest(bytes.as_slice()).to_vec());
    }
    let repeat = measure(c, data, "repeat").await?;
    assert_eq!((repeat.messages_received, repeat.attachments_saved), (0, 0));
    assert_eq!(totals(c).await?, (10000, 3, 1572872));
    assert_eq!(ids, audit(&expected)?);
    assert_eq!(
        sql(
            "telegram",
            "SELECT latest_message_id,history_completed,history_cursor IS NULL FROM telegram_channel"
        )?,
        format!("{}|t|t", mid(N))
    );
    emit(json!({"verified":10000,"files":3}))
}

fn distribution(mut ns: Vec<u128>) -> Value {
    ns.sort_unstable();
    let n = ns.len();
    json!({"count":n,"ns":ns.iter().sum::<u128>(),"p50_ns":ns[n.div_ceil(2)-1],"p95_ns":ns[(n*95).div_ceil(100)-1]})
}

// Измеряем границу Original Storage. Подтверждённый префикс только в памяти теста.
async fn storage_only(c: &Client, expected: &[Vec<u8>], width: usize) -> Test {
    let mut ids = vec![];
    for (label, outcome) in [
        ("create", PutOutcome::Created),
        ("replay", PutOutcome::Unchanged),
    ] {
        let mut calls = Vec::new();
        let t = Instant::now();
        let mut writes = futures_util::stream::iter((1..=N).rev().zip(expected))
            .map(|(i, body)| async move {
                let req = PutRequest {
                    key: Some(OriginalKey {
                        platform: "telegram".into(),
                        source: "1001".into(),
                        external_id: Some(mid(i).to_string()),
                        url: None,
                    }),
                    r#type: "message".into(),
                    content_type: "application/json".into(),
                    content: body.clone(),
                    published_at: Some(prost_types::Timestamp {
                        seconds: if i == N { 2_000_000_000 } else { 1_700_000_000 },
                        nanos: 0,
                    }),
                    source_updated_at: None,
                };
                let start = Instant::now();
                let reply: Result<PutResponse, _> =
                    messaging::request(c, "rpc.originals.v1.put", &req, None).await;
                (i, reply, start.elapsed().as_nanos())
            })
            .buffered(width);
        while let Some((i, reply, ns)) = writes.next().await {
            assert_eq!(i, N - calls.len() as i32);
            let ack = reply?;
            assert!(ack.error.is_none());
            assert_eq!(ack.outcome(), outcome);
            if label == "create" {
                ids.push(ack.original_id);
            } else {
                assert_eq!(ids[calls.len()], ack.original_id);
            }
            calls.push(ns);
        }
        emit(
            json!({"storage":label,"width":width,"elapsed_us":t.elapsed().as_micros(),"put":distribution(calls)}),
        )?;
        assert_eq!(totals(c).await?, (10000, 0, 0));
        assert_eq!(audit(expected)?, ids);
    }
    let mut checks = Vec::new();
    for (i, body) in (1..=N).rev().zip(expected).step_by(100) {
        let mut req = CheckRequest {
            key: Some(OriginalKey {
                platform: "telegram".into(),
                source: "1001".into(),
                external_id: Some(mid(i).to_string()),
                url: None,
            }),
            sha256: Sha256::digest(body).to_vec(),
        };
        for matches in [true, false] {
            let start = Instant::now();
            let ack: CheckResponse =
                messaging::request(c, "rpc.originals.v1.check", &req, None).await?;
            checks.push(start.elapsed().as_nanos());
            assert!(ack.error.is_none());
            assert_eq!(ack.hash_matches, matches);
            if matches {
                assert_eq!(ack.original_id, ids[(N - i) as usize]);
            }
            req.sha256[0] ^= 1;
        }
    }
    emit(json!({"check":distribution(checks),"verified":10000}))
}

fn stream_json(expected: &[Vec<u8>]) -> Test {
    use std::io::BufWriter;
    let path = PathBuf::from(env::var("BENCH_LOG")?).with_extension("ndjson");
    let mut file = BufWriter::new(std::fs::File::create_new(&path)?);
    let mut pages = Vec::new();
    let t = Instant::now();
    for page in expected.chunks(100) {
        let start = Instant::now();
        for body in page {
            file.write_all(body)?;
            file.write_all(b"\n")?;
        }
        pages.push(start.elapsed().as_nanos());
    }
    file.flush()?;
    let flush = t.elapsed().as_micros();
    file.get_ref().sync_all()?;
    let synced = t.elapsed().as_micros();
    drop(file);
    let mut rows = BufReader::new(std::fs::File::open(&path)?).split(b'\n');
    for body in expected {
        assert_eq!(&rows.next().ok_or("row")??, body);
    }
    assert!(rows.next().is_none());
    if env::var("TEST_THROUGHPUT")? != "serial" {
        std::fs::remove_file(path)?;
    }
    emit(json!({"flush_us":flush,"synced_us":synced,"pages":distribution(pages)}))
}

async fn interrupt_bulk(c: &Client, mut data: Value) -> Test {
    let cursor = mid(9900);
    data["pause_before"] = json!(cursor);
    let worker_before = worker(data.clone()).await?;
    let start = Instant::now();
    let id = create(c).await?;
    let query = "SELECT history_cursor FROM telegram_channel WHERE source_id=1001";
    while sql("telegram", query)? != cursor.to_string() {
        if start.elapsed() > Duration::from_secs(60) {
            return Err("checkpoint".into());
        }
        sleep(Duration::from_millis(100)).await;
    }
    drop(worker_before);
    let _recovery = worker(data).await?;
    wait_status(c, &id, Interrupted).await?;
    assert_eq!(totals(c).await?, (101, 1, 1048577));
    emit(json!({"interrupted_after":101,"including_restart_us":start.elapsed().as_micros()}))
}
