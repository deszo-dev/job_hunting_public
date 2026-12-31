mod throughput;
use super::*;
use s3::{Bucket, BucketConfiguration, Region, creds::Credentials};
use sha2::{Digest, Sha256};

// Первый PUT дойдёт до RustFS только через три секунды при TTL две секунды.
// Передаём HTTP как есть, включая Host. Ссылки в тест не выводятся.
async fn proxy_storage(
    c: &Client,
    nats: &str,
    first_delay: u64,
) -> Test<(Service, tokio::task::JoinHandle<Test>)> {
    use tokio::net::{TcpListener, TcpStream};
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut command = binary("originals");
    command
        .env(
            "ORIGINALS_S3_ENDPOINT",
            format!("http://{}", listener.local_addr()?),
        )
        .env("ORIGINALS_NATS_URL", nats)
        .env(
            "ORIGINALS_S3_TTL_SECONDS",
            if first_delay == 0 { "60" } else { "2" },
        );
    let service = start_storage(c, command).await?;
    let port = env::var("ORIGINALS_S3_ENDPOINT")?
        .strip_prefix("http://127.0.0.1:")
        .ok_or("loopback")?
        .parse::<u16>()?;
    let relay = tokio::spawn(async move {
        for delay in [first_delay, 0] {
            let (mut worker, _) = timeout(Duration::from_secs(35), listener.accept()).await??;
            sleep(Duration::from_secs(delay)).await;
            let mut rustfs = TcpStream::connect(("127.0.0.1", port)).await?;
            tokio::io::copy_bidirectional(&mut worker, &mut rustfs).await?;
        }
        Ok(())
    });
    Ok((service, relay))
}

// Второй NATS позволяет пропустить ответ только после успешной записи в Original Storage.
// Исполнитель получает обычный таймаут. Позицию и таблицу подтверждений тест не меняет.
async fn lost_confirmations(c: &Client) -> Test {
    let url = env::var("T6_STORAGE_NATS")?;
    let bus = messaging::connect(&url).await?;
    let storage = bus.client();
    let (_server, relay) = proxy_storage(&storage, &url, 0).await?;
    let mut requests = c.subscribe("rpc.originals.v1.*").await?;
    c.flush().await?;
    let mut prepares = 0;
    let mut confirms = Vec::new();
    let first = json!({"names":{"one":1001},"channels":{"1001":[[7,2000000000,"lost"]]},
        "documents":{"1001":{"7":{"id":77,"name":"lost.txt","size":11}}}});
    let second = json!({"names":{"one":1001},"channels":{"1001":[[8,2000000000,"retry"]]},
        "documents":{"1001":{"8":{"id":88,"name":"retry.txt","size":12}}}});
    for (page, status, losses, expected) in [
        (first.clone(), PartiallyCompleted, 2, (1, 0, 1, 0, 1, 2)),
        (first, Completed, 0, (0, 1, 0, 11, 1, 3)),
        (second, Completed, 1, (1, 1, 0, 12, 2, 5)),
    ] {
        let mut drop_count = losses;
        let job = run(c, page, status);
        tokio::pin!(job);
        let s = loop {
            let msg = tokio::select! {
                result = &mut job => break result?,
                incoming = requests.next() => incoming.ok_or("relay closed")?,
            };
            let response = storage
                .request_with_headers(
                    msg.subject.clone(),
                    msg.headers.ok_or("headers")?,
                    msg.payload.clone(),
                )
                .await?;
            match msg.subject.as_str() {
                "rpc.originals.v1.put" => {}
                "rpc.originals.v1.prepare_upload" => prepares += 1,
                "rpc.originals.v1.confirm_attachment" => {
                    let ack = ConfirmAttachmentResponse::decode(response.payload.clone())?;
                    assert!(ack.error.is_none() && !ack.attachment_id.is_empty());
                    confirms.push((msg.payload, ack.attachment_id));
                    if drop_count > 0 {
                        drop_count -= 1;
                        continue;
                    }
                }
                _ => return Err("unexpected RPC".into()),
            }
            c.publish(msg.reply.ok_or("missing reply")?, response.payload)
                .await?;
        };
        assert_eq!(
            (
                s.messages_received,
                s.attachments_saved,
                s.attachments_failed,
                s.attachments_bytes,
                prepares,
                confirms.len()
            ),
            expected
        );
        assert_eq!(drop_count, 0);
        if losses == 0 {
            assert_eq!(totals(&storage).await?, (7, 4, 20000027));
            assert_eq!(
                sql("telegram", "SELECT latest_message_id FROM telegram_channel")?,
                "7"
            );
        }
        if losses == 2 {
            assert_eq!(s.channels_partial, 1);
            assert_eq!(
                sql("telegram", "SELECT latest_message_id FROM telegram_channel")?,
                "7"
            );
            assert_eq!(
                sql(
                    "telegram",
                    "SELECT count(*) FROM telegram_attachment WHERE pending_confirmation IS NOT NULL"
                )?,
                "1"
            );
            assert_eq!(totals(&storage).await?, (7, 4, 20000027));
        } else {
            assert_eq!(
                sql(
                    "telegram",
                    "SELECT count(*) FROM telegram_attachment WHERE pending_confirmation IS NOT NULL"
                )?,
                "0"
            );
        }
    }
    // Два соединения PUT на два файла. Повтор каждого подтверждения байт в байт.
    relay.await??;
    assert_eq!(confirms[0], confirms[1]);
    assert_eq!(confirms[1], confirms[2]);
    assert_eq!(confirms[3], confirms[4]);
    assert_eq!(totals(&storage).await?, (8, 5, 20000039));
    Ok(())
}

async fn totals(c: &Client) -> Test<(u64, u64, u64)> {
    let s: GetSummaryResponse = messaging::request(
        c,
        "rpc.originals.v1.get_summary",
        &GetSummaryRequest {},
        None,
    )
    .await?;
    assert!(s.error.is_none());
    Ok((s.originals, s.attachments, s.attachment_bytes))
}

#[tokio::test]
#[ignore = "Одноразовый стенд TEST_T6=1"]
async fn s9() -> Test {
    let bus = messaging::connect(&env::var("NATS_URL")?).await?;
    let c = &bus.client();
    let name = env::var("T4_SERVER")?;
    assert!(name.starts_with("telegram-t4-") && c.server_info().server_name == name);
    let bucket = create_bucket().await?;
    let _sources = service("sources", "").await?;
    let _operations = service("operations", "").await?;
    let originals = storage(c).await?;
    import(
        r#"{"schema_version":1,"version":"files","entries":[{"platform":"telegram","address":"@one","source":"1001"}]}"#,
    )?;
    let mut tap = c.subscribe("rpc.originals.v1.*").await?;
    c.flush().await?;
    let mut page = json!({"names":{"one":1001},"channels":{"1001":[[4,2000000000,""],[3,1999999999,"img"],[2,1999999998,"large"],[1,1700000000,"old"]]},
    "documents":{"1001":{
        "4":{"id":44,"name":"Файл.PdF","mime":"application/pdf","size":20000000},
        "3":{"id":33,"name":"photo.txt","mime":"image/jpeg","size":200},
        "2":{"id":22,"name":"too.xls","size":20000001},
        "1":{"id":11,"name":"old.md","size":7}
    }}});
    let s = run(c, page.clone(), Completed).await?;
    assert_eq!(
        (
            s.messages_created,
            s.attachments_saved,
            s.attachments_bytes,
            s.attachments_failed
        ),
        (4, 2, 20000007, 0)
    );
    assert_eq!(totals(c).await?, (4, 2, 20000007));
    let mut confirms = 0;
    let mut prepares = 0;
    loop {
        let req = next(&mut tap).await?;
        assert!(req.payload.len() < 1024);
        match req.subject.as_str() {
            "rpc.originals.v1.put" => {
                let body = PutRequest::decode(req.payload)?;
                let json: Value = serde_json::from_slice(&body.content)?;
                assert!(json["message"]["document"]["name"].is_string());
            }
            "rpc.originals.v1.prepare_upload" => prepares += 1,
            "rpc.originals.v1.confirm_attachment" => {
                confirms += 1;
                let file = ConfirmAttachmentRequest::decode(req.payload)?;
                if confirms == 1 {
                    assert_eq!(file.filename.as_deref(), Some("Файл.PdF"));
                    assert_eq!(file.content_type.as_deref(), Some("application/pdf"));
                    let bytes = bucket.get_object(&file.file_id).await.map_err(|_| "GET")?;
                    assert_eq!(bytes.status_code(), 200);
                    assert_eq!(bytes.as_slice().len(), 20_000_000);
                    assert!(bytes.as_slice().iter().all(|&v| v == 42));
                    assert_eq!(file.sha256, Sha256::digest(bytes.as_slice()).to_vec());
                }
            }
            "rpc.originals.v1.get_summary" => break,
            _ => return Err("unexpected request".into()),
        }
    }
    assert_eq!((prepares, confirms), (2, 2));
    // Повтор страницы до сохранения позиции, включая новую версию текста.
    sql("telegram", "DELETE FROM telegram_channel")?;
    page["channels"]["1001"][0][2] = json!("edited");
    // Объявленный размер проходит фильтр, фактически приходит лишний байт.
    page["documents"]["1001"]["2"]["size"] = json!(20_000_000);
    page["documents"]["1001"]["2"]["actual"] = json!(20_000_001);
    let s = run(c, page.clone(), Completed).await?;
    assert_eq!(
        (
            s.messages_unchanged,
            s.messages_updated,
            s.attachments_saved
        ),
        (2, 2, 0)
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT count(*) FROM telegram_load WHERE state='completed' AND report->0->>'attachments_filtered'='2'"
        )?,
        "2"
    );
    assert_eq!(totals(c).await?, (4, 2, 20000007));

    drop(originals);
    let (delayed, relay) = proxy_storage(c, &env::var("NATS_URL")?, 3).await?;
    let mut prepares = c.subscribe("rpc.originals.v1.prepare_upload").await?;
    c.flush().await?;
    let broken = json!({"names":{"one":1001},"channels":{"1001":[[6,2000000000,"broken"],[5,1999999999,"after"]]},
    "documents":{"1001":{"6":{"id":66,"name":"bad.csv","size":3,"actual":2},"5":{"id":55,"name":"good.csv","size":9}}}});
    let s = run(c, broken, PartiallyCompleted).await?;
    assert_eq!(
        (
            s.messages_created,
            s.messages_failed,
            s.attachments_failed,
            s.attachments_saved,
            s.attachments_bytes,
            s.channels_partial
        ),
        (2, 0, 1, 1, 9, 1)
    );
    relay.await??;
    assert_eq!(
        next(&mut prepares).await?.payload,
        next(&mut prepares).await?.payload
    );
    assert_eq!(totals(c).await?, (6, 3, 20000016));
    drop(delayed);
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->0->'gaps'->0->>'external_id',report->0->'gaps'->0->>'stage' FROM telegram_load WHERE state='partial'"
        )?,
        "6|download"
    );
    lost_confirmations(c).await?;
    let originals_s3 = storage(c).await?;
    assert!(
        Command::new("docker")
            .args(["stop", "-t", "1", &format!("{name}-s3")])
            .status()?
            .success()
    );
    let outage = json!({"names":{"one":1001},"channels":{"1001":[[9,2000000000,"offline"]]},"documents":{"1001":{"9":{"id":99,"name":"new.doc","size":3}}}});
    let s = run(c, outage.clone(), Failed).await?;
    assert_eq!(
        (s.messages_created, s.attachments_saved, s.attachments_bytes),
        (1, 0, 0)
    );
    assert_eq!(totals(c).await?, (9, 5, 20000039));
    assert_eq!(
        sql("telegram", "SELECT latest_message_id FROM telegram_channel")?,
        "8"
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->0->>'reason' FROM telegram_load WHERE state='failed'"
        )?,
        "s3_unavailable"
    );
    drop(originals_s3);

    // S9: новый ручной запуск после восстановления S3, без правки позиций.
    let container = format!("{name}-s3");
    assert!(
        Command::new("docker")
            .args(["start", &container])
            .status()?
            .success()
    );
    let mapped = Command::new("docker")
        .args(["port", &container, "9000"])
        .output()?;
    assert!(mapped.status.success());
    let address = String::from_utf8(mapped.stdout)?
        .trim()
        .parse::<std::net::SocketAddr>()?;
    assert!(address.ip().is_loopback());
    let mut command = binary("originals");
    command.env("ORIGINALS_S3_ENDPOINT", format!("http://{address}"));
    timeout(Duration::from_secs(45), async {
        while !Command::new("docker")
            .args([
                "exec",
                &container,
                "curl",
                "-fs",
                "--max-time",
                "3",
                "http://127.0.0.1:9000/health/ready",
            ])
            .stdout(Stdio::null())
            .status()?
            .success()
        {
            sleep(Duration::from_millis(500)).await;
        }
        Test::Ok(())
    })
    .await??;
    let restored = start_storage(c, command).await?;
    let retry = run(c, outage.clone(), Completed).await?;
    assert_eq!(
        (
            retry.messages_received,
            retry.messages_unchanged,
            retry.attachments_saved,
            retry.attachments_bytes
        ),
        (1, 1, 1, 3)
    );
    assert_eq!(
        sql("telegram", "SELECT latest_message_id FROM telegram_channel")?,
        "9"
    );
    assert_eq!(run(c, outage, Completed).await?.messages_received, 0);
    assert_eq!(totals(c).await?, (9, 6, 20000042));
    drop(restored);

    // Регрессия: opt-in text-only режим (skip) пропускает подходящие документы
    // без PrepareUpload/ConfirmAttachment даже при отсутствии S3.
    let mut skip_originals_cmd = binary("originals");
    for key in [
        "ORIGINALS_S3_ENDPOINT",
        "ORIGINALS_S3_BUCKET",
        "ORIGINALS_S3_ACCESS_KEY",
        "ORIGINALS_S3_SECRET_KEY",
        "ORIGINALS_S3_TTL_SECONDS",
    ] {
        skip_originals_cmd.env_remove(key);
    }
    let _skip_originals = start_storage(c, skip_originals_cmd).await?;
    let skip_page = json!({
        "names":{"one":1001},
        "channels":{"1001":[[10,2000000000,"text-only"]]},
        "documents":{"1001":{"10":{"id":1010,"name":"skip.pdf","mime":"application/pdf","size":1024}}}
    });
    let _skip_worker =
        worker_with_mode(skip_page, env::var("TELEGRAM_NATS_URL")?, Some("skip")).await?;
    let mut skip_tap = c.subscribe("rpc.originals.v1.*").await?;
    c.flush().await?;
    let skip_id = create(c).await?;
    let skip_snap = wait_status(c, &skip_id, Completed).await?;
    let skip_details = LoadSummary::decode(
        skip_snap
            .details
            .as_ref()
            .ok_or("details")?
            .value
            .as_slice(),
    )?;
    assert_eq!(
        (
            skip_details.messages_created,
            skip_details.attachments_saved,
            skip_details.attachments_failed,
            skip_details.attachments_bytes
        ),
        (1, 0, 0, 0)
    );
    let mut put_seen = 0;
    let mut prepare_seen = 0;
    let mut confirm_seen = 0;
    while let Ok(Some(req)) = timeout(Duration::from_millis(300), skip_tap.next()).await {
        match req.subject.as_str() {
            "rpc.originals.v1.put" => {
                put_seen += 1;
                let body = PutRequest::decode(req.payload)?;
                let json: Value = serde_json::from_slice(&body.content)?;
                assert_eq!(json["message"]["document"]["name"], "skip.pdf");
            }
            "rpc.originals.v1.prepare_upload" => prepare_seen += 1,
            "rpc.originals.v1.confirm_attachment" => confirm_seen += 1,
            _ => {}
        }
    }
    assert_eq!((put_seen, prepare_seen, confirm_seen), (1, 0, 0));
    assert_eq!(totals(c).await?, (10, 6, 20000042));
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->0->>'attachments_mode', report->0->>'attachments_skipped', report->0->'limitations'::text FROM telegram_load WHERE state='completed' ORDER BY accepted_at DESC LIMIT 1"
        )?,
        "skip|1|[\"attachments_skipped_by_config\"]"
    );
    Ok(())
}

async fn create_bucket() -> Test<Box<Bucket>> {
    let endpoint = env::var("ORIGINALS_S3_ENDPOINT")?;
    assert!(
        endpoint
            .strip_prefix("http://127.0.0.1:")
            .is_some_and(|port| port.parse::<u16>().is_ok())
    );
    let created = Bucket::create_with_path_style(
        &env::var("ORIGINALS_S3_BUCKET")?,
        Region::Custom {
            region: "us-east-1".into(),
            endpoint,
        },
        Credentials::new(
            Some(&env::var("ORIGINALS_S3_ACCESS_KEY")?),
            Some(&env::var("ORIGINALS_S3_SECRET_KEY")?),
            None,
            None,
            None,
        )
        .map_err(|_| "credentials")?,
        BucketConfiguration::default(),
    )
    .await
    .map_err(|_| "create bucket")?;
    assert_eq!(created.response_code, 200);
    Ok(created.bucket)
}

async fn profile_once(c: &Client, fixture: Value, pages: u64, files: u64) -> Test<LoadSummary> {
    use std::io::{BufRead, BufReader};
    let mut worker = worker(fixture).await?;
    let stderr = worker.0.stderr.take().ok_or("profile stderr")?;
    // Терминальное событие может прийти раньше PubAck и записи метрик.
    // Держим процесс до получения строки, не полагаясь на скорость CI.
    let read = tokio::task::spawn_blocking(move || {
        BufReader::new(stderr)
            .lines()
            .map_while(Result::ok)
            .find_map(|line| line.strip_prefix("load_metrics ").map(str::to_owned))
    });
    let id = create(c).await?;
    let status = wait_status(c, &id, Completed).await?;
    let line = timeout(Duration::from_secs(10), read)
        .await??
        .ok_or("load_metrics")?;
    let sample: Value = serde_json::from_str(&line)?;
    println!("load_metrics {sample}");
    for (key, expected) in [
        ("contacts.resolveUsername", 1),
        ("channels.getChannels", 1),
        ("messages.getHistory", pages),
        ("upload.getFile", files),
        ("s3", files),
        ("flood", 0),
    ] {
        assert_eq!(sample[key]["count"], expected, "{key}");
    }
    for key in ["nats", "postgres", "pacing"] {
        assert!(sample[key]["ns"].as_u64().is_some_and(|v| v > 0), "{key}");
    }
    Ok(LoadSummary::decode(
        status.details.ok_or("details")?.value.as_slice(),
    )?)
}

#[tokio::test]
#[ignore = "Только изолированный run_t4.py с TEST_PROFILE=1"]
async fn profile() -> Test {
    let bus = messaging::connect(&env::var("NATS_URL")?).await?;
    let c = &bus.client();
    let name = env::var("T4_SERVER")?;
    assert!(name.starts_with("telegram-t4-") && c.server_info().server_name == name);
    create_bucket().await?;
    let _sources = service("sources", "").await?;
    let _operations = service("operations", "").await?;
    let _originals = storage(c).await?;
    import(
        r#"{"schema_version":1,"version":"profile","entries":[{"platform":"telegram","address":"@one","source":"1001"}]}"#,
    )?;
    let rows = (1..=101)
        .rev()
        .map(|id| {
            json!([
                id,
                if id == 101 { 2000000000 } else { 1700000000 },
                "sample"
            ])
        })
        .collect::<Vec<_>>();
    let mut fixture = json!({"names":{"one":1001},"channels":{"1001":rows},
        "documents":{"1001":{"1":{"id":11,"name":"sample.md","size":7}}}});
    let first = profile_once(c, fixture.clone(), 2, 1).await?;
    assert_eq!((first.messages_created, first.attachments_saved), (101, 1));
    assert_eq!(totals(c).await?, (101, 1, 7));
    let repeat = profile_once(c, fixture.clone(), 1, 0).await?;
    assert_eq!((repeat.messages_received, repeat.attachments_saved), (0, 0));
    fixture["channels"]["1001"]
        .as_array_mut()
        .ok_or("rows")?
        .insert(0, json!([102, 2000000000, "new"]));
    let delta = profile_once(c, fixture, 1, 0).await?;
    assert_eq!((delta.messages_created, delta.messages_received), (1, 1));
    assert_eq!(totals(c).await?, (102, 1, 7));
    assert_eq!(
        sql(
            "telegram",
            "SELECT latest_message_id,history_completed,history_cursor IS NULL FROM telegram_channel"
        )?,
        "102|t|t"
    );
    Ok(())
}
