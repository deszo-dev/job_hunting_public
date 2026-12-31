mod attachments;
mod outage;
use super::*;
use contracts::originals::v1::*;
use serde_json::{Value, json};

fn sql(db: &str, query: &str) -> Test<String> {
    let container = env::var("T5_PG")?;
    assert!(container.starts_with("telegram-t4-"));
    let out = Command::new("docker")
        .args(["exec", &container, "psql", "-X", "-U", db, "-Atc", query])
        .output()?;
    assert!(out.status.success());
    Ok(String::from_utf8(out.stdout)?.trim().to_owned())
}
async fn worker(fixture: Value) -> Test<Service> {
    worker_with_mode(fixture, env::var("TELEGRAM_NATS_URL")?, None).await
}
async fn worker_at(fixture: Value, nats: String) -> Test<Service> {
    worker_with_mode(fixture, nats, None).await
}
async fn worker_with_mode(
    fixture: Value,
    nats: String,
    attachments_mode: Option<&str>,
) -> Test<Service> {
    let mut cmd = binary("telegram");
    cmd.arg("serve-synthetic")
        .env("TELEGRAM_NATS_URL", nats)
        .env_remove("ORIGINALS_S3_ACCESS_KEY")
        .env_remove("ORIGINALS_S3_SECRET_KEY");
    let large = env::var_os("TEST_THROUGHPUT").is_some();
    if large {
        cmd.env("TELEGRAM_FIXTURE", "-")
            .stdin(Stdio::piped())
            .stderr(Stdio::piped());
    } else {
        cmd.env("TELEGRAM_FIXTURE", fixture.to_string());
    }
    if let Some(mode) = attachments_mode {
        cmd.env("TELEGRAM_ATTACHMENTS_MODE", mode);
    } else {
        cmd.env_remove("TELEGRAM_ATTACHMENTS_MODE");
    }
    if env::var("TEST_PROFILE").as_deref() == Ok("1") {
        cmd.stderr(Stdio::piped());
    }
    let mut svc = Service(cmd.spawn()?);
    if large {
        serde_json::to_writer(svc.0.stdin.take().ok_or("stdin")?, &fixture)?;
    }
    let address = env::var("TELEGRAM_READINESS_ADDR")?;
    for _ in 0..200 {
        assert!(svc.0.try_wait()?.is_none());
        if std::net::TcpStream::connect(&address).is_ok() {
            return Ok(svc);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err("worker readiness".into())
}
async fn run(c: &Client, fixture: Value, status: OperationStatus) -> Test<LoadSummary> {
    let _worker = worker(fixture).await?;
    let mut events = c.subscribe(EVENTS).await?;
    c.flush().await?;
    let id = create(c).await?;
    let s = wait_status(c, &id, status).await?;
    if status != Failed {
        assert_eq!(Some(s.processed), s.total)
    }
    let mut last = [0; 14];
    for revision in 1..=s.revision {
        let snap = StatusChanged::decode(next(&mut events).await?.payload)?;
        assert_eq!(snap.operation_id.as_ref(), Some(&id));
        assert_eq!(snap.revision, revision);
        let details = snap.details.as_ref().ok_or("details")?;
        assert_eq!(
            details.type_url,
            "type.googleapis.com/telegram.v1.LoadSummary"
        );
        let d = LoadSummary::decode(details.value.as_slice())?;
        let current = [
            snap.processed,
            d.channels_with_data,
            d.channels_empty,
            d.channels_partial,
            d.channels_failed,
            d.messages_received,
            d.messages_created,
            d.messages_updated,
            d.messages_unchanged,
            d.messages_failed,
            d.messages_outcome_unknown,
            d.attachments_saved,
            d.attachments_failed,
            d.attachments_bytes,
        ];
        assert!(last.iter().zip(&current).all(|(prev, now)| prev <= now));
        if revision == s.revision {
            // Operations сохраняет даты с точностью PostgreSQL и очищает
            // текст ошибки. Сам исполнитель должен вернуть неизменный снимок.
            assert_eq!(
                (s.status(), s.total, s.processed, &s.details),
                (snap.status(), snap.total, snap.processed, &snap.details)
            );
            assert_eq!(prevent(c, &id).await?, Decision::Finished(Box::new(snap)));
            return Ok(d);
        }
        assert_eq!(snap.status(), Running);
        last = current;
    }
    Err("missing status".into())
}
async fn storage(c: &Client) -> Test<Service> {
    start_storage(c, binary("originals")).await
}

async fn start_storage(c: &Client, mut command: Command) -> Test<Service> {
    let svc = Service(command.stdout(Stdio::null()).spawn()?);
    for _ in 0..100 {
        if let Ok(GetSummaryResponse { error: None, .. }) = messaging::request(
            c,
            "rpc.originals.v1.get_summary",
            &GetSummaryRequest {},
            None,
        )
        .await
        {
            return Ok(svc);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err("originals readiness".into())
}

#[tokio::test]
#[ignore = "Только изолированный стенд run_t4.py с TEST_T5=1"]
async fn history() -> Test {
    let bus = messaging::connect(&env::var("NATS_URL")?).await?;
    let c = &bus.client();
    let name = env::var("T4_SERVER")?;
    assert!(name.starts_with("telegram-t4-") && c.server_info().server_name == name);
    let _sources = service("sources", "").await?;
    let _operations = service("operations", "").await?;
    let originals = storage(c).await?;
    import(
        r#"{"schema_version":1,"version":"first","entries":[{"platform":"telegram","address":"@one","source":"1001"},{"platform":"telegram","address":"@alias","source":null},{"platform":"telegram","address":"@two","source":"1002"},{"platform":"telegram","address":"@empty","source":null},{"platform":"telegram","address":"@old","source":null}]}"#,
    )?;
    let mut tap = c.subscribe("rpc.originals.v1.put").await?;
    c.flush().await?;
    // Даты UTC в секундах, срез 2000000000. Граница входит в свежую часть.
    let mut data = json!({"names":{"one":1001,"alias":1001,"two":1002,"empty":1003,"old":1004},
        "channels":{"1001":[[45,2000000000,""],[44,1999999999,null],[43,1999999998,"новость"],[42,1999395200,"  Текст\n"],[40,1999395199,"old"],[1,1700000000,"first"]],
        "1002":[[42,1999999998,"two"]],"1003":[],"1004":[[1,1700000000,"old"]]}});
    let s = run(c, data.clone(), Completed).await?;
    assert_eq!(
        (
            s.messages_received,
            s.messages_created,
            s.channels_with_data,
            s.channels_empty
        ),
        (7, 7, 3, 1)
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT count(*) FROM telegram_page WHERE phase='fresh' AND outcomes @> '[[44,\"service\"]]'"
        )?,
        "1"
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT jsonb_array_length(report->0->'addresses'),processed FROM telegram_load WHERE registry_version='first'"
        )?,
        "2|4"
    );
    let mut order = vec![];
    let mut k = None;
    for _ in 0..7 {
        let req = PutRequest::decode(next(&mut tap).await?.payload)?;
        let key = req.key.clone().ok_or("key")?;
        let pair = (
            key.source.parse::<i64>()?,
            key.external_id.ok_or("external")?.parse::<i32>()?,
        );
        order.push(pair);
        if pair == (1001, 42) {
            k = Some(req)
        }
    }
    assert_eq!(
        order,
        [
            (1001, 45),
            (1001, 43),
            (1001, 42),
            (1002, 42),
            (1001, 40),
            (1001, 1),
            (1004, 1)
        ]
    );
    let mut k = k.ok_or("K")?;
    assert_eq!(k.published_at.ok_or("date")?.seconds, 1999395200);
    let mut body: Value = serde_json::from_slice(&k.content)?;
    assert_eq!(body["format_version"], 1);
    assert_eq!(body["message"]["text"], "  Текст\n");
    assert_eq!(
        sql(
            "telegram",
            "SELECT count(*) FROM telegram_channel WHERE history_completed AND last_sync_at IS NOT NULL"
        )?,
        "4"
    );
    assert_eq!(run(c, data.clone(), Completed).await?.messages_received, 0);
    let a: PutResponse = messaging::request(c, "rpc.originals.v1.put", &k, None).await?;
    assert_eq!(a.outcome(), PutOutcome::Unchanged);
    assert_eq!(
        sql(
            "originals",
            "SELECT string_agg(external_id, ',' ORDER BY external_id::int), sum(update_count)
            FROM originals WHERE source='1001'"
        )?,
        "1,40,42,43,45|0"
    );
    data["channels"]["1001"][3][2] = json!("edited");
    assert_eq!(run(c, data.clone(), Completed).await?.messages_received, 0);
    body["message"]["text"] = json!("edited");
    k.content = serde_json::to_vec(&body)?;
    let b: PutResponse = messaging::request(c, "rpc.originals.v1.put", &k, None).await?;
    assert_eq!(
        (b.original_id, b.outcome),
        (a.original_id, PutOutcome::Updated as i32)
    );
    data["channels"]["1001"]
        .as_array_mut()
        .ok_or("rows")?
        .insert(0, json!([50, 2000000000, "new"]));
    assert_eq!(run(c, data.clone(), Completed).await?.messages_created, 1);
    let summary: GetSummaryResponse = messaging::request(
        c,
        "rpc.originals.v1.get_summary",
        &GetSummaryRequest {},
        None,
    )
    .await?;
    assert_eq!(
        (summary.originals, summary.updates, summary.sources),
        (8, 1, 3)
    );
    assert_eq!(
        sql(
            "originals",
            "SELECT string_agg(external_id, ',' ORDER BY external_id::int),
            sum(update_count) FILTER (WHERE external_id='42') FROM originals WHERE source='1001'"
        )?,
        "1,40,42,43,45,50|1"
    );
    let old_position = "SELECT latest_message_id,history_completed,last_sync_at FROM telegram_channel WHERE source_id=1004";
    let before = sql("telegram", old_position)?;
    assert!(before.starts_with("1|t|"));
    data["channels"]["1002"] = json!([[43, 2000000000, "available"], [42, 1999999998, "two"]]);
    data["names"]["one"] = json!(9001);
    data["names"]["two"] = Value::Null;
    data["denied"] = json!([1004]);
    let s = run(c, data, PartiallyCompleted).await?;
    assert_eq!(
        (s.channels_failed, s.channels_empty, s.messages_created),
        (2, 2, 1)
    );
    assert_eq!(sql("telegram", old_position)?, before);
    let preserved = sql(
        "originals",
        "SELECT source,external_id FROM originals
         WHERE source='1004' OR (source='1002' AND external_id='43') ORDER BY source",
    )?;
    assert_eq!(preserved.lines().collect::<Vec<_>>(), ["1002|43", "1004|1"]);
    assert_eq!(
        sql(
            "telegram",
            "SELECT count(*) FROM telegram_channel WHERE source_id=9001"
        )?,
        "0"
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT report::text LIKE '%ownership_changed%' AND report::text LIKE '%access_denied%' AND report::text LIKE '%renamed%' FROM telegram_load WHERE state='partial'"
        )?,
        "t"
    );
    drop(tap);
    placeholders(c).await?;
    recovery(c).await?;
    drop(originals);
    faults(c).await?;
    outage::exercise(c, _sources).await?;
    Ok(())
}

async fn placeholders(c: &Client) -> Test {
    import(
        r#"{"schema_version":1,"version":"placeholders","entries":[{"platform":"telegram","address":"channel:3001","source":"3001"},{"platform":"telegram","address":"channel:3002","source":"3002"}]}"#,
    )?;
    // Первая страница целиком без дат, дальше смешанная страница и история.
    let mut rows: Vec<_> = (7..=106).rev().map(|id| json!([id, null, null])).collect();
    rows.extend([
        json!([6, 2000000000, "a"]),
        json!([5, null, null]),
        json!([4, 1999999999, "b"]),
        json!([3, 1700000000, "c"]),
        json!([2, null, null]),
        json!([1, 1600000000, "d"]),
    ]);
    let data = json!({"channels":{"3001":rows, "3002":[[9,null,null]]}});
    let s = run(c, data, Completed).await?;
    assert_eq!(
        (
            s.channels_with_data,
            s.channels_empty,
            s.channels_failed,
            s.channels_partial
        ),
        (1, 0, 0, 0)
    );
    assert_eq!(
        (s.messages_received, s.messages_created, s.messages_failed),
        (4, 4, 0)
    );
    assert_eq!(
        sql(
            "originals",
            "SELECT string_agg(external_id,',' ORDER BY external_id) FROM originals WHERE source IN ('3001','3002')"
        )?,
        "1,3,4,6"
    );
    assert_eq!(sql("telegram", "SELECT latest_message_id,history_completed FROM telegram_channel WHERE source_id IN (3001,3002) ORDER BY source_id")?.lines().collect::<Vec<_>>(), ["106|t","9|t"]);
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->0->>'placeholders',report->1->>'placeholders',report->1->>'coverage',report->1->>'gaps' FROM telegram_load WHERE registry_version='placeholders'"
        )?,
        "102|1|unknown|[]"
    );
    assert_eq!(sql("telegram","SELECT phase,count(*) FROM telegram_page, jsonb_array_elements(outcomes) item WHERE source_id=3001 AND item->>1='placeholder' GROUP BY phase ORDER BY phase")?.lines().collect::<Vec<_>>(), ["fresh|101","history|1"]);

    // Повтор ID на той же странице не даёт продвинуть верхнюю границу.
    let invalid = json!({"channels":{"3002":[[11,null,null],[11,null,null]]}});
    let s = run(c, invalid, PartiallyCompleted).await?;
    assert_eq!(s.channels_failed, 1);
    assert_eq!(
        sql(
            "telegram",
            "SELECT latest_message_id FROM telegram_channel WHERE source_id=3002"
        )?,
        "9"
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->1->>'reason' FROM telegram_load WHERE registry_version='placeholders' AND state='partial'"
        )?,
        "invalid_page"
    );
    Ok(())
}

fn range(high: i32, fresh_from: i32) -> Value {
    let rows: Vec<_> = (1..=high)
        .rev()
        .map(|id| {
            json!([
                id,
                if id >= fresh_from {
                    2000000000
                } else {
                    1700000000
                },
                "post"
            ])
        })
        .collect();
    json!({"channels":{"2001":rows}})
}
async fn interrupt(c: &Client, mut data: Value, offset: i32, expected: &str) -> Test {
    data["pause_before"] = json!(offset);
    let svc = worker(data).await?;
    let id = create(c).await?;
    let query = "SELECT latest_message_id,history_cursor,history_completed FROM telegram_channel WHERE source_id=2001";
    for _ in 0..70 {
        if sql(
            "telegram",
            "SELECT report->0->>'received' FROM telegram_load WHERE state='running'",
        )? == "100"
        {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->0->>'received' FROM telegram_load WHERE state='running'"
        )?,
        "100"
    );
    assert_eq!(sql("telegram", query)?, expected);
    drop(svc);
    let _new = worker(range(0, 1)).await?;
    let s = wait_status(c, &id, Interrupted).await?;
    assert_eq!(s.processed, 0);
    assert_eq!(
        LoadSummary::decode(s.details.ok_or("details")?.value.as_slice())?.messages_created,
        100
    );
    Ok(())
}
async fn recovery(c: &Client) -> Test {
    import(
        r#"{"schema_version":1,"version":"recovery","entries":[{"platform":"telegram","address":"channel:2001","source":"2001"}]}"#,
    )?;
    // S11: только история. После первой страницы ещё 2 старых записи.
    interrupt(c, range(102, 103), 3, "102|3|f").await?;
    let mut puts = c.subscribe("rpc.originals.v1.put").await?;
    c.flush().await?;
    assert_eq!(
        run(c, range(104, 103), Completed).await?.messages_created,
        4
    );
    for want in ["104", "103", "2", "1"] {
        assert_eq!(
            PutRequest::decode(next(&mut puts).await?.payload)?
                .key
                .ok_or("key")?
                .external_id
                .as_deref(),
            Some(want)
        );
    }
    // S5: L=104, две страницы новых, все публикации старше семи суток.
    interrupt(c, range(304, 305), 205, "104||t").await?;
    let s = run(c, range(304, 305), Completed).await?;
    assert_eq!((s.messages_created, s.messages_unchanged), (100, 100));
    assert_eq!(
        sql(
            "originals",
            "SELECT count(*),count(DISTINCT external_id::int),min(external_id::int),max(external_id::int),sum(update_count) FROM originals WHERE source='2001'"
        )?,
        "304|304|1|304|0"
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT latest_message_id FROM telegram_channel WHERE source_id=2001"
        )?,
        "304"
    );
    Ok(())
}
async fn faults(c: &Client) -> Test {
    let page = json!({"channels":{"2001":[[306,2000000000,"a"],[305,2000000000,"b"]]}});
    let s = run(c, page.clone(), Failed).await?;
    assert_eq!((s.messages_created, s.messages_failed), (0, 0));
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->0->>'reason' FROM telegram_load WHERE state='failed'"
        )?,
        "storage_unavailable"
    );
    let mut puts = c.subscribe("rpc.originals.v1.put").await?;
    let mut checks = c.subscribe("rpc.originals.v1.check").await?;
    c.flush().await?;
    let answer = async {
        let rejected = next(&mut puts).await?;
        messaging::reply(
            c,
            rejected.reply.ok_or("reply")?,
            &PutResponse {
                error: Some(contracts::common::v1::Error {
                    code: ErrorCode::InvalidArgument.into(),
                    message: String::new(),
                }),
                ..Default::default()
            },
        )
        .await?;
        let lost = PutRequest::decode(next(&mut puts).await?.payload)?;
        // Пересылаем исходный Put реальному хранилищу. Ответ видит
        // только стенд, а исполнитель после таймаута делает настоящий Check.
        let server = storage(c).await?;
        let inserted: PutResponse =
            messaging::request(c, "rpc.originals.v1.put", &lost, None).await?;
        assert_eq!(inserted.outcome(), PutOutcome::Created);
        let _forwarded = next(&mut puts).await?;
        let check = next(&mut checks).await?;
        let request = CheckRequest::decode(check.payload)?;
        assert_eq!(request.key, lost.key);
        use sha2::{Digest, Sha256};
        assert_eq!(request.sha256, Sha256::digest(lost.content).to_vec());
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(server)
    };
    let (s, server) = tokio::try_join!(run(c, page, PartiallyCompleted), answer)?;
    drop(server);
    assert_eq!(
        sql(
            "originals",
            "SELECT count(*),sum(update_count) FROM originals WHERE source='2001' AND external_id='305'"
        )?,
        "1|0"
    );
    assert_eq!(
        (
            s.messages_received,
            s.messages_failed,
            s.messages_created,
            s.messages_outcome_unknown,
            s.channels_partial
        ),
        (2, 1, 0, 1, 1)
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT report->0->'gaps'->0->>'external_id',report->0->'gaps'->0->>'reason',report->0->>'coverage' FROM telegram_load WHERE state='partial' AND registry_version='recovery'"
        )?,
        "306|item_rejected|known_gaps"
    );
    let more = json!({"channels":{"2001":[[307,2000000000,"?"]]}});
    let mismatch = async {
        let _lost = next(&mut puts).await?;
        let check = next(&mut checks).await?;
        messaging::reply(
            c,
            check.reply.ok_or("reply")?,
            &CheckResponse {
                original_id: Uuid::new_v4().to_string(),
                hash_matches: false,
                error: None,
            },
        )
        .await?;
        Test::Ok(())
    };
    let (s, _) = tokio::try_join!(run(c, more, PartiallyCompleted), mismatch)?;
    assert_eq!(
        (
            s.messages_received,
            s.messages_failed,
            s.messages_outcome_unknown
        ),
        (1, 0, 0)
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT latest_message_id FROM telegram_channel WHERE source_id=2001"
        )?,
        "306"
    );
    // При следующем запуске диапазон с неподтверждённым ключом открыт,
    // но отказ 306 и подтверждённый Check для 305 не повторяются.
    drop(puts);
    drop(checks);
    let _originals = storage(c).await?;
    let retry = json!({"channels":{"2001":[[307,2000000000,"?"],[306,2000000000,"a"],[305,2000000000,"b"]]}});
    let s = run(c, retry.clone(), Completed).await?;
    assert_eq!((s.messages_received, s.messages_created), (1, 1));
    assert_eq!(run(c, retry, Completed).await?.messages_received, 0);
    assert_eq!(
        sql(
            "originals",
            "SELECT string_agg(external_id,',' ORDER BY external_id) FROM originals WHERE source='2001' AND external_id::int>304"
        )?,
        "305,307"
    );
    Ok(())
}

async fn paced_worker(fixture: Value) -> Test<Service> {
    let mut cmd = binary("telegram");
    cmd.arg("serve-synthetic")
        .env("TELEGRAM_RPC_INTERVAL_SECONDS", "2")
        .env("TELEGRAM_FIXTURE", fixture.to_string());
    let mut svc = Service(cmd.stdout(Stdio::null()).spawn()?);
    let addr = env::var("TELEGRAM_READINESS_ADDR")?;
    for _ in 0..200 {
        assert!(svc.0.try_wait()?.is_none());
        if std::net::TcpStream::connect(&addr).is_ok() {
            return Ok(svc);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err("paced worker readiness".into())
}

#[tokio::test]
#[ignore = "Only isolated run_t4.py TEST_RATE=1"]
async fn pacing_checkpoint() -> Test {
    let connection = messaging::connect(&env::var("NATS_URL")?).await?;
    let c = connection.client();
    let name = env::var("T4_SERVER")?;
    assert!(name.starts_with("telegram-t4-") && c.server_info().server_name == name);
    import(
        r#"{"schema_version":1,"version":"pace","entries":[
        {"platform":"telegram","address":"@one","source":null},
        {"platform":"telegram","address":"@two","source":null},
        {"platform":"telegram","address":"@three","source":null}]}"#,
    )?;
    let _sources = service("sources", "").await?;
    let _ops = service("operations", "").await?;
    let fixture = json!({"names":{"one":101,"two":102,"three":103}});
    let worker = paced_worker(fixture.clone()).await?;
    let first = create(&c).await?;
    // Снимок первого lookup и срока берём одним запросом. Несколько docker exec
    // подряд на загруженной машине могут занять весь двухсекундный интервал.
    let snapshot = timeout(Duration::from_secs(10), async {
        loop {
            let row = sql(
                "telegram",
                "SELECT checked_at, next_rpc_not_before, next_rpc_not_before > clock_timestamp()
                FROM telegram_resolution_lookup CROSS JOIN telegram_account
                WHERE target='username:one'",
            )?;
            if !row.is_empty() {
                break Test::Ok(row);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    drop(worker);
    let fields = snapshot.split('|').collect::<Vec<_>>();
    let [timestamp, deadline, "t"] = fields.as_slice() else {
        return Err("first slot already expired".into());
    };
    assert_eq!(
        sql(
            "telegram",
            "SELECT count(*) FROM telegram_resolution_lookup"
        )?,
        "1"
    );
    let resumed_worker = paced_worker(fixture).await?;
    wait_status(&c, &first, Interrupted).await?;
    assert_eq!(
        sql(
            "telegram",
            "SELECT next_rpc_not_before::text FROM telegram_account"
        )?,
        *deadline
    );
    let second = create(&c).await?;
    let done = wait_status(&c, &second, Completed).await?;
    assert_eq!(done.processed, 3);
    assert_eq!(
        sql(
            "telegram",
            "SELECT count(*) FROM telegram_resolution_lookup WHERE target LIKE 'username:%' AND needs_refresh"
        )?,
        "3"
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT checked_at::text FROM telegram_resolution_lookup WHERE target='username:one'"
        )?,
        *timestamp
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT (min(checked_at) >= (SELECT checked_at + interval '1.8 seconds' FROM telegram_resolution_lookup WHERE target='username:one'))::text FROM telegram_resolution_lookup WHERE target IN ('username:two','username:three')"
        )?,
        "true"
    );
    assert_eq!(
        sql(
            "telegram",
            "SELECT (max(checked_at)-min(checked_at) >= interval '1.8 seconds')::text FROM telegram_resolution_lookup WHERE target IN ('username:two','username:three')"
        )?,
        "true"
    );
    alias_and_contended_slot(&c).await?;
    drop(resumed_worker);
    duplicate_bindings(&c).await?;
    messaging::shutdown(connection).await?;
    Ok(())
}

// Свежий ID получен до прерывания. Его алиас должен сохранить исходное время.
// Первые два сетевых lookup после блокировки должны остаться разнесены.
async fn alias_and_contended_slot(c: &Client) -> Test {
    import(
        r#"{"schema_version":1,"version":"contended","entries":[
        {"platform":"telegram","address":"@alias","source":"101"},
        {"platform":"telegram","address":"@two","source":null},
        {"platform":"telegram","address":"@three","source":null}]}"#,
    )?;
    sql(
        "telegram",
        r#"INSERT INTO telegram_resolution_lookup
        VALUES ('contended', 'channel:101',
        '{"kind":"channel","id":101,"canonical_username":"one","active_usernames":["alias"]}',
        101,clock_timestamp()-interval '50 minutes',false)"#,
    )?;
    let container = env::var("T5_PG")?;
    assert!(container.starts_with("telegram-t4-"));
    let mut locker = Service(
        Command::new("docker")
            .args([
                "exec",
                "-i",
                &container,
                "psql",
                "-X",
                "-qAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "telegram",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()?,
    );
    let mut input = locker.0.stdin.take().ok_or("lock stdin")?;
    writeln!(
        input,
        "BEGIN; SET LOCAL application_name='slot_blocker'; SELECT 1 FROM telegram_account FOR UPDATE;"
    )?;
    wait_for_sql(
        "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name='slot_blocker'
        AND state='idle in transaction' AND query LIKE '%FOR UPDATE%')",
    )
    .await?;
    let id = create(c).await?;
    wait_for_sql("SELECT EXISTS (SELECT FROM pg_stat_activity blocker, pg_stat_activity waiter
        WHERE blocker.application_name='slot_blocker' AND blocker.pid=ANY(pg_blocking_pids(waiter.pid)))").await?;
    sleep(Duration::from_millis(2200)).await;
    writeln!(input, "COMMIT;")?;
    drop(input);
    assert!(locker.0.wait()?.success());
    wait_status(c, &id, Completed).await?;
    let checks = sql("telegram", "SELECT
        (SELECT checked_at FROM telegram_resolution_lookup WHERE registry_version='contended' AND target='username:alias') =
        (SELECT checked_at FROM telegram_resolution_lookup WHERE registry_version='contended' AND target='channel:101'),
        max(checked_at)-min(checked_at) >= interval '1.8 seconds'
        FROM telegram_resolution_lookup WHERE registry_version='contended' AND target IN ('username:two','username:three')")?;
    assert_eq!(
        checks, "t|t",
        "alias inherits observation time | spacing after row lock"
    );
    Ok(())
}

async fn wait_for_sql(query: &str) -> Test {
    timeout(Duration::from_secs(10), async {
        while sql("telegram", query)? != "t" {
            sleep(Duration::from_millis(50)).await;
        }
        Test::Ok(())
    })
    .await?
}

async fn duplicate_bindings(c: &Client) -> Test {
    import(
        r#"{"schema_version":1,"version":"duplicates","entries":[
        {"platform":"telegram","address":"OLD","source":null},
        {"platform":"telegram","address":"@old","source":"42"},
        {"platform":"telegram","address":"@clash","source":"10"},
        {"platform":"telegram","address":"CLASH","source":"11"},
        {"platform":"telegram","address":"clash","source":null}]}"#,
    )?;
    // Прежний checkpoint ошибочно принял владельца имени за ожидаемый ID.
    sql(
        "telegram",
        r#"INSERT INTO telegram_resolution_lookup
        VALUES ('duplicates','username:old','{"kind":"channel","id":99,"active_usernames":[]}',
            99,clock_timestamp(),true)"#,
    )?;
    let _worker = worker(json!({"names":{"old":99}})).await?;
    for _ in 0..2 {
        let id = create(c).await?;
        let done = wait_status(c, &id, PartiallyCompleted).await?;
        assert_eq!(done.processed, 5);
        assert_eq!(
            sql(
                "telegram",
                "SELECT bound_channel_id,result->>'id' FROM telegram_resolution_lookup
            WHERE registry_version='duplicates' AND target='username:old'"
            )?,
            "42|99"
        );
        assert_eq!(
            sql(
                "telegram",
                "SELECT count(*) FILTER (WHERE address->>'source_id'='42'
            AND address->>'resolution'='ownership_changed:expected=42,actual=99'),
            count(*) FILTER (WHERE address->>'resolution' LIKE 'conflicting_expected_ids:%'),
            count(*) FILTER (WHERE address->>'address'='clash' AND address->>'source_id' IS NULL)
            FROM (SELECT report FROM telegram_load WHERE registry_version='duplicates'
                ORDER BY accepted_at DESC LIMIT 1) latest,
            jsonb_array_elements(report) unit, jsonb_array_elements(unit->'addresses') address"
            )?,
            "2|3|1"
        );
    }
    Ok(())
}
