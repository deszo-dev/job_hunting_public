use chrono::Duration;
use diesel::{Connection, PgConnection};
use diesel_migrations::{MigrationHarness, embed_migrations};
use operations_adapters::outbound::postgres::Store;
use operations_application::*;
use operations_domain::*;
use uuid::Uuid;

fn launch(n: u128, key: &str) -> Launch {
    Launch {
        id: OperationId(Uuid::from_u128(n)),
        request: RequestId(key.into()),
        registry: RegistryVersion("v1".into()),
        message_id: Uuid::from_u128(0x1472e7f0_fae0_438f_a660_000000000000 + n),
        created_at: Timestamp::UNIX_EPOCH + Duration::seconds(n as i64),
    }
}

fn snapshot(status: Status, revision: u64) -> Snapshot {
    let at = Timestamp::UNIX_EPOCH + Duration::seconds(15);
    Snapshot {
        status,
        revision,
        processed: u64::MAX,
        total: None,
        observed_at: at,
        started_at: Some(at),
        finished_at: status.is_final().then_some(at),
        details: Some(Details {
            type_url: "unknown".into(),
            value: vec![0, 255],
        }),
        error: None,
    }
}

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[tokio::test]
#[ignore = "Требуется отдельная пустая БД OPERATIONS_TEST_URL"]
async fn storage() -> TestResult {
    let url = std::env::var("OPERATIONS_TEST_URL")?;
    let store = Store::new(&url)?;
    assert_eq!(store.check_ready().await, Err(StorageError::Unavailable));
    let mut db = PgConnection::establish(&url)?;
    const MIGRATIONS: diesel_migrations::EmbeddedMigrations = embed_migrations!("migrations");
    assert!(!db.run_pending_migrations(MIGRATIONS)?.is_empty());
    assert_eq!(store.check_ready().await, Ok(()));
    db.revert_last_migration(MIGRATIONS)?;
    assert_eq!(store.check_ready().await, Err(StorageError::Unavailable));
    db.run_pending_migrations(MIGRATIONS)?;
    assert_eq!(store.check_ready().await, Ok(()));
    assert_eq!(store.active().await?, None);
    for message_id in [
        Uuid::nil(),
        Uuid::from_u128(0x1472e7f0_fae0_738f_a660_000000000001),
        Uuid::from_u128(0x1472e7f0_fae0_438f_0660_000000000001),
    ] {
        let mut invalid = launch(1, "invalid");
        invalid.message_id = message_id;
        assert_eq!(store.create(invalid).await, Err(StorageError::InvalidData));
    }
    let key = "я".repeat(1024);
    for invalid_key in [String::new(), format!("{key}x"), "a".repeat(4096)] {
        let invalid = launch(1, &invalid_key);
        assert_eq!(
            store.by_request(&invalid.request).await,
            Err(StorageError::InvalidData)
        );
        assert_eq!(store.create(invalid).await, Err(StorageError::InvalidData));
    }
    assert_eq!(store.active().await?, None);
    let (a, b) = tokio::join!(store.create(launch(1, &key)), store.create(launch(2, &key)));
    let (a, b) = (a?, b?);
    assert!(matches!(
        (a, b),
        (Creation::Created(_), Creation::Replay(_)) | (Creation::Replay(_), Creation::Created(_))
    ));
    let first = store.active().await?.ok_or("missing")?;
    let id = first.launch.id;
    assert_eq!(
        store.by_request(&first.launch.request).await?,
        Some(first.clone())
    );
    assert_eq!(a.id(), id);
    assert_eq!(b.id(), id);
    assert_eq!(
        first.expires_at,
        first.launch.created_at + Duration::hours(24)
    );
    assert_eq!(store.create(launch(3, "b")).await?, Creation::Conflict(id));
    let at = first.launch.created_at + Duration::seconds(1);
    store.mark_published(id, at).await?;
    store.mark_published(id, at + Duration::seconds(2)).await?;
    let (a, b) = tokio::join!(
        store.apply(id, snapshot(Status::Running, 5)),
        store.apply(id, snapshot(Status::Running, 7))
    );
    a?;
    b?;
    assert!(!store.apply(id, snapshot(Status::Failed, 7)).await?);
    assert!(!store.apply(id, snapshot(Status::Failed, 6)).await?);
    let current = store.get(id).await?.ok_or("missing")?;
    assert_eq!(current.snapshot, snapshot(Status::Running, 7));
    assert_eq!(current.command_published_at, Some(at));
    assert!(store.apply(id, snapshot(Status::Completed, 10)).await?);
    assert!(!store.apply(id, snapshot(Status::Failed, 11)).await?);
    assert!(!store.interrupt(id, Prevented(id), at).await?);
    let (a, b) = tokio::join!(store.create(launch(3, "b")), store.create(launch(4, "c")));
    let (a, b) = (a?, b?);
    assert!(matches!(
        (a, b),
        (Creation::Created(_), Creation::Conflict(_))
            | (Creation::Conflict(_), Creation::Created(_))
    ));
    let second = a.id();
    assert_eq!(second, b.id());
    assert_eq!(store.create(launch(5, &key)).await?, Creation::Replay(id));
    assert!(store.interrupt(second, Prevented(id), at).await.is_err());
    assert_eq!(
        store.apply(second, snapshot(Status::Pending, 1)).await,
        Err(StorageError::InvalidData)
    );
    let mut interrupted_no_finish = snapshot(Status::Interrupted, 1);
    interrupted_no_finish.finished_at = None;
    assert_eq!(
        store.apply(second, interrupted_no_finish).await,
        Err(StorageError::InvalidData)
    );
    assert!(
        store
            .interrupt(second, Prevented(second), at + Duration::minutes(1))
            .await?
    );
    assert!(
        !store
            .apply(second, snapshot(Status::Running, u64::MAX))
            .await?
    );
    assert_eq!(store.active().await?, None);

    // Третья операция: executor-confirmed INTERRUPTED после RUNNING, без отката и без повторного interrupt.
    let third = store.create(launch(6, "d")).await?.id();
    assert!(store.apply(third, snapshot(Status::Running, 1)).await?);
    assert!(!store.apply(third, snapshot(Status::Interrupted, 1)).await?);
    assert!(store.apply(third, snapshot(Status::Interrupted, 2)).await?);
    let interrupted_by_executor = store.get(third).await?.ok_or("missing third")?;
    assert_eq!(
        interrupted_by_executor.snapshot,
        snapshot(Status::Interrupted, 2)
    );
    for (rev, next) in [
        (3, Status::Running),
        (4, Status::Completed),
        (5, Status::PartiallyCompleted),
        (6, Status::Failed),
        (u64::MAX, Status::Interrupted),
    ] {
        assert!(!store.apply(third, snapshot(next, rev)).await?);
    }
    assert!(
        !store
            .interrupt(third, Prevented(third), at + Duration::minutes(2))
            .await?
    );
    assert_eq!(
        store.get(third).await?.ok_or("missing third")?.snapshot,
        snapshot(Status::Interrupted, 2)
    );
    assert_eq!(store.active().await?, None);

    let history = store.history(None, 2).await?;
    assert_eq!(history[0].snapshot, snapshot(Status::Interrupted, 2));
    assert_eq!(history[1].snapshot.status, Status::Interrupted);
    assert_eq!(
        store.history(Some(history[1].cursor()), 1).await?[0].snapshot,
        snapshot(Status::Completed, 10)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "Запуск после storage и перезапуска PostgreSQL"]
async fn persisted() -> TestResult {
    let store = Store::new(&std::env::var("OPERATIONS_TEST_URL")?)?;
    let rows = store.history(None, 10).await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].snapshot, snapshot(Status::Interrupted, 2));
    assert_eq!(rows[1].snapshot.status, Status::Interrupted);
    assert_eq!(rows[2].snapshot, snapshot(Status::Completed, 10));
    assert_eq!(
        store.create(launch(8, &"я".repeat(1024))).await?,
        Creation::Replay(rows[2].launch.id)
    );
    Ok(())
}
