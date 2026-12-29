use diesel::{Connection, PgConnection, RunQueryDsl};
use diesel_migrations::{MigrationHarness, embed_migrations};
use sources_adapters::outbound::postgres::Store;
use sources_application::{Error, Registry};
use sources_domain::*;

fn row(platform: &str, address: &str, source: Option<&str>) -> Entry {
    Entry {
        platform: Platform(platform.into()),
        address: address.into(),
        source: source.map(|s| SourceId(s.into())),
    }
}

fn fixtures() -> (Version, Version, Vec<Entry>, Vec<Entry>) {
    let a = Version("A".into());
    let b = Version("B".into());
    let first = vec![
        row("demo", "@Alpha", Some("1")),
        row("demo", "alias", Some("1")),
        row("demo", "?", None),
    ];
    let second = vec![row("other", "@Alpha", Some("1"))];
    (a, b, first, second)
}

#[tokio::test]
#[ignore = "Нужна пустая SOURCES_TEST_URL"]
async fn registry() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let url = std::env::var("SOURCES_TEST_URL")?;
    let mut db = PgConnection::establish(&url)?;
    const MIGRATIONS: diesel_migrations::EmbeddedMigrations = embed_migrations!("migrations");
    assert_eq!(db.run_pending_migrations(MIGRATIONS)?.len(), 1);
    db.revert_last_migration(MIGRATIONS)?;
    assert!(!db.run_pending_migrations(MIGRATIONS)?.is_empty());

    let store = Store::new(&url)?;
    store.check_ready().await?;
    let api = Registry::new(store);
    let (a, b, first, second) = fixtures();
    assert_eq!(api.latest().await, Err(Error::NotFound));
    assert_eq!(
        api.latest_for_platform(&Platform("demo".into())).await,
        Err(Error::NotFound)
    );
    api.publish(&a, &first).await?;
    api.publish(&a, &first).await?;
    assert_eq!(api.publish(&a, &second).await, Err(Error::Conflict));
    diesel::sql_query("ALTER TABLE registry_entries ADD CHECK (address <> 'fail')")
        .execute(&mut db)?;
    let mut broken = vec![second[0].clone(); 1000];
    broken.push(row("other", "fail", None));
    assert_eq!(api.publish(&b, &broken).await, Err(Error::Storage));
    assert_eq!(api.read(&b).await, Err(Error::NotFound));
    assert_eq!(api.latest().await?, a);
    api.publish(&b, &second).await?;
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        total: i64,
    }
    for sql in [
        "SELECT count(*) AS total FROM sources",
        "SELECT count(*) AS total FROM platforms",
        "SELECT count(*) AS total FROM registry_versions",
    ] {
        assert_eq!(
            diesel::sql_query(sql).get_result::<Count>(&mut db)?.total,
            2
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "После registry и перезапуска PostgreSQL"]
async fn persisted() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let url = std::env::var("SOURCES_TEST_URL")?;
    let mut db = PgConnection::establish(&url)?;

    let (a, b, first, second) = fixtures();

    let store = Store::new(&url)?;
    store.check_ready().await?;
    let api = Registry::new(store);
    assert_eq!(api.read(&a).await?, first);
    api.publish(&a, &first).await?;
    assert_eq!(api.latest().await?, b);
    assert_eq!(api.latest_for_platform(&Platform("demo".into())).await?, a);
    assert_eq!(api.latest_for_platform(&Platform("other".into())).await?, b);
    assert_eq!(
        api.latest_for_platform(&Platform("absent".into())).await,
        Err(Error::NotFound)
    );
    assert_eq!(
        api.read_for_platform(&a, &Platform("demo".into())).await?,
        first
    );
    assert_eq!(
        api.read_for_platform(&b, &Platform("demo".into())).await,
        Err(Error::NotFound)
    );
    assert_eq!(
        api.read_for_platform(&b, &Platform("other".into())).await?,
        second
    );
    assert_eq!(api.read(&a).await?, first);
    assert_eq!(api.read(&b).await?, second);
    for sql in [
        "DELETE FROM registry_versions",
        "UPDATE registry_versions SET size=5",
        "DELETE FROM registry_entries",
        "UPDATE registry_entries SET address='changed'",
        "INSERT INTO registry_entries SELECT version,size,99,platform,address,source_id FROM registry_entries LIMIT 1",
    ] {
        assert!(diesel::sql_query(sql).execute(&mut db).is_err());
    }
    assert_eq!(api.publish(&a, &[]).await, Err(Error::Invalid));
    Ok(())
}
