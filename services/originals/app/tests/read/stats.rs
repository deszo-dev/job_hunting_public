use originals_adapters::Store;
use originals_application::{
    Failure,
    read::{Bounds, Filter, Reader},
    stats::*,
};
use originals_domain::Timestamp;
use tokio_postgres::Client;

pub async fn grouped(db: &Client, url: &str) -> Result<(), Box<dyn std::error::Error>> {
    // Ось и календарные границы должны оставаться UTC при другом часовом поясе сессии.
    let store = Store::connect(&format!("{url}?options=-cTimeZone%3DAsia%2FTokyo")).await?;
    let all = Filter::default();
    let by_source = GroupBy {
        source: true,
        ..Default::default()
    };
    let groups = store.stats(&all, by_source).await?;
    assert_eq!(groups.len(), 3);
    assert_eq!(
        groups.iter().map(|g| g.count).sum::<u64>(),
        store.count(&all).await?
    );
    let first = &groups[0];
    assert_eq!(first.platform.as_deref(), Some("telegram"));
    assert_eq!(first.source.as_deref(), Some("1001"));
    assert_eq!(first.count, 2);
    assert_eq!(first.total_updates, 2 * u128::from(i64::MAX as u64));
    assert_eq!(groups[1].source.as_deref(), Some("1002"));
    assert_eq!(groups[2].platform.as_deref(), Some("web"));
    assert_eq!(groups[2].source.as_deref(), Some("1001"));
    assert_eq!(groups[2].first_published_at, None);
    assert_eq!(groups[2].last_published_at, None);

    let total = store.stats(&all, GroupBy::default()).await?;
    assert_eq!(total.len(), 1);
    assert_eq!(total[0].total_updates, 1_u128 << 64);
    let actual = db
        .query_one(
            "SELECT count(*),sum(octet_length(content)),
        min(octet_length(content)),max(octet_length(content)) FROM original_contents",
            &[],
        )
        .await?;
    assert_eq!(total[0].count, u64::try_from(actual.get::<_, i64>(0))?);
    assert_eq!(
        total[0].total_size,
        u128::try_from(actual.get::<_, i64>(1))?
    );
    assert_eq!(total[0].min_size, u64::try_from(actual.get::<_, i32>(2))?);
    assert_eq!(total[0].max_size, u64::try_from(actual.get::<_, i32>(3))?);
    assert_eq!(total[0].avg_size(), (127, 2));

    db.batch_execute(
        "UPDATE originals SET
        published_at = CASE external_id WHEN '42' THEN '2026-12-31 23:59:59.999999+00'::timestamptz
            ELSE '2027-01-01 00:00:00+00'::timestamptz END,
        type = CASE external_id WHEN '42' THEN 'message' ELSE 'vacancy' END
        WHERE platform='telegram' AND source='1001';
        UPDATE originals SET content_type='text/html' WHERE platform='web'",
    )
    .await?;
    let telegram = Filter {
        platforms: vec!["telegram".into()],
        sources: vec!["1001".into()],
        ..Default::default()
    };
    let grouped = store.stats(&telegram, by_source).await?;
    let g = &grouped[0];
    assert_eq!(
        g.first_published_at,
        Some("2026-12-31T23:59:59.999999Z".parse()?)
    );
    assert_eq!(g.last_published_at, Some("2027-01-01T00:00:00Z".parse()?));
    assert_eq!(
        g.last_created_at,
        "2026-12-21T00:00:00Z".parse::<Timestamp>()?
    );
    assert_eq!(
        g.last_updated_at,
        "2026-12-23T00:00:00Z".parse::<Timestamp>()?
    );

    for (axis, period, expected) in [
        (
            Axis::Published,
            Period::Day,
            vec!["2026-12-31", "2027-01-01"],
        ),
        (Axis::Published, Period::Week, vec!["2026-12-28"]),
        (
            Axis::Published,
            Period::Month,
            vec!["2026-12-01", "2027-01-01"],
        ),
        (
            Axis::Published,
            Period::Year,
            vec!["2026-01-01", "2027-01-01"],
        ),
        (Axis::Created, Period::Day, vec!["2026-12-21"]),
        (Axis::Updated, Period::Day, vec!["2026-12-21", "2026-12-23"]),
        (Axis::SourceUpdated, Period::Day, vec!["1970-01-01", "NULL"]),
    ] {
        let time = Some((axis, period));
        let rows = store
            .stats(
                &telegram,
                GroupBy {
                    time,
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(rows.iter().map(|g| g.count).sum::<u64>(), 2);
        assert_eq!(rows.len(), expected.len());
        for (row, day) in rows.iter().zip(expected) {
            assert_eq!(row.time, time);
            assert_eq!(
                row.period_start,
                if day == "NULL" {
                    None
                } else {
                    Some(format!("{day}T00:00:00Z").parse()?)
                }
            );
        }
    }
    let dimensions = GroupBy {
        platform: true,
        kind: true,
        content_type: true,
        ..Default::default()
    };
    let rows = store.stats(&all, dimensions).await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].count, 2);
    assert_eq!(rows[1].kind.as_deref(), Some("vacancy"));
    assert_eq!(rows[2].content_type.as_deref(), Some("text/html"));
    let platforms = store
        .stats(
            &all,
            GroupBy {
                platform: true,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(platforms.len(), 2);
    assert_eq!(platforms[0].platform.as_deref(), Some("telegram"));
    assert_eq!(platforms[0].count, 3);
    assert_eq!(platforms[0].total_size, 191);
    assert_eq!(platforms[0].avg_size(), (191, 3));
    assert!(platforms.iter().all(|row| row.source.is_none()));
    assert_eq!(platforms[1].avg_size(), (63, 1));
    let combined = store
        .stats(
            &all,
            GroupBy {
                source: true,
                time: Some((Axis::Published, Period::Year)),
                ..dimensions
            },
        )
        .await?;
    assert_eq!(combined.len(), 4);
    assert_eq!(
        combined.iter().filter(|g| g.period_start.is_none()).count(),
        2
    );
    assert!(combined.iter().all(|g| g.count == 1));
    let mut f = Filter {
        published_at: Bounds {
            from: g.first_published_at,
            until: g.last_published_at,
        },
        ..telegram
    };
    assert_eq!(store.stats(&f, dimensions).await?[0].count, 1);
    f.kinds = vec!["vacancy".into()];
    assert!(store.stats(&f, dimensions).await?.is_empty());
    assert!(store.stats(&f, GroupBy::default()).await?.is_empty());
    f.update_count.from = Some(-1);
    assert!(matches!(
        store.stats(&f, dimensions).await,
        Err(Failure::Invalid)
    ));
    Ok(())
}
