pub mod stats;
use originals_adapters::Store;
use originals_application::{Failure, read::*};
use originals_domain::OriginalId;
use sha2::{Digest, Sha256};
type TestResult = Result<(), Box<dyn std::error::Error>>;

pub async fn provenance(store: &Store, id: &str, expected: &[u8]) -> TestResult {
    let id = OriginalId(id.parse()?);
    let meta = store.get(id, Mode::Metadata).await?;
    assert_eq!(meta.id, id);
    assert_eq!(meta.key.external_id.as_deref(), Some("42"));
    assert_eq!(meta.key.source, "1001");
    assert!(meta.content.is_none());
    assert_eq!(meta.hash.as_slice(), Sha256::digest(expected).as_slice());
    let original = store.get(id, Mode::Content).await?;
    let bytes = original.content.ok_or("body")?;
    assert_eq!(bytes, expected);
    let json: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(json["format_version"], 1);
    let text = json
        .pointer("/message/text")
        .and_then(|s| s.as_str())
        .ok_or("text")?;
    for (start, end, quote) in [(9, 13, "Rust"), (19, 22, "SQL")] {
        assert_eq!(
            text.chars()
                .skip(start)
                .take(end - start)
                .collect::<String>(),
            quote
        );
    }
    assert!(matches!(
        store
            .get(
                OriginalId("00000000-0000-0000-0000-000000000000".parse()?),
                Mode::Content
            )
            .await,
        Err(Failure::Missing)
    ));
    Ok(())
}

pub async fn pages(store: &Store, ids: [&str; 4], latest: &[u8], old: &[u8]) -> TestResult {
    let [a, b, x, y] = ids;
    let current = store.get(OriginalId(a.parse()?), Mode::Content).await?;
    assert_ne!(current.hash.as_slice(), Sha256::digest(old).as_slice());
    assert_eq!(current.hash.as_slice(), Sha256::digest(latest).as_slice());
    assert_eq!(current.content.as_deref(), Some(latest));
    assert_eq!(current.update_count, 1);
    assert_eq!(current.size, latest.len() as u64);
    assert_eq!(current.key.url.as_deref(), Some("https://example.org/42"));
    let published = current.published_at.ok_or("publication")?;
    assert_eq!(published.timestamp(), 123);
    let mut known = [a, b];
    let mut unknown = [x, y];
    known.sort();
    unknown.sort();
    let ordered = [known[0], known[1], unknown[0], unknown[1]];

    // Страницы на границе равных дат, переход к NULL и граница внутри NULL.
    for limit in [1, 2, 3, 4, 5] {
        let mut request = Selection::new(Filter::default(), Mode::Metadata, limit)?;
        let mut seen = Vec::new();
        loop {
            let page = list(store, request).await?;
            assert_eq!(page.items.len(), usize::from(limit).min(4 - seen.len()));
            for row in page.items {
                assert!(row.content.is_none());
                seen.push(row.id.0.to_string());
            }
            assert_eq!(page.next.is_some(), seen.len() < 4);
            let Some(next) = page.next else { break };
            request = next;
        }
        assert_eq!(seen, ordered);
        assert_eq!(store.count(&Filter::default()).await?, 4);
    }

    let mut f = Filter {
        platforms: vec!["telegram".into()],
        sources: vec!["1001".into(), "absent".into()],
        kinds: vec!["message".into()],
        content_types: vec!["application/json".into()],
        published_at: Bounds {
            from: Some(published),
            until: Some(published + std::time::Duration::from_secs(1)),
        },
        ..Default::default()
    };
    assert_eq!(store.count(&f).await?, 2);
    let page = list(store, Selection::new(f.clone(), Mode::Content, 1)?).await?;
    assert_eq!(page.items[0].id.0.to_string(), known[0]);
    assert!(page.items[0].content.is_some());
    let last = list(store, page.next.ok_or("next")?).await?;
    assert_eq!(last.items[0].id.0.to_string(), known[1]);
    assert!(last.next.is_none());
    f.update_count.from = Some(1);
    assert_eq!(store.count(&f).await?, 1);
    f.update_count = Bounds {
        from: None,
        until: Some(1),
    };
    let page = list(store, Selection::new(f.clone(), Mode::Content, 2)?).await?;
    assert_eq!(page.items[0].id.0.to_string(), b);
    assert_eq!(page.items[0].content.as_deref(), Some(old));
    f.update_count = Bounds::default();
    f.published_at = Bounds {
        from: None,
        until: Some(published),
    };
    assert_eq!(store.count(&f).await?, 0);
    assert!(
        list(store, Selection::new(f.clone(), Mode::Content, 2)?)
            .await?
            .items
            .is_empty()
    );
    f.published_at = Bounds::default();
    f.sources.push("1002".into());
    assert_eq!(store.count(&f).await?, 3);
    f.published_at.from = Some(published);
    assert_eq!(store.count(&f).await?, 2);
    f.published_at = Bounds::default();
    f.source_updated_at.from = Some(published);
    assert_eq!(store.count(&f).await?, 1);
    f.source_updated_at = Bounds::default();
    f.created_at.until = Some(current.created_at);
    assert_eq!(store.count(&f).await?, 0);
    f.created_at = Bounds::default();
    f.updated_at.until = Some(current.updated_at);
    assert_eq!(store.count(&f).await?, 1);
    f.updated_at = Bounds::default();
    f.kinds = vec!["vacancy".into()];
    assert_eq!(store.count(&f).await?, 0);
    f.kinds.clear();
    f.content_types = vec!["text/html".into()];
    assert_eq!(store.count(&f).await?, 0);
    f.content_types.clear();
    f.sources = vec!["1002".into()];
    let isolated = list(store, Selection::new(f, Mode::Metadata, 10)?).await?;
    assert_eq!(isolated.items.len(), 1);
    assert_eq!(isolated.items[0].id.0.to_string(), x);
    Ok(())
}
