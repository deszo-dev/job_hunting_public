use crate::Failure;
use originals_domain::{Key, OriginalId, Timestamp};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Metadata,
    Content,
}

pub struct Record {
    pub id: OriginalId,
    pub key: Key,
    pub kind: String,
    pub content_type: String,
    pub published_at: Option<Timestamp>,
    pub source_updated_at: Option<Timestamp>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub hash: [u8; 32],
    pub size: u64,
    pub update_count: u64,
    pub content: Option<Vec<u8>>,
}

/// Полуинтервал [from, until). Отсутствующая граница не ограничивает выборку.
#[derive(Clone, Default)]
pub struct Bounds<T> {
    pub from: Option<T>,
    pub until: Option<T>,
}

#[derive(Clone, Default)]
pub struct Filter {
    pub platforms: Vec<String>,
    pub sources: Vec<String>,
    pub kinds: Vec<String>,
    pub content_types: Vec<String>,
    pub published_at: Bounds<Timestamp>,
    pub source_updated_at: Bounds<Timestamp>,
    pub created_at: Bounds<Timestamp>,
    pub updated_at: Bounds<Timestamp>,
    pub update_count: Bounds<i64>,
}

impl Filter {
    pub fn validate(&self) -> Result<(), Failure> {
        let names = [
            &self.platforms,
            &self.sources,
            &self.kinds,
            &self.content_types,
        ];
        if names
            .into_iter()
            .flatten()
            .any(|v| v.trim().is_empty() || v.contains('\0'))
        {
            return Err(Failure::Invalid);
        }
        let updates = &self.update_count;
        if updates.from.is_some_and(|n| n < 0)
            || updates.until.is_some_and(|n| n < 0)
            || updates.from.zip(updates.until).is_some_and(|(a, b)| a > b)
        {
            return Err(Failure::Invalid);
        }
        for range in [
            &self.published_at,
            &self.source_updated_at,
            &self.created_at,
            &self.updated_at,
        ] {
            // PostgreSQL хранит микросекунды. Не округляем границы молча.
            if range.from.zip(range.until).is_some_and(|(a, b)| a > b)
                || [range.from, range.until]
                    .into_iter()
                    .flatten()
                    .any(|d| !d.timestamp_subsec_nanos().is_multiple_of(1000))
            {
                return Err(Failure::Invalid);
            }
        }
        Ok(())
    }
}

/// Продолжение сохраняет фильтры, режим и последнюю пару, включая NULL.
pub struct Selection {
    filter: Filter,
    mode: Mode,
    limit: u16,
    after: Option<(Option<Timestamp>, OriginalId)>,
}

impl Selection {
    pub fn new(filter: Filter, mode: Mode, limit: u16) -> Result<Self, Failure> {
        if !(1..=100).contains(&limit) {
            return Err(Failure::Invalid);
        }
        filter.validate()?;
        Ok(Self {
            filter,
            mode,
            limit,
            after: None,
        })
    }
    pub fn filter(&self) -> &Filter {
        &self.filter
    }
    pub fn mode(&self) -> Mode {
        self.mode
    }
    pub fn after(&self) -> Option<(Option<Timestamp>, OriginalId)> {
        self.after
    }
    pub fn fetch_size(&self) -> i64 {
        i64::from(self.limit) + 1
    }
}

pub trait Reader: Sync {
    fn get(
        &self,
        id: OriginalId,
        mode: Mode,
    ) -> impl Future<Output = Result<Record, Failure>> + Send;
    fn count(&self, filter: &Filter) -> impl Future<Output = Result<u64, Failure>> + Send;
    fn fetch(
        &self,
        selection: &Selection,
    ) -> impl Future<Output = Result<Vec<Record>, Failure>> + Send;
}

pub struct Page {
    pub items: Vec<Record>,
    pub next: Option<Selection>,
}

pub async fn list(store: &impl Reader, selection: Selection) -> Result<Page, Failure> {
    let mut items = store.fetch(&selection).await?;
    let limit = usize::from(selection.limit);
    let next = if items.len() > limit {
        items.truncate(limit);
        let last = items.last().ok_or(Failure::Unavailable)?;
        Some(Selection {
            after: Some((last.published_at, last.id)),
            ..selection
        })
    } else {
        None
    };
    Ok(Page { items, next })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn invalid_limits_and_filters() {
        for limit in [0, 101] {
            assert!(matches!(
                Selection::new(Filter::default(), Mode::Metadata, limit),
                Err(Failure::Invalid)
            ));
        }
        assert!(Selection::new(Filter::default(), Mode::Metadata, 100).is_ok());
        for filter in [
            Filter {
                sources: vec!["a\0b".into()],
                ..Default::default()
            },
            Filter {
                kinds: vec![" ".into()],
                ..Default::default()
            },
            Filter {
                update_count: Bounds {
                    from: Some(-1),
                    until: None,
                },
                ..Default::default()
            },
            Filter {
                update_count: Bounds {
                    from: Some(3),
                    until: Some(2),
                },
                ..Default::default()
            },
            Filter {
                created_at: Bounds {
                    from: Timestamp::from_timestamp(0, 1),
                    until: None,
                },
                ..Default::default()
            },
        ] {
            assert!(matches!(filter.validate(), Err(Failure::Invalid)));
        }
    }

    struct Fixture;
    impl Reader for Fixture {
        async fn get(&self, _: OriginalId, _: Mode) -> Result<Record, Failure> {
            Err(Failure::Missing)
        }
        async fn count(&self, _: &Filter) -> Result<u64, Failure> {
            Ok(2)
        }
        async fn fetch(&self, selection: &Selection) -> Result<Vec<Record>, Failure> {
            let mut items = Vec::new();
            for n in 1..=2 {
                let id = OriginalId(uuid::Uuid::from_u128(n));
                if selection.after().is_some_and(|(_, last)| last.0 >= id.0) {
                    continue;
                }
                items.push(Record {
                    id,
                    key: Key::new("telegram", "1001", Some(&n.to_string()), None)
                        .ok_or(Failure::Invalid)?,
                    kind: "message".into(),
                    content_type: "application/json".into(),
                    published_at: None,
                    source_updated_at: None,
                    created_at: Timestamp::UNIX_EPOCH,
                    updated_at: Timestamp::UNIX_EPOCH,
                    hash: [0; 32],
                    size: 0,
                    update_count: 0,
                    content: None,
                });
            }
            Ok(items)
        }
    }
    #[tokio::test]
    async fn extra_row_starts_next_page() -> Result<(), Failure> {
        let first = list(
            &Fixture,
            Selection::new(Filter::default(), Mode::Metadata, 1)?,
        )
        .await?;
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.items[0].id.0.as_u128(), 1);
        let last = list(&Fixture, first.next.ok_or(Failure::Missing)?).await?;
        assert_eq!(last.items.len(), 1);
        assert_eq!(last.items[0].id.0.as_u128(), 2);
        assert!(last.next.is_none());
        Ok(())
    }
}
