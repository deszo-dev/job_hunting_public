use super::{Store, body, o};
use diesel::{
    pg::Pg,
    prelude::*,
    sql_types::{Bool, Nullable},
};
use diesel_async::RunQueryDsl;
use originals_application::{Failure, read::*};
use originals_domain::{Key, OriginalId, Timestamp};
use uuid::Uuid;

#[derive(Queryable)]
struct Metadata {
    id: Uuid,
    platform: String,
    source: String,
    external_id: Option<String>,
    url: Option<String>,
    kind: String,
    content_type: String,
    published_at: Option<Timestamp>,
    source_updated_at: Option<Timestamp>,
    created_at: Timestamp,
    updated_at: Timestamp,
    hash: Vec<u8>,
    size: i64,
    update_count: i64,
}

impl Metadata {
    fn record(self, content: Option<Vec<u8>>) -> Result<Record, Failure> {
        Ok(Record {
            id: OriginalId(self.id),
            key: Key {
                platform: self.platform,
                source: self.source,
                external_id: self.external_id,
                url: self.url,
            },
            kind: self.kind,
            content_type: self.content_type,
            published_at: self.published_at,
            source_updated_at: self.source_updated_at,
            created_at: self.created_at,
            updated_at: self.updated_at,
            hash: self.hash.try_into().map_err(|_| Failure::Unavailable)?,
            size: self.size.try_into().map_err(|_| Failure::Unavailable)?,
            update_count: self
                .update_count
                .try_into()
                .map_err(|_| Failure::Unavailable)?,
            content,
        })
    }
}

type Predicate<'a> = Box<dyn BoxableExpression<o::table, Pg, SqlType = Nullable<Bool>> + 'a>;

pub(super) fn predicate(f: &Filter) -> Predicate<'_> {
    let mut q: Predicate = Box::new(diesel::dsl::sql("TRUE"));
    if !f.platforms.is_empty() {
        q = Box::new(q.and(o::platform.eq_any(&f.platforms).nullable()));
    }
    if !f.sources.is_empty() {
        q = Box::new(q.and(o::source.eq_any(&f.sources).nullable()));
    }
    if !f.kinds.is_empty() {
        q = Box::new(q.and(o::kind.eq_any(&f.kinds).nullable()));
    }
    if !f.content_types.is_empty() {
        q = Box::new(q.and(o::content_type.eq_any(&f.content_types).nullable()));
    }
    macro_rules! between {
        ($field:ident) => {
            if let Some(from) = f.$field.from {
                q = Box::new(q.and(o::$field.ge(from).nullable()));
            }
            if let Some(until) = f.$field.until {
                q = Box::new(q.and(o::$field.lt(until).nullable()));
            }
        };
    }
    between!(published_at);
    between!(source_updated_at);
    between!(created_at);
    between!(updated_at);
    between!(update_count);
    q
}

impl Store {
    async fn records(&self, q: o::BoxedQuery<'_, Pg>, mode: Mode) -> Result<Vec<Record>, Failure> {
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        match mode {
            Mode::Metadata => q
                .load::<Metadata>(&mut conn)
                .await
                .map_err(|_| Failure::Unavailable)?
                .into_iter()
                .map(|row| row.record(None))
                .collect(),
            Mode::Content => {
                // Один снимок для тела и хеша. Отсутствующее тело — нарушение целостности.
                let content = body::table
                    .filter(body::original_id.eq(o::id))
                    .select(body::content)
                    .single_value();
                q.select((o::all_columns, content))
                    .load::<(Metadata, Option<Vec<u8>>)>(&mut conn)
                    .await
                    .map_err(|_| Failure::Unavailable)?
                    .into_iter()
                    .map(|(row, bytes)| row.record(Some(bytes.ok_or(Failure::Unavailable)?)))
                    .collect()
            }
        }
    }
}

impl Reader for Store {
    async fn get(&self, id: OriginalId, mode: Mode) -> Result<Record, Failure> {
        self.records(o::table.find(id.0).into_boxed(), mode)
            .await?
            .pop()
            .ok_or(Failure::Missing)
    }
    async fn count(&self, filter: &Filter) -> Result<u64, Failure> {
        filter.validate()?;
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        o::table
            .filter(predicate(filter))
            .count()
            .get_result::<i64>(&mut conn)
            .await
            .map_err(|_| Failure::Unavailable)?
            .try_into()
            .map_err(|_| Failure::Unavailable)
    }
    async fn fetch(&self, selection: &Selection) -> Result<Vec<Record>, Failure> {
        let mut q = o::table.filter(predicate(selection.filter())).into_boxed();
        if let Some((date, id)) = selection.after() {
            q = match date {
                Some(t) => q.filter(
                    o::published_at
                        .gt(t)
                        .or(o::published_at.eq(t).and(o::id.gt(id.0)))
                        .or(o::published_at.is_null()),
                ),
                None => q.filter(o::published_at.is_null().and(o::id.gt(id.0))),
            };
        }
        let q = q
            .order((o::published_at.asc().nulls_last(), o::id.asc()))
            .limit(selection.fetch_size());
        self.records(q, selection.mode()).await
    }
}
