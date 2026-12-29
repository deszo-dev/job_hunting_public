mod attachments;
mod delete;
mod files;
pub use files::Files;
mod read;
mod schema;
mod stats;
mod summary;
use diesel::{prelude::*, result::Error};
use diesel_async::{
    AsyncConnection, AsyncPgConnection, RunQueryDsl,
    pooled_connection::{AsyncDieselConnectionManager, deadpool::Pool},
    scoped_futures::ScopedFutureExt,
};
use originals_application::*;
use originals_domain::*;
use schema::{original_contents as body, originals as o};
use uuid::Uuid;

pub struct Store(Pool<AsyncPgConnection>);
impl Store {
    pub async fn connect(url: &str) -> Result<Self, &'static str> {
        let pool = Pool::<AsyncPgConnection>::builder(AsyncDieselConnectionManager::new(url))
            .build()
            .map_err(|_| "pool")?;
        let mut conn = pool.get().await.map_err(|_| "postgres")?;
        // Проверяем схему до подписки на RPC, не читая тела.
        diesel::sql_query("SELECT o.id, platform, source, external_id, url, type, content_type,
            published_at, source_updated_at, created_at, updated_at, hash, size, update_count, content
            FROM originals o JOIN original_contents c ON o.id = c.original_id LIMIT 0")
            .execute(&mut conn).await.map_err(|_| "originals schema")?;
        diesel::sql_query("SELECT id, original_id, file_id, filename, content_type, hash, size FROM original_attachments LIMIT 0")
            .execute(&mut conn)
            .await
            .map_err(|_| "originals schema")?;
        Ok(Self(pool))
    }
}
fn lookup(key: &Key) -> o::BoxedQuery<'_, diesel::pg::Pg> {
    let q = o::table
        .filter(o::platform.eq(&key.platform))
        .filter(o::source.eq(&key.source))
        .into_boxed();
    match &key.external_id {
        Some(id) => q.filter(o::external_id.eq(id)),
        None => q
            .filter(o::external_id.is_null())
            .filter(o::url.eq(&key.url)),
    }
}

async fn write(
    conn: &mut AsyncPgConnection,
    item: Original,
    digest: [u8; 32],
) -> Result<Saved, Error> {
    let key = &item.key;
    let size = item.content.len() as i64;
    let inserted = diesel::insert_into(o::table)
        .values((
            o::platform.eq(&key.platform),
            o::source.eq(&key.source),
            o::external_id.eq(&key.external_id),
            o::url.eq(&key.url),
            o::kind.eq(&item.kind),
            o::content_type.eq(&item.content_type),
            o::published_at.eq(item.published_at),
            o::source_updated_at.eq(item.source_updated_at),
            o::hash.eq(digest.as_slice()),
            o::size.eq(size),
        ))
        .on_conflict_do_nothing()
        .returning(o::id)
        .get_result::<Uuid>(conn)
        .await
        .optional()?;
    let (id, outcome) = if let Some(id) = inserted {
        (id, Outcome::Created)
    } else {
        // После ожидания конкурирующей вставки следующий оператор видит её при READ COMMITTED.
        let id = lookup(key).select(o::id).first::<Uuid>(conn).await?;
        let old = o::table
            .find(id)
            .select(o::hash)
            .for_update()
            .first::<Vec<u8>>(conn)
            .await?;
        let changed = body_changed(&old, &digest);
        diesel::update(o::table.find(id))
            .set((
                key.url.as_ref().map(|v| o::url.eq(v)),
                o::kind.eq(&item.kind),
                o::content_type.eq(&item.content_type),
                item.published_at.map(|v| o::published_at.eq(v)),
                item.source_updated_at.map(|v| o::source_updated_at.eq(v)),
                changed.then(|| o::hash.eq(digest.as_slice())),
                changed.then(|| o::size.eq(size)),
                changed.then(|| {
                    o::updated_at.eq(diesel::dsl::sql::<diesel::sql_types::Timestamptz>(
                        "clock_timestamp()",
                    ))
                }),
                changed.then(|| o::update_count.eq(o::update_count + 1_i64)),
            ))
            .execute(conn)
            .await?;
        if !changed {
            return Ok((OriginalId(id), Outcome::Unchanged));
        }
        (id, Outcome::Updated)
    };
    diesel::insert_into(body::table)
        .values((body::original_id.eq(id), body::content.eq(&item.content)))
        .on_conflict(body::original_id)
        .do_update()
        .set(body::content.eq(&item.content))
        .execute(conn)
        .await?;
    Ok((OriginalId(id), outcome))
}
impl Storage for Store {
    async fn save(&self, item: Original, hash: [u8; 32]) -> Result<Saved, Failure> {
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        conn.transaction(|c| async move { write(c, item, hash).await }.scope_boxed())
            .await
            .map_err(|e| match e {
                // CHECK отверг строку и прервал транзакцию. Не выдаём сбой
                // подключения или неопределённый исход COMMIT за отказ элемента.
                Error::DatabaseError(diesel::result::DatabaseErrorKind::CheckViolation, _) => {
                    Failure::Invalid
                }
                _ => Failure::Unavailable,
            })
    }
    async fn find(&self, key: Key) -> Result<(OriginalId, Vec<u8>), Failure> {
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        lookup(&key)
            .select((o::id, o::hash))
            .first(&mut conn)
            .await
            .map(|(id, h)| (OriginalId(id), h))
            .map_err(|e| match e {
                Error::NotFound => Failure::Missing,
                _ => Failure::Unavailable,
            })
    }
}
