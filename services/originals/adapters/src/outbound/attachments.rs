use super::{Store, o, schema::original_attachments as a};
use diesel::{prelude::*, result::Error};
use diesel_async::{AsyncConnection, RunQueryDsl, scoped_futures::ScopedFutureExt};
use originals_application::{
    Failure,
    attachments::{Attachments, Confirmation},
};
use originals_domain::{AttachmentId, OriginalId};
use uuid::Uuid;

fn failure(e: Error) -> Failure {
    match e {
        Error::NotFound => Failure::Missing,
        _ => Failure::Unavailable,
    }
}

impl Attachments for Store {
    async fn require_owner(&self, id: OriginalId) -> Result<(), Failure> {
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        o::table
            .find(id.0)
            .select(o::id)
            .first::<Uuid>(&mut conn)
            .await
            .map(|_| ())
            .map_err(failure)
    }

    async fn confirm(&self, item: Confirmation) -> Result<AttachmentId, Failure> {
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        let owner = item.file.owner.0;
        let key = item.file.to_string();
        // Блокировка владельца сериализует повторы и удаление до чтения связей.
        let id = conn
            .transaction::<_, Error, _>(|c| {
                async move {
                    o::table
                        .find(owner)
                        .select(o::id)
                        .for_update()
                        .first::<Uuid>(c)
                        .await?;
                    let inserted = diesel::insert_into(a::table)
                        .values((
                            a::original_id.eq(owner),
                            a::file_id.eq(&key),
                            a::size.eq(item.size),
                            a::hash.eq(item.hash.as_slice()),
                            a::filename.eq(item.filename),
                            a::content_type.eq(item.content_type),
                        ))
                        .on_conflict(a::file_id)
                        .do_nothing()
                        .returning(a::id)
                        .get_result::<Uuid>(c)
                        .await
                        .optional()?;
                    if inserted.is_some() {
                        return Ok(inserted);
                    }
                    // Не перезаписываем метаданные, даже если повтор принёс новое имя.
                    a::table
                        .filter(a::file_id.eq(key))
                        .filter(a::original_id.eq(owner))
                        .filter(a::size.eq(item.size))
                        .filter(a::hash.eq(item.hash.as_slice()))
                        .select(a::id)
                        .first::<Uuid>(c)
                        .await
                        .optional()
                }
                .scope_boxed()
            })
            .await
            .map_err(failure)?;
        id.map(AttachmentId).ok_or(Failure::Conflict)
    }

    async fn confirmed_key(&self, id: AttachmentId) -> Result<String, Failure> {
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        a::table
            .find(id.0)
            .select(a::file_id)
            .first(&mut conn)
            .await
            .map_err(failure)
    }
}
