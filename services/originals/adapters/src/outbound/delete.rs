use super::{Store, body, lookup, o, read::predicate, schema::original_attachments as a};
use diesel::{prelude::*, result::Error};
use diesel_async::{AsyncConnection, RunQueryDsl, scoped_futures::ScopedFutureExt};
use originals_application::{
    Failure,
    delete::{Committed, Delete, Target},
};
use uuid::Uuid;

impl Delete for Store {
    async fn remove(&self, target: Target) -> Result<Committed, Failure> {
        if let Target::ByFilter { filter, .. } = &target {
            filter.validate()?
        }
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        conn.transaction::<_, Error, _>(|c| {
            async move {
                let candidates = match &target {
                    Target::Id(id) => o::table.find(id.0).into_boxed(),
                    Target::Key(key) => lookup(key),
                    Target::Batch(batch) => o::table
                        .filter(o::id.eq_any(batch.iter().map(|id| id.0).collect::<Vec<_>>()))
                        .into_boxed(),
                    Target::ByFilter { filter, .. } => {
                        o::table.filter(predicate(filter)).into_boxed()
                    }
                };
                // Один порядок блокировки пересекающихся наборов. Подтверждение
                // тоже блокирует владельца до работы с original_attachments.
                let ids = o::table
                    .filter(o::id.eq_any(candidates.select(o::id)))
                    .select(o::id)
                    .order(o::id)
                    .for_update()
                    .load::<Uuid>(c)
                    .await?;
                if let Target::ByFilter { filter, expected } = &target {
                    if *expected != ids.len() as u64 {
                        return Ok(None);
                    }
                    // При READ COMMITTED подзапрос мог увидеть старую версию
                    // владельца до ожидания FOR UPDATE. Под блокировками сверяем
                    // состав в новом снимке, включая замены при том же количестве.
                    let current = o::table
                        .filter(predicate(filter))
                        .select(o::id)
                        .order(o::id)
                        .load::<Uuid>(c)
                        .await?;
                    if current != ids {
                        return Ok(None);
                    }
                }
                let keys = diesel::delete(a::table.filter(a::original_id.eq_any(&ids)))
                    .returning(a::file_id)
                    .load::<String>(c)
                    .await?;
                diesel::delete(body::table.filter(body::original_id.eq_any(&ids)))
                    .execute(c)
                    .await?;
                let originals = diesel::delete(o::table.filter(o::id.eq_any(&ids)))
                    .execute(c)
                    .await?;
                Ok(Some(Committed { originals, keys }))
            }
            .scope_boxed()
        })
        .await
        .map_err(|_| Failure::Unavailable)?
        .ok_or(Failure::Conflict)
    }
}
