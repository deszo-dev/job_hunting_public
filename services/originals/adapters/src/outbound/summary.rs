use super::Store;
use diesel::{
    QueryableByName,
    sql_types::{BigInt, Text},
};
use diesel_async::RunQueryDsl;
use originals_application::{
    Failure,
    summary::{Summarize, Summary},
};

#[derive(QueryableByName)]
struct Totals {
    #[diesel(sql_type = BigInt)]
    sources: i64,
    #[diesel(sql_type = BigInt)]
    originals: i64,
    #[diesel(sql_type = Text)]
    content_bytes: String,
    #[diesel(sql_type = Text)]
    updates: String,
    #[diesel(sql_type = BigInt)]
    attachments: i64,
    #[diesel(sql_type = Text)]
    attachment_bytes: String,
}

impl Summarize for Store {
    async fn summary(&self) -> Result<Summary, Failure> {
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        // Один снимок. Агрегируем до соединения, иначе каждое вложение повторит тело.
        // SUM(bigint) имеет тип numeric. Десятичная строка сохраняет весь диапазон u64.
        let row = diesel::sql_query(
            "SELECT * FROM (
                SELECT count(DISTINCT (platform, source)) AS sources, count(*) AS originals,
                       coalesce(sum(size),0)::text AS content_bytes,
                       coalesce(sum(update_count),0)::text AS updates
                FROM originals
            ) docs CROSS JOIN (
                SELECT count(*) AS attachments, coalesce(sum(size),0)::text AS attachment_bytes
                FROM original_attachments
            ) files",
        )
        .get_result::<Totals>(&mut conn)
        .await
        .map_err(|_| Failure::Unavailable)?;
        Ok(Summary {
            sources: row.sources.try_into().map_err(|_| Failure::Unavailable)?,
            originals: row.originals.try_into().map_err(|_| Failure::Unavailable)?,
            content_bytes: row
                .content_bytes
                .parse()
                .map_err(|_| Failure::Unavailable)?,
            updates: row.updates.parse().map_err(|_| Failure::Unavailable)?,
            attachments: row
                .attachments
                .try_into()
                .map_err(|_| Failure::Unavailable)?,
            attachment_bytes: row
                .attachment_bytes
                .parse()
                .map_err(|_| Failure::Unavailable)?,
        })
    }
}
