//! Хранилище одной БД Operations. Содержимое details остаётся непрозрачным.
mod row;
mod schema;

use bigdecimal::BigDecimal;
use chrono::Duration;
use diesel::{prelude::*, result::Error};
use diesel_async::{
    AsyncPgConnection, RunQueryDsl,
    pooled_connection::{
        AsyncDieselConnectionManager,
        deadpool::{Object, Pool},
    },
};
use operations_application::*;
use operations_domain::*;
use row::{Row, encode};
use schema::operations::dsl::*;

#[derive(Clone)]
pub struct Store(Pool<AsyncPgConnection>);
fn db_error(e: Error) -> StorageError {
    match e {
        Error::NotFound => StorageError::NotFound,
        Error::DeserializationError(_) | Error::SerializationError(_) => StorageError::InvalidData,
        _ => StorageError::Unavailable,
    }
}
const OPEN: [&str; 2] = ["PENDING", "RUNNING"];
impl Store {
    pub fn new(url: &str) -> Stored<Self> {
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
        Pool::builder(manager)
            .build()
            .map(Self)
            .map_err(|_| StorageError::Unavailable)
    }
    pub async fn check_ready(&self) -> Stored<()> {
        let mut conn = self.connection().await?;
        operations
            .select(operation_id)
            .limit(1)
            .load::<uuid::Uuid>(&mut conn)
            .await
            .map_err(db_error)?;
        Ok(())
    }
    async fn connection(&self) -> Stored<Object<AsyncPgConnection>> {
        self.0.get().await.map_err(|_| StorageError::Unavailable)
    }
    // При нуле обновлённых строк отличаем пропущенное событие от неизвестного ID.
    async fn changed(conn: &mut AsyncPgConnection, id: OperationId, count: usize) -> Stored<bool> {
        if count == 0 {
            operations
                .find(id.0)
                .select(operation_id)
                .first::<uuid::Uuid>(conn)
                .await
                .map_err(db_error)?;
        }
        Ok(count == 1)
    }
}

impl ReadOperations for Store {
    async fn get(&self, id: OperationId) -> Stored<Option<Operation>> {
        operations
            .find(id.0)
            .select(Row::as_select())
            .first(&mut self.connection().await?)
            .await
            .optional()
            .map_err(db_error)?
            .map(Operation::try_from)
            .transpose()
    }
    async fn by_request(&self, key: &RequestId) -> Stored<Option<Operation>> {
        if !key.is_valid() {
            return Err(StorageError::InvalidData);
        }
        operations
            .filter(request_id.eq(&key.0))
            .select(Row::as_select())
            .first(&mut self.connection().await?)
            .await
            .optional()
            .map_err(db_error)?
            .map(Operation::try_from)
            .transpose()
    }
    async fn active(&self) -> Stored<Option<Operation>> {
        operations
            .filter(status.eq_any(OPEN))
            .select(Row::as_select())
            .first(&mut self.connection().await?)
            .await
            .optional()
            .map_err(db_error)?
            .map(Operation::try_from)
            .transpose()
    }
    async fn history(&self, before: Option<Cursor>, limit: u32) -> Stored<Vec<Operation>> {
        let mut query = operations.select(Row::as_select()).into_boxed();
        if let Some((at, id)) = before {
            query = query.filter(
                created_at
                    .lt(at)
                    .or(created_at.eq(at).and(operation_id.lt(id.0))),
            );
        }
        query
            .order((created_at.desc(), operation_id.desc()))
            .limit(i64::from(limit))
            .load(&mut self.connection().await?)
            .await
            .map_err(db_error)?
            .into_iter()
            .map(Operation::try_from)
            .collect()
    }
}
impl WriteOperations for Store {
    async fn create(&self, l: Launch) -> Stored<Creation> {
        if !l.is_valid() {
            return Err(StorageError::InvalidData);
        }
        let expiry = l
            .created_at
            .checked_add_signed(Duration::hours(24))
            .ok_or(StorageError::InvalidData)?;
        let mut conn = self.connection().await?;
        loop {
            let inserted = diesel::insert_into(operations)
                .values((
                    operation_id.eq(l.id.0),
                    request_id.eq(&l.request.0),
                    registry_version.eq(&l.registry.0),
                    message_id.eq(l.message_id),
                    created_at.eq(l.created_at),
                    expires_at.eq(expiry),
                    observed_at.eq(l.created_at),
                ))
                .on_conflict_do_nothing()
                .execute(&mut conn)
                .await
                .map_err(db_error)?;
            if inserted == 1 {
                return Ok(Creation::Created(l.id));
            }
            // Новый снимок READ COMMITTED видит победителя конфликта. Повтор
            // имеет приоритет даже при наличии следующей активной операции.
            let existing = operations
                .filter(
                    request_id
                        .eq(&l.request.0)
                        .or(status.eq_any(OPEN))
                        .or(operation_id.eq(l.id.0))
                        .or(message_id.eq(l.message_id)),
                )
                .order((
                    request_id.eq(&l.request.0).desc(),
                    status.eq_any(OPEN).desc(),
                ))
                .select((operation_id, request_id, status))
                .first::<(uuid::Uuid, String, String)>(&mut conn)
                .await
                .optional()
                .map_err(db_error)?;
            if let Some((id, key, state)) = existing {
                if key == l.request.0 {
                    return Ok(Creation::Replay(OperationId(id)));
                }
                if OPEN.contains(&state.as_str()) {
                    return Ok(Creation::Conflict(OperationId(id)));
                }
                return Err(StorageError::InvalidData);
            }
            // Активный запуск завершился между INSERT и SELECT. Повторяем арбитраж.
        }
    }
    async fn mark_published(&self, id: OperationId, at: Timestamp) -> Stored<()> {
        let mut conn = self.connection().await?;
        let n = diesel::update(operations.find(id.0).filter(command_published_at.is_null()))
            .set(command_published_at.eq(at))
            .execute(&mut conn)
            .await
            .map_err(db_error)?;
        Self::changed(&mut conn, id, n).await.map(|_| ())
    }
    async fn apply(&self, id: OperationId, s: Snapshot) -> Stored<bool> {
        if !s.status.is_executor_status() || s.status.is_final() != s.finished_at.is_some() {
            return Err(StorageError::InvalidData);
        }
        let mut conn = self.connection().await?;
        let rev = BigDecimal::from(s.revision);
        // PostgreSQL повторно проверяет предикат после ожидания конкурентной записи.
        let n = diesel::update(
            operations
                .find(id.0)
                .filter(status.eq_any(OPEN))
                .filter(revision.lt(&rev)),
        )
        .set((
            revision.eq(&rev),
            status.eq(encode(s.status)),
            observed_at.eq(s.observed_at),
            started_at.eq(s.started_at),
            finished_at.eq(s.finished_at),
            processed.eq(BigDecimal::from(s.processed)),
            total.eq(s.total.map(BigDecimal::from)),
            details_type.eq(s.details.as_ref().map(|d| &d.type_url)),
            details_value.eq(s.details.as_ref().map(|d| &d.value)),
            error_code.eq(s.error.as_ref().map(|e| e.code)),
            error_message.eq(s.error.as_ref().map(|e| &e.message)),
        ))
        .execute(&mut conn)
        .await
        .map_err(db_error)?;
        Self::changed(&mut conn, id, n).await
    }
    async fn interrupt(
        &self,
        id: OperationId,
        confirmation: Prevented,
        at: Timestamp,
    ) -> Stored<bool> {
        if confirmation.0 != id {
            return Err(StorageError::InvalidData);
        }
        let mut conn = self.connection().await?;
        let n = diesel::update(operations.find(id.0).filter(status.eq_any(OPEN)))
            .set((
                status.eq(encode(Status::Interrupted)),
                finished_at.eq(at),
                observed_at.eq(at),
            ))
            .execute(&mut conn)
            .await
            .map_err(db_error)?;
        Self::changed(&mut conn, id, n).await
    }
}
