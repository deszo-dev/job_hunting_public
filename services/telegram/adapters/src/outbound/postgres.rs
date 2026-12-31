//! Одно соединение на цикл. Потеря соединения владельца прерывает работу,
//! следующий экземпляр восстанавливает снимок под той же блокировкой.
use super::metrics::Stage;
use super::resolution_cache;
use chrono::{DateTime, Utc};
use diesel::{
    QueryableByName, sql_query,
    sql_types::{
        BigInt, Binary, Bool, Double, Integer, Nullable, Text, Timestamptz, Uuid as SqlUuid,
    },
};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use telegram_application::{
    Error,
    load::{CachedLookup, LookupOrigin, PendingFile, WaitReason},
    registry::LookupResult,
};
use telegram_domain::{
    load::Position,
    registry::{AddressTarget, ChannelId},
};
use uuid::Uuid;

pub struct Store(AsyncPgConnection);

#[derive(QueryableByName)]
pub(super) struct FileRecord {
    #[diesel(sql_type=Nullable<Binary>)]
    pub pending_confirmation: Option<Vec<u8>>,
}

#[derive(QueryableByName)]
pub struct Row {
    #[diesel(sql_type=SqlUuid)]
    pub operation_id: Uuid,
    #[diesel(sql_type=Text)]
    pub registry_version: String,
    #[diesel(sql_type=SqlUuid)]
    pub message_id: Uuid,
    #[diesel(sql_type=Binary)]
    pub snapshot: Vec<u8>,
    #[diesel(sql_type=BigInt)]
    pub revision: i64,
    #[diesel(sql_type=BigInt)]
    pub published_revision: i64,
}

#[derive(QueryableByName)]
pub struct Decision {
    #[diesel(sql_type=Text)]
    pub state: String,
    #[diesel(sql_type=Nullable<Binary>)]
    pub snapshot: Option<Vec<u8>>,
}

pub struct Journal {
    pub source: ChannelId,
    pub phase: &'static str,
    pub outcomes: String,
    pub checkpoint: Option<Position>,
}
pub struct Record {
    pub page: Option<Journal>,
    pub state: &'static str,
    pub report: Option<String>,
    pub processed: i64,
    pub retries: i32,
    pub waited: i64,
}

impl Store {
    pub async fn open(url: &str) -> Result<Self, Error> {
        AsyncPgConnection::establish(url)
            .await
            .map(Self)
            .map_err(|_| Error::Storage)
    }
    pub async fn lock(&mut self) -> Result<(), Error> {
        #[derive(QueryableByName)]
        struct Owner {
            #[diesel(sql_type=Bool)]
            acquired: bool,
        }
        let owner = sql_query("SELECT pg_try_advisory_lock(580001) AS acquired")
            .get_result::<Owner>(&mut self.0)
            .await
            .map_err(|_| Error::Storage)?;
        if owner.acquired {
            Ok(())
        } else {
            Err(Error::Busy)
        }
    }

    // Используем одни часы и при назначении срока, и при проверке.
    // Более короткая пауза не должна отменить уже действующее ограничение.
    pub async fn defer_account(&mut self, seconds: Option<u32>) -> Result<(), Error> {
        let _timer = Stage::Postgres.start();
        let n = sql_query(
            "UPDATE telegram_account SET retry_not_before =
                GREATEST(retry_not_before, COALESCE(clock_timestamp() + make_interval(secs => $1), 'infinity'::timestamptz))
             WHERE singleton",
        )
        .bind::<Nullable<Double>, _>(seconds.filter(|v| *v > 0).map(f64::from))
        .execute(&mut self.0)
        .await
        .map_err(|_| Error::Storage)?;
        if n == 1 { Ok(()) } else { Err(Error::Storage) }
    }

    /// Резервируем слот до вызова Telegram. Используем часы БД, поэтому
    /// перезапуск не ускоряет очередь и не сокращает серверную паузу.
    pub async fn try_begin_telegram_rpc(
        &mut self,
        interval_seconds: u32,
    ) -> Result<Option<WaitReason>, Error> {
        let _timer = Stage::Postgres.start();
        #[derive(QueryableByName)]
        struct Claim {
            #[diesel(sql_type=Bool)]
            claimed: bool,
            #[diesel(sql_type=Bool)]
            present: bool,
            #[diesel(sql_type=Bool)]
            flood: bool,
        }
        let claim = sql_query(
            "WITH locked AS MATERIALIZED (
                 SELECT retry_not_before FROM telegram_account WHERE singleton FOR UPDATE
             ), stamp AS MATERIALIZED (SELECT clock_timestamp() AS t FROM locked),
             claimed AS (
                UPDATE telegram_account
                SET next_rpc_not_before = stamp.t + make_interval(secs => $1)
                FROM stamp
                WHERE singleton AND stamp.t >= GREATEST(retry_not_before, next_rpc_not_before)
                RETURNING 1
             )
             SELECT EXISTS(SELECT 1 FROM claimed) AS claimed,
                 EXISTS(SELECT 1 FROM locked) AS present,
                 EXISTS(SELECT 1 FROM locked, stamp WHERE locked.retry_not_before > stamp.t) AS flood",
        )
        .bind::<Double, _>(f64::from(interval_seconds))
        .get_result::<Claim>(&mut self.0)
        .await
        .map_err(|_| Error::Storage)?;
        if !claim.present {
            Err(Error::Storage)
        } else if claim.claimed {
            Ok(None)
        } else if claim.flood {
            Ok(Some(WaitReason::Flood))
        } else {
            Ok(Some(WaitReason::Pacing))
        }
    }

    pub async fn resolution_lookup(
        &mut self,
        version: &str,
        target: &AddressTarget,
    ) -> Result<Option<CachedLookup>, Error> {
        let _timer = Stage::Postgres.start();
        #[derive(QueryableByName)]
        struct Cached {
            #[diesel(sql_type=Text)]
            raw: String,
            #[diesel(sql_type=Nullable<BigInt>)]
            bound_channel_id: Option<i64>,
            #[diesel(sql_type=Bool)]
            reusable: bool,
        }
        let row = sql_query(
            "SELECT result::text AS raw, bound_channel_id,
               (NOT needs_refresh AND checked_at + interval '1 hour' > clock_timestamp()) AS reusable
             FROM telegram_resolution_lookup WHERE registry_version=$1 AND target=$2",
        )
        .bind::<Text, _>(version)
        .bind::<Text, _>(resolution_cache::key(target))
        .load::<Cached>(&mut self.0).await.map_err(|_| Error::Storage)?
        .into_iter().next();
        row.map(|row| {
            let result = resolution_cache::decode(&row.raw)?;
            let reusable = row.reusable
                && !matches!(
                    result,
                    LookupResult::AccessDenied | LookupResult::AccessHashUnavailable
                );
            Ok(CachedLookup {
                bound_channel_id: row
                    .bound_channel_id
                    .map(|id| ChannelId::new(id).ok_or(Error::Storage))
                    .transpose()?,
                result,
                reusable,
            })
        })
        .transpose()
    }

    pub async fn remember_resolution(
        &mut self,
        version: &str,
        target: &AddressTarget,
        result: &LookupResult,
        origin: LookupOrigin,
    ) -> Result<(), Error> {
        let _timer = Stage::Postgres.start();
        let expected = origin.expected().map(ChannelId::as_i64);
        let observed = match result {
            LookupResult::Channel(channel) => Some(channel.channel_id.as_i64()),
            _ => None,
        };
        let via = match origin {
            LookupOrigin::Rpc { .. } => None,
            LookupOrigin::Alias(id) => Some(resolution_cache::key(&AddressTarget::ChannelId(id))),
        };
        sql_query(
            "INSERT INTO telegram_resolution_lookup(registry_version,target,result,bound_channel_id,checked_at,needs_refresh)
             VALUES ($1,$2,$3::jsonb,COALESCE($4,$5),
               CASE WHEN $6::text IS NULL THEN clock_timestamp()
                    ELSE (SELECT checked_at FROM telegram_resolution_lookup
                          WHERE registry_version=$1 AND target=$6) END,false)
             ON CONFLICT (registry_version,target) DO UPDATE SET
               result=excluded.result,
               bound_channel_id=COALESCE($4,telegram_resolution_lookup.bound_channel_id,excluded.bound_channel_id),
               checked_at=excluded.checked_at,needs_refresh=false",
        )
        .bind::<Text, _>(version)
        .bind::<Text, _>(resolution_cache::key(target))
        .bind::<Text, _>(resolution_cache::encode(result)?)
        .bind::<Nullable<BigInt>, _>(expected)
        .bind::<Nullable<BigInt>, _>(observed)
        .bind::<Nullable<Text>, _>(via)
        .execute(&mut self.0).await.map(|_| ()).map_err(|_| Error::Storage)
    }

    // Проверяем часы именно при записи. Конфликт с другим running оставляем
    // брокеру для повтора, а конфликт по operation_id является дублем.
    pub async fn accept(&mut self, row: &Row, deadline: DateTime<Utc>) -> Result<(), Error> {
        sql_query(
            "INSERT INTO telegram_load
            (operation_id,registry_version,expires_at,state,accepted_at,message_id,snapshot,revision)
            SELECT $1,$2,$3,'running',t,$4,$5,1 FROM (SELECT clock_timestamp() AS t) clock
            WHERE t < $3 ON CONFLICT (operation_id) DO NOTHING",
        )
        .bind::<SqlUuid, _>(row.operation_id)
        .bind::<Text, _>(&row.registry_version)
        .bind::<Timestamptz, _>(deadline)
        .bind::<SqlUuid, _>(row.message_id)
        .bind::<Binary, _>(&row.snapshot)
        .execute(&mut self.0)
        .await
        .map(|_| ())
        .map_err(|_| Error::Storage)
    }

    pub async fn prevent(&mut self, id: Uuid) -> Result<Decision, Error> {
        sql_query(
            "INSERT INTO telegram_load(operation_id,state) VALUES($1,'prevented')
            ON CONFLICT (operation_id) DO NOTHING",
        )
        .bind::<SqlUuid, _>(id)
        .execute(&mut self.0)
        .await
        .map_err(|_| Error::Storage)?;
        sql_query("SELECT state,snapshot FROM telegram_load WHERE operation_id=$1")
            .bind::<SqlUuid, _>(id)
            .get_result(&mut self.0)
            .await
            .map_err(|_| Error::Storage)
    }

    pub async fn next(&mut self) -> Result<Option<Row>, Error> {
        sql_query(
            "SELECT operation_id,registry_version,message_id,snapshot,revision,published_revision
            FROM telegram_load WHERE state='running' OR published_revision < revision
            ORDER BY accepted_at LIMIT 1",
        )
        .load::<Row>(&mut self.0)
        .await
        .map(|rows| rows.into_iter().next())
        .map_err(|_| Error::Storage)
    }

    pub async fn confirm(&mut self, row: &Row) -> Result<(), Error> {
        let _timer = Stage::Postgres.start();
        let n = sql_query(
            "UPDATE telegram_load SET published_revision=revision
            WHERE operation_id=$1 AND revision=$2 AND message_id=$3",
        )
        .bind::<SqlUuid, _>(row.operation_id)
        .bind::<BigInt, _>(row.revision)
        .bind::<SqlUuid, _>(row.message_id)
        .execute(&mut self.0)
        .await
        .map_err(|_| Error::Storage)?;
        if n == 1 { Ok(()) } else { Err(Error::Storage) }
    }

    pub(super) async fn file(
        &mut self,
        owner: Uuid,
        document: i64,
    ) -> Result<Option<FileRecord>, Error> {
        let _timer = Stage::Postgres.start();
        sql_query(
            "SELECT pending_confirmation FROM telegram_attachment
             WHERE original_id=$1 AND document_id=$2",
        )
        .bind::<SqlUuid, _>(owner)
        .bind::<BigInt, _>(document)
        .load(&mut self.0)
        .await
        .map(|rows| rows.into_iter().next())
        .map_err(|_| Error::Storage)
    }

    pub(super) async fn pending_files(
        &mut self,
        source: ChannelId,
    ) -> Result<Vec<PendingFile>, Error> {
        let _timer = Stage::Postgres.start();
        #[derive(QueryableByName)]
        struct Key {
            #[diesel(sql_type=Text)]
            owner: String,
            #[diesel(sql_type=BigInt)]
            document_id: i64,
            #[diesel(sql_type=Integer)]
            message_id: i32,
        }
        sql_query(
            "SELECT original_id::text AS owner, document_id, message_id
                   FROM telegram_attachment WHERE source_id=$1 AND pending_confirmation IS NOT NULL
                   ORDER BY message_id",
        )
        .bind::<BigInt, _>(source.as_i64())
        .load::<Key>(&mut self.0)
        .await
        .map(|rows| {
            rows.into_iter()
                .map(|k| PendingFile {
                    owner: k.owner,
                    document: k.document_id,
                    mid: k.message_id,
                })
                .collect()
        })
        .map_err(|_| Error::Storage)
    }

    pub(super) async fn finish_file(
        &mut self,
        owner: Uuid,
        document: i64,
        accepted: bool,
    ) -> Result<(), Error> {
        let _timer = Stage::Postgres.start();
        let sql = if accepted {
            "UPDATE telegram_attachment SET source_id=NULL, message_id=NULL, pending_confirmation=NULL
             WHERE original_id=$1 AND document_id=$2"
        } else {
            "DELETE FROM telegram_attachment WHERE original_id=$1 AND document_id=$2"
        };
        sql_query(sql)
            .bind::<SqlUuid, _>(owner)
            .bind::<BigInt, _>(document)
            .execute(&mut self.0)
            .await
            .map(|_| ())
            .map_err(|_| Error::Storage)
    }

    pub(super) async fn remember_file(
        &mut self,
        owner: Uuid,
        document: i64,
        origin: (ChannelId, i32),
        pending: Vec<u8>,
    ) -> Result<(), Error> {
        let _timer = Stage::Postgres.start();
        // Единственный исполнитель держит сессионную блокировку.
        sql_query(
            "INSERT INTO telegram_attachment(original_id, document_id, pending_confirmation, source_id, message_id)
                   VALUES ($1,$2,$3,$4,$5)",
        )
        .bind::<SqlUuid, _>(owner)
        .bind::<BigInt, _>(document)
        .bind::<Binary, _>(pending)
        .bind::<BigInt, _>(origin.0.as_i64())
        .bind::<Integer, _>(origin.1)
        .execute(&mut self.0)
        .await
        .map(|_| ())
        .map_err(|_| Error::Storage)
    }

    pub async fn position(&mut self, id: ChannelId) -> Result<Option<Position>, Error> {
        let _timer = Stage::Postgres.start();
        #[derive(QueryableByName)]
        struct State {
            #[diesel(sql_type=Nullable<Integer>)]
            latest_message_id: Option<i32>,
            #[diesel(sql_type=Nullable<BigInt>)]
            history_cursor: Option<i64>,
        }
        sql_query(
            "SELECT latest_message_id,history_cursor FROM telegram_channel WHERE source_id=$1",
        )
        .bind::<BigInt, _>(id.as_i64())
        .load::<State>(&mut self.0)
        .await
        .map(|rows| {
            rows.into_iter().next().map(|r| Position {
                latest: r.latest_message_id,
                before: r.history_cursor,
            })
        })
        .map_err(|_| Error::Storage)
    }

    // Нельзя затереть неподтверждённую ревизию или переписать терминальную.
    pub async fn advance(&mut self, row: &Row, r: Record) -> Result<(), Error> {
        let _timer = Stage::Postgres.start();
        #[derive(QueryableByName)]
        struct Change {
            #[diesel(sql_type=BigInt)]
            affected: i64,
        }
        let page = r.page.as_ref();
        let pos = page.and_then(|p| p.checkpoint);
        // И журнал, и позиция зависят от успешной смены ревизии.
        let n = sql_query(
            "WITH changed AS (UPDATE telegram_load SET revision=$2,message_id=$3,snapshot=$4,state=$5,
            processed=$6,report=COALESCE($7::jsonb,report),
            retries=GREATEST(retries,$8),waited_seconds=GREATEST(waited_seconds,$9)
            WHERE operation_id=$1 AND state='running'
            AND revision+1=$2 AND published_revision=revision RETURNING operation_id,revision),
            logged AS (
                INSERT INTO telegram_page(operation_id,revision,source_id,phase,outcomes)
                SELECT operation_id,revision,$10,$11,$12::jsonb FROM changed WHERE $10::bigint IS NOT NULL
            ), checkpoint AS (
                INSERT INTO telegram_channel(source_id,latest_message_id,history_cursor,history_completed,last_sync_at)
                SELECT $10,$13,$14,$14::bigint IS NULL,clock_timestamp() FROM changed WHERE $15
                ON CONFLICT(source_id) DO UPDATE SET latest_message_id=excluded.latest_message_id,
                    history_cursor=excluded.history_cursor,history_completed=excluded.history_completed,
                    last_sync_at=excluded.last_sync_at
            ), refresh_resolution AS (
                UPDATE telegram_resolution_lookup SET needs_refresh=true
                FROM changed WHERE registry_version=$16 AND $5 IN ('completed','partial')
            ) SELECT count(*)::bigint AS affected FROM changed",
        )
        .bind::<SqlUuid, _>(row.operation_id)
        .bind::<BigInt, _>(row.revision)
        .bind::<SqlUuid, _>(row.message_id)
        .bind::<Binary, _>(&row.snapshot)
        .bind::<Text, _>(r.state)
        .bind::<BigInt, _>(r.processed)
        .bind::<Nullable<Text>, _>(r.report)
        .bind::<Integer, _>(r.retries)
        .bind::<BigInt, _>(r.waited)
        .bind::<Nullable<BigInt>, _>(page.map(|p| p.source.as_i64()))
        .bind::<Nullable<Text>, _>(page.map(|p| p.phase))
        .bind::<Nullable<Text>, _>(page.map(|p| &p.outcomes))
        .bind::<Nullable<Integer>, _>(pos.and_then(|p| p.latest))
        .bind::<Nullable<BigInt>, _>(pos.and_then(|p| p.before))
        .bind::<Bool, _>(pos.is_some())
        .bind::<Text, _>(&row.registry_version)
        .get_result::<Change>(&mut self.0)
        .await
        .map_err(|_| Error::Storage)?.affected;
        if n == 1 { Ok(()) } else { Err(Error::Storage) }
    }
}
