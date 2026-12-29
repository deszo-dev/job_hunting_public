//! Одно соединение на цикл. Потеря соединения владельца прерывает работу,
//! следующий экземпляр восстанавливает снимок под той же блокировкой.
use chrono::{DateTime, Utc};
use diesel::{
    QueryableByName, sql_query,
    sql_types::{
        BigInt, Binary, Bool, Double, Integer, Nullable, Text, Timestamptz, Uuid as SqlUuid,
    },
};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use telegram_application::{Error, load::PendingFile};
use telegram_domain::{load::Position, registry::ChannelId};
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

    pub async fn account_paused(&mut self) -> Result<bool, Error> {
        #[derive(QueryableByName)]
        struct Pause {
            #[diesel(sql_type=Bool)]
            active: bool,
        }
        sql_query(
            "SELECT clock_timestamp() < retry_not_before AS active
             FROM telegram_account WHERE singleton",
        )
        .get_result::<Pause>(&mut self.0)
        .await
        .map(|pause| pause.active)
        .map_err(|_| Error::Storage)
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
        .get_result::<Change>(&mut self.0)
        .await
        .map_err(|_| Error::Storage)?.affected;
        if n == 1 { Ok(()) } else { Err(Error::Storage) }
    }
}
