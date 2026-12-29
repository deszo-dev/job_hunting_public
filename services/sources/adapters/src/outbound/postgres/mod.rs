mod schema;

use diesel::prelude::*;
use diesel_async::{
    AsyncConnection, AsyncPgConnection, RunQueryDsl,
    pooled_connection::{
        AsyncDieselConnectionManager,
        deadpool::{Object, Pool},
    },
    scoped_futures::ScopedFutureExt,
};
use schema::{registry_entries as rows, registry_versions as versions};
use sources_application::{Error, Repository};
use sources_domain::{Entry, Platform, SourceId, Version};

#[derive(Clone)]
pub struct Store(Pool<AsyncPgConnection>);
impl Store {
    pub fn new(url: &str) -> Result<Self, Error> {
        Pool::builder(AsyncDieselConnectionManager::<AsyncPgConnection>::new(url))
            .build()
            .map(Self)
            .map_err(|_| Error::Storage)
    }
    pub async fn check_ready(&self) -> Result<(), Error> {
        let mut conn = self.connection().await?;
        versions::table
            .select(versions::version)
            .limit(1)
            .load::<String>(&mut conn)
            .await
            .map_err(|_| Error::Storage)?;
        rows::table
            .select(rows::version)
            .limit(1)
            .load::<String>(&mut conn)
            .await
            .map_err(|_| Error::Storage)?;
        Ok(())
    }
    async fn connection(&self) -> Result<Object<AsyncPgConnection>, Error> {
        self.0.get().await.map_err(|_| Error::Storage)
    }
}

#[derive(Insertable)]
#[diesel(table_name=rows,treat_none_as_default_value=false)]
struct Row<'a> {
    version: &'a str,
    size: i32,
    position: i32,
    platform: &'a str,
    address: &'a str,
    source_id: Option<&'a str>,
}

impl Repository for Store {
    async fn insert(&self, key: &Version, entries: &[Entry]) -> Result<bool, Error> {
        let size = i32::try_from(entries.len()).map_err(|_| Error::Invalid)?;
        let mut conn = self.connection().await?;
        conn.transaction::<_, diesel::result::Error, _>(|db| {
            async move {
                // Порядок выдачи publication совпадает с порядком фиксации импортов.
                diesel::sql_query("LOCK TABLE registry_versions IN SHARE ROW EXCLUSIVE MODE")
                    .execute(db)
                    .await?;
                let added = diesel::insert_into(versions::table)
                    .values((versions::version.eq(&key.0), versions::size.eq(size)))
                    .on_conflict(versions::version)
                    .do_nothing()
                    .execute(db)
                    .await?;
                if added == 0 {
                    return Ok(false);
                }
                let records: Vec<_> = entries
                    .iter()
                    .zip(0..size)
                    .map(|(entry, position)| Row {
                        version: &key.0,
                        size,
                        position,
                        platform: &entry.platform.0,
                        address: &entry.address,
                        source_id: entry.source.as_ref().map(|id| id.0.as_str()),
                    })
                    .collect();
                for batch in records.chunks(1000) {
                    diesel::insert_into(rows::table)
                        .values(batch)
                        .execute(db)
                        .await?;
                }
                Ok(true)
            }
            .scope_boxed()
        })
        .await
        .map_err(|_| Error::Storage)
    }

    async fn read(&self, key: &Version) -> Result<Vec<Entry>, Error> {
        let mut conn = self.connection().await?;
        let data = rows::table
            .filter(rows::version.eq(&key.0))
            .order(rows::position)
            .select((rows::platform, rows::address, rows::source_id))
            .load::<(String, String, Option<String>)>(&mut conn)
            .await
            .map_err(|_| Error::Storage)?;
        if data.is_empty() {
            return Err(Error::NotFound);
        }
        Ok(data
            .into_iter()
            .map(|(platform, address, id)| Entry {
                platform: Platform(platform),
                address,
                source: id.map(SourceId),
            })
            .collect())
    }

    async fn latest(&self) -> Result<Version, Error> {
        let mut conn = self.connection().await?;
        versions::table
            .order(versions::publication.desc())
            .select(versions::version)
            .first::<String>(&mut conn)
            .await
            .optional()
            .map_err(|_| Error::Storage)?
            .map(Version)
            .ok_or(Error::NotFound)
    }

    async fn read_for_platform(
        &self,
        key: &Version,
        platform: &Platform,
    ) -> Result<Vec<Entry>, Error> {
        let mut conn = self.connection().await?;
        let data = rows::table
            .filter(rows::version.eq(&key.0))
            .filter(rows::platform.eq(&platform.0))
            .order(rows::position)
            .select((rows::platform, rows::address, rows::source_id))
            .load::<(String, String, Option<String>)>(&mut conn)
            .await
            .map_err(|_| Error::Storage)?;
        if data.is_empty() {
            return Err(Error::NotFound);
        }
        Ok(data
            .into_iter()
            .map(|(platform, address, id)| Entry {
                platform: Platform(platform),
                address,
                source: id.map(SourceId),
            })
            .collect())
    }

    async fn latest_for_platform(&self, platform: &Platform) -> Result<Version, Error> {
        let mut conn = self.connection().await?;
        let matching = rows::table
            .filter(rows::platform.eq(&platform.0))
            .select(rows::version);
        versions::table
            .filter(versions::version.eq_any(matching))
            .order(versions::publication.desc())
            .select(versions::version)
            .first::<String>(&mut conn)
            .await
            .optional()
            .map_err(|_| Error::Storage)?
            .map(Version)
            .ok_or(Error::NotFound)
    }
}
