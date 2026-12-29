use super::{Store, o, read::predicate};
use diesel::{
    dsl::{count_star, max, min, sql},
    prelude::*,
    sql_types::{Nullable, Text, Timestamptz},
};
use diesel_async::RunQueryDsl;
use originals_application::{Failure, read::Filter, stats::*};
use originals_domain::Timestamp;

#[derive(Queryable)]
struct Aggregate {
    platform: Option<String>,
    source: Option<String>,
    kind: Option<String>,
    content_type: Option<String>,
    period_start: Option<Timestamp>,
    count: i64,
    total_size: String,
    min_size: Option<i64>,
    max_size: Option<i64>,
    total_updates: String,
    first_published_at: Option<Timestamp>,
    last_published_at: Option<Timestamp>,
    last_created_at: Option<Timestamp>,
    last_updated_at: Option<Timestamp>,
}

impl Aggregate {
    fn into_stats(self, time: Option<(Axis, Period)>) -> Result<Stats, Failure> {
        let unsigned = |value: i64| u64::try_from(value).map_err(|_| Failure::Unavailable);
        Ok(Stats {
            platform: self.platform,
            source: self.source,
            kind: self.kind,
            content_type: self.content_type,
            time,
            period_start: self.period_start,
            count: unsigned(self.count)?,
            total_size: self.total_size.parse().map_err(|_| Failure::Unavailable)?,
            min_size: unsigned(self.min_size.ok_or(Failure::Unavailable)?)?,
            max_size: unsigned(self.max_size.ok_or(Failure::Unavailable)?)?,
            total_updates: self
                .total_updates
                .parse()
                .map_err(|_| Failure::Unavailable)?,
            first_published_at: self.first_published_at,
            last_published_at: self.last_published_at,
            last_created_at: self.last_created_at.ok_or(Failure::Unavailable)?,
            last_updated_at: self.last_updated_at.ok_or(Failure::Unavailable)?,
        })
    }
}

// Фрагменты SQL выбираются только из перечислений. Значения фильтров связывает Diesel.
fn bucket(time: Option<(Axis, Period)>) -> String {
    let Some((axis, period)) = time else {
        return "NULL::timestamptz".into();
    };
    let column = match axis {
        Axis::Published => "published_at",
        Axis::SourceUpdated => "source_updated_at",
        Axis::Created => "created_at",
        Axis::Updated => "updated_at",
    };
    let unit = match period {
        Period::Day => "day",
        Period::Week => "week",
        Period::Month => "month",
        Period::Year => "year",
    };
    format!("date_trunc('{unit}', {column}, 'UTC')")
}

impl Statistics for Store {
    async fn stats(&self, filter: &Filter, group: GroupBy) -> Result<Vec<Stats>, Failure> {
        filter.validate()?;
        let mut conn = self.0.get().await.map_err(|_| Failure::Unavailable)?;
        let dimension = |enabled, column: &'static str| {
            sql::<Nullable<Text>>(if enabled { column } else { "NULL::text" })
        };
        let keys = (
            dimension(group.platform || group.source, "platform"),
            dimension(group.source, "source"),
            dimension(group.kind, "type"),
            dimension(group.content_type, "content_type"),
            sql::<Nullable<Timestamptz>>(&bucket(group.time)),
        );
        // Группировка даже по константам оставляет пустую выборку без строк.
        // SUM(bigint) в PostgreSQL возвращает numeric. Читаем его без округления.
        let rows = o::table
            .filter(predicate(filter))
            .group_by(keys.clone())
            .order(keys.clone())
            .select((
                keys.0,
                keys.1,
                keys.2,
                keys.3,
                keys.4,
                count_star(),
                sql::<Text>("sum(size)::text"),
                min(o::size),
                max(o::size),
                sql::<Text>("sum(update_count)::text"),
                min(o::published_at),
                max(o::published_at),
                max(o::created_at),
                max(o::updated_at),
            ))
            .load::<Aggregate>(&mut conn)
            .await
            .map_err(|_| Failure::Unavailable)?;
        rows.into_iter()
            .map(|row| row.into_stats(group.time))
            .collect()
    }
}
