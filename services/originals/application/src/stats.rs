use crate::{Failure, read::Filter};
use originals_domain::Timestamp;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Axis {
    Published,
    SourceUpdated,
    Created,
    Updated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Period {
    Day,
    Week,
    Month,
    Year,
}

#[derive(Clone, Copy, Default)]
pub struct GroupBy {
    pub platform: bool,
    /// Источник всегда включает площадку.
    pub source: bool,
    pub kind: bool,
    pub content_type: bool,
    pub time: Option<(Axis, Period)>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Stats {
    pub platform: Option<String>,
    pub source: Option<String>,
    pub kind: Option<String>,
    pub content_type: Option<String>,
    pub time: Option<(Axis, Period)>,
    pub period_start: Option<Timestamp>,
    pub count: u64,
    pub total_size: u128,
    pub min_size: u64,
    pub max_size: u64,
    pub total_updates: u128,
    pub first_published_at: Option<Timestamp>,
    pub last_published_at: Option<Timestamp>,
    pub last_created_at: Timestamp,
    pub last_updated_at: Timestamp,
}

impl Stats {
    /// Сокращённая дробь (числитель, знаменатель), без округления до числа байтов.
    pub fn avg_size(&self) -> (u128, u128) {
        let count = u128::from(self.count);
        let (mut divisor, mut remainder) = (self.total_size, count);
        while remainder != 0 {
            (divisor, remainder) = (remainder, divisor % remainder);
        }
        // Запрос возвращает только непустые группы.
        let divisor = divisor.max(1);
        (self.total_size / divisor, count / divisor)
    }
}

pub trait Statistics: Sync {
    fn stats(
        &self,
        filter: &Filter,
        group: GroupBy,
    ) -> impl Future<Output = Result<Vec<Stats>, Failure>> + Send;
}
