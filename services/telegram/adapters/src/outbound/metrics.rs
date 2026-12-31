//! Одно выполнение load. Набор ключей закрыт, нет адресов, ID, ошибок или содержимого.
use serde_json::json;
use std::{
    cell::RefCell,
    io::Write,
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
pub(super) enum Stage {
    Username,
    Channel,
    History,
    File,
    Pacing,
    Flood,
    Retry,
    Disconnected,
    Nats,
    Postgres,
    S3,
    Put,
    Check,
    Prepare,
    Confirm,
    SyntheticJson,
}

#[derive(Default)]
struct Total {
    calls: u64,
    elapsed: Duration,
    samples: Vec<u64>,
}

// Ограничиваем память независимо от длины прохода. При переполнении
// не выдаём статистику первых запросов за распределение всей операции.
const LIMIT: usize = 16_384;

impl Total {
    fn add(&mut self, elapsed: Duration) {
        self.calls += 1;
        self.elapsed += elapsed;
        if self.samples.len() < LIMIT {
            self.samples
                .push(elapsed.as_nanos().min(u128::from(u64::MAX)) as u64);
        }
    }

    fn quantiles(&mut self) -> Option<(u64, u64)> {
        let n = self.samples.len();
        if n == 0 || self.calls != n as u64 {
            return None;
        }
        self.samples.sort_unstable();
        Some((
            self.samples[n.div_ceil(2) - 1],
            self.samples[(n * 95).div_ceil(100) - 1],
        ))
    }
}

const STAGES: [(&str, Stage); 16] = [
    ("contacts.resolveUsername", Stage::Username),
    ("channels.getChannels", Stage::Channel),
    ("messages.getHistory", Stage::History),
    ("upload.getFile", Stage::File),
    ("pacing", Stage::Pacing),
    ("flood", Stage::Flood),
    ("retry", Stage::Retry),
    ("disconnected", Stage::Disconnected),
    ("nats", Stage::Nats),
    ("postgres", Stage::Postgres),
    ("s3", Stage::S3),
    ("put", Stage::Put),
    ("check", Stage::Check),
    ("prepare", Stage::Prepare),
    ("confirm", Stage::Confirm),
    ("synthetic_json", Stage::SyntheticJson),
];

tokio::task_local! {
    static TOTALS: RefCell<[Total; STAGES.len()]>;
}

pub(super) async fn operation<T>(work: impl Future<Output = T>) -> T {
    TOTALS
        .scope(RefCell::default(), async {
            let start = Instant::now();
            let result = work.await;
            let mut report = json!({"elapsed_us": start.elapsed().as_micros()});
            TOTALS.with(|totals| {
                let mut totals = totals.borrow_mut();
                for (name, stage) in STAGES {
                    let t = &mut totals[stage as usize];
                    report[name] = json!({"count":t.calls,"ns":t.elapsed.as_nanos()});
                    if let Some((p50, p95)) = t.quantiles() {
                        report[name]["p50_ns"] = json!(p50);
                        report[name]["p95_ns"] = json!(p95);
                    }
                }
            });
            // Потеря диагностического потока не меняет исход операции.
            let _ = writeln!(std::io::stderr(), "load_metrics {report}");
            result
        })
        .await
}

impl Stage {
    pub(super) fn observe(self, elapsed: Duration) {
        // Вне load (например, resolve-registry) сбор отключён.
        let _ = TOTALS.try_with(|totals| {
            let t = &mut totals.borrow_mut()[self as usize];
            t.add(elapsed);
        });
    }

    pub(super) fn start(self) -> Timer {
        Timer(self, Instant::now())
    }

    pub(super) async fn time<T>(self, work: impl Future<Output = T>) -> T {
        let _timer = self.start();
        work.await
    }
}

// Учитывает также ошибку и отмену по таймауту.
#[must_use]
pub(super) struct Timer(Stage, Instant);
impl Drop for Timer {
    fn drop(&mut self) {
        self.0.observe(self.1.elapsed());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_quantiles_only_for_complete_samples() {
        let mut total = Total::default();
        assert_eq!(total.quantiles(), None);
        for ns in (1..=20).rev() {
            total.add(Duration::from_nanos(ns));
        }
        assert_eq!(total.quantiles(), Some((10, 19)));
        for _ in 20..=LIMIT {
            total.add(Duration::from_nanos(1));
        }
        assert_eq!(total.quantiles(), None);
        assert_eq!(total.calls, LIMIT as u64 + 1);
    }
}
