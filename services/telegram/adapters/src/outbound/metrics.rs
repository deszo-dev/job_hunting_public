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
}

#[derive(Default, Clone, Copy)]
struct Total {
    calls: u64,
    elapsed: Duration,
}

const STAGES: [(&str, Stage); 11] = [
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
                let totals = totals.borrow();
                for (name, stage) in STAGES {
                    let t = totals[stage as usize];
                    report[name] = json!({"count":t.calls,"ns":t.elapsed.as_nanos()});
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
            t.calls += 1;
            t.elapsed += elapsed;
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
