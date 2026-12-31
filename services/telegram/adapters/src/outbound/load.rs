use super::metrics::Stage;
use super::postgres::{Journal, Record, Row, Store};
use async_nats::{Client, jetstream};
use contracts::{
    common::v1::{ErrorCode, RegistryVersion},
    operations::v1::{OperationStatus, StatusChanged},
    sources::v1::{GetRegistryRequest, GetRegistryResponse},
    telegram::v1::LoadSummary,
};
use messaging::MessageId;
use prost::Message;
use prost_types::{Any, Timestamp};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};
use telegram_application::{
    Error,
    load::{
        self, CachedLookup, Executor, FileError, LookupOrigin, Page, Source, Transfer, Upload,
        WaitReason,
    },
    registry::LookupResult,
};
use telegram_domain::{
    load::{AttachmentsMode, Document, Pass, Position, Progress, Status, Unit, Write},
    registry::{AddressTarget, ChannelId, EntryOutcome, RegistryInputEntry},
};
use tokio::time::sleep;
use uuid::Uuid;

pub(crate) fn summary(p: &Progress) -> Any {
    let mut sum = LoadSummary::default();
    for u in &p.units {
        let c = &u.counts;
        sum.channels_with_data += u64::from(c.received > 0);
        match u.outcome() {
            "partial" => sum.channels_partial += 1,
            "failed" => sum.channels_failed += 1,
            "empty" => sum.channels_empty += 1,
            _ => {}
        }
        sum.messages_received += c.received;
        sum.messages_created += c.created;
        sum.messages_updated += c.updated;
        sum.messages_unchanged += c.unchanged;
        sum.messages_failed += c.failed;
        sum.attachments_saved += c.attachments_saved;
        sum.attachments_failed += u.file_gaps.len() as u64;
        sum.attachments_bytes += c.attachments_bytes;
        sum.messages_outcome_unknown += c.unknown;
    }
    Any {
        type_url: "type.googleapis.com/telegram.v1.LoadSummary".into(),
        value: sum.encode_to_vec(),
    }
}
fn pass(p: &Pass) -> Value {
    json!({"started_at":p.start,"finished_at":p.end,"before":p.before,"pages":p.pages})
}

fn report(u: &Unit, attachments_mode: AttachmentsMode) -> Value {
    let addresses = u
        .entries
        .iter()
        .map(|e| {
            let resolution = match e.outcome {
                EntryOutcome::Resolved {
                    renamed_from_input: true,
                    ..
                } => "renamed".to_owned(),
                EntryOutcome::Resolved { .. } => "resolved".to_owned(),
                EntryOutcome::Unresolved { reason } => {
                    crate::inbound::registry_io::reason_code(reason)
                }
            };
            json!({"address":e.original_address,"source_id":e.source_id(),"resolution":resolution})
        })
        .collect::<Vec<_>>();
    let gaps = u
        .gaps
        .iter()
        .map(|(id, w)| json!({"external_id":id.to_string(),"stage":"put","reason":w.code()}))
        .chain(u.file_gaps.iter().map(|(id, stage, reason)| {
            json!({"external_id":id.to_string(),"stage":stage,"reason":reason})
        }))
        .collect::<Vec<_>>();
    let c = &u.counts;
    let coverage = if !u.finished
        || u.source.is_none()
        || u.reason.is_some()
        || (c.received == 0 && c.placeholders > 0)
    {
        "unknown"
    } else if gaps.is_empty() {
        "available"
    } else {
        "known_gaps"
    };
    json!({"source":u.source.map(ChannelId::as_source_id),"addresses":addresses,"outcome":u.outcome(),
        "reason":u.reason,"coverage":coverage,"lower_id":u.lower,"upper_id":u.upper,
        "fresh":pass(&u.fresh),"history":pass(&u.history),
        "first_visible_at":c.earliest,"last_visible_at":c.latest,
        "placeholders":c.placeholders,"received":c.received,"created":c.created,"updated":c.updated,"unchanged":c.unchanged,
        "attachments_saved":c.attachments_saved,"attachments_bytes":c.attachments_bytes,
        "attachments_failed":u.file_gaps.len(),"attachments_filtered":c.attachments_filtered,
        "attachments_mode":attachments_mode.as_str(),"attachments_skipped":c.attachments_skipped,
        "limitations":if attachments_mode == AttachmentsMode::Skip {
            json!(["attachments_skipped_by_config"])
        } else {
            json!([])
        },
        "failed":c.failed,"outcome_unknown":c.unknown,"bytes":c.bytes,"gaps":gaps,
        "latest_message_id":u.position.and_then(|p|p.latest),
        "history_cursor":u.position.and_then(|p|p.before),
        "history_completed":u.position.is_some_and(|p|p.before.is_none())})
}

pub(crate) struct Worker {
    db: Store,
    client: Client,
    js: jetstream::Context,
    attachments_mode: AttachmentsMode,
    rpc_interval_seconds: u32,
}

impl Worker {
    pub fn new_with_mode(
        db: Store,
        client: Client,
        js: jetstream::Context,
        attachments_mode: AttachmentsMode,
        rpc_interval_seconds: u32,
    ) -> Self {
        Self {
            db,
            client,
            js,
            attachments_mode,
            rpc_interval_seconds,
        }
    }

    // До начала приёма команд высылаем и подтверждаем сохранённую ревизию.
    // Только потом можно создать новую с INTERRUPTED.
    pub async fn recover(&mut self) -> Result<(), Error> {
        while let Some(row) = self.db.next().await? {
            let mut run = Run::open(self, row).await?;
            if run.snapshot.status() == OperationStatus::Running {
                run.save(Status::Interrupted, None, 0, 0, None).await?;
            }
        }
        Ok(())
    }

    pub async fn run(&mut self, source: &impl Source) -> Result<(), Error> {
        loop {
            if let Some(row) = self.db.next().await? {
                let version = row.registry_version.clone();
                let mode = self.attachments_mode;
                let mut run = Run::open(self, row).await?;
                if run.snapshot.status() == OperationStatus::Running {
                    super::metrics::operation(load::execute_with_mode(
                        &mut run, &version, source, mode,
                    ))
                    .await?;
                }
            } else {
                sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

struct Run<'a> {
    worker: &'a mut Worker,
    row: Row,
    snapshot: StatusChanged,
}
impl<'a> Run<'a> {
    async fn open(worker: &'a mut Worker, row: Row) -> Result<Self, Error> {
        let snapshot =
            StatusChanged::decode(row.snapshot.as_slice()).map_err(|_| Error::Storage)?;
        let mut run = Self {
            worker,
            row,
            snapshot,
        };
        if run.row.published_revision < run.row.revision {
            run.publish().await?;
        }
        Ok(run)
    }

    async fn publish(&mut self) -> Result<(), Error> {
        let id: MessageId = self
            .row
            .message_id
            .to_string()
            .parse()
            .map_err(|_| Error::Storage)?;
        loop {
            let timer = Stage::Nats.start();
            let ack = self
                .worker
                .js
                .publish_with_headers(
                    "event.operations.v1.status_changed",
                    id.headers(),
                    self.row.snapshot.clone().into(),
                )
                .await;
            if let Ok(ack) = ack
                && ack.await.is_ok()
            {
                drop(timer);
                return self.worker.db.confirm(&self.row).await;
            }
            drop(timer);
            eprintln!(
                "load puback unconfirmed operation_id={} revision={}",
                self.row.operation_id, self.row.revision
            );
            sleep(Duration::from_secs(1)).await;
        }
    }

    async fn save(
        &mut self,
        status: Status,
        report: Option<String>,
        retries: u32,
        waited: u64,
        page: Option<Journal>,
    ) -> Result<(), Error> {
        let (state, wire) = match status {
            Status::Running => ("running", OperationStatus::Running),
            Status::Completed => ("completed", OperationStatus::Completed),
            Status::Partial => ("partial", OperationStatus::PartiallyCompleted),
            Status::Failed => ("failed", OperationStatus::Failed),
            Status::Interrupted => ("interrupted", OperationStatus::Interrupted),
        };
        let s = &mut self.snapshot;
        s.status = wire.into();
        s.revision += 1;
        let now = Timestamp::from(SystemTime::now());
        s.observed_at = Some(now);
        s.finished_at = (status != Status::Running).then_some(now);
        if status != Status::Failed {
            s.error = None;
        }
        self.row.revision += 1;
        self.row.message_id = Uuid::new_v4();
        self.row.snapshot = s.encode_to_vec();
        self.worker
            .db
            .advance(
                &self.row,
                Record {
                    page,
                    state,
                    report,
                    processed: s.processed as i64,
                    retries: retries as i32,
                    waited: waited as i64,
                },
            )
            .await?;
        self.publish().await
    }
}

impl Executor for Run<'_> {
    async fn registry(&self, version: &str) -> Result<Vec<RegistryInputEntry>, Error> {
        let request = GetRegistryRequest {
            registry_version: Some(RegistryVersion {
                value: version.into(),
            }),
        };
        let response: GetRegistryResponse =
            super::read_rpc::request(&self.worker.client, "rpc.sources.v1.get_registry", &request)
                .await
                .map_err(|_| Error::Rpc)?;
        if response.error.is_some()
            || response.registry_version != request.registry_version
            || response.entries.is_empty()
        {
            return Err(Error::Rpc);
        }
        let entries = response
            .entries
            .into_iter()
            .map(|entry| {
                let source = entry
                    .source_id
                    .map(|id| id.parse().ok().and_then(ChannelId::new).ok_or(Error::Rpc))
                    .transpose()?;
                Ok(RegistryInputEntry {
                    original_address: entry.address,
                    expected_channel_id: source,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        Ok(entries)
    }

    async fn defer_account(&mut self, seconds: Option<u32>) -> Result<(), Error> {
        self.worker.db.defer_account(seconds).await
    }

    async fn try_begin_telegram_rpc(&mut self) -> Result<Option<WaitReason>, Error> {
        if self.worker.client.connection_state() != async_nats::connection::State::Connected {
            return Ok(Some(WaitReason::Disconnected));
        }
        self.worker
            .db
            .try_begin_telegram_rpc(self.worker.rpc_interval_seconds)
            .await
    }

    fn observe_wait(&mut self, reason: WaitReason, elapsed: Duration) {
        match reason {
            WaitReason::Pacing => Stage::Pacing,
            WaitReason::Flood => Stage::Flood,
            WaitReason::Retry => Stage::Retry,
            WaitReason::Disconnected => Stage::Disconnected,
        }
        .observe(elapsed);
    }

    async fn resolution_lookup(
        &mut self,
        version: &str,
        target: &AddressTarget,
    ) -> Result<Option<CachedLookup>, Error> {
        self.worker.db.resolution_lookup(version, target).await
    }

    async fn remember_resolution(
        &mut self,
        version: &str,
        target: &AddressTarget,
        result: &LookupResult,
        origin: LookupOrigin,
    ) -> Result<(), Error> {
        self.worker
            .db
            .remember_resolution(version, target, result, origin)
            .await
    }

    async fn pending_files(&mut self, source: ChannelId) -> Result<Vec<load::PendingFile>, Error> {
        self.worker.db.pending_files(source).await
    }
    async fn resume_file(&mut self, owner: &str, document: i64) -> Result<Transfer, FileError> {
        super::attachments::resume(&self.worker.client, &mut self.worker.db, owner, document).await
    }
    async fn upload(&self, owner: &str, data: &[u8]) -> Result<Upload, FileError> {
        super::attachments::upload(&self.worker.client, owner, data).await
    }
    async fn confirm_file(
        &mut self,
        owner: &str,
        origin: (ChannelId, i32),
        doc: &Document,
        upload: Upload,
    ) -> Result<(), FileError> {
        super::attachments::confirm(
            &self.worker.client,
            &mut self.worker.db,
            owner,
            origin,
            doc,
            upload,
        )
        .await
    }
    async fn put(&self, id: ChannelId, row: &load::Message) -> (Write, Option<String>) {
        super::originals::put(&self.worker.client, id, row).await
    }
    async fn position(&mut self, id: ChannelId) -> Result<Option<Position>, Error> {
        self.worker.db.position(id).await
    }
    async fn record(
        &mut self,
        status: Status,
        p: &Progress,
        page: Option<&Page>,
    ) -> Result<(), Error> {
        self.snapshot.processed = p.processed();
        self.snapshot.total = (!p.units.is_empty()).then_some(p.units.len() as u64);
        self.snapshot.details = Some(summary(p));
        self.snapshot.error = p.failure.map(|reason| contracts::common::v1::Error {
            code: ErrorCode::Unavailable.into(),
            message: reason.into(),
        });
        let resolving = p.resolving.iter().map(|input| {
            json!({
                "addresses":[{"address":input.original_address,
                    "source_id":input.expected_channel_id.map(ChannelId::as_source_id),
                    "resolution":"unfinished"}],
                "reason":p.failure,"outcome":"unfinished","coverage":"unknown"
            })
        });
        let report = Value::Array(
            p.units
                .iter()
                .map(|u| report(u, p.attachments_mode))
                .chain(resolving)
                .collect(),
        )
        .to_string();
        let journal = page.map(|page| Journal {
            source: page.source,
            phase: page.phase,
            checkpoint: page.checkpoint,
            outcomes: Value::Array(
                page.outcomes
                    .iter()
                    .map(|(id, w)| json!([id, w.code()]))
                    .collect(),
            )
            .to_string(),
        });
        self.save(status, Some(report), p.retries, p.waited, journal)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use telegram_domain::load::AttachmentsMode;

    #[test]
    fn report_distinguishes_intentional_skip_from_filter_and_errors() {
        let mut unit = Unit {
            source: ChannelId::new(1001),
            finished: true,
            ..Unit::default()
        };
        unit.counts.received = 2;
        unit.counts.created = 2;
        unit.counts.attachments_skipped = 1;
        unit.counts.attachments_filtered = 1;

        let skipped = report(&unit, AttachmentsMode::Skip);
        assert_eq!(skipped["attachments_mode"], "skip");
        assert_eq!(skipped["attachments_skipped"], 1);
        assert_eq!(skipped["attachments_filtered"], 1);
        assert_eq!(skipped["attachments_saved"], 0);
        assert_eq!(skipped["attachments_failed"], 0);
        assert_eq!(
            skipped["limitations"],
            json!(["attachments_skipped_by_config"])
        );
        assert_eq!(skipped["outcome"], "completed");

        let enabled = report(&unit, AttachmentsMode::Enabled);
        assert_eq!(enabled["attachments_mode"], "enabled");
        assert_eq!(enabled["limitations"], json!([]));
    }
}
