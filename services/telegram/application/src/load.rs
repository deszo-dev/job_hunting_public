//! Единственный исполнитель от получения закреплённого реестра до конца истории.
use crate::{
    Error,
    registry::{ChannelResolver, LookupResult, resolve_registry},
};
use telegram_domain::{
    load::{AttachmentsMode, Position, Progress, Status, Write, due, heartbeat_seconds, plan},
    registry::{AddressTarget, ChannelId, RegistryInputEntry, Username, parse_address},
};
use tokio::{
    sync::Mutex,
    time::{Duration, Instant, timeout},
};

mod attachments;
pub use attachments::{Attachment, CHUNK, FileError, PendingFile, Reader, Transfer, Upload};
use telegram_domain::load::Document;

pub struct Message {
    pub attachment: Option<Attachment>,
    pub id: i32,
    pub date: i64,
    pub edit_date: Option<i64>,
    /// None только у служебного сообщения.
    pub body: Option<Vec<u8>>,
}

/// MessageEmpty участвует только в пагинации. У него нет даты и тела.
pub enum HistoryEntry {
    Present(Message),
    Empty(i32),
}
impl HistoryEntry {
    fn id(&self) -> i32 {
        match self {
            Self::Present(row) => row.id,
            Self::Empty(id) => *id,
        }
    }
}

#[allow(async_fn_in_trait)]
pub trait Source: ChannelResolver {
    /// Только локальная проверка peer текущей сессии, без сетевого запроса.
    async fn has_peer(&self, id: ChannelId) -> Result<bool, Error>;
    fn now(&self) -> i64;
    async fn page(
        &self,
        id: ChannelId,
        before: Option<i64>,
        lower: Option<i32>,
    ) -> Result<Vec<HistoryEntry>, Error>;
}

pub struct Page {
    pub source: ChannelId,
    pub phase: &'static str,
    pub outcomes: Vec<(i32, Write)>,
    pub checkpoint: Option<Position>,
}

/// Результат завершённого RPC, сохранённый для закреплённого реестра.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CachedLookup {
    pub result: LookupResult,
    pub bound_channel_id: Option<ChannelId>,
    pub reusable: bool,
}

/// Для ответа по имени сохраняем ожидаемую привязку отдельно от владельца.
/// Алиас, установленный по ID, наследует время проверки этого ID.
#[derive(Clone, Copy)]
pub enum LookupOrigin {
    Rpc { expected: Option<ChannelId> },
    Alias(ChannelId),
}

impl LookupOrigin {
    pub fn expected(self) -> Option<ChannelId> {
        match self {
            Self::Rpc { expected } => expected,
            Self::Alias(id) => Some(id),
        }
    }
}

impl CachedLookup {
    async fn usable_with(&self, source: &impl Source) -> Result<bool, Error> {
        if !self.reusable {
            return Ok(false);
        }
        match &self.result {
            LookupResult::Channel(channel) => source.has_peer(channel.channel_id).await,
            _ => Ok(true),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitReason {
    Flood,
    Pacing,
    Disconnected,
    Retry,
}

#[allow(async_fn_in_trait)]
pub trait Executor {
    async fn registry(&self, version: &str) -> Result<Vec<RegistryInputEntry>, Error>;
    async fn position(&mut self, id: ChannelId) -> Result<Option<Position>, Error>;
    async fn put(&self, id: ChannelId, message: &Message) -> (Write, Option<String>);
    async fn pending_files(&mut self, source: ChannelId) -> Result<Vec<PendingFile>, Error>;
    async fn resume_file(&mut self, owner: &str, document: i64) -> Result<Transfer, FileError>;
    async fn upload(&self, owner: &str, data: &[u8]) -> Result<Upload, FileError>;
    async fn confirm_file(
        &mut self,
        owner: &str,
        origin: (ChannelId, i32),
        doc: &Document,
        upload: Upload,
    ) -> Result<(), FileError>;
    async fn defer_account(&mut self, seconds: Option<u32>) -> Result<(), Error>;
    /// Атомарно занимает следующий разрешённый слот запроса аккаунта. Не выдаёт слот во время FLOOD_WAIT.
    /// None означает успешную резервацию, иначе возвращается причина ожидания.
    async fn try_begin_telegram_rpc(&mut self) -> Result<Option<WaitReason>, Error>;
    fn observe_wait(&mut self, _reason: WaitReason, _elapsed: Duration) {}
    async fn resolution_lookup(
        &mut self,
        version: &str,
        target: &AddressTarget,
    ) -> Result<Option<CachedLookup>, Error>;
    async fn remember_resolution(
        &mut self,
        version: &str,
        target: &AddressTarget,
        result: &LookupResult,
        origin: LookupOrigin,
    ) -> Result<(), Error>;
    async fn record(
        &mut self,
        status: Status,
        progress: &Progress,
        page: Option<&Page>,
    ) -> Result<(), Error>;
}

struct Job<'a, P> {
    port: &'a mut P,
    resolved_ids: std::collections::BTreeMap<ChannelId, LookupResult>,
    progress: Progress,
    attachments_mode: AttachmentsMode,
    reconciled: std::collections::BTreeSet<(String, i64)>,
    page: Option<Page>,
    last: Instant,
    changed: bool,
}
impl<P: Executor> Job<'_, P> {
    async fn save(&mut self, status: Status) -> Result<(), Error> {
        self.port
            .record(status, &self.progress, self.page.as_ref())
            .await?;
        if let Some(page) = &mut self.page {
            page.outcomes.clear();
            page.checkpoint = None;
        }
        self.last = Instant::now();
        self.changed = false;
        Ok(())
    }
    async fn tick(&mut self) -> Result<(), Error> {
        if due(self.last.elapsed().as_secs(), self.changed) {
            self.save(Status::Running).await?
        }
        Ok(())
    }

    async fn wait(&mut self, reason: WaitReason) -> Result<(), Error> {
        let start = Instant::now();
        tokio::time::sleep(Duration::from_secs(1)).await;
        self.port.observe_wait(reason, start.elapsed());
        self.progress.waited += 1;
        self.tick().await
    }
    // Каждая попытка, включая fallback по ID у T3, проходит через одну очередь.
    async fn telegram<T>(&mut self, call: impl AsyncFn() -> Result<T, Error>) -> Result<T, Error> {
        let mut failures = 0;
        loop {
            self.tick().await?;
            while let Some(reason) = self.port.try_begin_telegram_rpc().await? {
                self.wait(reason).await?;
            }
            // Актуализация не должна отменять запрос и начинать его заново.
            let request = timeout(Duration::from_secs(10), call());
            tokio::pin!(request);
            let result = loop {
                let next = self.last + Duration::from_secs(heartbeat_seconds(self.changed));
                tokio::select! {
                    biased;
                    response=&mut request=>break response.unwrap_or(Err(Error::Rpc)),
                    _=tokio::time::sleep_until(next)=>self.tick().await?,
                }
            };
            match result {
                Err(Error::FloodWait(seconds)) => {
                    self.port.defer_account(seconds).await?;
                    if seconds.is_none_or(|s| s == 0) {
                        return Err(Error::FloodWait(seconds));
                    }
                }
                Err(Error::Rpc) if failures < 2 => {
                    failures += 1;
                    self.wait(WaitReason::Retry).await?;
                }
                other => return other,
            }
            self.progress.retries += 1;
        }
    }

    async fn visit(
        &mut self,
        source: &impl Source,
        index: usize,
        history: bool,
    ) -> Result<(), Error> {
        let u = &mut self.progress.units[index];
        let id = u.source.ok_or(Error::Input)?;
        let initial = u.position;
        let lower = if history {
            None
        } else {
            initial.and_then(|p| p.latest)
        };
        let mut before = if history {
            initial.and_then(|p| p.before)
        } else {
            None
        };
        let start = source.now();
        let pass = if history {
            &mut u.history
        } else {
            &mut u.fresh
        };
        pass.start = Some(start);
        pass.before = before;
        let mut first = true;
        let mut first_old = None;
        loop {
            let rows = match self
                .telegram(async || source.page(id, before, lower).await)
                .await
            {
                Ok(rows) => rows,
                Err(Error::Input) => {
                    return self
                        .local(index, history, source.now(), "invalid_page")
                        .await;
                }
                Err(Error::ChannelUnavailable) => {
                    return self
                        .local(index, history, source.now(), "access_denied")
                        .await;
                }
                Err(e) => return Err(e),
            };
            let u = &mut self.progress.units[index];
            let mut done = rows.is_empty();
            if history {
                u.history.pages += 1
            } else {
                u.fresh.pages += 1;
                if first {
                    u.upper = rows.first().map(HistoryEntry::id);
                }
            }
            first = false;
            self.page = Some(Page {
                source: id,
                phase: if history { "history" } else { "fresh" },
                outcomes: vec![],
                checkpoint: None,
            });
            for entry in rows {
                let mid = entry.id();
                if mid <= 0 || before.is_some_and(|b| i64::from(mid) >= b) {
                    return self
                        .local(index, history, source.now(), "invalid_page")
                        .await;
                }
                if lower.is_some_and(|l| mid <= l) {
                    done = true;
                    break;
                }
                let mut attachment = None;
                let result = match entry {
                    HistoryEntry::Empty(_) => {
                        self.progress.units[index].counts.placeholders += 1;
                        Write::Placeholder
                    }
                    HistoryEntry::Present(row) => {
                        if !history && initial.is_none() && row.date < start - 7 * 86400 {
                            first_old = Some(mid);
                            done = true;
                            break;
                        }
                        let (result, owner) = if row.body.is_some() {
                            self.port.put(id, &row).await
                        } else {
                            (Write::Service, None)
                        };
                        attachment = owner.zip(row.attachment);
                        self.progress.units[index].observe(
                            mid,
                            result,
                            row.date,
                            row.body.as_ref().map_or(0, Vec::len),
                        );
                        result
                    }
                };
                before = Some(i64::from(mid));
                self.page
                    .as_mut()
                    .ok_or(Error::Input)?
                    .outcomes
                    .push((mid, result));
                self.changed = true;
                if let Some((owner, file)) = attachment {
                    self.attach(index, mid, &owner, file).await?;
                }
                match result {
                    Write::Unavailable => {
                        self.progress.failure = Some("storage_unavailable");
                        return Err(Error::Rpc);
                    }
                    Write::Unconfirmed => {
                        return self
                            .local(index, history, source.now(), "unconfirmed")
                            .await;
                    }
                    _ => {}
                }
                self.changed = true;
                self.tick().await?;
            }
            let u = &mut self.progress.units[index];
            // Обе границы исключающие. После проверки всей страницы между
            // L и L+1 больше нет ID. Короткая страница сама по себе не предел.
            done |= before == Some(i64::from(lower.unwrap_or(0)) + 1);
            // В свежем проходе до последней страницы сохраняется только журнал.
            if history || done {
                let position = if history {
                    Position {
                        latest: initial.and_then(|p| p.latest),
                        before: if done { None } else { before },
                    }
                } else {
                    Position::fresh(initial, u.upper, first_old)
                };
                u.position = Some(position);
                self.page.as_mut().ok_or(Error::Input)?.checkpoint = Some(position);
                if done {
                    let pass = if history {
                        &mut u.history
                    } else {
                        &mut u.fresh
                    };
                    pass.end = Some(source.now());
                    u.finished = position.before.is_none();
                }
            }
            if self.progress.units.iter().all(|u| u.finished) {
                // Последняя позиция, итог и терминальный снимок фиксируются вместе.
                return Ok(());
            }
            self.save(Status::Running).await?;
            self.page = None;
            if done {
                return Ok(());
            }
        }
    }

    async fn local(
        &mut self,
        index: usize,
        history: bool,
        now: i64,
        reason: &'static str,
    ) -> Result<(), Error> {
        let u = &mut self.progress.units[index];
        let pass = if history {
            &mut u.history
        } else {
            &mut u.fresh
        };
        pass.end = Some(now);
        u.reason = Some(reason);
        u.finished = true;
        if self.progress.units.iter().all(|u| u.finished) {
            return Ok(());
        }
        self.save(Status::Running).await?;
        self.page = None;
        Ok(())
    }
    async fn collect(&mut self, version: &str, source: &impl Source) -> Result<(), Error> {
        let mut inputs = self.port.registry(version).await?;
        // Закреплённый source_id имеет приоритет. Локально установленная
        // связь применяется только для той же версии реестра и адреса.
        let mut expected: std::collections::BTreeMap<_, _> = inputs
            .iter()
            .filter_map(|input| {
                match (
                    parse_address(&input.original_address),
                    input.expected_channel_id,
                ) {
                    (Ok(AddressTarget::Username(name)), Some(id)) => Some((name, id)),
                    _ => None,
                }
            })
            .collect();
        // Явные ID сохраняем в каждой строке: resolve_registry отклонит их
        // конфликт до первого lookup. Кеш учитываем только для незаданных целей.
        for input in &mut inputs {
            if input.expected_channel_id.is_some() {
                continue;
            }
            let Ok(AddressTarget::Username(name)) = parse_address(&input.original_address) else {
                continue;
            };
            // Не назначаем дубликату произвольный ID при конфликте.
            // Для единственной явной привязки resolve_registry сам объединит строки.
            let std::collections::btree_map::Entry::Vacant(binding) = expected.entry(name) else {
                continue;
            };
            if let Some(id) = self
                .port
                .resolution_lookup(version, &AddressTarget::Username(binding.key().clone()))
                .await?
                .and_then(|lookup| lookup.bound_channel_id)
            {
                input.expected_channel_id = Some(id);
                binding.insert(id);
            }
        }
        self.progress.resolving.clone_from(&inputs);
        let registry = resolve_registry(
            &Guarded {
                job: Mutex::new(&mut *self),
                source,
                version,
                expected,
            },
            version,
            &inputs,
        )
        .await?;
        self.progress.resolving.clear();
        self.progress.units = plan(registry.entries);
        self.changed = true;
        for u in &mut self.progress.units {
            if let Some(id) = u.source.or(u.entries[0].bound_channel_id) {
                u.position = self.port.position(id).await?;
                u.lower = u.position.and_then(|p| p.latest);
            }
        }
        for history in [false, true] {
            for i in 0..self.progress.units.len() {
                if !self.progress.units[i].finished {
                    if !history && self.attachments_mode == AttachmentsMode::Enabled {
                        self.reconcile(i).await?;
                    }
                    self.visit(source, i, history).await?;
                }
            }
        }
        Ok(())
    }
}

struct Guarded<'a, 'b, P, S> {
    job: Mutex<&'a mut Job<'b, P>>,
    source: &'a S,
    version: &'a str,
    expected: std::collections::BTreeMap<Username, ChannelId>,
}
impl<P: Executor> Job<'_, P> {
    async fn resolve_id_cached(
        &mut self,
        version: &str,
        source: &impl Source,
        id: ChannelId,
    ) -> Result<LookupResult, Error> {
        // Внутри одного прохода используем и временные отказы, в том числе
        // когда resolve_registry возвращается к ID после NotFound по имени.
        if let Some(result) = self.resolved_ids.get(&id) {
            return Ok(result.clone());
        }
        let target = AddressTarget::ChannelId(id);
        if let Some(cached) = self.port.resolution_lookup(version, &target).await?
            && cached.usable_with(source).await?
        {
            self.resolved_ids.insert(id, cached.result.clone());
            return Ok(cached.result);
        }
        let result = self
            .telegram(async || source.resolve_channel_id(id).await)
            .await?;
        self.port
            .remember_resolution(
                version,
                &target,
                &result,
                LookupOrigin::Rpc { expected: Some(id) },
            )
            .await?;
        self.resolved_ids.insert(id, result.clone());
        Ok(result)
    }

    async fn resolve_username_cached(
        &mut self,
        version: &str,
        source: &impl Source,
        name: &Username,
        expected: Option<ChannelId>,
    ) -> Result<LookupResult, Error> {
        let target = AddressTarget::Username(name.clone());
        let cached = self.port.resolution_lookup(version, &target).await?;
        if let Some(cached) = &cached
            && cached.usable_with(source).await?
        {
            return Ok(cached.result.clone());
        }
        // Источник уже имеет стабильный ID из реестра или локальной привязки.
        // Свежие сведения по ID с текущим именем позволяют избежать вызова
        // ResolveUsername, в том числе при смене версии реестра.
        // Если имя изменилось, проверяем адрес; resolve_registry всё равно
        // сопоставит новый результат с ранее установленным source_id.
        if let Some(id) = expected.or(cached.and_then(|lookup| lookup.bound_channel_id)) {
            let result = self.resolve_id_cached(version, source, id).await?;
            if let LookupResult::Channel(channel) = &result
                && channel.channel_id == id
                && channel.matches_username(name)
            {
                self.port
                    .remember_resolution(version, &target, &result, LookupOrigin::Alias(id))
                    .await?;
                return Ok(result);
            }
        }
        let result = self
            .telegram(async || source.resolve_username(name).await)
            .await?;
        self.port
            .remember_resolution(version, &target, &result, LookupOrigin::Rpc { expected })
            .await?;
        // ResolveUsername мог восстановить peer после отказа по ID. Учитываем
        // только фактического владельца и не меняем время проверки ID в БД.
        if let LookupResult::Channel(channel) = &result
            && let Some(previous) = self.resolved_ids.get_mut(&channel.channel_id)
            && !matches!(previous, LookupResult::Channel(_))
            && source.has_peer(channel.channel_id).await?
        {
            *previous = result.clone();
        }
        Ok(result)
    }
}
impl<P: Executor, S: Source> ChannelResolver for Guarded<'_, '_, P, S> {
    async fn resolve_username(&self, name: &Username) -> Result<LookupResult, Error> {
        self.job
            .lock()
            .await
            .resolve_username_cached(
                self.version,
                self.source,
                name,
                self.expected.get(name).copied(),
            )
            .await
    }
    async fn resolve_channel_id(&self, id: ChannelId) -> Result<LookupResult, Error> {
        self.job
            .lock()
            .await
            .resolve_id_cached(self.version, self.source, id)
            .await
    }
}

pub async fn execute(
    port: &mut impl Executor,
    version: &str,
    source: &impl Source,
) -> Result<(), Error> {
    execute_with_mode(port, version, source, AttachmentsMode::Enabled).await
}

pub async fn execute_with_mode(
    port: &mut impl Executor,
    version: &str,
    source: &impl Source,
    attachments_mode: AttachmentsMode,
) -> Result<(), Error> {
    let mut job = Job {
        port,
        resolved_ids: Default::default(),
        progress: Progress {
            attachments_mode,
            ..Progress::default()
        },
        attachments_mode,
        reconciled: Default::default(),
        last: Instant::now(),
        changed: false,
        page: None,
    };
    let status = match job.collect(version, source).await {
        Ok(()) => job.progress.finish(),
        Err(Error::Storage) => return Err(Error::Storage),
        Err(e) => {
            let p = &mut job.progress;
            let reason = *p.failure.get_or_insert(match e {
                Error::SessionInvalid => "session_invalid",
                Error::FloodWait(_) => "flood_wait_unknown",
                _ if p.units.is_empty() && p.resolving.is_empty() => "registry_unavailable",
                _ => "telegram_unavailable",
            });
            for u in &mut p.units {
                if !u.finished {
                    u.reason = Some(reason);
                    for pass in [&mut u.fresh, &mut u.history] {
                        if pass.start.is_some() && pass.end.is_none() {
                            pass.end = Some(source.now());
                        }
                    }
                }
            }
            Status::Failed
        }
    };
    job.save(status).await
}

#[cfg(test)]
mod tests;
