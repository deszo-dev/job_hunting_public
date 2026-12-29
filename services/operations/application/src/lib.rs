//! Порты и сценарии Operations Service.
mod apply_snapshot;
pub use apply_snapshot::*;
pub mod read;
use chrono::{SubsecRound, Utc};
use operations_domain::*;
pub use read::*;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Creation {
    Created(OperationId),
    Replay(OperationId),
    Conflict(OperationId),
}
impl Creation {
    pub fn id(self) -> OperationId {
        match self {
            Self::Created(id) | Self::Replay(id) | Self::Conflict(id) => id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageError {
    Unavailable,
    InvalidData,
    NotFound,
}
impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "operations storage: {self:?}")
    }
}
impl std::error::Error for StorageError {}
pub type Stored<T> = Result<T, StorageError>;

/// Передавать только из подтверждённого ответа PreventExecution.prevented.
pub struct Prevented(pub OperationId);
pub trait ReadOperations: Send + Sync {
    fn get(&self, id: OperationId) -> impl Future<Output = Stored<Option<Operation>>> + Send;
    fn by_request(
        &self,
        request: &RequestId,
    ) -> impl Future<Output = Stored<Option<Operation>>> + Send;
    fn active(&self) -> impl Future<Output = Stored<Option<Operation>>> + Send;
    fn history(
        &self,
        before: Option<Cursor>,
        limit: u32,
    ) -> impl Future<Output = Stored<Vec<Operation>>> + Send;
}
pub trait WriteOperations: Send + Sync {
    fn create(&self, launch: Launch) -> impl Future<Output = Stored<Creation>> + Send;
    fn mark_published(
        &self,
        id: OperationId,
        at: Timestamp,
    ) -> impl Future<Output = Stored<()>> + Send;
    /// false — повтор, старая ревизия или уже сохранённый итог.
    fn apply(
        &self,
        id: OperationId,
        snapshot: Snapshot,
    ) -> impl Future<Output = Stored<bool>> + Send;
    fn interrupt(
        &self,
        id: OperationId,
        confirmation: Prevented,
        at: Timestamp,
    ) -> impl Future<Output = Stored<bool>> + Send;
}

pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        Utc::now()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PortError {
    Unavailable,
    DeadlineExceeded,
    InvalidResponse,
    Remote { code: i32, message: String },
}

impl std::fmt::Display for PortError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable => write!(f, "unavailable"),
            Self::DeadlineExceeded => write!(f, "deadline exceeded"),
            Self::InvalidResponse => write!(f, "invalid response"),
            Self::Remote { code, .. } => write!(f, "remote error {code}"),
        }
    }
}

impl std::error::Error for PortError {}

pub trait RegistryClient: Send + Sync {
    fn get_version(&self) -> impl Future<Output = Result<RegistryVersion, PortError>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadCommand {
    pub operation_id: OperationId,
    pub registry_version: RegistryVersion,
    pub message_id: Uuid,
    pub created_at: Timestamp,
    pub expires_at: Timestamp,
}

impl From<&Operation> for LoadCommand {
    fn from(op: &Operation) -> Self {
        Self {
            operation_id: op.launch.id,
            registry_version: op.launch.registry.clone(),
            message_id: op.launch.message_id,
            created_at: op.launch.created_at,
            expires_at: op.expires_at,
        }
    }
}

pub trait CommandPublisher: Send + Sync {
    fn publish_load(
        &self,
        command: &LoadCommand,
    ) -> impl Future<Output = Result<(), PortError>> + Send;
}

pub enum Prevention {
    Prevented(Prevented),
    Active,
    Finished(Snapshot),
}

pub trait ExecutorControl: Send + Sync {
    fn prevent_execution(
        &self,
        id: OperationId,
    ) -> impl Future<Output = Result<Prevention, PortError>> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateError {
    InvalidArgument(&'static str),
    AlreadyExists { active_id: OperationId },
    Unavailable(&'static str),
    DeadlineExceeded(&'static str),
    Remote { code: i32, message: String },
    Internal(&'static str),
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidArgument(msg)
            | Self::Unavailable(msg)
            | Self::DeadlineExceeded(msg)
            | Self::Internal(msg) => write!(f, "{msg}"),
            Self::AlreadyExists { active_id } => {
                write!(f, "активная выгрузка уже запущена: {}", active_id.0)
            }
            Self::Remote { code, .. } => write!(f, "remote error {code}"),
        }
    }
}

impl std::error::Error for CreateError {}

impl From<StorageError> for CreateError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::Unavailable => Self::Unavailable("хранилище операций недоступно"),
            StorageError::InvalidData => Self::InvalidArgument("некорректные данные операции"),
            StorageError::NotFound => Self::Internal("операция не найдена после фиксации"),
        }
    }
}

impl From<PortError> for CreateError {
    fn from(err: PortError) -> Self {
        match err {
            PortError::Unavailable => Self::Unavailable("реестр источников недоступен"),
            PortError::DeadlineExceeded => {
                Self::DeadlineExceeded("истёк срок ожидания ответа реестра")
            }
            PortError::InvalidResponse => Self::Internal("некорректный ответ реестра источников"),
            PortError::Remote { code, message } => Self::Remote { code, message },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryOutcome {
    NothingPending,
    Published(OperationId),
    Expired(OperationId),
    PublishFailed(OperationId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterruptError {
    NotFound,
    AlreadyActive,
    Unavailable(&'static str),
    DeadlineExceeded(&'static str),
    Remote { code: i32, message: String },
    Internal(&'static str),
}

impl std::fmt::Display for InterruptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "операция не найдена"),
            Self::AlreadyActive => write!(f, "исполнитель подтвердил активную работу"),
            Self::Unavailable(msg) | Self::DeadlineExceeded(msg) | Self::Internal(msg) => {
                write!(f, "{msg}")
            }
            Self::Remote { code, .. } => write!(f, "remote error {code}"),
        }
    }
}

impl std::error::Error for InterruptError {}

impl From<StorageError> for InterruptError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::Unavailable => Self::Unavailable("хранилище операций недоступно"),
            StorageError::InvalidData => Self::Internal("некорректные данные операции"),
            StorageError::NotFound => Self::NotFound,
        }
    }
}

impl From<PortError> for InterruptError {
    fn from(err: PortError) -> Self {
        match err {
            PortError::Unavailable => Self::Unavailable("исполнитель недоступен"),
            PortError::DeadlineExceeded => {
                Self::DeadlineExceeded("истёк срок ожидания ответа исполнителя")
            }
            PortError::InvalidResponse => Self::Internal("некорректный ответ исполнителя"),
            PortError::Remote { code, message } => Self::Remote { code, message },
        }
    }
}

pub struct OperationsService<S, R, P, E, C = SystemClock> {
    store: S,
    registry: R,
    publisher: P,
    executor: E,
    clock: C,
}

fn truncate_micros(ts: Timestamp) -> Timestamp {
    ts.trunc_subsecs(6)
}

impl<S, R, P, E, C> OperationsService<S, R, P, E, C>
where
    S: ReadOperations + WriteOperations,
    R: RegistryClient,
    P: CommandPublisher,
    E: ExecutorControl,
    C: Clock,
{
    pub fn new(store: S, registry: R, publisher: P, executor: E, clock: C) -> Self {
        Self {
            store,
            registry,
            publisher,
            executor,
            clock,
        }
    }

    pub fn now(&self) -> Timestamp {
        self.clock.now()
    }

    /// Ошибку публикации клиенту не возвращаем: операция уже зафиксирована и восстановится фоном.
    async fn try_publish_if_needed(&self, op: &Operation) {
        if !op.needs_publish(self.clock.now()) {
            return;
        }
        let command = LoadCommand::from(op);
        if self.publisher.publish_load(&command).await.is_ok() {
            let _ = self
                .store
                .mark_published(op.launch.id, truncate_micros(self.clock.now()))
                .await;
        }
    }

    pub async fn create_operation(
        &self,
        request: RequestId,
        executor: &str,
        operation_type: &str,
    ) -> Result<OperationId, CreateError> {
        if executor != EXECUTOR || operation_type != OPERATION_TYPE {
            return Err(CreateError::InvalidArgument(
                "неподдерживаемые executor или operation_type",
            ));
        }
        if !request.is_valid() {
            return Err(CreateError::InvalidArgument(
                "request_id должен содержать от 1 до 2048 байт UTF-8",
            ));
        }

        if let Some(existing) = self.store.by_request(&request).await? {
            self.try_publish_if_needed(&existing).await;
            return Ok(existing.launch.id);
        }

        if let Some(active) = self.store.active().await? {
            if active.launch.request == request {
                self.try_publish_if_needed(&active).await;
                return Ok(active.launch.id);
            }
            if let Some(existing) = self.store.by_request(&request).await? {
                self.try_publish_if_needed(&existing).await;
                return Ok(existing.launch.id);
            }
            return Err(CreateError::AlreadyExists {
                active_id: active.launch.id,
            });
        }

        let registry = self.registry.get_version().await?;
        if registry.0.is_empty() {
            return Err(CreateError::Internal("пустая версия реестра источников"));
        }

        let launch = Launch {
            id: OperationId(Uuid::new_v4()),
            request,
            registry,
            message_id: Uuid::new_v4(),
            created_at: truncate_micros(self.clock.now()),
        };

        let id = match self.store.create(launch).await? {
            Creation::Created(id) | Creation::Replay(id) => id,
            Creation::Conflict(active_id) => return Err(CreateError::AlreadyExists { active_id }),
        };

        let persisted = self
            .store
            .get(id)
            .await?
            .ok_or(CreateError::Internal("операция не найдена после фиксации"))?;
        self.try_publish_if_needed(&persisted).await;
        Ok(id)
    }

    pub async fn recover_unpublished(&self) -> Stored<RecoveryOutcome> {
        let Some(op) = self.store.active().await? else {
            return Ok(RecoveryOutcome::NothingPending);
        };
        if op.snapshot.status != Status::Pending || op.command_published_at.is_some() {
            return Ok(RecoveryOutcome::NothingPending);
        }
        if self.clock.now() >= op.expires_at {
            return Ok(RecoveryOutcome::Expired(op.launch.id));
        }
        let command = LoadCommand::from(&op);
        if self.publisher.publish_load(&command).await.is_err() {
            return Ok(RecoveryOutcome::PublishFailed(op.launch.id));
        }
        self.store
            .mark_published(op.launch.id, truncate_micros(self.clock.now()))
            .await?;
        Ok(RecoveryOutcome::Published(op.launch.id))
    }

    pub async fn interrupt_operation(&self, id: OperationId) -> Result<Operation, InterruptError> {
        let op = self.store.get(id).await?.ok_or(InterruptError::NotFound)?;
        if op.snapshot.status.is_final() {
            return Ok(op);
        }

        match self.executor.prevent_execution(id).await? {
            Prevention::Prevented(confirmation) => {
                self.store
                    .interrupt(id, confirmation, truncate_micros(self.clock.now()))
                    .await?;
            }
            Prevention::Active => return Err(InterruptError::AlreadyActive),
            Prevention::Finished(snapshot) => {
                self.store.apply(id, snapshot).await?;
            }
        }

        let updated = self.store.get(id).await?.ok_or(InterruptError::NotFound)?;
        if !updated.snapshot.status.is_final() {
            return Err(InterruptError::Internal("терминальный итог не применён"));
        }
        Ok(updated)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use std::sync::{Arc, Mutex};

    type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

    #[derive(Clone)]
    struct FakeClock(Arc<Mutex<Timestamp>>);

    impl FakeClock {
        fn new(at: Timestamp) -> Self {
            Self(Arc::new(Mutex::new(at)))
        }
        fn advance(&self, delta: Duration) -> TestResult {
            let mut guard = self.0.lock().map_err(|_| "clock lock")?;
            *guard += delta;
            Ok(())
        }
    }

    impl Clock for FakeClock {
        fn now(&self) -> Timestamp {
            self.0.lock().map(|g| *g).unwrap_or(Timestamp::UNIX_EPOCH)
        }
    }

    #[derive(Clone, Default)]
    struct FakeStore(Arc<Mutex<Vec<Operation>>>);

    impl FakeStore {
        fn all(&self) -> Vec<Operation> {
            self.0.lock().map(|g| g.clone()).unwrap_or_default()
        }
    }

    impl ReadOperations for FakeStore {
        async fn get(&self, id: OperationId) -> Stored<Option<Operation>> {
            let ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            Ok(ops.iter().find(|o| o.launch.id == id).cloned())
        }

        async fn by_request(&self, request: &RequestId) -> Stored<Option<Operation>> {
            if !request.is_valid() {
                return Err(StorageError::InvalidData);
            }
            let ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            Ok(ops.iter().find(|o| &o.launch.request == request).cloned())
        }

        async fn active(&self) -> Stored<Option<Operation>> {
            let ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            Ok(ops.iter().find(|o| !o.snapshot.status.is_final()).cloned())
        }

        async fn history(&self, _before: Option<Cursor>, limit: u32) -> Stored<Vec<Operation>> {
            let ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            Ok(ops.iter().take(limit as usize).cloned().collect())
        }
    }

    impl WriteOperations for FakeStore {
        async fn create(&self, launch: Launch) -> Stored<Creation> {
            if !launch.is_valid() {
                return Err(StorageError::InvalidData);
            }
            let mut ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            if let Some(op) = ops.iter().find(|o| o.launch.request == launch.request) {
                return Ok(Creation::Replay(op.launch.id));
            }
            if let Some(op) = ops.iter().find(|o| !o.snapshot.status.is_final()) {
                return Ok(Creation::Conflict(op.launch.id));
            }
            let id = launch.id;
            let created_at = launch.created_at;
            ops.push(Operation {
                launch,
                expires_at: created_at + Duration::hours(24),
                command_published_at: None,
                snapshot: Snapshot {
                    status: Status::Pending,
                    revision: 0,
                    observed_at: created_at,
                    started_at: None,
                    finished_at: None,
                    processed: 0,
                    total: None,
                    details: None,
                    error: None,
                },
            });
            Ok(Creation::Created(id))
        }

        async fn mark_published(&self, id: OperationId, at: Timestamp) -> Stored<()> {
            let mut ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            let op = ops
                .iter_mut()
                .find(|o| o.launch.id == id)
                .ok_or(StorageError::NotFound)?;
            if op.command_published_at.is_none() {
                op.command_published_at = Some(at);
            }
            Ok(())
        }

        async fn apply(&self, id: OperationId, snapshot: Snapshot) -> Stored<bool> {
            let mut ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            let op = ops
                .iter_mut()
                .find(|o| o.launch.id == id)
                .ok_or(StorageError::NotFound)?;
            if op
                .snapshot
                .status
                .accepts(op.snapshot.revision, snapshot.status, snapshot.revision)
            {
                op.snapshot = snapshot;
                Ok(true)
            } else {
                Ok(false)
            }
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
            let mut ops = self.0.lock().map_err(|_| StorageError::Unavailable)?;
            let op = ops
                .iter_mut()
                .find(|o| o.launch.id == id)
                .ok_or(StorageError::NotFound)?;
            if op.snapshot.status.is_final() {
                return Ok(false);
            }
            op.snapshot.status = Status::Interrupted;
            op.snapshot.finished_at = Some(at);
            op.snapshot.observed_at = at;
            Ok(true)
        }
    }

    struct RegistryState {
        result: Result<RegistryVersion, PortError>,
        calls: usize,
    }

    #[derive(Clone)]
    struct FakeRegistry(Arc<Mutex<RegistryState>>);

    impl FakeRegistry {
        fn new(version: &str) -> Self {
            Self(Arc::new(Mutex::new(RegistryState {
                result: Ok(RegistryVersion(version.into())),
                calls: 0,
            })))
        }
        fn set(&self, result: Result<RegistryVersion, PortError>) -> TestResult {
            let mut guard = self.0.lock().map_err(|_| "registry lock")?;
            guard.result = result;
            Ok(())
        }
        fn calls(&self) -> usize {
            self.0.lock().map(|g| g.calls).unwrap_or(0)
        }
    }

    impl RegistryClient for FakeRegistry {
        async fn get_version(&self) -> Result<RegistryVersion, PortError> {
            let mut guard = self.0.lock().map_err(|_| PortError::Unavailable)?;
            guard.calls += 1;
            guard.result.clone()
        }
    }

    struct PublisherState {
        fail: bool,
        commands: Vec<LoadCommand>,
    }

    #[derive(Clone)]
    struct FakePublisher(Arc<Mutex<PublisherState>>);

    impl FakePublisher {
        fn new() -> Self {
            Self(Arc::new(Mutex::new(PublisherState {
                fail: false,
                commands: Vec::new(),
            })))
        }
        fn set_fail(&self, fail: bool) -> TestResult {
            self.0.lock().map_err(|_| "pub lock")?.fail = fail;
            Ok(())
        }
        fn commands(&self) -> Vec<LoadCommand> {
            self.0
                .lock()
                .map(|g| g.commands.clone())
                .unwrap_or_default()
        }
    }

    impl CommandPublisher for FakePublisher {
        async fn publish_load(&self, command: &LoadCommand) -> Result<(), PortError> {
            let mut guard = self.0.lock().map_err(|_| PortError::Unavailable)?;
            if guard.fail {
                return Err(PortError::Unavailable);
            }
            guard.commands.push(command.clone());
            Ok(())
        }
    }

    enum ExecutorReply {
        Prevented,
        Active,
        Finished(Snapshot),
        Err(PortError),
    }

    struct ExecutorState {
        reply: ExecutorReply,
        calls: usize,
    }

    #[derive(Clone)]
    struct FakeExecutor(Arc<Mutex<ExecutorState>>);

    impl FakeExecutor {
        fn new(reply: ExecutorReply) -> Self {
            Self(Arc::new(Mutex::new(ExecutorState { reply, calls: 0 })))
        }
        fn set(&self, reply: ExecutorReply) -> TestResult {
            self.0.lock().map_err(|_| "exec lock")?.reply = reply;
            Ok(())
        }
        fn calls(&self) -> usize {
            self.0.lock().map(|g| g.calls).unwrap_or(0)
        }
    }

    impl ExecutorControl for FakeExecutor {
        async fn prevent_execution(&self, id: OperationId) -> Result<Prevention, PortError> {
            let mut guard = self.0.lock().map_err(|_| PortError::Unavailable)?;
            guard.calls += 1;
            match &guard.reply {
                ExecutorReply::Prevented => Ok(Prevention::Prevented(Prevented(id))),
                ExecutorReply::Active => Ok(Prevention::Active),
                ExecutorReply::Finished(snapshot) => Ok(Prevention::Finished(snapshot.clone())),
                ExecutorReply::Err(err) => Err(err.clone()),
            }
        }
    }

    fn finished_snapshot(at: Timestamp, status: Status, revision: u64) -> Snapshot {
        Snapshot {
            status,
            revision,
            observed_at: at,
            started_at: Some(at),
            finished_at: Some(at),
            processed: 5,
            total: Some(5),
            details: None,
            error: None,
        }
    }

    #[tokio::test]
    async fn create_replay_conflict_and_registry_failure() -> TestResult {
        let now = Timestamp::UNIX_EPOCH + Duration::seconds(100);
        let store = FakeStore::default();
        let registry = FakeRegistry::new("v1");
        let publisher = FakePublisher::new();
        let executor = FakeExecutor::new(ExecutorReply::Prevented);
        let clock = FakeClock::new(now);
        let svc = OperationsService::new(
            store.clone(),
            registry.clone(),
            publisher.clone(),
            executor.clone(),
            clock.clone(),
        );

        assert_eq!(
            svc.create_operation(RequestId("r1".into()), "other", "load")
                .await,
            Err(CreateError::InvalidArgument(
                "неподдерживаемые executor или operation_type"
            ))
        );
        assert_eq!(
            svc.create_operation(RequestId(String::new()), EXECUTOR, OPERATION_TYPE)
                .await,
            Err(CreateError::InvalidArgument(
                "request_id должен содержать от 1 до 2048 байт UTF-8"
            ))
        );

        registry.set(Err(PortError::Unavailable))?;
        assert!(matches!(
            svc.create_operation(RequestId("r-fail".into()), EXECUTOR, OPERATION_TYPE)
                .await,
            Err(CreateError::Unavailable(_))
        ));
        assert!(store.all().is_empty());

        registry.set(Ok(RegistryVersion("v1".into())))?;
        let id = svc
            .create_operation(RequestId("r1".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        assert_eq!(registry.calls(), 2);
        assert_eq!(publisher.commands().len(), 1);
        let op = store.get(id).await?.ok_or("missing")?;
        assert_eq!(op.launch.registry, RegistryVersion("v1".into()));
        assert_eq!(op.expires_at, now + Duration::hours(24));
        assert_eq!(op.command_published_at, Some(now));

        // Повтор при изменившемся реестре не запрашивает новую версию и не публикует повторно.
        registry.set(Ok(RegistryVersion("v2".into())))?;
        let replayed = svc
            .create_operation(RequestId("r1".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        assert_eq!(replayed, id);
        assert_eq!(registry.calls(), 2);
        assert_eq!(publisher.commands().len(), 1);

        // Другой запрос при активной операции получает ALREADY_EXISTS с её ID.
        assert_eq!(
            svc.create_operation(RequestId("r2".into()), EXECUTOR, OPERATION_TYPE)
                .await,
            Err(CreateError::AlreadyExists { active_id: id })
        );
        assert_eq!(registry.calls(), 2);

        // После завершения повтор старого request_id всё равно возвращает исходный ID.
        let done = svc.interrupt_operation(id).await?;
        assert_eq!(done.snapshot.status, Status::Interrupted);
        let after_finish = svc
            .create_operation(RequestId("r1".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        assert_eq!(after_finish, id);
        assert_eq!(registry.calls(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn recovery_keeps_original_message_id_and_respects_expiry() -> TestResult {
        let now = Timestamp::UNIX_EPOCH + Duration::seconds(10);
        let store = FakeStore::default();
        let registry = FakeRegistry::new("v1");
        let publisher = FakePublisher::new();
        let executor = FakeExecutor::new(ExecutorReply::Prevented);
        let clock = FakeClock::new(now);
        let svc = OperationsService::new(
            store.clone(),
            registry,
            publisher.clone(),
            executor,
            clock.clone(),
        );

        publisher.set_fail(true)?;
        let id = svc
            .create_operation(RequestId("r-pub-fail".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        let before = store.get(id).await?.ok_or("missing")?;
        assert_eq!(before.command_published_at, None);
        assert_eq!(
            svc.recover_unpublished().await?,
            RecoveryOutcome::PublishFailed(id)
        );

        clock.advance(Duration::seconds(30))?;
        publisher.set_fail(false)?;
        assert_eq!(
            svc.recover_unpublished().await?,
            RecoveryOutcome::Published(id)
        );
        let cmds = publisher.commands();
        assert_eq!(cmds.len(), 1);
        assert_eq!(cmds[0].operation_id, id);
        assert_eq!(cmds[0].message_id, before.launch.message_id);
        assert_eq!(cmds[0].created_at, before.launch.created_at);
        assert_eq!(cmds[0].expires_at, before.expires_at);
        assert_eq!(
            store.get(id).await?.ok_or("missing")?.command_published_at,
            Some(now + Duration::seconds(30))
        );
        assert_eq!(
            svc.recover_unpublished().await?,
            RecoveryOutcome::NothingPending
        );

        // Истечение срока 24 часа: не публикуем и не продлеваем.
        let _ = svc.interrupt_operation(id).await?;
        publisher.set_fail(true)?;
        let id2 = svc
            .create_operation(RequestId("r-expired".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        let exp_before = store.get(id2).await?.ok_or("missing")?.expires_at;
        clock.advance(Duration::hours(24))?;
        publisher.set_fail(false)?;
        assert_eq!(
            svc.recover_unpublished().await?,
            RecoveryOutcome::Expired(id2)
        );
        assert_eq!(publisher.commands().len(), 1);
        let after = store.get(id2).await?.ok_or("missing")?;
        assert_eq!(after.expires_at, exp_before);
        assert_eq!(after.command_published_at, None);
        Ok(())
    }

    #[tokio::test]
    async fn interrupt_guards_active_unavailable_and_final() -> TestResult {
        let now = Timestamp::UNIX_EPOCH + Duration::seconds(50);
        let store = FakeStore::default();
        let registry = FakeRegistry::new("v1");
        let publisher = FakePublisher::new();
        let executor = FakeExecutor::new(ExecutorReply::Err(PortError::Unavailable));
        let clock = FakeClock::new(now);
        let svc = OperationsService::new(
            store.clone(),
            registry,
            publisher,
            executor.clone(),
            clock.clone(),
        );

        assert_eq!(
            svc.interrupt_operation(OperationId(Uuid::new_v4())).await,
            Err(InterruptError::NotFound)
        );

        let id = svc
            .create_operation(RequestId("r-int".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        assert!(matches!(
            svc.interrupt_operation(id).await,
            Err(InterruptError::Unavailable(_))
        ));
        assert_eq!(
            store.get(id).await?.ok_or("missing")?.snapshot.status,
            Status::Pending
        );

        executor.set(ExecutorReply::Err(PortError::DeadlineExceeded))?;
        assert!(matches!(
            svc.interrupt_operation(id).await,
            Err(InterruptError::DeadlineExceeded(_))
        ));
        assert_eq!(
            store.get(id).await?.ok_or("missing")?.snapshot.status,
            Status::Pending
        );

        executor.set(ExecutorReply::Active)?;
        assert_eq!(
            svc.interrupt_operation(id).await,
            Err(InterruptError::AlreadyActive)
        );
        assert_eq!(
            store.get(id).await?.ok_or("missing")?.snapshot.status,
            Status::Pending
        );

        executor.set(ExecutorReply::Prevented)?;
        let done = svc.interrupt_operation(id).await?;
        assert_eq!(done.snapshot.status, Status::Interrupted);

        // Поздний снимок после ручного завершения не откатывает статус.
        assert!(
            !store
                .apply(id, finished_snapshot(now, Status::Completed, 99))
                .await?
        );

        // Повтор interrupt на терминальной операции не вызывает исполнителя.
        let calls_before = executor.calls();
        let replay = svc.interrupt_operation(id).await?;
        assert_eq!(replay.snapshot.status, Status::Interrupted);
        assert_eq!(executor.calls(), calls_before);

        // Ветка Finished применяет фактический терминальный снимок.
        let id2 = svc
            .create_operation(RequestId("r-fin".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        let snap = finished_snapshot(now + Duration::seconds(5), Status::Completed, 3);
        executor.set(ExecutorReply::Finished(snap.clone()))?;
        let finished = svc.interrupt_operation(id2).await?;
        assert_eq!(finished.snapshot, snap);
        Ok(())
    }

    #[tokio::test]
    async fn create_race_resolves_replay_instead_of_conflict() -> TestResult {
        struct RacingStore {
            inner: FakeStore,
            inject: Mutex<Option<Vec<Operation>>>,
        }

        impl ReadOperations for RacingStore {
            async fn get(&self, id: OperationId) -> Stored<Option<Operation>> {
                self.inner.get(id).await
            }
            async fn by_request(&self, request: &RequestId) -> Stored<Option<Operation>> {
                self.inner.by_request(request).await
            }
            async fn active(&self) -> Stored<Option<Operation>> {
                if let Some(ops) = self
                    .inject
                    .lock()
                    .map_err(|_| StorageError::Unavailable)?
                    .take()
                {
                    let mut guard = self.inner.0.lock().map_err(|_| StorageError::Unavailable)?;
                    guard.extend(ops);
                }
                self.inner.active().await
            }
            async fn history(&self, before: Option<Cursor>, limit: u32) -> Stored<Vec<Operation>> {
                self.inner.history(before, limit).await
            }
        }

        impl WriteOperations for RacingStore {
            async fn create(&self, launch: Launch) -> Stored<Creation> {
                self.inner.create(launch).await
            }
            async fn mark_published(&self, id: OperationId, at: Timestamp) -> Stored<()> {
                self.inner.mark_published(id, at).await
            }
            async fn apply(&self, id: OperationId, snapshot: Snapshot) -> Stored<bool> {
                self.inner.apply(id, snapshot).await
            }
            async fn interrupt(
                &self,
                id: OperationId,
                confirmation: Prevented,
                at: Timestamp,
            ) -> Stored<bool> {
                self.inner.interrupt(id, confirmation, at).await
            }
        }

        let now = Timestamp::UNIX_EPOCH + Duration::seconds(20);
        let clock = FakeClock::new(now);

        // Кейс 1: между первым by_request и active тот же ключ создал активную операцию.
        let id1 = OperationId(Uuid::new_v4());
        let same_active = Operation {
            launch: Launch {
                id: id1,
                request: RequestId("r-race".into()),
                registry: RegistryVersion("v1".into()),
                message_id: Uuid::new_v4(),
                created_at: now,
            },
            expires_at: now + Duration::hours(24),
            command_published_at: Some(now),
            snapshot: Snapshot {
                status: Status::Running,
                revision: 1,
                observed_at: now,
                started_at: Some(now),
                finished_at: None,
                processed: 0,
                total: None,
                details: None,
                error: None,
            },
        };
        let store1 = RacingStore {
            inner: FakeStore::default(),
            inject: Mutex::new(Some(vec![same_active])),
        };
        let registry1 = FakeRegistry::new("v2");
        let svc1 = OperationsService::new(
            store1,
            registry1.clone(),
            FakePublisher::new(),
            FakeExecutor::new(ExecutorReply::Prevented),
            clock.clone(),
        );
        let got1 = svc1
            .create_operation(RequestId("r-race".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        assert_eq!(got1, id1);
        assert_eq!(registry1.calls(), 0);

        // Кейс 2: тот же ключ успел завершиться, а другой ключ уже создал следующую активную операцию.
        let finished_id = OperationId(Uuid::new_v4());
        let other_active_id = OperationId(Uuid::new_v4());
        let same_finished = Operation {
            launch: Launch {
                id: finished_id,
                request: RequestId("r-race-2".into()),
                registry: RegistryVersion("v1".into()),
                message_id: Uuid::new_v4(),
                created_at: now,
            },
            expires_at: now + Duration::hours(24),
            command_published_at: Some(now),
            snapshot: finished_snapshot(now, Status::Completed, 2),
        };
        let other_active = Operation {
            launch: Launch {
                id: other_active_id,
                request: RequestId("r-other".into()),
                registry: RegistryVersion("v2".into()),
                message_id: Uuid::new_v4(),
                created_at: now + Duration::seconds(1),
            },
            expires_at: now + Duration::hours(24),
            command_published_at: Some(now),
            snapshot: Snapshot {
                status: Status::Running,
                revision: 1,
                observed_at: now,
                started_at: Some(now),
                finished_at: None,
                processed: 0,
                total: None,
                details: None,
                error: None,
            },
        };
        let store2 = RacingStore {
            inner: FakeStore::default(),
            inject: Mutex::new(Some(vec![same_finished, other_active])),
        };
        let registry2 = FakeRegistry::new("v3");
        let svc2 = OperationsService::new(
            store2,
            registry2.clone(),
            FakePublisher::new(),
            FakeExecutor::new(ExecutorReply::Prevented),
            clock,
        );
        let got2 = svc2
            .create_operation(RequestId("r-race-2".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        assert_eq!(got2, finished_id);
        assert_eq!(registry2.calls(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn interrupt_rejects_stale_finished_snapshot() -> TestResult {
        let now = Timestamp::UNIX_EPOCH + Duration::seconds(70);
        let store = FakeStore::default();
        let executor = FakeExecutor::new(ExecutorReply::Prevented);
        let svc = OperationsService::new(
            store.clone(),
            FakeRegistry::new("v1"),
            FakePublisher::new(),
            executor.clone(),
            FakeClock::new(now),
        );
        let id = svc
            .create_operation(RequestId("r-stale-fin".into()), EXECUTOR, OPERATION_TYPE)
            .await?;
        let running = Snapshot {
            status: Status::Running,
            revision: 5,
            observed_at: now,
            started_at: Some(now),
            finished_at: None,
            processed: 3,
            total: Some(10),
            details: None,
            error: None,
        };
        assert!(store.apply(id, running.clone()).await?);
        executor.set(ExecutorReply::Finished(finished_snapshot(
            now + Duration::seconds(1),
            Status::Completed,
            3,
        )))?;
        assert_eq!(
            svc.interrupt_operation(id).await,
            Err(InterruptError::Internal("терминальный итог не применён"))
        );
        assert_eq!(store.get(id).await?.ok_or("missing")?.snapshot, running);
        Ok(())
    }
}
