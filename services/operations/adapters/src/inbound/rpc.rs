//! Обработчики Core NATS Request/Reply и цикл восстановления публикаций.
use crate::proto::{operation_id_to_proto, operation_to_proto, parse_operation_id, pb_error};
use async_nats::{Client, Subscriber};
use contracts::{
    common::v1::{Error as PbError, ErrorCode},
    operations::v1::{
        CreateOperationRequest, CreateOperationResponse, InterruptOperationRequest,
        InterruptOperationResponse, interrupt_operation_response::Result as InterruptResult,
    },
};
use futures_util::StreamExt;
use operations_application::{
    Clock, CommandPublisher, CreateError, ExecutorControl, InterruptError, OperationsService,
    ReadOperations, RecoveryOutcome, RegistryClient, WriteOperations,
};
use operations_domain::RequestId;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

pub const CREATE_OPERATION_SUBJECT: &str = "rpc.operations.v1.create";
pub const INTERRUPT_OPERATION_SUBJECT: &str = "rpc.operations.v1.interrupt";

pub async fn subscribe_create(client: &Client) -> Result<Subscriber, messaging::Error> {
    client
        .subscribe(CREATE_OPERATION_SUBJECT)
        .await
        .map_err(|_| messaging::Error::Transport("subscribe_create"))
}

pub async fn subscribe_interrupt(client: &Client) -> Result<Subscriber, messaging::Error> {
    client
        .subscribe(INTERRUPT_OPERATION_SUBJECT)
        .await
        .map_err(|_| messaging::Error::Transport("subscribe_interrupt"))
}

fn map_create_error(err: CreateError) -> (PbError, Option<contracts::common::v1::OperationId>) {
    match err {
        CreateError::InvalidArgument(msg) => (pb_error(ErrorCode::InvalidArgument, msg), None),
        CreateError::AlreadyExists { active_id } => (
            pb_error(ErrorCode::AlreadyExists, "активная выгрузка уже запущена"),
            Some(operation_id_to_proto(active_id)),
        ),
        CreateError::Unavailable(msg) => (pb_error(ErrorCode::Unavailable, msg), None),
        CreateError::DeadlineExceeded(msg) => (pb_error(ErrorCode::DeadlineExceeded, msg), None),
        CreateError::Remote { code, message } => (PbError { code, message }, None),
        CreateError::Internal(msg) => (pb_error(ErrorCode::Internal, msg), None),
    }
}

fn map_interrupt_error(err: InterruptError) -> PbError {
    match err {
        InterruptError::NotFound => pb_error(ErrorCode::NotFound, "операция не найдена"),
        InterruptError::AlreadyActive => pb_error(
            ErrorCode::AlreadyExists,
            "исполнитель подтвердил активную работу",
        ),
        InterruptError::Unavailable(msg) => pb_error(ErrorCode::Unavailable, msg),
        InterruptError::DeadlineExceeded(msg) => pb_error(ErrorCode::DeadlineExceeded, msg),
        InterruptError::Remote { code, message } => PbError { code, message },
        InterruptError::Internal(msg) => pb_error(ErrorCode::Internal, msg),
    }
}

async fn handle_create<S, R, P, E, C>(
    service: &OperationsService<S, R, P, E, C>,
    payload: &[u8],
) -> CreateOperationResponse
where
    S: ReadOperations + WriteOperations,
    R: RegistryClient,
    P: CommandPublisher,
    E: ExecutorControl,
    C: Clock,
{
    let req: CreateOperationRequest = match messaging::decode(payload) {
        Ok(req) => req,
        Err(_) => {
            return CreateOperationResponse {
                error: Some(pb_error(
                    ErrorCode::InvalidArgument,
                    "некорректный Protobuf CreateOperationRequest",
                )),
                ..Default::default()
            };
        }
    };
    let Some(request_id) = req.request_id.map(|r| RequestId(r.value)) else {
        return CreateOperationResponse {
            error: Some(pb_error(
                ErrorCode::InvalidArgument,
                "отсутствует request_id",
            )),
            ..Default::default()
        };
    };
    match service
        .create_operation(request_id, &req.executor, &req.operation_type)
        .await
    {
        Ok(id) => CreateOperationResponse {
            operation_id: Some(operation_id_to_proto(id)),
            ..Default::default()
        },
        Err(err) => {
            let (error, active_operation_id) = map_create_error(err);
            CreateOperationResponse {
                error: Some(error),
                active_operation_id,
                ..Default::default()
            }
        }
    }
}

async fn handle_interrupt<S, R, P, E, C>(
    service: &OperationsService<S, R, P, E, C>,
    payload: &[u8],
) -> InterruptOperationResponse
where
    S: ReadOperations + WriteOperations,
    R: RegistryClient,
    P: CommandPublisher,
    E: ExecutorControl,
    C: Clock,
{
    let req: InterruptOperationRequest = match messaging::decode(payload) {
        Ok(req) => req,
        Err(_) => {
            return InterruptOperationResponse {
                result: Some(InterruptResult::Error(pb_error(
                    ErrorCode::InvalidArgument,
                    "некорректный Protobuf InterruptOperationRequest",
                ))),
            };
        }
    };
    let id = match parse_operation_id(req.operation_id.as_ref()) {
        Ok(id) => id,
        Err(_) => {
            return InterruptOperationResponse {
                result: Some(InterruptResult::Error(pb_error(
                    ErrorCode::InvalidArgument,
                    "invalid operation_id",
                ))),
            };
        }
    };
    let result = match service.interrupt_operation(id).await {
        Ok(op) => InterruptResult::Operation(Box::new(operation_to_proto(
            &operations_application::OperationView {
                is_stale: op.is_stale(service.now()),
                operation: op,
            },
        ))),
        Err(err) => InterruptResult::Error(map_interrupt_error(err)),
    };
    InterruptOperationResponse {
        result: Some(result),
    }
}

pub async fn serve_create<S, R, P, E, C>(
    client: Client,
    mut subscriber: Subscriber,
    service: Arc<OperationsService<S, R, P, E, C>>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: ReadOperations + WriteOperations,
    R: RegistryClient,
    P: CommandPublisher,
    E: ExecutorControl,
    C: Clock,
{
    loop {
        if *shutdown.borrow() {
            break;
        }
        let message = tokio::select! {
            _ = shutdown.changed() => break,
            next = subscriber.next() => match next {
                Some(msg) => msg,
                None => break,
            },
        };
        if let Some(reply_to) = message.reply {
            let response = handle_create(&service, &message.payload).await;
            if messaging::reply(&client, reply_to, &response)
                .await
                .is_err()
            {
                tracing::warn!(event = "create_reply_failed");
            }
        }
    }
    let _ = subscriber.unsubscribe().await;
}

pub async fn serve_interrupt<S, R, P, E, C>(
    client: Client,
    mut subscriber: Subscriber,
    service: Arc<OperationsService<S, R, P, E, C>>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: ReadOperations + WriteOperations,
    R: RegistryClient,
    P: CommandPublisher,
    E: ExecutorControl,
    C: Clock,
{
    loop {
        if *shutdown.borrow() {
            break;
        }
        let message = tokio::select! {
            _ = shutdown.changed() => break,
            next = subscriber.next() => match next {
                Some(msg) => msg,
                None => break,
            },
        };
        if let Some(reply_to) = message.reply {
            let response = handle_interrupt(&service, &message.payload).await;
            if messaging::reply(&client, reply_to, &response)
                .await
                .is_err()
            {
                tracing::warn!(event = "interrupt_reply_failed");
            }
        }
    }
    let _ = subscriber.unsubscribe().await;
}

pub async fn run_recovery_loop<S, R, P, E, C>(
    service: Arc<OperationsService<S, R, P, E, C>>,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) where
    S: ReadOperations + WriteOperations,
    R: RegistryClient,
    P: CommandPublisher,
    E: ExecutorControl,
    C: Clock,
{
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = ticker.tick() => {
                match service.recover_unpublished().await {
                    Ok(RecoveryOutcome::NothingPending) => {}
                    Ok(RecoveryOutcome::Published(id)) => {
                        tracing::info!(event = "command_recovered", operation_id = %id.0);
                    }
                    Ok(RecoveryOutcome::Expired(id)) => {
                        tracing::warn!(event = "command_expired", operation_id = %id.0);
                    }
                    Ok(RecoveryOutcome::PublishFailed(id)) => {
                        tracing::warn!(event = "command_publish_failed", operation_id = %id.0);
                    }
                    Err(_) => {
                        tracing::warn!(event = "command_recovery_storage_error");
                    }
                }
            }
        }
    }
}
