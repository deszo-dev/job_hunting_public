//! Ручные обработчики Core NATS Request/Reply для чтения операций.
use crate::proto::{
    operation_id_to_proto, operation_to_proto, parse_operation_id, pb_error, read_error_to_proto,
};
use async_nats::{Client, Message, Subscriber};
use contracts::{
    common::v1::ErrorCode,
    operations::v1::{
        GetActiveOperationRequest, GetActiveOperationResponse, GetOperationRequest,
        GetOperationResponse, ListOperationsRequest, ListOperationsResponse,
    },
};
use futures_util::StreamExt;
use operations_application::{Clock, OperationQueries, ReadError, ReadOperations};
use std::{sync::Arc, time::Instant};
use tokio::sync::watch;
use tracing::Instrument;

pub const SUBJECT_GET: &str = "rpc.operations.v1.get";
pub const SUBJECT_GET_ACTIVE: &str = "rpc.operations.v1.get_active";
pub const SUBJECT_LIST: &str = "rpc.operations.v1.list";

fn error_code_name(code: i32) -> &'static str {
    match ErrorCode::try_from(code) {
        Ok(ErrorCode::InvalidArgument) => "INVALID_ARGUMENT",
        Ok(ErrorCode::NotFound) => "NOT_FOUND",
        Ok(ErrorCode::AlreadyExists) => "ALREADY_EXISTS",
        Ok(ErrorCode::Unavailable) => "UNAVAILABLE",
        Ok(ErrorCode::DeadlineExceeded) => "DEADLINE_EXCEEDED",
        Ok(ErrorCode::Internal) => "INTERNAL",
        Ok(ErrorCode::Unspecified) | Err(_) => "UNSPECIFIED",
    }
}

fn read_error_code_name(err: ReadError) -> &'static str {
    match err {
        ReadError::InvalidOperationId | ReadError::InvalidPageToken => "INVALID_ARGUMENT",
        ReadError::NotFound => "NOT_FOUND",
        ReadError::Unavailable => "UNAVAILABLE",
        ReadError::Internal => "INTERNAL",
    }
}

pub async fn handle_get_payload<R, C>(
    service: &OperationQueries<R, C>,
    payload: &[u8],
) -> GetOperationResponse
where
    R: ReadOperations,
    C: Clock,
{
    let request = match messaging::decode::<GetOperationRequest>(payload) {
        Ok(req) => req,
        Err(_) => {
            tracing::debug!(
                event = "rpc_get_invalid_payload",
                error_code = "INVALID_ARGUMENT"
            );
            return GetOperationResponse {
                operation_id: None,
                processed_sources: 0,
                operation: None,
                error: Some(pb_error(
                    ErrorCode::InvalidArgument,
                    "invalid request payload",
                )),
            };
        }
    };
    let id = match parse_operation_id(request.operation_id.as_ref()) {
        Ok(id) => id,
        Err(err) => {
            tracing::debug!(
                event = "rpc_get_rejected",
                error_code = read_error_code_name(err)
            );
            return GetOperationResponse {
                operation_id: None,
                processed_sources: 0,
                operation: None,
                error: Some(read_error_to_proto(err)),
            };
        }
    };
    match service.get(id).await {
        Ok(view) => {
            let processed = view.operation.snapshot.processed;
            GetOperationResponse {
                operation_id: Some(operation_id_to_proto(view.operation.launch.id)),
                processed_sources: processed,
                operation: Some(operation_to_proto(&view)),
                error: None,
            }
        }
        Err(err) => {
            let id_str = id.0.to_string();
            let code = read_error_code_name(err);
            if matches!(err, ReadError::Unavailable | ReadError::Internal) {
                tracing::warn!(
                    event = "rpc_get_failed",
                    operation_id = id_str.as_str(),
                    error_code = code
                );
            } else {
                tracing::debug!(
                    event = "rpc_get_rejected",
                    operation_id = id_str.as_str(),
                    error_code = code
                );
            }
            GetOperationResponse {
                operation_id: None,
                processed_sources: 0,
                operation: None,
                error: Some(read_error_to_proto(err)),
            }
        }
    }
}

pub async fn handle_get_active_payload<R, C>(
    service: &OperationQueries<R, C>,
    payload: &[u8],
) -> GetActiveOperationResponse
where
    R: ReadOperations,
    C: Clock,
{
    if messaging::decode::<GetActiveOperationRequest>(payload).is_err() {
        tracing::debug!(
            event = "rpc_get_active_invalid_payload",
            error_code = "INVALID_ARGUMENT"
        );
        return GetActiveOperationResponse {
            operation: None,
            error: Some(pb_error(
                ErrorCode::InvalidArgument,
                "invalid request payload",
            )),
        };
    }
    match service.get_active().await {
        Ok(Some(view)) => GetActiveOperationResponse {
            operation: Some(operation_to_proto(&view)),
            error: None,
        },
        Ok(None) => GetActiveOperationResponse {
            operation: None,
            error: None,
        },
        Err(err) => {
            tracing::warn!(
                event = "rpc_get_active_failed",
                error_code = read_error_code_name(err)
            );
            GetActiveOperationResponse {
                operation: None,
                error: Some(read_error_to_proto(err)),
            }
        }
    }
}

pub async fn handle_list_payload<R, C>(
    service: &OperationQueries<R, C>,
    payload: &[u8],
) -> ListOperationsResponse
where
    R: ReadOperations,
    C: Clock,
{
    let request = match messaging::decode::<ListOperationsRequest>(payload) {
        Ok(req) => req,
        Err(_) => {
            tracing::debug!(
                event = "rpc_list_invalid_payload",
                error_code = "INVALID_ARGUMENT"
            );
            return ListOperationsResponse {
                operations: Vec::new(),
                next_page_token: String::new(),
                error: Some(pb_error(
                    ErrorCode::InvalidArgument,
                    "invalid request payload",
                )),
            };
        }
    };
    match service.list(request.page_size, &request.page_token).await {
        Ok(page) => ListOperationsResponse {
            operations: page.operations.iter().map(operation_to_proto).collect(),
            next_page_token: page.next_page_token.unwrap_or_default(),
            error: None,
        },
        Err(err) => {
            let code = read_error_code_name(err);
            if matches!(err, ReadError::Unavailable | ReadError::Internal) {
                tracing::warn!(event = "rpc_list_failed", error_code = code);
            } else {
                tracing::debug!(event = "rpc_list_rejected", error_code = code);
            }
            ListOperationsResponse {
                operations: Vec::new(),
                next_page_token: String::new(),
                error: Some(read_error_to_proto(err)),
            }
        }
    }
}

pub struct ReadHandlers {
    get: Subscriber,
    get_active: Subscriber,
    list: Subscriber,
}

impl ReadHandlers {
    pub async fn subscribe(client: &Client) -> Result<Self, messaging::Error> {
        let get = client
            .subscribe(SUBJECT_GET)
            .await
            .map_err(|_| messaging::Error::Transport("subscribe"))?;
        let get_active = client
            .subscribe(SUBJECT_GET_ACTIVE)
            .await
            .map_err(|_| messaging::Error::Transport("subscribe"))?;
        let list = client
            .subscribe(SUBJECT_LIST)
            .await
            .map_err(|_| messaging::Error::Transport("subscribe"))?;
        client
            .flush()
            .await
            .map_err(|_| messaging::Error::Transport("flush"))?;
        Ok(Self {
            get,
            get_active,
            list,
        })
    }

    pub async fn serve<R, C>(
        self,
        client: Client,
        service: Arc<OperationQueries<R, C>>,
        stop: watch::Receiver<bool>,
    ) where
        R: ReadOperations + 'static,
        C: Clock + 'static,
    {
        let get_task = serve_get(client.clone(), self.get, Arc::clone(&service), stop.clone());
        let active_task = serve_get_active(
            client.clone(),
            self.get_active,
            Arc::clone(&service),
            stop.clone(),
        );
        let list_task = serve_list(client, self.list, service, stop);
        tokio::join!(get_task, active_task, list_task);
    }
}

fn message_id_string(msg: &Message) -> Option<String> {
    messaging::MessageId::from_headers(msg.headers.as_ref())
        .ok()
        .map(|id| id.to_string())
}

async fn send_reply(
    client: &Client,
    msg: Message,
    event_name: &'static str,
    body: &impl prost::Message,
    err_code: Option<i32>,
    started: Instant,
) {
    let Some(reply_to) = msg.reply else {
        tracing::warn!(event = "rpc_missing_reply");
        return;
    };
    let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    if messaging::reply(client, reply_to, body).await.is_err() {
        tracing::warn!(event = "rpc_reply_failed", duration_ms = duration_ms);
        return;
    }
    if let Some(code) = err_code {
        tracing::debug!(
            event = event_name,
            error_code = error_code_name(code),
            duration_ms = duration_ms
        );
    } else {
        tracing::debug!(event = event_name, duration_ms = duration_ms);
    }
}

async fn next_or_stop(sub: &mut Subscriber, stop: &mut watch::Receiver<bool>) -> Option<Message> {
    if *stop.borrow() {
        return None;
    }
    tokio::select! {
        msg = sub.next() => msg,
        changed = stop.changed() => {
            let _ = changed;
            None
        }
    }
}

async fn serve_get<R, C>(
    client: Client,
    mut sub: Subscriber,
    service: Arc<OperationQueries<R, C>>,
    mut stop: watch::Receiver<bool>,
) where
    R: ReadOperations + 'static,
    C: Clock + 'static,
{
    while let Some(msg) = next_or_stop(&mut sub, &mut stop).await {
        let started = Instant::now();
        let message_id = message_id_string(&msg);
        let span = tracing::debug_span!("rpc_get", message_id = message_id.as_deref());
        async {
            let response = handle_get_payload(&service, &msg.payload).await;
            let code = response.error.as_ref().map(|e| e.code);
            send_reply(&client, msg, "rpc_get_completed", &response, code, started).await;
        }
        .instrument(span)
        .await;
    }
    let _ = sub.unsubscribe().await;
}

async fn serve_get_active<R, C>(
    client: Client,
    mut sub: Subscriber,
    service: Arc<OperationQueries<R, C>>,
    mut stop: watch::Receiver<bool>,
) where
    R: ReadOperations + 'static,
    C: Clock + 'static,
{
    while let Some(msg) = next_or_stop(&mut sub, &mut stop).await {
        let started = Instant::now();
        let message_id = message_id_string(&msg);
        let span = tracing::debug_span!("rpc_get_active", message_id = message_id.as_deref());
        async {
            let response = handle_get_active_payload(&service, &msg.payload).await;
            let code = response.error.as_ref().map(|e| e.code);
            send_reply(
                &client,
                msg,
                "rpc_get_active_completed",
                &response,
                code,
                started,
            )
            .await;
        }
        .instrument(span)
        .await;
    }
    let _ = sub.unsubscribe().await;
}

async fn serve_list<R, C>(
    client: Client,
    mut sub: Subscriber,
    service: Arc<OperationQueries<R, C>>,
    mut stop: watch::Receiver<bool>,
) where
    R: ReadOperations + 'static,
    C: Clock + 'static,
{
    while let Some(msg) = next_or_stop(&mut sub, &mut stop).await {
        let started = Instant::now();
        let message_id = message_id_string(&msg);
        let span = tracing::debug_span!("rpc_list", message_id = message_id.as_deref());
        async {
            let response = handle_list_payload(&service, &msg.payload).await;
            let code = response.error.as_ref().map(|e| e.code);
            send_reply(&client, msg, "rpc_list_completed", &response, code, started).await;
        }
        .instrument(span)
        .await;
    }
    let _ = sub.unsubscribe().await;
}
