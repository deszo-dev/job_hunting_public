//! Исходящие адаптеры Core NATS и JetStream.
use crate::proto::{
    finished_snapshot_from_proto, operation_id_to_proto, parse_operation_id, timestamp_to_proto,
};
use async_nats::{Client, jetstream};
use contracts::{
    common::v1::RegistryVersion as PbRegistryVersion,
    sources::v1::{GetRegistryVersionRequest, GetRegistryVersionResponse},
    telegram::v1::{
        LoadCommand as PbLoadCommand, PreventExecutionRequest, PreventExecutionResponse,
        prevent_execution_response::Result as PreventResult,
    },
};
use messaging::MessageId;
use operations_application::{
    CommandPublisher, ExecutorControl, LoadCommand, PortError, Prevented, Prevention,
    RegistryClient,
};
use operations_domain::{OperationId, RegistryVersion};
use std::time::Duration;

pub const GET_REGISTRY_VERSION_SUBJECT: &str = "rpc.sources.v1.get_registry_version";
pub const PREVENT_EXECUTION_SUBJECT: &str = "rpc.telegram.v1.prevent_execution";
pub const LOAD_COMMAND_SUBJECT: &str = "cmd.telegram.v1.load";

fn map_messaging_error(err: messaging::Error) -> PortError {
    match err {
        messaging::Error::Timeout => PortError::DeadlineExceeded,
        messaging::Error::NoResponders
        | messaging::Error::Transport(_)
        | messaging::Error::ShutdownTimeout => PortError::Unavailable,
        messaging::Error::InvalidMessage(_)
        | messaging::Error::InvalidMessageId
        | messaging::Error::ConsumerMismatch => PortError::InvalidResponse,
    }
}

#[derive(Clone)]
pub struct NatsRegistryClient {
    client: Client,
    timeout: Option<Duration>,
}

impl NatsRegistryClient {
    pub fn new(client: Client, timeout: Option<Duration>) -> Self {
        Self { client, timeout }
    }
}

impl RegistryClient for NatsRegistryClient {
    async fn get_version(&self) -> Result<RegistryVersion, PortError> {
        let response: GetRegistryVersionResponse = messaging::request(
            &self.client,
            GET_REGISTRY_VERSION_SUBJECT,
            &GetRegistryVersionRequest {},
            self.timeout,
        )
        .await
        .map_err(map_messaging_error)?;
        if let Some(error) = response.error {
            return Err(PortError::Remote {
                code: error.code,
                message: error.message,
            });
        }
        let version = response
            .registry_version
            .map(|v| v.value)
            .filter(|s| !s.is_empty())
            .ok_or(PortError::InvalidResponse)?;
        Ok(RegistryVersion(version))
    }
}

#[derive(Clone)]
pub struct JetStreamCommandPublisher {
    js: jetstream::Context,
}

impl JetStreamCommandPublisher {
    pub fn new(js: jetstream::Context) -> Self {
        Self { js }
    }

    pub fn from_client(client: Client) -> Self {
        Self {
            js: jetstream::new(client),
        }
    }

    pub async fn check_ready(&self) -> Result<(), PortError> {
        self.js
            .get_stream("COMMANDS")
            .await
            .map(|_| ())
            .map_err(|_| PortError::Unavailable)
    }
}

impl CommandPublisher for JetStreamCommandPublisher {
    async fn publish_load(&self, command: &LoadCommand) -> Result<(), PortError> {
        let message_id: MessageId = command
            .message_id
            .to_string()
            .parse()
            .map_err(|_| PortError::InvalidResponse)?;
        let body = PbLoadCommand {
            operation_id: Some(operation_id_to_proto(command.operation_id)),
            registry_version: Some(PbRegistryVersion {
                value: command.registry_version.0.clone(),
            }),
            created_at: Some(timestamp_to_proto(command.created_at)),
            expires_at: Some(timestamp_to_proto(command.expires_at)),
        };
        messaging::publish(&self.js, LOAD_COMMAND_SUBJECT, message_id, &body)
            .await
            .map_err(map_messaging_error)?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct NatsExecutorControl {
    client: Client,
    timeout: Option<Duration>,
}

impl NatsExecutorControl {
    pub fn new(client: Client, timeout: Option<Duration>) -> Self {
        Self { client, timeout }
    }
}

impl ExecutorControl for NatsExecutorControl {
    async fn prevent_execution(&self, id: OperationId) -> Result<Prevention, PortError> {
        let req = PreventExecutionRequest {
            operation_id: Some(operation_id_to_proto(id)),
        };
        let response: PreventExecutionResponse =
            messaging::request(&self.client, PREVENT_EXECUTION_SUBJECT, &req, self.timeout)
                .await
                .map_err(map_messaging_error)?;
        let actual_id = parse_operation_id(response.operation_id.as_ref())
            .map_err(|_| PortError::InvalidResponse)?;
        if actual_id != id {
            return Err(PortError::InvalidResponse);
        }
        match response.result {
            Some(PreventResult::Prevented(_)) => Ok(Prevention::Prevented(Prevented(id))),
            Some(PreventResult::Active(_)) => Ok(Prevention::Active),
            Some(PreventResult::Finished(snapshot)) => Ok(Prevention::Finished(
                finished_snapshot_from_proto(id, *snapshot)?,
            )),
            Some(PreventResult::Error(error)) => Err(PortError::Remote {
                code: error.code,
                message: error.message,
            }),
            // Пустой oneof не равен подтверждению prevented.
            None => Err(PortError::InvalidResponse),
        }
    }
}
