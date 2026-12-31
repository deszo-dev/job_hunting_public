use super::metrics::Stage;
use async_nats::{Client, connection::State};
use std::{sync::atomic::Ordering, time::Duration};

pub(super) async fn wait_connected(client: &Client) {
    while client.connection_state() != State::Connected {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Только для чтения. Ответ NoResponders приходит от самого брокера.
/// Таймаут без смены соединения остаётся ошибкой зависимого сервиса.
pub(super) async fn request<T: prost::Message + Default>(
    client: &Client,
    subject: &str,
    body: &impl prost::Message,
) -> Result<T, messaging::Error> {
    let _timer = Stage::Nats.start();
    let stats = client.statistics();
    loop {
        wait_connected(client).await;
        let connection = stats.connects.load(Ordering::Relaxed);
        let reply = messaging::request(client, subject, body, None).await;
        if matches!(
            reply,
            Err(messaging::Error::Timeout | messaging::Error::Transport(_))
        ) {
            // К моменту таймаута короткий разрыв мог уже закончиться.
            wait_connected(client).await;
            if connection != stats.connects.load(Ordering::Relaxed) {
                continue;
            }
        }
        return reply;
    }
}
