use std::{io, time::Duration};
use tokio::{io::AsyncWriteExt, net::TcpListener, time::timeout};

/// Ответ подтверждает, что цикл обслуживания уже запущен.
pub async fn serve_readiness(listener: TcpListener) -> io::Result<()> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        // Отключение клиента не должно останавливать сервис.
        let _ = timeout(Duration::from_secs(1), stream.write_all(b"ready\n")).await;
    }
}
