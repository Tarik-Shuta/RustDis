mod resp;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let listener = TcpListener::bind("127.0.0.1:6380").await?;
    info!("listening on 127.0.0.1:6380");

    loop {
        let (socket, addr) = listener.accept().await?;
        info!("client connected from {addr}");

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket).await {
                error!("error with {addr}: {e}");
            }
            info!("client {addr} disconnected");
        });
    }
}
async fn handle_client(mut socket: TcpStream) -> anyhow::Result<()> {
    let mut buf = [0u8; 512];
    loop {
        let n = socket.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        socket.write_all(b"+PONG\r\n").await?;
    }
}
