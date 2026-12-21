use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};

use crate::command::{Command, execute};
use crate::db::Db;
use crate::resp::{self, Value};

/// Listens on `addr` and serves every client in its own task
pub async fn run(addr: &str) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!("listening on {addr}");
    let db = Db::default();

    loop {
        let (socket, addr) = listener.accept().await?;
        info!("client connected from {addr}");
        let db = db.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, db).await {
                error!("error with {addr}: {e}");
            }
            info!("client {addr} disconnected");
        });
    }
}

async fn handle_client(mut socket: TcpStream, db: Db) -> anyhow::Result<()> {
    let mut buf = BytesMut::with_capacity(4096);
    loop {
        if socket.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
        // One read can hold half a command, exactly one, or several (pipelining).
        loop {
            match resp::parse(&buf) {
                Ok(Some((value, used))) => {
                    buf.advance(used);
                    let reply = match Command::from_value(value) {
                        Ok(command) => execute(command, &db),
                        Err(e) => Value::Error(e.to_string()),
                    };
                    socket.write_all(&resp::serialize(&reply)).await?;
                }
                Ok(None) => break,
                Err(e) => {
                    let reply = Value::Error(format!("ERR {e}"));
                    socket.write_all(&resp::serialize(&reply)).await?;
                    return Err(e);
                }
            }
        }
    }
}
