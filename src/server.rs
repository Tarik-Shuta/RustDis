use bytes::{Buf, BytesMut};
use std::time::Duration;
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
    tokio::spawn(delete_expired_keys(db.clone()));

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
/// Deletes expired keys in the background, even if nobody reads them.
async fn delete_expired_keys(db: Db) {
    const BATCH: usize = 1000;
    let mut timer = tokio::time::interval(Duration::from_millis(100));
    loop {
        timer.tick().await;
        // Small batches: the lock is released between them, so clients never wait long.
        loop {
            let removed = db.remove_expired(BATCH);
            if removed > 0 {
                info!("deleted {removed} expired keys");
            }
            if removed < BATCH {
                break;
            }
            tokio::task::yield_now().await;
        }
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
