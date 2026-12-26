use anyhow::bail;
use bytes::BytesMut;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};

use crate::aof::Aof;
use crate::command::Command;
use crate::db::Db;
use crate::options::{Fsync, Options};
use crate::pubsub::{PubSub, Subscriber};
use crate::resp::{self, Value};

/// Send the collected replies when they reach this many bytes, so they can't fill the memory.
const MAX_REPLIES: usize = 64 * 1024;

/// Loads the saved data, then serves every client in its own task
pub async fn run(options: Options) -> anyhow::Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", options.port)).await?;
    info!("listening on {}", listener.local_addr()?);
    // After `bind`: if another server already runs here, we stop before touching its file.
    let db = Db::default();
    let aof = if options.appendonly {
        Aof::open(options.dir.join("appendonly.aof"), options.appendfsync, &db)?
    } else {
        Aof::disabled()
    };
    if options.appendfsync == Fsync::Everysec {
        // A normal thread, not a tokio task: waiting for the disk would block tokio's threads.
        let aof = aof.clone();
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(Duration::from_secs(1));
                aof.sync();
            }
        });
    }
    tokio::spawn(delete_expired_keys(db.clone(), aof.clone()));
    let pubsub = PubSub::default();

    loop {
        let (socket, addr) = match listener.accept().await {
            Ok(client) => client,
            Err(e) => {
                // For example too many open files. The connected clients must keep working.
                error!("cannot accept a client: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        info!("client connected from {addr}");
        let subscriber = pubsub.connect();
        let db = db.clone();
        let aof = aof.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, db, aof, subscriber).await {
                error!("error with {addr}: {e}");
            }
            info!("client {addr} disconnected");
        });
    }
}
/// Deletes expired keys in the background, even if nobody reads them.
async fn delete_expired_keys(db: Db, aof: Aof) {
    const BATCH: usize = 1000;
    let mut timer = tokio::time::interval(Duration::from_millis(100));
    loop {
        timer.tick().await;
        // Small batches: the lock is released between them, so clients never wait long.
        loop {
            let removed = aof.remove_expired(&db, BATCH);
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

async fn handle_client(
    mut socket: TcpStream,
    db: Db,
    aof: Aof,
    mut subscriber: Subscriber,
) -> anyhow::Result<()> {
    // Send small replies right away, instead of waiting to combine them with later ones.
    socket.set_nodelay(true)?;
    let mut buf = BytesMut::with_capacity(4096);
    loop {
        // Wait for whichever comes first: bytes from this client, or messages from others.
        tokio::select! {
            read = socket.read_buf(&mut buf) => {
                if read? == 0 {
                    return Ok(());
                }
            }
            messages = subscriber.receive() => {
                let Some(messages) = messages else {
                    bail!("too slow to read its messages");
                };
                socket.write_all(&messages).await?;
                continue;
            }
        }
        // One read can hold half a command, exactly one, or several (pipelining).
        // Collect the replies, to send them all at once.
        let mut replies = Vec::new();
        let result = loop {
            match resp::parse(&buf) {
                Ok(Some((value, used))) => {
                    let raw = buf.split_to(used);
                    let new_replies = match Command::from_value(value) {
                        Ok(command) => match subscriber.execute(&command) {
                            Some(replies) => replies,
                            None => vec![aof.execute(command, &raw, &db)],
                        },
                        Err(e) => vec![Value::Error(e.to_string())],
                    };
                    for reply in new_replies {
                        resp::write_value(&reply, &mut replies);
                    }
                    if replies.len() >= MAX_REPLIES {
                        aof.flush();
                        socket.write_all(&replies).await?;
                        replies.clear();
                    }
                }
                Ok(None) => break Ok(()),
                Err(e) => {
                    let reply = Value::Error(format!("ERR {e}"));
                    resp::write_value(&reply, &mut replies);
                    break Err(e);
                }
            }
        };
        // First the file, then the replies: "OK" means that the command is saved.
        aof.flush();
        socket.write_all(&replies).await?;
        result?;
    }
}
