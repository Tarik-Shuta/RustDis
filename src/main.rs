mod db;
mod resp;

use bytes::{Buf, BytesMut};
use resp::Value;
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
                    let reply = handle_command(value);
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
fn handle_command(value: Value) -> Value {
    let Value::Array(items) = value else {
        return Value::Error("ERR expected an array of bulk strings".into());
    };
    let mut args = Vec::new();
    for item in items {
        let Value::BulkString(Some(bytes)) = item else {
            return Value::Error("ERR expected an array of bulk strings".into());
        };
        args.push(bytes);
    }
    let Some(name) = args.first() else {
        return Value::Error("ERR empty command".into());
    };

    match name.to_ascii_uppercase().as_slice() {
        b"PING" => match args.len() {
            1 => Value::SimpleString("PONG".into()),
            2 => Value::BulkString(Some(args[1].clone())),
            _ => wrong_args("ping"),
        },
        b"ECHO" => match args.len() {
            2 => Value::BulkString(Some(args[1].clone())),
            _ => wrong_args("echo"),
        },
        _ => Value::Error(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(name)
        )),
    }
}

fn wrong_args(command: &str) -> Value {
    Value::Error(format!(
        "ERR wrong number of arguments for '{command}' command"
    ))
}
