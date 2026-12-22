mod aof;
mod command;
mod db;
mod resp;
mod server;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    server::run("127.0.0.1:6380", "appendonly.aof").await
}
