mod aof;
mod command;
mod db;
mod options;
mod pubsub;
mod resp;
mod server;

use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let options = options::Options::parse();
    tracing_subscriber::fmt::init();
    server::run(options).await
}
