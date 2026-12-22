use std::path::PathBuf;

use clap::Parser;

/// A Redis-compatible in-memory database.
#[derive(Parser)]
pub struct Options {
    /// The port to listen on
    #[arg(long, default_value_t = 6380)]
    pub port: u16,

    /// The folder where the data is saved
    #[arg(long, default_value = ".")]
    pub dir: PathBuf,
}
