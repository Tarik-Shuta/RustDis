use std::path::PathBuf;

use clap::builder::BoolishValueParser;
use clap::{ArgAction, Parser, ValueEnum};

/// A Redis-compatible in-memory database.
#[derive(Parser)]
pub struct Options {
    /// The port to listen on
    #[arg(long, default_value_t = 6380)]
    pub port: u16,

    /// The folder where the data is saved
    #[arg(long, default_value = ".")]
    pub dir: PathBuf,

    /// Save the data to a file: yes or no
    #[arg(long, default_value = "yes", action = ArgAction::Set, value_parser = BoolishValueParser::new())]
    pub appendonly: bool,

    /// When to force saved data onto the disk
    #[arg(long, value_enum, default_value_t = Fsync::Everysec)]
    pub appendfsync: Fsync,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub enum Fsync {
    /// After every write, before the reply: the safest and the slowest
    Always,
    /// Once per second: a power cut can lose about the last second
    Everysec,
    /// Whenever the operating system decides
    No,
}
