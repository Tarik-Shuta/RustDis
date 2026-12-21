use anyhow::{Result, bail};
use std::time::Duration;

use crate::db::Db;
use crate::resp::Value;

#[derive(Debug, PartialEq)]
pub enum Command {
    Ping {
        message: Option<Vec<u8>>,
    },
    Echo {
        message: Vec<u8>,
    },
    Get {
        key: Vec<u8>,
    },
    Set {
        key: Vec<u8>,
        value: Vec<u8>,
        ttl: Option<Duration>,
    },
    Del {
        keys: Vec<Vec<u8>>,
    },
    Exists {
        keys: Vec<Vec<u8>>,
    },
    Expire {
        key: Vec<u8>,
        ttl: Duration,
    },
    Ttl {
        key: Vec<u8>,
    },
    Persist {
        key: Vec<u8>,
    },
}

impl Command {
    /// Checks the command name and the number of arguments.
    /// The error text is what the client should see.
    pub fn from_value(value: Value) -> Result<Command> {
        let mut args = into_args(value)?;
        if args.is_empty() {
            bail!("ERR empty command");
        }
        let name = args.remove(0);

        let command = match (name.to_ascii_uppercase().as_slice(), args.len()) {
            (b"PING", 0) => Command::Ping { message: None },
            (b"PING", 1) => Command::Ping {
                message: Some(args.remove(0)),
            },
            (b"ECHO", 1) => Command::Echo {
                message: args.remove(0),
            },
            (b"GET", 1) => Command::Get {
                key: args.remove(0),
            },
            (b"SET", 2) => Command::Set {
                key: args.remove(0),
                value: args.remove(0),
                ttl: None,
            },
            (b"SET", 4) => {
                let millis = match args[2].to_ascii_uppercase().as_slice() {
                    b"EX" => parse_millis(&args[3], 1000, "set")?,
                    b"PX" => parse_millis(&args[3], 1, "set")?,
                    _ => bail!("ERR syntax error"),
                };
                if millis <= 0 {
                    bail!("ERR invalid expire time in 'set' command");
                }
                Command::Set {
                    key: args.remove(0),
                    value: args.remove(0),
                    ttl: Some(Duration::from_millis(millis as u64)),
                }
            }
            (b"SET", 3..) => bail!("ERR syntax error"),
            (b"DEL", 1..) => Command::Del { keys: args },
            (b"EXISTS", 1..) => Command::Exists { keys: args },
            (b"EXPIRE", 2) => {
                // Zero or less means "expire right now".
                let millis = parse_millis(&args[1], 1000, "expire")?.max(0);
                Command::Expire {
                    key: args.remove(0),
                    ttl: Duration::from_millis(millis as u64),
                }
            }
            (b"TTL", 1) => Command::Ttl {
                key: args.remove(0),
            },
            (b"PERSIST", 1) => Command::Persist {
                key: args.remove(0),
            },
            (
                b"PING" | b"ECHO" | b"GET" | b"SET" | b"DEL" | b"EXISTS" | b"EXPIRE" | b"TTL"
                | b"PERSIST",
                _,
            ) => bail!(
                "ERR wrong number of arguments for '{}' command",
                String::from_utf8_lossy(&name).to_lowercase()
            ),
            _ => bail!("ERR unknown command '{}'", String::from_utf8_lossy(&name)),
        };
        Ok(command)
    }
}

/// Turns the array of bulk strings a client sends into a plain list of byte strings.
fn into_args(value: Value) -> Result<Vec<Vec<u8>>> {
    let Value::Array(items) = value else {
        bail!("ERR expected an array of bulk strings");
    };
    let mut args = Vec::new();
    for item in items {
        let Value::BulkString(Some(bytes)) = item else {
            bail!("ERR expected an array of bulk strings");
        };
        args.push(bytes);
    }
    Ok(args)
}
/// Reads a time given by the client and converts it to milliseconds.
fn parse_millis(text: &[u8], millis_per_unit: i64, command: &str) -> Result<i64> {
    let Some(number) = std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse::<i64>().ok())
    else {
        bail!("ERR value is not an integer or out of range");
    };
    // The limit also protects us: adding a gigantic time to `Instant::now()` would panic.
    let Some(millis) = number.checked_mul(millis_per_unit) else {
        bail!("ERR invalid expire time in '{command}' command");
    };
    Ok(millis)
}

/// Runs a command against the database and returns the reply
pub fn execute(command: Command, db: &Db) -> Value {
    match command {
        Command::Ping { message: None } => Value::SimpleString("PONG".into()),
        Command::Ping { message } => Value::BulkString(message),
        Command::Echo { message } => Value::BulkString(Some(message)),
        Command::Get { key } => Value::BulkString(db.get(&key)),
        Command::Set { key, value, ttl } => {
            db.set(key, value, ttl);
            Value::SimpleString("OK".into())
        }
        Command::Del { keys } => Value::Integer(db.del(&keys) as i64),
        Command::Exists { keys } => Value::Integer(db.exists(&keys) as i64),
        Command::Expire { key, ttl } => Value::Integer(db.expire(key, ttl) as i64),
        Command::Ttl { key } => Value::Integer(match db.ttl(&key) {
            None => -2,
            Some(None) => -1,
            // Round to the nearest second, like Redis.
            Some(Some(left)) => ((left.as_millis() + 500) / 1000) as i64,
        }),
        Command::Persist { key } => Value::Integer(db.persist(key) as i64),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds the value a client would send, e.g. `request(&["GET", "a"])`.
    fn request(parts: &[&str]) -> Value {
        Value::Array(
            parts
                .iter()
                .map(|part| Value::BulkString(Some(part.as_bytes().to_vec())))
                .collect(),
        )
    }

    fn error_text(parts: &[&str]) -> String {
        Command::from_value(request(parts)).unwrap_err().to_string()
    }

    #[test]
    fn command_names_ignore_case() {
        let expected = Command::Set {
            key: b"Key".to_vec(),
            value: b"Value".to_vec(),
            ttl: None,
        };
        let command = Command::from_value(request(&["sEt", "Key", "Value"])).unwrap();
        assert_eq!(command, expected);
    }

    #[test]
    fn bad_commands_give_clear_errors() {
        assert_eq!(error_text(&["FOO"]), "ERR unknown command 'FOO'");
        assert_eq!(error_text(&[]), "ERR empty command");
        for parts in [
            &["GET"][..],
            &["GET", "a", "b"],
            &["SET", "a"],
            &["DEL"],
            &["EXISTS"],
            &["ECHO"],
            &["PING", "a", "b"],
        ] {
            let name = parts[0].to_lowercase();
            assert_eq!(
                error_text(parts),
                format!("ERR wrong number of arguments for '{name}' command")
            );
        }
        assert!(Command::from_value(Value::Integer(1)).is_err());
    }

    #[test]
    fn set_get_exists_and_del_replies() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);

        assert_eq!(run(&["GET", "a"]), Value::BulkString(None));
        assert_eq!(run(&["SET", "a", "1"]), Value::SimpleString("OK".into()));
        assert_eq!(run(&["GET", "a"]), Value::BulkString(Some(b"1".to_vec())));
        assert_eq!(run(&["EXISTS", "a", "b"]), Value::Integer(1));
        assert_eq!(run(&["DEL", "a", "b"]), Value::Integer(1));
        assert_eq!(run(&["GET", "a"]), Value::BulkString(None));
    }

    #[test]
    fn set_reads_ex_and_px() {
        let ttl_of = |parts: &[&str]| match Command::from_value(request(parts)).unwrap() {
            Command::Set { ttl, .. } => ttl,
            other => panic!("expected SET, got {other:?}"),
        };
        assert_eq!(
            ttl_of(&["SET", "a", "1", "ex", "10"]),
            Some(Duration::from_secs(10))
        );
        assert_eq!(
            ttl_of(&["SET", "a", "1", "PX", "10"]),
            Some(Duration::from_millis(10))
        );
    }

    #[test]
    fn bad_expiry_times_give_clear_errors() {
        let not_a_number = "ERR value is not an integer or out of range";
        let invalid = "ERR invalid expire time in 'set' command";
        let huge = i64::MAX.to_string();
        assert_eq!(error_text(&["SET", "a", "1", "EX", "abc"]), not_a_number);
        assert_eq!(error_text(&["EXPIRE", "a", "abc"]), not_a_number);
        assert_eq!(error_text(&["SET", "a", "1", "EX", "0"]), invalid);
        assert_eq!(error_text(&["SET", "a", "1", "EX", &huge]), invalid);
        assert_eq!(error_text(&["SET", "a", "1", "EX"]), "ERR syntax error");
        assert_eq!(
            error_text(&["SET", "a", "1", "FOO", "1"]),
            "ERR syntax error"
        );
    }

    #[test]
    fn largest_allowed_time_does_not_crash() {
        let db = Db::default();
        let huge = i64::MAX.to_string();
        let command = Command::from_value(request(&["SET", "a", "1", "PX", &huge])).unwrap();
        execute(command, &db);
        let ttl = execute(Command::Ttl { key: b"a".to_vec() }, &db);
        assert_eq!(ttl, Value::Integer(i64::MAX / 1000 + 1));
    }

    #[test]
    fn expire_ttl_and_persist_replies() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);

        assert_eq!(run(&["TTL", "a"]), Value::Integer(-2));
        assert_eq!(run(&["EXPIRE", "a", "10"]), Value::Integer(0));
        run(&["SET", "a", "1"]);
        assert_eq!(run(&["TTL", "a"]), Value::Integer(-1));
        assert_eq!(run(&["PERSIST", "a"]), Value::Integer(0));
        assert_eq!(run(&["EXPIRE", "a", "10"]), Value::Integer(1));
        assert_eq!(run(&["TTL", "a"]), Value::Integer(10));
        assert_eq!(run(&["PERSIST", "a"]), Value::Integer(1));
        assert_eq!(run(&["TTL", "a"]), Value::Integer(-1));
        assert_eq!(run(&["EXPIRE", "a", "-1"]), Value::Integer(1));
        assert_eq!(run(&["GET", "a"]), Value::BulkString(None));
    }

    #[test]
    fn set_with_px_expires() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);

        run(&["SET", "a", "1", "PX", "100"]);
        assert_eq!(run(&["GET", "a"]), Value::BulkString(Some(b"1".to_vec())));
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(run(&["GET", "a"]), Value::BulkString(None));
    }
}
