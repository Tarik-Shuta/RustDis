use anyhow::{Result, bail};

use crate::db::Db;
use crate::resp::Value;

#[derive(Debug, PartialEq)]
pub enum Command {
    Ping { message: Option<Vec<u8>> },
    Echo { message: Vec<u8> },
    Get { key: Vec<u8> },
    Set { key: Vec<u8>, value: Vec<u8> },
    Del { keys: Vec<Vec<u8>> },
    Exists { keys: Vec<Vec<u8>> },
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
            },
            (b"DEL", 1..) => Command::Del { keys: args },
            (b"EXISTS", 1..) => Command::Exists { keys: args },
            (b"PING" | b"ECHO" | b"GET" | b"SET" | b"DEL" | b"EXISTS", _) => bail!(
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

/// Runs a command against the database and returns the reply
pub fn execute(command: Command, db: &Db) -> Value {
    match command {
        Command::Ping { message: None } => Value::SimpleString("PONG".into()),
        Command::Ping { message } => Value::BulkString(message),
        Command::Echo { message } => Value::BulkString(Some(message)),
        Command::Get { key } => Value::BulkString(db.get(&key)),
        Command::Set { key, value } => {
            db.set(key, value, None);
            Value::SimpleString("OK".into())
        }
        Command::Del { keys } => Value::Integer(db.del(&keys) as i64),
        Command::Exists { keys } => Value::Integer(db.exists(&keys) as i64),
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
}
