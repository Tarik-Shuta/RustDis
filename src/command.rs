use anyhow::{Result, bail};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::db::{Db, End, parse_integer};
use crate::resp::{Value, serialize};
/// Every command name we know, to tell a wrong number of arguments from an unknown command.
const COMMANDS: &[&[u8]] = &[
    b"PING",
    b"ECHO",
    b"GET",
    b"SET",
    b"DEL",
    b"EXISTS",
    b"EXPIRE",
    b"PEXPIREAT",
    b"TTL",
    b"PERSIST",
    b"LPUSH",
    b"RPUSH",
    b"LPOP",
    b"RPOP",
    b"LLEN",
    b"LRANGE",
    b"HSET",
    b"HGET",
    b"HDEL",
    b"HGETALL",
    b"SADD",
    b"SREM",
    b"SMEMBERS",
    b"SISMEMBER",
    b"INCR",
    b"DECR",
    b"INCRBY",
    b"DECRBY",
    b"SETEX",
    b"KEYS",
    b"TYPE",
    b"BGREWRITEAOF",
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PUBLISH",
];

/// A valid command with its arguments, ready to run.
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
        expires_at: Option<SystemTime>,
    },
    Del {
        keys: Vec<Vec<u8>>,
    },
    Exists {
        keys: Vec<Vec<u8>>,
    },
    Expire {
        key: Vec<u8>,
        expires_at: SystemTime,
    },
    Ttl {
        key: Vec<u8>,
    },
    Persist {
        key: Vec<u8>,
    },
    Increment {
        key: Vec<u8>,
        amount: i64,
    },
    Keys,
    RewriteAof,
    Subscribe {
        channels: Vec<Vec<u8>>,
    },
    /// No channels means all of them.
    Unsubscribe {
        channels: Vec<Vec<u8>>,
    },
    Publish {
        channel: Vec<u8>,
        message: Vec<u8>,
    },
    Type {
        key: Vec<u8>,
    },
    HashSet {
        key: Vec<u8>,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    },
    HashGet {
        key: Vec<u8>,
        field: Vec<u8>,
    },
    HashDel {
        key: Vec<u8>,
        fields: Vec<Vec<u8>>,
    },
    HashGetAll {
        key: Vec<u8>,
    },
    SetAdd {
        key: Vec<u8>,
        members: Vec<Vec<u8>>,
    },
    SetRemove {
        key: Vec<u8>,
        members: Vec<Vec<u8>>,
    },
    SetMembers {
        key: Vec<u8>,
    },
    SetContains {
        key: Vec<u8>,
        member: Vec<u8>,
    },
    Push {
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
        end: End,
    },
    Pop {
        key: Vec<u8>,
        end: End,
    },
    ListLen {
        key: Vec<u8>,
    },
    ListRange {
        key: Vec<u8>,
        start: i64,
        stop: i64,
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
                expires_at: None,
            },
            (b"SET", 4) => {
                // EX and PX count from now, PXAT counts from 1970.
                let (start, unit) = match args[2].to_ascii_uppercase().as_slice() {
                    b"EX" => (now_millis(), 1000),
                    b"PX" => (now_millis(), 1),
                    b"PXAT" => (0, 1),
                    _ => bail!("ERR syntax error"),
                };
                let millis = parse_millis(&args[3], unit, "set")?;
                if millis <= 0 {
                    bail!("ERR invalid expire time in 'set' command");
                }
                Command::Set {
                    key: args.remove(0),
                    value: args.remove(0),
                    expires_at: Some(deadline(start, millis, "set")?),
                }
            }
            (b"SET", 3..) => bail!("ERR syntax error"),
            (b"DEL", 1..) => Command::Del { keys: args },
            (b"EXISTS", 1..) => Command::Exists { keys: args },
            (b"EXPIRE", 2) => {
                let millis = parse_millis(&args[1], 1000, "expire")?;
                Command::Expire {
                    key: args.remove(0),
                    expires_at: deadline(now_millis(), millis, "expire")?,
                }
            }
            (b"PEXPIREAT", 2) => {
                let millis = parse_millis(&args[1], 1, "pexpireat")?;
                Command::Expire {
                    key: args.remove(0),
                    expires_at: deadline(0, millis, "pexpireat")?,
                }
            }
            (b"TTL", 1) => Command::Ttl {
                key: args.remove(0),
            },
            (b"PERSIST", 1) => Command::Persist {
                key: args.remove(0),
            },
            (b"LPUSH", 2..) => Command::Push {
                key: args.remove(0),
                values: args,
                end: End::Left,
            },
            (b"RPUSH", 2..) => Command::Push {
                key: args.remove(0),
                values: args,
                end: End::Right,
            },
            (b"LPOP", 1) => Command::Pop {
                key: args.remove(0),
                end: End::Left,
            },
            (b"RPOP", 1) => Command::Pop {
                key: args.remove(0),
                end: End::Right,
            },
            (b"LLEN", 1) => Command::ListLen {
                key: args.remove(0),
            },
            (b"LRANGE", 3) => Command::ListRange {
                start: parse_integer(&args[1])?,
                stop: parse_integer(&args[2])?,
                key: args.remove(0),
            },
            // The key plus complete field-value pairs, so an odd number of arguments.
            (b"HSET", 3..) if args.len() % 2 == 1 => {
                let key = args.remove(0);
                let mut args = args.into_iter();
                let mut fields = Vec::new();
                while let (Some(field), Some(value)) = (args.next(), args.next()) {
                    fields.push((field, value));
                }
                Command::HashSet { key, fields }
            }
            (b"HGET", 2) => Command::HashGet {
                key: args.remove(0),
                field: args.remove(0),
            },
            (b"HDEL", 2..) => Command::HashDel {
                key: args.remove(0),
                fields: args,
            },
            (b"HGETALL", 1) => Command::HashGetAll {
                key: args.remove(0),
            },
            (b"SADD", 2..) => Command::SetAdd {
                key: args.remove(0),
                members: args,
            },
            (b"SREM", 2..) => Command::SetRemove {
                key: args.remove(0),
                members: args,
            },
            (b"SMEMBERS", 1) => Command::SetMembers {
                key: args.remove(0),
            },
            (b"SISMEMBER", 2) => Command::SetContains {
                key: args.remove(0),
                member: args.remove(0),
            },
            (b"INCR", 1) => Command::Increment {
                key: args.remove(0),
                amount: 1,
            },
            (b"DECR", 1) => Command::Increment {
                key: args.remove(0),
                amount: -1,
            },
            (b"INCRBY", 2) => Command::Increment {
                amount: parse_integer(&args[1])?,
                key: args.remove(0),
            },
            (b"DECRBY", 2) => {
                // The smallest i64 has no positive version, so `-amount` could overflow.
                let Some(amount) = parse_integer(&args[1])?.checked_neg() else {
                    bail!("ERR decrement would overflow");
                };
                Command::Increment {
                    key: args.remove(0),
                    amount,
                }
            }
            // An older way to write SET with EX. Client libraries still use it.
            (b"SETEX", 3) => {
                let millis = parse_millis(&args[1], 1000, "setex")?;
                if millis <= 0 {
                    bail!("ERR invalid expire time in 'setex' command");
                }
                Command::Set {
                    key: args.remove(0),
                    value: args.remove(1),
                    expires_at: Some(deadline(now_millis(), millis, "setex")?),
                }
            }
            (b"KEYS", 1) if args[0] == b"*" => Command::Keys,
            (b"KEYS", 1) => bail!("ERR only KEYS * is supported"),
            (b"BGREWRITEAOF", 0) => Command::RewriteAof,
            (b"SUBSCRIBE", 1..) => Command::Subscribe { channels: args },
            (b"UNSUBSCRIBE", _) => Command::Unsubscribe { channels: args },
            (b"PUBLISH", 2) => Command::Publish {
                channel: args.remove(0),
                message: args.remove(0),
            },
            (b"TYPE", 1) => Command::Type {
                key: args.remove(0),
            },
            (known, _) if COMMANDS.contains(&known) => bail!(
                "ERR wrong number of arguments for '{}' command",
                String::from_utf8_lossy(known).to_lowercase()
            ),
            _ => bail!("ERR unknown command '{}'", String::from_utf8_lossy(&name)),
        };
        Ok(command)
    }
}

impl Command {
    /// Returns the bytes to save in the append-only file, or `None` if the command only reads.
    /// `raw` is the command exactly as the client sent it.
    pub fn log_entry(&self, raw: &[u8]) -> Option<Vec<u8>> {
        match self {
            // "10 seconds from now" would start again after a restart, so save the exact moment.
            Command::Set {
                key,
                value,
                expires_at: Some(at),
            } => {
                let at = to_millis(*at).to_string().into_bytes();
                let args = vec![
                    b"SET".to_vec(),
                    key.clone(),
                    value.clone(),
                    b"PXAT".to_vec(),
                    at,
                ];
                Some(serialize(&bulk_array(args)))
            }
            Command::Expire { key, expires_at } => {
                let at = to_millis(*expires_at).to_string().into_bytes();
                let args = vec![b"PEXPIREAT".to_vec(), key.clone(), at];
                Some(serialize(&bulk_array(args)))
            }
            Command::Set { .. }
            | Command::Del { .. }
            | Command::Persist { .. }
            | Command::Increment { .. }
            | Command::HashSet { .. }
            | Command::HashDel { .. }
            | Command::SetAdd { .. }
            | Command::SetRemove { .. }
            | Command::Push { .. }
            | Command::Pop { .. } => Some(raw.to_vec()),
            // No `_` here: a new command won't compile until you decide which side it's on.
            Command::Ping { .. }
            | Command::Echo { .. }
            | Command::Get { .. }
            | Command::Exists { .. }
            | Command::Ttl { .. }
            | Command::Keys
            | Command::RewriteAof
            | Command::Subscribe { .. }
            | Command::Unsubscribe { .. }
            | Command::Publish { .. }
            | Command::Type { .. }
            | Command::HashGet { .. }
            | Command::HashGetAll { .. }
            | Command::SetMembers { .. }
            | Command::SetContains { .. }
            | Command::ListLen { .. }
            | Command::ListRange { .. } => None,
        }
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
    let Some(millis) = parse_integer(text)?.checked_mul(millis_per_unit) else {
        bail!("ERR invalid expire time in '{command}' command");
    };
    Ok(millis)
}

/// Returns the moment `millis` after `start`. `start` is in milliseconds since 1970.
fn deadline(start: i64, millis: i64, command: &str) -> Result<SystemTime> {
    let Some(at) = start.checked_add(millis) else {
        bail!("ERR invalid expire time in '{command}' command");
    };
    // A moment before 1970 is in the past anyway, so 1970 works just as well.
    Ok(UNIX_EPOCH + Duration::from_millis(at.max(0) as u64))
}

fn now_millis() -> i64 {
    to_millis(SystemTime::now())
}

/// Converts a moment to milliseconds since 1970.
pub fn to_millis(moment: SystemTime) -> i64 {
    let since_1970 = moment.duration_since(UNIX_EPOCH).unwrap_or_default();
    since_1970.as_millis() as i64
}

/// Runs a command against the database and returns the reply, which may be an error.
pub fn execute(command: Command, db: &Db) -> Value {
    try_execute(command, db).unwrap_or_else(|e| Value::Error(e.to_string()))
}

fn try_execute(command: Command, db: &Db) -> Result<Value> {
    let reply = match command {
        Command::Ping { message: None } => Value::SimpleString("PONG".into()),
        Command::Ping { message } => Value::BulkString(message),
        Command::Echo { message } => Value::BulkString(Some(message)),
        Command::Get { key } => Value::BulkString(db.get(&key)?),
        Command::Set {
            key,
            value,
            expires_at,
        } => {
            db.set(key, value, expires_at);
            Value::SimpleString("OK".into())
        }
        Command::Del { keys } => Value::Integer(db.del(&keys) as i64),
        Command::Exists { keys } => Value::Integer(db.exists(&keys) as i64),
        Command::Expire { key, expires_at } => Value::Integer(db.expire(key, expires_at) as i64),
        Command::Ttl { key } => Value::Integer(match db.ttl(&key) {
            None => -2,
            Some(None) => -1,
            // Round to the nearest second, like Redis.
            Some(Some(left)) => ((left.as_millis() + 500) / 1000) as i64,
        }),
        Command::Persist { key } => Value::Integer(db.persist(key) as i64),
        Command::Push { key, values, end } => Value::Integer(db.push(key, values, end)? as i64),
        Command::Pop { key, end } => Value::BulkString(db.pop(&key, end)?),
        Command::ListLen { key } => Value::Integer(db.list_len(&key)? as i64),
        Command::ListRange { key, start, stop } => bulk_array(db.list_range(&key, start, stop)?),
        Command::Increment { key, amount } => Value::Integer(db.increment(key, amount)?),
        Command::Keys => bulk_array(db.keys()),
        // `Aof::execute` handles it, because it needs the file and not only the data.
        Command::RewriteAof => bail!("ERR BGREWRITEAOF needs the append-only file"),
        // `Subscriber::execute` handles these, because they need the client's connection.
        Command::Subscribe { .. } | Command::Unsubscribe { .. } | Command::Publish { .. } => {
            bail!("ERR Pub/Sub needs a client connection")
        }
        Command::Type { key } => Value::SimpleString(db.type_name(&key).into()),
        Command::HashSet { key, fields } => Value::Integer(db.hash_set(key, fields)? as i64),
        Command::HashGet { key, field } => Value::BulkString(db.hash_get(&key, &field)?),
        Command::HashDel { key, fields } => Value::Integer(db.hash_del(&key, &fields)? as i64),
        Command::HashGetAll { key } => bulk_array(db.hash_get_all(&key)?),
        Command::SetAdd { key, members } => Value::Integer(db.set_add(key, members)? as i64),
        Command::SetRemove { key, members } => {
            Value::Integer(db.set_remove(&key, &members)? as i64)
        }
        Command::SetMembers { key } => bulk_array(db.set_members(&key)?),
        Command::SetContains { key, member } => {
            Value::Integer(db.set_contains(&key, &member)? as i64)
        }
    };
    Ok(reply)
}

/// Builds an array of bulk strings, the shape of both a list reply and a command.
pub fn bulk_array(items: Vec<Vec<u8>>) -> Value {
    Value::Array(
        items
            .into_iter()
            .map(|item| Value::BulkString(Some(item)))
            .collect(),
    )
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
            expires_at: None,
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
    fn set_reads_ex_px_and_pxat() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);

        run(&["SET", "a", "1", "ex", "10"]);
        assert_eq!(run(&["TTL", "a"]), Value::Integer(10));
        run(&["SET", "a", "1", "PX", "20000"]);
        assert_eq!(run(&["TTL", "a"]), Value::Integer(20));
        let in_30_seconds = (now_millis() + 30_000).to_string();
        run(&["SET", "a", "1", "PXAT", &in_30_seconds]);
        assert_eq!(run(&["TTL", "a"]), Value::Integer(30));
        // A moment in the past: the key expires immediately.
        run(&["SET", "a", "1", "PXAT", "1"]);
        assert_eq!(run(&["TTL", "a"]), Value::Integer(-2));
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
        assert_eq!(error_text(&["SET", "a", "1", "PX", &huge]), invalid);
        assert_eq!(error_text(&["SET", "a", "1", "EX"]), "ERR syntax error");
        assert_eq!(
            error_text(&["SET", "a", "1", "FOO", "1"]),
            "ERR syntax error"
        );
    }

    #[test]
    fn a_huge_time_does_not_crash() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);
        let huge = i64::MAX.to_string();
        run(&["SET", "a", "1", "PXAT", &huge]);
        assert_eq!(run(&["EXISTS", "a"]), Value::Integer(1));
        assert_eq!(run(&["PEXPIREAT", "a", &huge]), Value::Integer(1));
        assert_eq!(run(&["EXISTS", "a"]), Value::Integer(1));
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
    #[test]
    fn incrby_decrby_and_setex() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);

        assert_eq!(run(&["INCRBY", "n", "10"]), Value::Integer(10));
        assert_eq!(run(&["DECRBY", "n", "3"]), Value::Integer(7));
        assert_eq!(run(&["INCRBY", "n", "-5"]), Value::Integer(2));
        let smallest = i64::MIN.to_string();
        assert_eq!(
            error_text(&["DECRBY", "n", &smallest]),
            "ERR decrement would overflow"
        );

        run(&["SETEX", "a", "10", "text"]);
        assert_eq!(
            run(&["GET", "a"]),
            Value::BulkString(Some(b"text".to_vec()))
        );
        assert_eq!(run(&["TTL", "a"]), Value::Integer(10));
        assert_eq!(
            error_text(&["SETEX", "a", "0", "text"]),
            "ERR invalid expire time in 'setex' command"
        );
    }

    #[test]
    fn hset_needs_complete_pairs() {
        let wrong_count = "ERR wrong number of arguments for 'hset' command";
        assert_eq!(error_text(&["HSET", "h", "a"]), wrong_count);
        assert_eq!(error_text(&["HSET", "h", "a", "1", "b"]), wrong_count);

        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);
        assert_eq!(run(&["HSET", "h", "a", "1", "b", "2"]), Value::Integer(2));
        assert_eq!(
            run(&["HGET", "h", "b"]),
            Value::BulkString(Some(b"2".to_vec()))
        );
    }

    #[test]
    fn a_list_works_as_a_queue() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);
        let bulk = |text: &str| Value::BulkString(Some(text.into()));

        assert_eq!(run(&["LPUSH", "q", "job1", "job2"]), Value::Integer(2));
        assert_eq!(run(&["LLEN", "q"]), Value::Integer(2));
        assert_eq!(
            run(&["LRANGE", "q", "0", "-1"]),
            Value::Array(vec![bulk("job2"), bulk("job1")])
        );
        assert_eq!(run(&["RPOP", "q"]), bulk("job1"));
        assert_eq!(run(&["RPOP", "q"]), bulk("job2"));
        assert_eq!(run(&["RPOP", "q"]), Value::BulkString(None));
    }

    #[test]
    fn using_the_wrong_type_gives_an_error() {
        let db = Db::default();
        let run = |parts: &[&str]| execute(Command::from_value(request(parts)).unwrap(), &db);
        let wrong_type =
            "WRONGTYPE Operation against a key holding the wrong kind of value".to_string();

        run(&["SET", "s", "text"]);
        run(&["RPUSH", "l", "a"]);
        assert_eq!(run(&["LPUSH", "s", "a"]), Value::Error(wrong_type.clone()));
        assert_eq!(run(&["GET", "l"]), Value::Error(wrong_type));
    }
}
