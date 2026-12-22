use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{Context, Result};
use tracing::{error, info, warn};

use crate::command::{Command, bulk_array, execute};
use crate::db::Db;
use crate::options::Fsync;
use crate::resp::{self, Value};

/// The append-only file: every command that changed the data, in the order they ran.
/// Cloning it is cheap: every clone writes to the same file.
#[derive(Clone)]
pub struct Aof {
    log: Arc<Mutex<Log>>,
}

/// The open file, behind the lock.
struct Log {
    /// `None` with `--appendonly no`: then nothing is saved.
    file: Option<File>,
    fsync: Fsync,
    /// Whether something was written since the last fsync.
    unsynced: bool,
}

impl Log {
    /// Adds an entry to the end of the file.
    fn append(&mut self, entry: &[u8]) {
        let Some(file) = &mut self.file else {
            return;
        };
        if let Err(e) = file.write_all(entry) {
            stop(e);
        }
        self.unsynced = true;
    }

    /// Adds a `DEL` for every key that expired.
    fn append_expired(&mut self, db: &Db) {
        for key in db.take_expired() {
            let del = bulk_array(vec![b"DEL".to_vec(), key]);
            self.append(&resp::serialize(&del));
        }
    }

    /// With `--appendfsync always`, waits until everything written is really on the disk.
    fn sync_if_always(&mut self) {
        if self.fsync == Fsync::Always
            && self.unsynced
            && let Some(file) = &self.file
        {
            // shortcut: this blocks a tokio thread, give the file its own thread if `always` gets slow
            if let Err(e) = file.sync_data() {
                stop(e);
            }
            self.unsynced = false;
        }
    }
}

impl Aof {
    /// Opens the file, or creates it, and runs every command in it to rebuild the data.
    pub fn open(path: impl AsRef<Path>, fsync: Fsync, db: &Db) -> Result<Aof> {
        let path = path.as_ref();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)
            .with_context(|| format!("cannot open {}", path.display()))?;
        file.try_lock()
            .with_context(|| format!("another server is using {}", path.display()))?;
        sync_folder(path)?;
        // shortcut: the whole file is in memory while loading, read it in pieces if it gets huge
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;

        let complete =
            replay(&bytes, db).with_context(|| format!("{} is damaged", path.display()))?;
        if complete < bytes.len() {
            // The server was killed halfway through a write. Remove the half command, or the
            // next one would be glued to it.
            warn!("removing an incomplete command from the end of the file");
            file.set_len(complete as u64)?;
        }
        Ok(Aof {
            log: Arc::new(Mutex::new(Log {
                file: Some(file),
                fsync,
                unsynced: false,
            })),
        })
    }

    /// For `--appendonly no`: runs commands without saving them.
    pub fn disabled() -> Aof {
        Aof {
            log: Arc::new(Mutex::new(Log {
                file: None,
                fsync: Fsync::No,
                unsynced: false,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Log> {
        self.log.lock().unwrap()
    }

    /// Runs a command and saves it if it changed something. Returns the reply.
    pub fn execute(&self, command: Command, raw: &[u8], db: &Db) -> Value {
        let entry = command.log_entry(raw);
        // Locked until the end, so commands are saved in exactly the order they ran.
        let mut log = self.lock();
        let reply = execute(command, db);
        log.append_expired(db);
        // An error or a null reply (popping from a missing list) means nothing changed.
        let changed = !matches!(reply, Value::Error(_) | Value::BulkString(None));
        if let Some(entry) = entry
            && changed
        {
            log.append(&entry);
        }
        log.sync_if_always();
        reply
    }

    /// Deletes up to `limit` expired keys and returns how many it deleted.
    pub fn remove_expired(&self, db: &Db, limit: usize) -> usize {
        let mut log = self.lock();
        let removed = db.remove_expired(limit);
        log.append_expired(db);
        log.sync_if_always();
        removed
    }

    /// Forces everything written so far onto the disk. For `--appendfsync everysec`.
    pub fn sync(&self) {
        let file = {
            let mut log = self.lock();
            if !log.unsynced {
                return;
            }
            log.unsynced = false;
            log.file.as_ref().map(File::try_clone)
        };
        // The lock is released here, so clients don't wait for the disk.
        if let Some(file) = file
            && let Err(e) = file.and_then(|file| file.sync_data())
        {
            stop(e);
        }
    }
}

/// Runs every complete command in `bytes`. Returns how many bytes those commands take up.
fn replay(bytes: &[u8], db: &Db) -> Result<usize> {
    let mut pos = 0;
    let mut count = 0;
    db.set_loading(true);
    while let Some((value, used)) =
        resp::parse(&bytes[pos..]).with_context(|| format!("bad data at byte {pos}"))?
    {
        let command =
            Command::from_value(value).with_context(|| format!("bad command at byte {pos}"))?;
        execute(command, db);
        pos += used;
        count += 1;
    }
    db.set_loading(false);
    info!("loaded {count} commands from the append-only file");
    Ok(pos)
}

/// Makes sure a new or renamed file is still in its folder after a power cut.
fn sync_folder(path: &Path) -> Result<()> {
    if let Some(folder) = path.parent() {
        File::open(folder)?.sync_all()?;
    }
    Ok(())
}

/// Stops the server if saving fails: better than telling clients their data is saved when it isn't.
fn stop(e: std::io::Error) -> ! {
    error!("cannot write to the append-only file, stopping: {e}");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::thread::sleep;
    use std::time::Duration;

    /// An empty place for a test's file. Every test needs its own name.
    fn temp_file(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("rustdis-{}-{name}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    /// Starts a "server": an empty database, filled from the file.
    fn start(path: &Path) -> (Db, Aof) {
        let db = Db::default();
        let aof = Aof::open(path, Fsync::Always, &db).unwrap();
        (db, aof)
    }

    /// Runs a command written as text, like in redis-cli.
    fn run((db, aof): &(Db, Aof), text: &str) -> Value {
        let args = text.split(' ').map(|word| word.into()).collect();
        let request = bulk_array(args);
        let raw = resp::serialize(&request);
        aof.execute(Command::from_value(request).unwrap(), &raw, db)
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(Some(text.into()))
    }

    #[test]
    fn every_type_survives_a_restart() {
        let path = temp_file("types");
        let server = start(&path);
        for command in [
            "SET s old",
            "SET s new",
            "INCR n",
            "INCR n",
            "DECR m",
            "RPUSH l a b c",
            "LPUSH l z",
            "LPOP l",
            "RPOP l",
            "HSET h f 1 g 2",
            "HDEL h f",
            "SADD t x y",
            "SREM t x",
            "SET gone 1",
            "DEL gone",
        ] {
            run(&server, command);
        }
        drop(server);

        let server = start(&path);
        assert_eq!(run(&server, "GET s"), bulk("new"));
        assert_eq!(run(&server, "GET n"), bulk("2"));
        assert_eq!(run(&server, "GET m"), bulk("-1"));
        let list = Value::Array(vec![bulk("a"), bulk("b")]);
        assert_eq!(run(&server, "LRANGE l 0 -1"), list);
        let hash = Value::Array(vec![bulk("g"), bulk("2")]);
        assert_eq!(run(&server, "HGETALL h"), hash);
        assert_eq!(run(&server, "SMEMBERS t"), Value::Array(vec![bulk("y")]));
        assert_eq!(run(&server, "EXISTS gone"), Value::Integer(0));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn only_commands_that_change_something_are_saved() {
        let path = temp_file("reads");
        let server = start(&path);
        run(&server, "SET s text");
        let size = std::fs::metadata(&path).unwrap().len();
        for command in [
            "GET s",
            "TTL s",
            "KEYS *",
            "INCR s",
            "LPUSH s a",
            "RPOP missing",
        ] {
            run(&server, command);
        }
        assert_eq!(std::fs::metadata(&path).unwrap().len(), size);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn expiry_times_keep_counting_while_the_server_is_off() {
        let path = temp_file("expiry");
        let server = start(&path);
        run(&server, "SET short 1 PX 50");
        run(&server, "SET long 1 EX 100");
        run(&server, "SET kept 1 PX 50");
        run(&server, "PERSIST kept");
        run(&server, "SET counter 5 PX 50");
        run(&server, "INCR counter"); // must not come back as a new counter that never expires
        drop(server);
        sleep(Duration::from_millis(80));

        let server = start(&path);
        assert_eq!(run(&server, "EXISTS short counter"), Value::Integer(0));
        assert_eq!(run(&server, "TTL long"), Value::Integer(100));
        assert_eq!(run(&server, "TTL kept"), Value::Integer(-1));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_key_used_again_after_it_expired_starts_fresh() {
        let path = temp_file("fresh");
        let server = start(&path);
        run(&server, "SET lazy 5 PX 20");
        run(&server, "SET active 5 PX 20");
        sleep(Duration::from_millis(40));
        assert_eq!(run(&server, "INCR lazy"), Value::Integer(1));
        assert_eq!(server.1.remove_expired(&server.0, 10), 1);
        assert_eq!(run(&server, "INCR active"), Value::Integer(1));
        drop(server);

        let server = start(&path);
        assert_eq!(run(&server, "GET lazy"), bulk("1"));
        assert_eq!(run(&server, "GET active"), bulk("1"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_half_written_command_is_removed() {
        let path = temp_file("half");
        let whole = b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n";
        for cut in 1..whole.len() {
            std::fs::write(&path, [&whole[..], &whole[..cut]].concat()).unwrap();
            let server = start(&path);
            run(&server, "SET b 2");
            drop(server);

            let server = start(&path);
            assert_eq!(run(&server, "GET a"), bulk("1"), "cut at {cut}");
            assert_eq!(run(&server, "GET b"), bulk("2"), "cut at {cut}");
        }
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn without_a_file_commands_still_work() {
        let server = (Db::default(), Aof::disabled());
        run(&server, "SET a 1 PX 20");
        assert_eq!(run(&server, "GET a"), bulk("1"));
        sleep(Duration::from_millis(40));
        assert_eq!(server.1.remove_expired(&server.0, 10), 1);
        server.1.sync();
    }

    #[test]
    fn two_servers_cannot_use_the_same_file() {
        let path = temp_file("locked");
        let server = start(&path);
        assert!(Aof::open(&path, Fsync::No, &Db::default()).is_err());
        drop(server);
        start(&path);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_damaged_file_is_an_error_and_stays_untouched() {
        let path = temp_file("damaged");
        for bad in ["hello\r\n", "*1\r\n$3\r\nFOO\r\n"] {
            std::fs::write(&path, bad).unwrap();
            assert!(Aof::open(&path, Fsync::No, &Db::default()).is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), bad);
        }
        std::fs::remove_file(path).unwrap();
    }
}
