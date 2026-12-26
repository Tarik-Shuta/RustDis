use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{Context, Result, bail};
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
    path: PathBuf,
    fsync: Fsync,
    /// Entries that still have to be written to the file.
    pending: Vec<u8>,
    /// Whether something was written since the last fsync.
    unsynced: bool,
    /// Whether a rewrite is running.
    rewriting: bool,
}

impl Log {
    /// Adds an entry. It reaches the file at the next `flush`.
    fn append(&mut self, entry: &[u8]) {
        if self.file.is_some() {
            self.pending.extend_from_slice(entry);
        }
    }

    /// Adds a `DEL` for every key that expired.
    fn append_expired(&mut self, db: &Db) {
        for key in db.take_expired() {
            let del = bulk_array(vec![b"DEL".to_vec(), key]);
            self.append(&resp::serialize(&del));
        }
    }

    /// Writes everything that is waiting to the file, in one go.
    /// With `--appendfsync always`, also waits until it is really on the disk.
    fn flush(&mut self) {
        let Some(file) = &mut self.file else {
            return;
        };
        if !self.pending.is_empty() {
            if let Err(e) = file.write_all(&std::mem::take(&mut self.pending)) {
                stop(e);
            }
            self.unsynced = true;
        }
        if self.fsync == Fsync::Always && self.unsynced {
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
                path: path.to_path_buf(),
                rewriting: false,
                fsync,
                unsynced: false,
                pending: Vec::new(),
            })),
        })
    }

    /// For `--appendonly no`: runs commands without saving them.
    pub fn disabled() -> Aof {
        Aof {
            log: Arc::new(Mutex::new(Log {
                file: None,
                path: PathBuf::new(),
                rewriting: false,
                fsync: Fsync::No,
                unsynced: false,
                pending: Vec::new(),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Log> {
        self.log.lock().unwrap()
    }

    /// Runs a command and saves it if it changed something. Returns the reply.
    /// Call `flush` before sending the reply: until then the command isn't in the file yet.
    pub fn execute(&self, command: Command, raw: &[u8], db: &Db) -> Value {
        if command == Command::RewriteAof {
            return match self.start_rewrite(db) {
                Ok(()) => {
                    Value::SimpleString("Background append only file rewriting started".into())
                }
                Err(e) => Value::Error(e.to_string()),
            };
        }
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
        reply
    }

    /// Writes the saved commands to the file.
    pub fn flush(&self) {
        self.lock().flush();
    }

    /// Deletes up to `limit` expired keys and returns how many it deleted.
    pub fn remove_expired(&self, db: &Db, limit: usize) -> usize {
        let mut log = self.lock();
        let removed = db.remove_expired(limit);
        log.append_expired(db);
        log.flush();
        removed
    }

    /// Forces everything written so far onto the disk. For `--appendfsync everysec`.
    pub fn sync(&self) {
        let file = {
            let mut log = self.lock();
            log.flush();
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
/// `BGREWRITEAOF`: replaces the file with the shortest one that gives the same data.
impl Aof {
    /// Starts a rewrite in its own thread, so clients can keep working.
    fn start_rewrite(&self, db: &Db) -> Result<()> {
        let (commands, old_len) = self.begin_rewrite(db)?;
        let aof = self.clone();
        std::thread::spawn(move || {
            match aof.finish_rewrite(commands, old_len) {
                Ok(()) => info!("rewrote the append-only file"),
                // The old file is still there and complete, so nothing is lost.
                Err(e) => error!("cannot rewrite the append-only file: {e:#}"),
            }
            aof.lock().rewriting = false;
        });
        Ok(())
    }

    /// Step 1: copies the current data, and remembers how long the file is at this moment.
    fn begin_rewrite(&self, db: &Db) -> Result<(Vec<Vec<Vec<u8>>>, u64)> {
        let mut log = self.lock();
        log.flush(); // or these commands would end up in the new file twice
        let Some(file) = &log.file else {
            bail!("ERR the append-only file is turned off");
        };
        if log.rewriting {
            bail!("ERR Background append only file rewriting already in progress");
        }
        let old_len = file.metadata()?.len();
        log.rewriting = true;
        // shortcut: clients wait while the data is copied, copy it in parts if it gets huge
        Ok((db.dump(), old_len))
    }

    /// Step 2: writes the new file, adds what clients changed meanwhile, and swaps the files.
    fn finish_rewrite(&self, commands: Vec<Vec<Vec<u8>>>, old_len: u64) -> Result<()> {
        let path = self.lock().path.clone();
        let new_path = path.with_extension("rewrite.aof");
        let mut writer = BufWriter::new(File::create(&new_path)?);
        for command in commands {
            writer.write_all(&resp::serialize(&bulk_array(command)))?;
        }
        let mut new = writer.into_inner()?;
        new.sync_data()?; // the slow part, while clients keep working

        // From here on clients wait, so nothing can be added to the old file anymore.
        let mut log = self.lock();
        log.flush();
        let mut old = File::open(&path)?;
        old.seek(SeekFrom::Start(old_len))?;
        std::io::copy(&mut old, &mut new)?;
        new.sync_data()?;
        new.try_lock()?;
        std::fs::rename(&new_path, &path)?;
        log.file = Some(new);
        log.unsynced = false;
        sync_folder(&path)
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
        // Without fsync, or a slow disk could make short expiry times run out too early.
        let aof = Aof::open(path, Fsync::No, &db).unwrap();
        (db, aof)
    }

    /// Runs a command written as text, like in redis-cli.
    fn run((db, aof): &(Db, Aof), text: &str) -> Value {
        let args = text.split(' ').map(|word| word.into()).collect();
        let request = bulk_array(args);
        let raw = resp::serialize(&request);
        let reply = aof.execute(Command::from_value(request).unwrap(), &raw, db);
        aof.flush();
        reply
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(Some(text.into()))
    }

    #[test]
    fn every_type_survives_a_restart() {
        let path = temp_file("types");
        let db = Db::default();
        let server = (db.clone(), Aof::open(&path, Fsync::Always, &db).unwrap());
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
    fn a_rewrite_keeps_the_data_and_shrinks_the_file() {
        let path = temp_file("rewrite");
        let server = start(&path);
        for _ in 0..100 {
            run(&server, "INCR n");
        }
        for command in [
            "RPUSH l a b c",
            "HSET h f 1",
            "SADD t x",
            "SET long 1 EX 100",
            "EXPIRE l 100",
            "SET short 1 PX 1",
        ] {
            run(&server, command);
        }
        sleep(Duration::from_millis(5));
        let old_size = std::fs::metadata(&path).unwrap().len();

        let (commands, old_len) = server.1.begin_rewrite(&server.0).unwrap();
        // Clients keep working while the new file is written.
        run(&server, "INCR n");
        run(&server, "RPUSH l d");
        run(&server, "DEL t");
        let again = run(&server, "BGREWRITEAOF");
        assert!(matches!(again, Value::Error(_)), "{again:?}");
        server.1.finish_rewrite(commands, old_len).unwrap();
        run(&server, "HSET h g 2");
        assert!(std::fs::metadata(&path).unwrap().len() < old_size / 4);
        // The new file is locked too.
        assert!(Aof::open(&path, Fsync::No, &Db::default()).is_err());
        drop(server);

        let server = start(&path);
        assert_eq!(run(&server, "GET n"), bulk("101"));
        let list = Value::Array(vec![bulk("a"), bulk("b"), bulk("c"), bulk("d")]);
        assert_eq!(run(&server, "LRANGE l 0 -1"), list);
        assert_eq!(run(&server, "TTL l"), Value::Integer(100));
        assert_eq!(run(&server, "TTL long"), Value::Integer(100));
        assert_eq!(run(&server, "HGET h f"), bulk("1"));
        assert_eq!(run(&server, "HGET h g"), bulk("2"));
        assert_eq!(run(&server, "EXISTS t short"), Value::Integer(0));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_rewrite_does_not_save_waiting_commands_twice() {
        let path = temp_file("waiting");
        let (db, aof) = start(&path);
        let raw = b"*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n";
        let (request, _) = resp::parse(raw).unwrap().unwrap();
        // Not flushed yet, so it's still waiting when the rewrite starts.
        aof.execute(Command::from_value(request).unwrap(), raw, &db);
        let (commands, old_len) = aof.begin_rewrite(&db).unwrap();
        aof.finish_rewrite(commands, old_len).unwrap();
        drop((db, aof));

        assert_eq!(run(&start(&path), "GET n"), bulk("1"));
        std::fs::remove_file(path).unwrap();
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
