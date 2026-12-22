mod dump;
mod hash;
mod list;
mod set;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use anyhow::{Result, bail};

pub use list::End;

const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// Reads a whole number written the normal way, so not `+5`, `007` or ` 5`. Same rules as Redis.
pub fn parse_integer(text: &[u8]) -> Result<i64> {
    let number = std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse::<i64>().ok());
    match number {
        Some(number) if number.to_string().as_bytes() == text => Ok(number),
        _ => bail!("ERR value is not an integer or out of range"),
    }
}

/// The in-memory database. Cloning it is cheap: every clone points to the same data.
#[derive(Clone, Default)]
pub struct Db {
    store: Arc<Mutex<Store>>,
}

/// The kinds of value a key can hold.
enum Data {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Hash(HashMap<Vec<u8>, Vec<u8>>),
    Set(HashSet<Vec<u8>>),
}

impl Data {
    fn as_string(&mut self) -> Result<&mut Vec<u8>> {
        match self {
            Data::String(value) => Ok(value),
            _ => bail!(WRONG_TYPE),
        }
    }

    fn as_list(&mut self) -> Result<&mut VecDeque<Vec<u8>>> {
        match self {
            Data::List(list) => Ok(list),
            _ => bail!(WRONG_TYPE),
        }
    }

    fn as_hash(&mut self) -> Result<&mut HashMap<Vec<u8>, Vec<u8>>> {
        match self {
            Data::Hash(hash) => Ok(hash),
            _ => bail!(WRONG_TYPE),
        }
    }

    fn as_set(&mut self) -> Result<&mut HashSet<Vec<u8>>> {
        match self {
            Data::Set(set) => Ok(set),
            _ => bail!(WRONG_TYPE),
        }
    }
}

/// A stored value and the moment it expires, if it has one.
struct Entry {
    data: Data,
    expires_at: Option<SystemTime>,
}

/// The data behind the lock. Only `insert` and `remove` touch `deadlines`, which keeps both
/// fields in sync, so never change an entry's `expires_at` in place.
#[derive(Default)]
struct Store {
    entries: HashMap<Vec<u8>, Entry>,
    /// Every key that has an expiry time, soonest first.
    deadlines: BTreeSet<(SystemTime, Vec<u8>)>,
    /// Keys deleted because their time was up, until `take_expired` collects them.
    expired: Vec<Vec<u8>>,
    /// While the saved file is loading, nothing expires.
    loading: bool,
}

impl Store {
    fn insert(&mut self, key: Vec<u8>, entry: Entry) {
        self.remove(&key);
        if let Some(expires_at) = entry.expires_at {
            self.deadlines.insert((expires_at, key.clone()));
        }
        self.entries.insert(key, entry);
    }

    fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let entry = self.entries.remove(key)?;
        if let Some(expires_at) = entry.expires_at {
            self.deadlines.remove(&(expires_at, key.to_vec()));
        }
        Some(entry)
    }

    /// Lazy expiry: returns the entry, but deletes it first if its time is up.
    fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        let expires_at = self.entries.get(key)?.expires_at;
        if !self.loading && expires_at.is_some_and(|at| at <= SystemTime::now()) {
            self.remove(key);
            self.expired.push(key.to_vec());
        }
        self.entries.get_mut(key)
    }

    /// Returns the key's data, storing `empty` first if the key doesn't exist.
    fn get_or_insert(&mut self, key: Vec<u8>, empty: Data) -> &mut Data {
        self.get(&key); // deletes the key if it has expired
        let new = Entry {
            data: empty,
            expires_at: None,
        };
        &mut self.entries.entry(key).or_insert(new).data
    }

    /// Like `remove`, but returns `None` if the entry had already expired.
    fn take(&mut self, key: &[u8]) -> Option<Entry> {
        self.get(key)?;
        self.remove(key)
    }
}

impl Db {
    fn lock(&self) -> MutexGuard<'_, Store> {
        self.store.lock().unwrap()
    }

    /// Returns a copy of the string, or `None` if the key doesn't exist.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(None);
        };
        Ok(Some(entry.data.as_string()?.clone()))
    }

    /// Stores a string, replacing any old value (of any type) and its expiry time.
    pub fn set(&self, key: Vec<u8>, value: Vec<u8>, expires_at: Option<SystemTime>) {
        let data = Data::String(value);
        self.lock().insert(key, Entry { data, expires_at });
    }

    /// Adds `amount` to the number stored as a string and returns the result.
    /// A missing key counts as 0. The expiry time doesn't change.
    pub fn increment(&self, key: Vec<u8>, amount: i64) -> Result<i64> {
        let mut store = self.lock();
        let text = store
            .get_or_insert(key, Data::String(b"0".to_vec()))
            .as_string()?;
        let Some(number) = parse_integer(text)?.checked_add(amount) else {
            bail!("ERR increment or decrement would overflow");
        };
        *text = number.to_string().into_bytes();
        Ok(number)
    }

    /// Returns every key, in no particular order.
    pub fn keys(&self) -> Vec<Vec<u8>> {
        let now = SystemTime::now();
        self.lock()
            .entries
            .iter()
            .filter(|(_, entry)| entry.expires_at.is_none_or(|at| at > now))
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Returns the name of the key's type, or `none` if the key doesn't exist.
    pub fn type_name(&self, key: &[u8]) -> &'static str {
        match self.lock().get(key).map(|entry| &entry.data) {
            None => "none",
            Some(Data::String(_)) => "string",
            Some(Data::List(_)) => "list",
            Some(Data::Hash(_)) => "hash",
            Some(Data::Set(_)) => "set",
        }
    }

    /// Deletes the keys and returns how many of them existed.
    pub fn del(&self, keys: &[Vec<u8>]) -> usize {
        let mut store = self.lock();
        keys.iter().filter(|key| store.take(key).is_some()).count()
    }

    /// Counts how many of the keys exist. A key given twice counts twice, like in Redis.
    pub fn exists(&self, keys: &[Vec<u8>]) -> usize {
        let mut store = self.lock();
        keys.iter().filter(|key| store.get(key).is_some()).count()
    }

    /// Makes the key expire at `expires_at`. Returns `false` if the key doesn't exist.
    pub fn expire(&self, key: Vec<u8>, expires_at: SystemTime) -> bool {
        let mut store = self.lock();
        let Some(mut entry) = store.take(&key) else {
            return false;
        };
        entry.expires_at = Some(expires_at);
        store.insert(key, entry);
        true
    }

    /// Removes the expiry time. Returns `false` if the key doesn't exist or had none.
    pub fn persist(&self, key: Vec<u8>) -> bool {
        let mut store = self.lock();
        let Some(mut entry) = store.take(&key) else {
            return false;
        };
        let had_expiry = entry.expires_at.take().is_some();
        store.insert(key, entry);
        had_expiry
    }

    /// Returns the time left: `None` if the key doesn't exist, `Some(None)` if it never expires.
    pub fn ttl(&self, key: &[u8]) -> Option<Option<Duration>> {
        let mut store = self.lock();
        let entry = store.get(key)?;
        let left = |at: SystemTime| at.duration_since(SystemTime::now()).unwrap_or_default();
        Some(entry.expires_at.map(left))
    }

    /// Active expiry: deletes up to `limit` expired keys and returns how many it deleted.
    pub fn remove_expired(&self, limit: usize) -> usize {
        let mut store = self.lock();
        let now = SystemTime::now();
        let mut removed = 0;
        while removed < limit {
            let Some((expires_at, key)) = store.deadlines.first() else {
                break;
            };
            if *expires_at > now {
                break; // soonest first, so nothing after this has expired either
            }
            let key = key.clone();
            store.remove(&key);
            store.expired.push(key);
            removed += 1;
        }
        removed
    }

    /// Returns the keys that expired since the last call.
    pub fn take_expired(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.lock().expired)
    }

    /// Turns expiry off while the saved file is loading, and on again afterwards.
    pub fn set_loading(&self, loading: bool) {
        self.lock().loading = loading;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;

    fn millis_from_now(millis: u64) -> SystemTime {
        SystemTime::now() + Duration::from_millis(millis)
    }

    #[test]
    fn increment_counts_and_keeps_the_expiry() {
        let db = Db::default();
        let key = b"n".to_vec();
        assert_eq!(db.increment(key.clone(), 1).unwrap(), 1);
        db.expire(key.clone(), millis_from_now(60_000));
        assert_eq!(db.increment(key.clone(), -3).unwrap(), -2);
        assert!(db.ttl(&key).flatten().is_some());

        // Not a number, or too big to add 1 to: an error, and the value stays the same.
        for bad in ["abc", "+5", "007", "", "9223372036854775807"] {
            db.set(key.clone(), bad.into(), None);
            assert!(db.increment(key.clone(), 1).is_err(), "{bad}");
            assert_eq!(db.get(&key).unwrap(), Some(bad.into()));
        }
    }

    #[test]
    fn keys_leaves_out_expired_keys() {
        let db = Db::default();
        db.set(b"a".to_vec(), b"1".to_vec(), None);
        db.set(b"b".to_vec(), b"1".to_vec(), Some(SystemTime::now()));
        assert_eq!(db.keys(), [b"a".to_vec()]);
    }

    #[test]
    fn set_get_exists_and_del() {
        let db = Db::default();
        assert_eq!(db.get(b"a").unwrap(), None);

        db.set(b"a".to_vec(), b"1".to_vec(), None);
        db.set(b"a".to_vec(), b"2".to_vec(), None);
        assert_eq!(db.get(b"a").unwrap(), Some(b"2".to_vec()));

        let keys = [b"a".to_vec(), b"a".to_vec(), b"missing".to_vec()];
        assert_eq!(db.exists(&keys), 2);
        assert_eq!(db.del(&keys), 1);
        assert_eq!(db.get(b"a").unwrap(), None);
    }

    #[test]
    fn clones_share_the_same_data() {
        let db = Db::default();
        let other = db.clone();
        db.set(b"a".to_vec(), b"1".to_vec(), None);
        assert_eq!(other.get(b"a").unwrap(), Some(b"1".to_vec()));
    }

    #[test]
    fn expired_keys_act_as_if_they_never_existed() {
        let db = Db::default();
        let key = b"a".to_vec();
        let soon = || Some(millis_from_now(20));

        db.set(key.clone(), b"1".to_vec(), soon());
        assert_eq!(db.get(&key).unwrap(), Some(b"1".to_vec()));
        sleep(Duration::from_millis(40));
        assert_eq!(db.get(&key).unwrap(), None);

        db.set(key.clone(), b"1".to_vec(), soon());
        sleep(Duration::from_millis(40));
        assert_eq!(db.exists(std::slice::from_ref(&key)), 0);

        db.set(key.clone(), b"1".to_vec(), soon());
        sleep(Duration::from_millis(40));
        assert_eq!(db.del(&[key]), 0);
    }

    #[test]
    fn remove_expired_deletes_only_expired_keys() {
        let db = Db::default();
        let soon = Some(millis_from_now(20));
        for key in [b"a", b"b", b"c"] {
            db.set(key.to_vec(), b"1".to_vec(), soon);
        }
        db.set(
            b"later".to_vec(),
            b"1".to_vec(),
            Some(millis_from_now(60_000)),
        );
        db.set(b"never".to_vec(), b"1".to_vec(), None);
        // These two had a short expiry, but no longer do.
        db.set(b"replaced".to_vec(), b"1".to_vec(), soon);
        db.set(b"replaced".to_vec(), b"2".to_vec(), None);
        db.set(b"persisted".to_vec(), b"1".to_vec(), soon);
        db.persist(b"persisted".to_vec());
        sleep(Duration::from_millis(40));

        assert_eq!(db.remove_expired(2), 2);
        assert_eq!(db.remove_expired(2), 1);
        assert_eq!(db.remove_expired(2), 0);
        let store = db.lock();
        assert_eq!(store.entries.len(), 4);
        assert_eq!(store.deadlines.len(), 1);
    }
}
