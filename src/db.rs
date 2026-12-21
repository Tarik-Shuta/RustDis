use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// The in-memory database. Cloning it is cheap: every clone points to the same data.
#[derive(Clone, Default)]
pub struct Db {
    store: Arc<Mutex<Store>>,
}

/// A stored value and the moment it expires, if it has one.
struct Entry {
    value: Vec<u8>,
    expires_at: Option<Instant>,
}

/// The data behind the lock. Only `insert` and `remove` change it, which keeps both fields in sync.
#[derive(Default)]
struct Store {
    entries: HashMap<Vec<u8>, Entry>,
    /// Every key that has an expiry time, soonest first.
    deadlines: BTreeSet<(Instant, Vec<u8>)>,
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
    fn get(&mut self, key: &[u8]) -> Option<&Entry> {
        let expires_at = self.entries.get(key)?.expires_at;
        if expires_at.is_some_and(|at| at <= Instant::now()) {
            self.remove(key);
        }
        self.entries.get(key)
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

    /// Returns a copy of the value, or `None` if the key doesn't exist.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.lock().get(key).map(|entry| entry.value.clone())
    }

    /// Stores the value, replacing any old one and its expiry time.
    pub fn set(&self, key: Vec<u8>, value: Vec<u8>, ttl: Option<Duration>) {
        let expires_at = ttl.map(|ttl| Instant::now() + ttl);
        self.lock().insert(key, Entry { value, expires_at });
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

    /// Makes the key expire after `ttl`. Returns `false` if the key doesn't exist.
    pub fn expire(&self, key: Vec<u8>, ttl: Duration) -> bool {
        let mut store = self.lock();
        let Some(mut entry) = store.take(&key) else {
            return false;
        };
        entry.expires_at = Some(Instant::now() + ttl);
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
        Some(entry.expires_at.map(|at| at - Instant::now()))
    }

    /// Active expiry: deletes up to `limit` expired keys and returns how many it deleted.
    pub fn remove_expired(&self, limit: usize) -> usize {
        let mut store = self.lock();
        let now = Instant::now();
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
            removed += 1;
        }
        removed
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;

    #[test]
    fn set_get_exists_and_del() {
        let db = Db::default();
        assert_eq!(db.get(b"a"), None);

        db.set(b"a".to_vec(), b"1".to_vec(), None);
        db.set(b"a".to_vec(), b"2".to_vec(), None);
        assert_eq!(db.get(b"a"), Some(b"2".to_vec()));

        let keys = [b"a".to_vec(), b"a".to_vec(), b"missing".to_vec()];
        assert_eq!(db.exists(&keys), 2);
        assert_eq!(db.del(&keys), 1);
        assert_eq!(db.get(b"a"), None);
    }

    #[test]
    fn clones_share_the_same_data() {
        let db = Db::default();
        let other = db.clone();
        db.set(b"a".to_vec(), b"1".to_vec(), None);
        assert_eq!(other.get(b"a"), Some(b"1".to_vec()));
    }

    #[test]
    fn expired_keys_act_as_if_they_never_existed() {
        let db = Db::default();
        let key = b"a".to_vec();
        let ttl = Some(Duration::from_millis(20));

        db.set(key.clone(), b"1".to_vec(), ttl);
        assert_eq!(db.get(&key), Some(b"1".to_vec()));
        sleep(Duration::from_millis(40));
        assert_eq!(db.get(&key), None);

        db.set(key.clone(), b"1".to_vec(), ttl);
        sleep(Duration::from_millis(40));
        assert_eq!(db.exists(std::slice::from_ref(&key)), 0);

        db.set(key.clone(), b"1".to_vec(), ttl);
        sleep(Duration::from_millis(40));
        assert_eq!(db.del(&[key]), 0);
    }

    #[test]
    fn remove_expired_deletes_only_expired_keys() {
        let db = Db::default();
        let ttl = Some(Duration::from_millis(20));
        for key in [b"a", b"b", b"c"] {
            db.set(key.to_vec(), b"1".to_vec(), ttl);
        }
        db.set(
            b"later".to_vec(),
            b"1".to_vec(),
            Some(Duration::from_secs(60)),
        );
        db.set(b"never".to_vec(), b"1".to_vec(), None);
        // These two had a short expiry, but no longer do.
        db.set(b"replaced".to_vec(), b"1".to_vec(), ttl);
        db.set(b"replaced".to_vec(), b"2".to_vec(), None);
        db.set(b"persisted".to_vec(), b"1".to_vec(), ttl);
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
