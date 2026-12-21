use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The in-memory database
#[derive(Clone, Default)]
pub struct Db {
    entries: Arc<Mutex<HashMap<Vec<u8>, Vec<u8>>>>,
}

impl Db {
    /// Returns a copy of the value, or `None` if the key doesn't exist
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let entries = self.entries.lock().unwrap();
        entries.get(key).cloned()
    }

    /// Stores the value, replacing any old one
    pub fn set(&self, key: Vec<u8>, value: Vec<u8>) {
        let mut entries = self.entries.lock().unwrap();
        entries.insert(key, value);
    }

    /// Deletes the keys and returns how many of them existed
    pub fn del(&self, keys: &[Vec<u8>]) -> usize {
        let mut entries = self.entries.lock().unwrap();
        keys.iter()
            .filter(|key| entries.remove(key.as_slice()).is_some())
            .count()
    }

    /// Counts how many of the keys exist. A key given twice counts twice
    pub fn exists(&self, keys: &[Vec<u8>]) -> usize {
        let entries = self.entries.lock().unwrap();
        keys.iter()
            .filter(|key| entries.contains_key(key.as_slice()))
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_get_exists_and_del() {
        let db = Db::default();
        assert_eq!(db.get(b"a"), None);

        db.set(b"a".to_vec(), b"1".to_vec());
        db.set(b"a".to_vec(), b"2".to_vec());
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
        db.set(b"a".to_vec(), b"1".to_vec());
        assert_eq!(other.get(b"a"), Some(b"1".to_vec()));
    }
}
