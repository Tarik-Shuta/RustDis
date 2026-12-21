use std::collections::HashMap;

use anyhow::Result;

use super::{Data, Db};

impl Db {
    /// Sets the fields and returns how many of them are new.
    pub fn hash_set(&self, key: Vec<u8>, fields: Vec<(Vec<u8>, Vec<u8>)>) -> Result<usize> {
        let mut store = self.lock();
        let hash = store
            .get_or_insert(key, Data::Hash(HashMap::new()))
            .as_hash()?;
        let old_len = hash.len();
        hash.extend(fields);
        Ok(hash.len() - old_len)
    }

    pub fn hash_get(&self, key: &[u8], field: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(None);
        };
        Ok(entry.data.as_hash()?.get(field).cloned())
    }

    /// Deletes the fields and returns how many of them existed.
    pub fn hash_del(&self, key: &[u8], fields: &[Vec<u8>]) -> Result<usize> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(0);
        };
        let hash = entry.data.as_hash()?;
        let old_len = hash.len();
        for field in fields {
            hash.remove(field);
        }
        let removed = old_len - hash.len();
        if hash.is_empty() {
            store.remove(key); // like Redis: an empty hash doesn't exist
        }
        Ok(removed)
    }

    /// Returns every field followed by its value, in no particular order.
    pub fn hash_get_all(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(Vec::new());
        };
        let hash = entry.data.as_hash()?;
        Ok(hash
            .iter()
            .flat_map(|(field, value)| [field.clone(), value.clone()])
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(field: &str, value: &str) -> (Vec<u8>, Vec<u8>) {
        (field.into(), value.into())
    }

    #[test]
    fn set_get_and_delete_fields() {
        let db = Db::default();
        let key = b"h".to_vec();
        let fields = vec![pair("a", "1"), pair("b", "2")];
        assert_eq!(db.hash_set(key.clone(), fields).unwrap(), 2);
        // "a" is overwritten, so only "c" is new.
        let fields = vec![pair("a", "9"), pair("c", "3")];
        assert_eq!(db.hash_set(key.clone(), fields).unwrap(), 1);
        assert_eq!(db.hash_get(&key, b"a").unwrap(), Some(b"9".to_vec()));
        assert_eq!(db.hash_get(&key, b"nope").unwrap(), None);

        let fields = [b"b".to_vec(), b"c".to_vec(), b"nope".to_vec()];
        assert_eq!(db.hash_del(&key, &fields).unwrap(), 2);
        let left = db.hash_get_all(&key).unwrap();
        assert_eq!(left, [b"a".to_vec(), b"9".to_vec()]);

        assert_eq!(db.hash_del(&key, &[b"a".to_vec()]).unwrap(), 1);
        assert_eq!(db.exists(&[key]), 0);
    }
}
