use std::collections::HashSet;

use anyhow::Result;

use super::{Data, Db};

impl Db {
    /// Adds the members and returns how many of them are new.
    pub fn set_add(&self, key: Vec<u8>, members: Vec<Vec<u8>>) -> Result<usize> {
        let mut store = self.lock();
        let set = store
            .get_or_insert(key, Data::Set(HashSet::new()))
            .as_set()?;
        let old_len = set.len();
        set.extend(members);
        Ok(set.len() - old_len)
    }

    /// Removes the members and returns how many of them existed.
    pub fn set_remove(&self, key: &[u8], members: &[Vec<u8>]) -> Result<usize> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(0);
        };
        let set = entry.data.as_set()?;
        let old_len = set.len();
        for member in members {
            set.remove(member);
        }
        let removed = old_len - set.len();
        if set.is_empty() {
            store.remove(key); // like Redis: an empty set doesn't exist
        }
        Ok(removed)
    }

    /// Returns every member, in no particular order.
    pub fn set_members(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(Vec::new());
        };
        Ok(entry.data.as_set()?.iter().cloned().collect())
    }

    pub fn set_contains(&self, key: &[u8], member: &[u8]) -> Result<bool> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(false);
        };
        Ok(entry.data.as_set()?.contains(member))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_check_and_remove_members() {
        let db = Db::default();
        let key = b"s".to_vec();
        let a = || b"a".to_vec();
        let b = || b"b".to_vec();

        assert_eq!(db.set_add(key.clone(), vec![a(), b(), a()]).unwrap(), 2);
        assert_eq!(db.set_add(key.clone(), vec![a()]).unwrap(), 0);
        assert!(db.set_contains(&key, b"a").unwrap());

        assert_eq!(db.set_remove(&key, &[a(), a()]).unwrap(), 1);
        assert!(!db.set_contains(&key, b"a").unwrap());
        assert_eq!(db.set_members(&key).unwrap(), [b()]);

        assert_eq!(db.set_remove(&key, &[b()]).unwrap(), 1);
        assert_eq!(db.exists(&[key]), 0);
    }
}
