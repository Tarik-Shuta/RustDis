use std::collections::VecDeque;

use anyhow::Result;

use super::{Data, Db};

/// Which end of a list to work on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum End {
    Left,
    Right,
}

impl Db {
    /// Adds the values one by one to one end of the list and returns its new length.
    pub fn push(&self, key: Vec<u8>, values: Vec<Vec<u8>>, end: End) -> Result<usize> {
        let mut store = self.lock();
        let list = store
            .get_or_insert(key, Data::List(VecDeque::new()))
            .as_list()?;
        for value in values {
            match end {
                End::Left => list.push_front(value),
                End::Right => list.push_back(value),
            }
        }
        Ok(list.len())
    }

    /// Removes and returns the value at one end, or `None` if the key doesn't exist.
    pub fn pop(&self, key: &[u8], end: End) -> Result<Option<Vec<u8>>> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(None);
        };
        let list = entry.data.as_list()?;
        let value = match end {
            End::Left => list.pop_front(),
            End::Right => list.pop_back(),
        };
        if list.is_empty() {
            store.remove(key); // like Redis: an empty list doesn't exist
        }
        Ok(value)
    }

    pub fn list_len(&self, key: &[u8]) -> Result<usize> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(0);
        };
        Ok(entry.data.as_list()?.len())
    }

    /// Returns the values from `start` to `stop`, both included. `-1` means the last one.
    pub fn list_range(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>> {
        let mut store = self.lock();
        let Some(entry) = store.get(key) else {
            return Ok(Vec::new());
        };
        let list = entry.data.as_list()?;

        let len = list.len() as i64;
        let from_front = |index: i64| if index < 0 { index + len } else { index };
        let start = from_front(start).max(0);
        let stop = from_front(stop).min(len - 1);
        if start > stop {
            return Ok(Vec::new());
        }
        Ok(list
            .range(start as usize..=stop as usize)
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn values(text: &str) -> Vec<Vec<u8>> {
        text.split_whitespace()
            .map(|word| word.as_bytes().to_vec())
            .collect()
    }

    #[test]
    fn push_and_pop_at_both_ends() {
        let db = Db::default();
        let key = b"l".to_vec();
        assert_eq!(db.push(key.clone(), values("a b"), End::Right).unwrap(), 2);
        assert_eq!(db.push(key.clone(), values("c d"), End::Left).unwrap(), 4);
        assert_eq!(db.list_range(&key, 0, -1).unwrap(), values("d c a b"));
        assert_eq!(db.pop(&key, End::Left).unwrap(), Some(b"d".to_vec()));
        assert_eq!(db.pop(&key, End::Right).unwrap(), Some(b"b".to_vec()));
        assert_eq!(db.list_len(&key).unwrap(), 2);
    }

    #[test]
    fn empty_list_is_deleted() {
        let db = Db::default();
        let key = b"l".to_vec();
        db.push(key.clone(), values("a"), End::Left).unwrap();
        db.pop(&key, End::Left).unwrap();
        assert_eq!(db.exists(std::slice::from_ref(&key)), 0);
        assert_eq!(db.pop(&key, End::Left).unwrap(), None);
    }

    #[test]
    fn range_handles_negative_and_out_of_bounds_indexes() {
        let db = Db::default();
        db.push(b"l".to_vec(), values("a b c"), End::Right).unwrap();
        for (start, stop, expected) in [
            (0, -1, "a b c"),
            (0, 0, "a"),
            (-2, -1, "b c"),
            (1, 100, "b c"),
            (-100, 1, "a b"),
            (2, 1, ""),
            (5, 10, ""),
            (0, -100, ""),
            (i64::MIN, i64::MAX, "a b c"),
        ] {
            let range = db.list_range(b"l", start, stop).unwrap();
            assert_eq!(range, values(expected), "range {start} {stop}");
        }
    }

    #[test]
    fn wrong_type_is_an_error_and_changes_nothing() {
        let db = Db::default();
        db.set(b"s".to_vec(), b"text".to_vec(), None);
        assert!(db.push(b"s".to_vec(), values("a"), End::Left).is_err());
        assert!(db.pop(b"s", End::Left).is_err());
        assert_eq!(db.get(b"s").unwrap(), Some(b"text".to_vec()));

        db.push(b"l".to_vec(), values("a"), End::Left).unwrap();
        assert!(db.get(b"l").is_err());
    }
}
