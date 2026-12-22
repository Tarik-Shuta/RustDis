use std::time::SystemTime;

use super::{Data, Db};
use crate::command::to_millis;

impl Db {
    /// Returns the shortest list of commands that rebuilds the current data.
    /// Each command is a list of its arguments, starting with its name.
    pub fn dump(&self) -> Vec<Vec<Vec<u8>>> {
        let store = self.lock();
        let now = SystemTime::now();
        let mut commands = Vec::new();
        for (key, entry) in &store.entries {
            if entry.expires_at.is_some_and(|at| at <= now) {
                continue;
            }
            let (name, values): (&str, Vec<Vec<u8>>) = match &entry.data {
                Data::String(value) => ("SET", vec![value.clone()]),
                Data::List(list) => ("RPUSH", list.iter().cloned().collect()),
                Data::Hash(hash) => (
                    "HSET",
                    hash.iter()
                        .flat_map(|(field, value)| [field.clone(), value.clone()])
                        .collect(),
                ),
                Data::Set(set) => ("SADD", set.iter().cloned().collect()),
            };
            let mut command = vec![name.into(), key.clone()];
            command.extend(values);
            commands.push(command);

            if let Some(at) = entry.expires_at {
                let at = to_millis(at).to_string().into_bytes();
                commands.push(vec!["PEXPIREAT".into(), key.clone(), at]);
            }
        }
        commands
    }
}
