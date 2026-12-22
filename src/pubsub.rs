use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::command::{Command, bulk_array};
use crate::resp::{Value, serialize};

/// How many messages can wait for one client before we disconnect it.
const MAX_WAITING: usize = 10_000;

/// Who is subscribed to what. Cloning it is cheap: every clone points to the same hub.
#[derive(Clone, Default)]
pub struct PubSub {
    hub: Arc<Mutex<Hub>>,
}

#[derive(Default)]
struct Hub {
    next_id: u64,
    /// The sending end of every client's message queue.
    clients: HashMap<u64, mpsc::Sender<Bytes>>,
    /// The ids of the clients in each channel. A channel without clients is removed.
    channels: HashMap<Vec<u8>, HashSet<u64>>,
}

impl Hub {
    fn leave(&mut self, channel: &[u8], id: u64) {
        if let Some(ids) = self.channels.get_mut(channel) {
            ids.remove(&id);
            if ids.is_empty() {
                self.channels.remove(channel);
            }
        }
    }
}

impl PubSub {
    fn lock(&self) -> MutexGuard<'_, Hub> {
        self.hub.lock().unwrap()
    }

    /// Creates the subscriber that belongs to one client connection.
    pub fn connect(&self) -> Subscriber {
        let (sender, messages) = mpsc::channel(MAX_WAITING);
        let mut hub = self.lock();
        let id = hub.next_id;
        hub.next_id += 1;
        hub.clients.insert(id, sender);
        Subscriber {
            id,
            pubsub: self.clone(),
            channels: HashSet::new(),
            messages,
        }
    }

    /// Sends a message to everyone in the channel. Returns how many clients that were.
    fn publish(&self, channel: &[u8], message: &[u8]) -> usize {
        let mut hub = self.lock();
        let Some(ids) = hub.channels.get(channel) else {
            return 0;
        };
        // Built once: cloning `Bytes` doesn't copy the data, however many subscribers there are.
        let message = Bytes::from(serialize(&bulk_array(vec![
            b"message".to_vec(),
            channel.to_vec(),
            message.to_vec(),
        ])));
        let mut received = 0;
        let mut too_slow = Vec::new();
        for id in ids {
            let sender = hub.clients.get(id);
            // `try_send` never waits: it fails if the queue is full.
            if sender.is_some_and(|sender| sender.try_send(message.clone()).is_ok()) {
                received += 1;
            } else {
                too_slow.push(*id);
            }
        }
        for id in too_slow {
            // Without a sender, `receive` returns `None` and the client is disconnected.
            hub.clients.remove(&id);
        }
        received
    }
}

/// One client's side of Pub/Sub: its channels and the messages waiting for it.
pub struct Subscriber {
    id: u64,
    pubsub: PubSub,
    channels: HashSet<Vec<u8>>,
    messages: mpsc::Receiver<Bytes>,
}

impl Subscriber {
    /// Waits until there are messages, and returns up to 100 of them as one piece of bytes.
    /// Returns `None` if the client was too slow and has to be disconnected.
    pub async fn receive(&mut self) -> Option<Vec<u8>> {
        let mut messages = Vec::new();
        match self.messages.recv_many(&mut messages, 100).await {
            0 => None,
            _ => Some(messages.concat()),
        }
    }

    /// Runs a command if it's about Pub/Sub, and returns its replies.
    /// Returns `None` for every other command: that one is for the database.
    pub fn execute(&mut self, command: &Command) -> Option<Vec<Value>> {
        let subscribed = !self.channels.is_empty();
        let replies = match command {
            Command::Subscribe { channels } => {
                channels.iter().map(|name| self.subscribe(name)).collect()
            }
            Command::Unsubscribe { channels } if channels.is_empty() && !subscribed => {
                vec![self.reply("unsubscribe", None)]
            }
            Command::Unsubscribe { channels } if channels.is_empty() => {
                let all = self.channels.clone();
                all.iter().map(|name| self.unsubscribe(name)).collect()
            }
            Command::Unsubscribe { channels } => {
                channels.iter().map(|name| self.unsubscribe(name)).collect()
            }
            // While subscribed, a client gets messages at any moment. Its replies have to be
            // arrays too, or it couldn't tell the two apart.
            Command::Ping { message } if subscribed => {
                let message = message.clone().unwrap_or_default();
                vec![bulk_array(vec![b"pong".to_vec(), message])]
            }
            _ if subscribed => vec![Value::Error(
                "ERR only SUBSCRIBE, UNSUBSCRIBE and PING are allowed while subscribed".into(),
            )],
            Command::Publish { channel, message } => {
                vec![Value::Integer(self.pubsub.publish(channel, message) as i64)]
            }
            _ => return None,
        };
        Some(replies)
    }

    fn subscribe(&mut self, channel: &[u8]) -> Value {
        let mut hub = self.pubsub.lock();
        let ids = hub.channels.entry(channel.to_vec()).or_default();
        ids.insert(self.id);
        drop(hub);
        self.channels.insert(channel.to_vec());
        self.reply("subscribe", Some(channel))
    }

    fn unsubscribe(&mut self, channel: &[u8]) -> Value {
        self.pubsub.lock().leave(channel, self.id);
        self.channels.remove(channel);
        self.reply("unsubscribe", Some(channel))
    }

    /// The reply for one channel: what happened, the channel, and how many are left.
    fn reply(&self, action: &str, channel: Option<&[u8]>) -> Value {
        Value::Array(vec![
            Value::BulkString(Some(action.into())),
            Value::BulkString(channel.map(|name| name.to_vec())),
            Value::Integer(self.channels.len() as i64),
        ])
    }
}

/// Runs when the client disconnects, for whatever reason.
impl Drop for Subscriber {
    fn drop(&mut self) {
        let mut hub = self.pubsub.lock();
        hub.clients.remove(&self.id);
        for channel in &self.channels {
            hub.leave(channel, self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs a Pub/Sub command written as text, like in redis-cli.
    fn run(client: &mut Subscriber, text: &str) -> Vec<Value> {
        let args = text.split(' ').map(|word| word.into()).collect();
        let command = Command::from_value(bulk_array(args)).unwrap();
        client.execute(&command).unwrap()
    }

    fn message(channel: &str, text: &str) -> Vec<u8> {
        let parts = vec!["message".into(), channel.into(), text.into()];
        serialize(&bulk_array(parts))
    }

    #[tokio::test]
    async fn everyone_in_the_channel_gets_the_message() {
        let pubsub = PubSub::default();
        let (mut ana, mut ben) = (pubsub.connect(), pubsub.connect());
        let mut sender = pubsub.connect();
        run(&mut ana, "SUBSCRIBE news sport");
        run(&mut ben, "SUBSCRIBE news");

        assert_eq!(run(&mut sender, "PUBLISH news hello"), [Value::Integer(2)]);
        assert_eq!(run(&mut sender, "PUBLISH sport goal"), [Value::Integer(1)]);
        assert_eq!(run(&mut sender, "PUBLISH empty hi"), [Value::Integer(0)]);
        let both = [message("news", "hello"), message("sport", "goal")].concat();
        assert_eq!(ana.receive().await, Some(both));
        assert_eq!(ben.receive().await, Some(message("news", "hello")));
        assert!(ben.messages.is_empty());
    }

    #[test]
    fn replies_count_the_channels() {
        let mut client = PubSub::default().connect();
        let reply = |action: &str, channel: &str, count| {
            Value::Array(vec![
                Value::BulkString(Some(action.into())),
                Value::BulkString(Some(channel.into())),
                Value::Integer(count),
            ])
        };
        assert_eq!(
            run(&mut client, "SUBSCRIBE a b a"),
            [
                reply("subscribe", "a", 1),
                reply("subscribe", "b", 2),
                reply("subscribe", "a", 2)
            ]
        );
        assert_eq!(
            run(&mut client, "UNSUBSCRIBE a nope"),
            [
                reply("unsubscribe", "a", 1),
                reply("unsubscribe", "nope", 1)
            ]
        );
        assert_eq!(
            run(&mut client, "UNSUBSCRIBE"),
            [reply("unsubscribe", "b", 0)]
        );
        let nothing = client.reply("unsubscribe", None);
        assert_eq!(run(&mut client, "UNSUBSCRIBE"), [nothing]);
    }

    #[test]
    fn a_subscribed_client_can_only_use_pubsub_commands() {
        let mut client = PubSub::default().connect();
        let get = Command::Get { key: b"a".to_vec() };
        assert_eq!(client.execute(&get), None);
        run(&mut client, "SUBSCRIBE news");
        assert!(matches!(client.execute(&get).unwrap()[0], Value::Error(_)));
        let pong = bulk_array(vec!["pong".into(), "hi".into()]);
        assert_eq!(run(&mut client, "PING hi"), [pong]);
        run(&mut client, "UNSUBSCRIBE");
        assert_eq!(client.execute(&get), None);
    }

    #[test]
    fn leaving_clients_are_forgotten() {
        let pubsub = PubSub::default();
        let mut client = pubsub.connect();
        run(&mut client, "SUBSCRIBE a b");
        run(&mut client, "UNSUBSCRIBE a");
        assert_eq!(pubsub.lock().channels.len(), 1);
        drop(client);
        assert!(pubsub.lock().channels.is_empty());
        assert!(pubsub.lock().clients.is_empty());
    }

    #[tokio::test]
    async fn a_client_that_is_too_slow_is_disconnected() {
        let pubsub = PubSub::default();
        let (mut slow, mut sender) = (pubsub.connect(), pubsub.connect());
        run(&mut slow, "SUBSCRIBE news");
        for _ in 0..MAX_WAITING {
            assert_eq!(run(&mut sender, "PUBLISH news x"), [Value::Integer(1)]);
        }
        assert_eq!(run(&mut sender, "PUBLISH news x"), [Value::Integer(0)]);
        // It still gets the messages that were already waiting, and then the connection ends.
        let mut received = 0;
        while let Some(messages) = slow.receive().await {
            received += messages.len();
        }
        assert_eq!(received, MAX_WAITING * message("news", "x").len());
    }
}
