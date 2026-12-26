# RustDis

[![CI](https://github.com/Tarik-Shuta/RustDis/actions/workflows/ci.yml/badge.svg)](https://github.com/Tarik-Shuta/RustDis/actions/workflows/ci.yml)

A Redis-compatible in-memory database written in Rust. It works with `redis-cli` and Redis client libraries, and your data survives a crash.

```text
> SET name RustDis EX 100
OK
> TTL name
(integer) 100
> INCRBY visits 5
(integer) 5
> RPUSH jobs email backup
(integer) 2
> LPOP jobs
"email"
> LPUSH name x
(error) WRONGTYPE Operation against a key holding the wrong kind of value
```

## Features

- **35 commands** for strings, lists, hashes and sets
- **Expiring keys**, deleted when you read them and also in the background
- **Saved to disk** with an append-only file, which can be rewritten to make it smaller
- **Pub/Sub** messages between clients
- **Pipelining**: many commands in one go
- **61 tests**, including network tests with a real Redis client library

## Run it

You need [Rust](https://rustup.rs) and `redis-cli`.

```bash
git clone https://github.com/Tarik-Shuta/RustDis
cd RustDis
cargo run --release
```

Then, in another terminal:

```bash
redis-cli -p 6380
```

| Option | Default | Meaning |
|---|---|---|
| `--port` | `6380` | The port to listen on |
| `--dir` | `.` | The folder where the data is saved |
| `--appendonly` | `yes` | Save the data to a file |
| `--appendfsync` | `everysec` | When to force data onto the disk: `always`, `everysec` or `no` |

## Commands

| Group | Commands |
|---|---|
| Strings | `GET` `SET` (with `EX`, `PX`, `PXAT`) `SETEX` `INCR` `DECR` `INCRBY` `DECRBY` |
| Lists | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` |
| Hashes | `HSET` `HGET` `HDEL` `HGETALL` |
| Sets | `SADD` `SREM` `SMEMBERS` `SISMEMBER` |
| Keys | `DEL` `EXISTS` `EXPIRE` `PEXPIREAT` `TTL` `PERSIST` `TYPE` `KEYS *` |
| Pub/Sub | `SUBSCRIBE` `UNSUBSCRIBE` `PUBLISH` |
| Server | `PING` `ECHO` `BGREWRITEAOF` |

## How it works

```mermaid
flowchart LR
    client[Redis client] -->|bytes| server[server.rs<br/>one task per client]
    server --> resp[resp.rs<br/>bytes to values]
    resp --> command[command.rs<br/>values to commands]
    command --> aof[aof.rs<br/>runs commands in order]
    aof --> db[(db.rs<br/>data in memory)]
    aof --> file[(appendonly.aof)]
    command --> pubsub[pubsub.rs<br/>channels]
    pubsub -->|messages| server
```

- **One lock around the data.** Every command is atomic, and commands are saved in exactly the order they ran. It limits how far the server can use more CPU cores.
- **Two ways to expire keys.** Reading a key checks its time, so you never see an expired value. A background task deletes the keys that nobody reads.
- **An append-only file.** Every change is added to the end. After a crash, the server runs the file again, and a half-written last command is removed.
- **The file is written before the reply is sent.** So `OK` means the command survives a crash of the server. After a power cut, `everysec` can lose about the last second.
- **Slow subscribers are disconnected** when 10,000 messages are waiting for them, so they can't fill the memory.

## Performance

50 clients, 16 commands per pipeline, append-only file on (`everysec`), Ryzen 5 5625U:

| Commands per second | SET | GET |
|---|---|---|
| Before | 69,000 | 444,000 |
| Replies sent in one batch | 93,000 | 998,000 |
| File written in one batch | 307,000 | 799,000 |
| Valkey | 362,000 | 571,000 |

RustDis uses several CPU cores, Valkey mostly one.

```bash
valkey-benchmark -p 6380 -t set,get -n 1000000 -P 16 -r 10000 --threads 3 -q
```

## Limits

This is a learning project, not a replacement for Redis. It has no replication, transactions, sorted sets, passwords or encryption, and it only accepts connections from the same computer.

## What I learned

- **Batching is where the speed comes from.** Sending pipelined replies together more than doubled `GET` throughput (444k to 998k ops/s), and batching AOF writes jumped `SET` from 93k to 307k ops/s—putting it in the same ballpark as Valkey on a multi-core benchmark.
- **Durability is mostly about ordering.** Putting a single lock around the data, appending to the AOF before sending `OK`, and trimming partial commands on replay guarantees crash recovery matches the exact order commands ran—even though it trades away some multi-core scaling.
- **Protocols and edge cases matter as much as data structures.** Getting `redis-cli` and real client libraries to work meant handling RESP framing, pipelining, both lazy and active key expiration, and disconnecting slow Pub/Sub subscribers before their queues eat all the memory.

## License

[MIT](LICENSE)