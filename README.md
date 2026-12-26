# RustDis

A Redis-compatible in-memory database written in Rust.

## Performance

50 clients, 16 commands per pipeline, append-only file on (`everysec`), Ryzen 5 5625U:

| Commands per second | SET | GET |
|---|---|---|
| Before | 69,000 | 444,000 |
| Replies sent in one batch | 93,000 | 998,000 |
| File written in one batch | 307,000 | 799,000 |
| Valkey | 362,000 | 571,000 |

RustDis uses several CPU cores, Valkey mostly one.