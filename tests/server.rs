//! Starts the real server and talks to it over the network, like any Redis client would.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use redis::{Commands, Connection};

/// A running server. It is killed when the test ends, even if the test fails.
struct Server {
    process: Child,
    address: String,
}

impl Server {
    fn start(folder: &Path) -> Server {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rustdis"));
        // Port 0 means "any free port", so tests can run at the same time.
        command.args(["--port", "0", "--dir"]).arg(folder);
        Server::run(command)
    }

    fn run(mut command: Command) -> Server {
        let mut process = command
            .env("NO_COLOR", "1")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut log = BufReader::new(process.stdout.take().unwrap());
        // The first line of the log says which port we got.
        let mut line = String::new();
        log.read_line(&mut line).unwrap();
        let (_, address) = line.trim().split_once("listening on ").unwrap();
        let address = address.to_string();
        // Keep reading the log: if nobody does, the server gets stuck when the pipe is full.
        std::thread::spawn(move || std::io::copy(&mut log, &mut std::io::sink()));
        Server { process, address }
    }

    /// Connects with a real Redis client library.
    fn connect(&self) -> Connection {
        redis::Client::open(format!("redis://{}", self.address))
            .unwrap()
            .get_connection()
            .unwrap()
    }

    /// Connects without a library, to send exactly the bytes we want.
    fn connect_raw(&self) -> TcpStream {
        let socket = TcpStream::connect(&self.address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.process.kill().unwrap(); // the same as `kill -9`
        self.process.wait().unwrap();
    }
}

/// An empty folder for a test's data. Every test needs its own name.
fn empty_folder(name: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

/// Checks that the server sends exactly these bytes.
fn expect(socket: &mut TcpStream, expected: &str) {
    let mut reply = vec![0; expected.len()];
    socket.read_exact(&mut reply).unwrap();
    assert_eq!(String::from_utf8_lossy(&reply), expected);
}

#[test]
fn a_real_client_library_can_use_every_type() {
    let server = Server::start(&empty_folder("types"));
    let mut client = server.connect();

    let _: () = client.set("name", "Tarik").unwrap();
    let name: String = client.get("name").unwrap();
    assert_eq!(name, "Tarik");
    let missing: Option<String> = client.get("missing").unwrap();
    assert_eq!(missing, None);

    let _: () = client.set_ex("short", "x", 100).unwrap();
    let ttl: i64 = client.ttl("short").unwrap();
    assert_eq!(ttl, 100);

    let length: i64 = client.rpush("jobs", &["a", "b", "c"]).unwrap();
    assert_eq!(length, 3);
    let first: String = client.lpop("jobs", None).unwrap();
    assert_eq!(first, "a");
    let jobs: Vec<String> = client.lrange("jobs", 0, -1).unwrap();
    assert_eq!(jobs, ["b", "c"]);

    let _: () = client.hset("user", "city", "Sarajevo").unwrap();
    let city: String = client.hget("user", "city").unwrap();
    assert_eq!(city, "Sarajevo");

    let added: i64 = client.sadd("tags", &["rust", "redis", "rust"]).unwrap();
    assert_eq!(added, 2);
    let has_rust: bool = client.sismember("tags", "rust").unwrap();
    assert!(has_rust);

    let error = client.lpush::<_, _, i64>("name", "x").unwrap_err();
    assert_eq!(error.code(), Some("WRONGTYPE"));
}

#[test]
fn data_survives_a_crash() {
    let folder = empty_folder("crash");
    let server = Server::start(&folder);
    let mut client = server.connect();
    for _ in 0..100 {
        let _: i64 = client.incr("visits", 1).unwrap();
    }
    let _: String = redis::cmd("BGREWRITEAOF").query(&mut client).unwrap();
    for _ in 0..100 {
        let _: i64 = client.incr("visits", 1).unwrap();
    }
    drop(server);

    let server = Server::start(&folder);
    let visits: i64 = server.connect().get("visits").unwrap();
    assert_eq!(visits, 200);
}

#[test]
fn no_update_is_lost_with_many_clients() {
    let server = Server::start(&empty_folder("many"));
    std::thread::scope(|scope| {
        for _ in 0..20 {
            scope.spawn(|| {
                let mut client = server.connect();
                for _ in 0..100 {
                    let _: i64 = client.incr("n", 1).unwrap();
                }
            });
        }
    });
    let n: i64 = server.connect().get("n").unwrap();
    assert_eq!(n, 2000);
}

#[test]
fn messages_reach_subscribers() {
    let server = Server::start(&empty_folder("pubsub"));
    let mut listener = server.connect();
    let mut listener = listener.as_pubsub();
    listener
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    listener.subscribe("news").unwrap();

    let received: i64 = server.connect().publish("news", "hello").unwrap();
    assert_eq!(received, 1);
    let message = listener.get_message().unwrap();
    assert_eq!(message.get_channel_name(), "news");
    assert_eq!(message.get_payload::<String>().unwrap(), "hello");
}

#[test]
fn a_command_can_arrive_in_pieces() {
    let server = Server::start(&empty_folder("pieces"));
    let mut socket = server.connect_raw();
    socket.set_nodelay(true).unwrap();
    for byte in b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n" {
        socket.write_all(&[*byte]).unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }
    expect(&mut socket, "$5\r\nhello\r\n");
}

#[test]
fn many_commands_can_arrive_at_once() {
    let server = Server::start(&empty_folder("pipeline"));
    let mut socket = server.connect_raw();
    let commands = "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n".repeat(100);
    socket.write_all(commands.as_bytes()).unwrap();
    let replies: String = (1..=100).map(|n| format!(":{n}\r\n")).collect();
    expect(&mut socket, &replies);
}
#[test]
fn many_big_replies_arrive_complete() {
    let server = Server::start(&empty_folder("big"));
    let text = "x".repeat(10_000);
    let _: () = server.connect().set("big", &text).unwrap();
    let mut socket = server.connect_raw();
    let commands = "*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n".repeat(100);
    socket.write_all(commands.as_bytes()).unwrap();
    socket.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    let replies = format!("$10000\r\n{text}\r\n").repeat(100);
    expect(&mut socket, &format!("{replies}+PONG\r\n"));
}

#[test]
fn a_reply_means_the_command_is_saved() {
    let folder = empty_folder("saved");
    let server = Server::start(&folder);
    let mut socket = server.connect_raw();
    let commands = "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n".repeat(100);
    socket.write_all(commands.as_bytes()).unwrap();
    let replies: String = (1..=100).map(|n| format!(":{n}\r\n")).collect();
    expect(&mut socket, &replies);
    drop(server); // killed right after the last reply

    let server = Server::start(&folder);
    let n: i64 = server.connect().get("n").unwrap();
    assert_eq!(n, 100);
}

#[test]
fn too_many_clients_do_not_stop_the_server() {
    // A server that may only have 20 files open. Every connection counts as one.
    let mut command = Command::new("sh");
    command.args(["-c", "ulimit -n 20; exec \"$0\" --port 0 --dir \"$1\""]);
    command.arg(env!("CARGO_BIN_EXE_rustdis"));
    command.arg(empty_folder("limit"));
    let server = Server::run(command);

    let mut first = server.connect_raw();
    let others: Vec<TcpStream> = (0..30).map(|_| server.connect_raw()).collect();
    std::thread::sleep(Duration::from_millis(200));
    first.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    expect(&mut first, "+PONG\r\n");

    // When the others leave, new clients are welcome again.
    drop(others);
    let mut next = server.connect_raw();
    next.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    expect(&mut next, "+PONG\r\n");
}

#[test]
fn garbage_only_disconnects_the_client_that_sent_it() {
    let server = Server::start(&empty_folder("garbage"));
    let mut good = server.connect_raw();
    let mut bad = server.connect_raw();
    bad.write_all(b"hello\r\n").unwrap();
    let mut reply = String::new();
    bad.read_to_string(&mut reply).unwrap(); // reads until the server closes the connection
    assert!(reply.starts_with("-ERR Protocol error"), "{reply}");

    good.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    expect(&mut good, "+PONG\r\n");
}
