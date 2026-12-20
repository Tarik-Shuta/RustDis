use std::io::{Read, Write};
use std::net::TcpListener;

fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6380")?;
    println!("listening on 6380");

    for stream in listener.incoming() {
        let mut stream = stream?;

        let mut buf = [0u8; 512];
        loop {
            let n = stream.read(&mut buf)?;
            if n == 0 {
                break;
            }
            stream.write_all(b"+PONG\r\n")?;
        }
    }
    Ok(())
}