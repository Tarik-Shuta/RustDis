use anyhow::{Result, bail};

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    SimpleString(String),
    Error(String),
    Integer(i64),
    /// `None` is the null bulk string, `$-1\r\n`.
    BulkString(Option<Vec<u8>>),
    Array(Vec<Value>),
}
/// Protection against attacks, no more than 512MB
const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
const MAX_DEPTH: usize = 32;

pub fn parse(buf: &[u8]) -> Result<Option<(Value, usize)>> {
    parse_at_depth(buf, 0)
}

fn parse_at_depth(buf: &[u8], depth: usize) -> Result<Option<(Value, usize)>> {
    if depth > MAX_DEPTH {
        bail!("Protocol error: arrays nested too deeply");
    }
    // The first byte says the type; the rest of the first line is its content.
    let Some(&type_byte) = buf.first() else {
        return Ok(None);
    };
    let Some((line, line_len)) = read_line(buf) else {
        return Ok(None);
    };

    match type_byte {
        b'+' => Ok(Some((Value::SimpleString(to_string(line)?), line_len))),
        b'-' => Ok(Some((Value::Error(to_string(line)?), line_len))),
        b':' => Ok(Some((Value::Integer(parse_int(line)?), line_len))),
        b'$' => {
            let len = parse_int(line)?;
            if len == -1 {
                return Ok(Some((Value::BulkString(None), line_len)));
            }
            let len = usize::try_from(len)?; // any other negative length is an error
            if len > MAX_BULK_LEN {
                bail!("Protocol error: invalid bulk length");
            }
            let data_end = line_len + len;
            if buf.len() < data_end + 2 {
                return Ok(None); // the data or its \r\n hasn't arrived yet
            }
            if &buf[data_end..data_end + 2] != b"\r\n" {
                bail!("Protocol error: bulk string not followed by \\r\\n");
            }
            let data = buf[line_len..data_end].to_vec();
            Ok(Some((Value::BulkString(Some(data)), data_end + 2)))
        }
        b'*' => {
            let count = usize::try_from(parse_int(line)?)?;
            // Not Vec::with_capacity(count): a client could send *999999999 and make us allocate gigabytes.
            let mut items = Vec::new();
            let mut pos = line_len;
            for _ in 0..count {
                match parse_at_depth(&buf[pos..], depth + 1)? {
                    Some((item, used)) => {
                        items.push(item);
                        pos += used;
                    }
                    None => return Ok(None),
                }
            }
            Ok(Some((Value::Array(items), pos)))
        }
        other => bail!("Protocol error: unknown type byte {:?}", other as char),
    }
}
fn read_line(buf: &[u8]) -> Option<(&[u8], usize)> {
    let end = buf[1..].windows(2).position(|pair| pair == b"\r\n")? + 1;
    Some((&buf[1..end], end + 2))
}

fn parse_int(line: &[u8]) -> Result<i64> {
    Ok(std::str::from_utf8(line)?.parse()?)
}

fn to_string(line: &[u8]) -> Result<String> {
    Ok(String::from_utf8(line.to_vec())?)
}
/// Turn a value into the bytes
pub fn serialize(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_value(value, &mut out);
    out
}

fn write_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::SimpleString(s) => out.extend_from_slice(format!("+{s}\r\n").as_bytes()),
        Value::Error(msg) => out.extend_from_slice(format!("-{msg}\r\n").as_bytes()),
        Value::Integer(n) => out.extend_from_slice(format!(":{n}\r\n").as_bytes()),
        Value::BulkString(None) => out.extend_from_slice(b"$-1\r\n"),
        Value::BulkString(Some(data)) => {
            out.extend_from_slice(format!("${}\r\n", data.len()).as_bytes());
            out.extend_from_slice(data);
            out.extend_from_slice(b"\r\n");
        }
        Value::Array(items) => {
            out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
            for item in items {
                write_value(item, out);
            }
        }
    }
}
