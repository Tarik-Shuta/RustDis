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
/// The longest line we wait for. Lines are short; long texts are sent as bulk strings.
const MAX_LINE_LEN: usize = 64 * 1024;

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
        if buf.len() > MAX_LINE_LEN {
            bail!("Protocol error: line too long");
        }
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

/// Adds the bytes of a value to the end of `out`.
pub fn write_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::SimpleString(s) => out.extend_from_slice(format!("+{s}\r\n").as_bytes()),
        Value::Error(msg) => {
            // Error text can include client input;
            let msg = msg.replace(['\r', '\n'], " ");
            out.extend_from_slice(format!("-{msg}\r\n").as_bytes());
        }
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
#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &str) -> Value {
        Value::BulkString(Some(s.as_bytes().to_vec()))
    }

    #[test]
    fn parses_each_type() {
        let cases = [
            (&b"+OK\r\n"[..], Value::SimpleString("OK".into())),
            (b"-ERR bad\r\n", Value::Error("ERR bad".into())),
            (b":-42\r\n", Value::Integer(-42)),
            (b"$5\r\nhello\r\n", bulk("hello")),
            (b"$0\r\n\r\n", bulk("")),
            (b"$-1\r\n", Value::BulkString(None)),
            (b"*0\r\n", Value::Array(vec![])),
        ];
        for (input, expected) in cases {
            assert_eq!(parse(input).unwrap(), Some((expected, input.len())));
        }
    }

    #[test]
    fn parses_a_real_command() {
        let input = b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n";
        let expected = Value::Array(vec![bulk("ECHO"), bulk("hello")]);
        assert_eq!(parse(input).unwrap(), Some((expected, input.len())));
    }

    #[test]
    fn parses_nested_arrays() {
        let input = b"*2\r\n:1\r\n*1\r\n+hi\r\n";
        let expected = Value::Array(vec![
            Value::Integer(1),
            Value::Array(vec![Value::SimpleString("hi".into())]),
        ]);
        assert_eq!(parse(input).unwrap(), Some((expected, input.len())));
    }

    #[test]
    fn bulk_string_can_contain_crlf() {
        let input = b"$4\r\na\r\nb\r\n";
        assert_eq!(parse(input).unwrap(), Some((bulk("a\r\nb"), input.len())));
    }

    #[test]
    fn incomplete_input_returns_none_at_every_cut() {
        let input = b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n";
        for cut in 0..input.len() {
            assert_eq!(parse(&input[..cut]).unwrap(), None, "cut at {cut}");
        }
    }

    #[test]
    fn reports_only_the_bytes_of_the_first_message() {
        let input = b"+A\r\n+B\r\n";
        let (first, used) = parse(input).unwrap().unwrap();
        assert_eq!(first, Value::SimpleString("A".into()));
        assert_eq!(used, 4);
        assert_eq!(
            parse(&input[used..]).unwrap(),
            Some((Value::SimpleString("B".into()), 4))
        );
    }

    #[test]
    fn a_line_that_never_ends_is_an_error() {
        let endless = vec![b'+'; MAX_LINE_LEN + 1];
        assert_eq!(parse(&endless[1..]).unwrap(), None); // the end may still arrive
        assert!(parse(&endless).is_err());
    }

    #[test]
    fn rejects_bad_input() {
        for input in [
            &b"?x\r\n"[..],
            b":abc\r\n",
            b"$-5\r\n",
            b"$3\r\nabcXY",
            b"*-3\r\n",
            b"\r\n+OK\r\n",
        ] {
            assert!(
                parse(input).is_err(),
                "{:?}",
                String::from_utf8_lossy(input)
            );
        }
    }

    #[test]
    fn rejects_deep_nesting_instead_of_crashing() {
        let input = b"*1\r\n".repeat(100_000);
        assert!(parse(&input).is_err());
    }

    #[test]
    fn serialize_then_parse_gives_the_same_value() {
        let value = Value::Array(vec![
            Value::SimpleString("OK".into()),
            Value::Error("ERR x".into()),
            Value::Integer(7),
            bulk("a\r\nb"),
            Value::BulkString(None),
            Value::Array(vec![bulk("nested")]),
        ]);
        let bytes = serialize(&value);
        assert_eq!(parse(&bytes).unwrap(), Some((value, bytes.len())));
    }

    #[test]
    fn serializes_exact_bytes() {
        assert_eq!(serialize(&Value::SimpleString("PONG".into())), b"+PONG\r\n");
        assert_eq!(serialize(&bulk("hello")), b"$5\r\nhello\r\n");
        assert_eq!(serialize(&Value::BulkString(None)), b"$-1\r\n");
    }
    #[test]
    fn error_text_cannot_break_the_reply_into_two_lines() {
        let error = Value::Error("ERR unknown command 'a\r\n+OK'".into());
        assert_eq!(serialize(&error), b"-ERR unknown command 'a  +OK'\r\n");
    }
}
