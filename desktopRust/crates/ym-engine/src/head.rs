use bytes::BytesMut;
use serde_json::Value;
use ym_quickjs::{PIPE_CAP, Pipe, PipeError};

const MAX_HEAD_BYTES: usize = 1024 * 1024;
/// A stream's values carry whole documents (a status `watchNext`), so they run far past a head.
const MAX_VALUE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub(crate) enum HeadError {
    #[error(transparent)]
    Pipe(#[from] PipeError),
    #[error("malformed head: {0}")]
    Malformed(String),
    #[error("head missing: the peer ended first")]
    Missing,
}

/// Reads one self-framing compact JSON head; returns it with whatever bytes followed it.
pub(crate) async fn read_json_head(pipe: &Pipe) -> Result<(Value, BytesMut), HeadError> {
    let mut buffer = BytesMut::new();
    loop {
        let Some(chunk) = pipe.receive(PIPE_CAP).await? else {
            return Err(if buffer.iter().all(u8::is_ascii_whitespace) {
                HeadError::Missing
            } else {
                HeadError::Malformed("truncated".into())
            });
        };
        buffer.extend_from_slice(&chunk);
        let mut values = serde_json::Deserializer::from_slice(&buffer).into_iter::<Value>();
        match values.next() {
            Some(Ok(head)) => {
                let end = values.byte_offset();
                return Ok((head, buffer.split_off(end)));
            }
            Some(Err(error)) if !error.is_eof() => return Err(HeadError::Malformed(error.to_string())),
            _ if buffer.len() > MAX_HEAD_BYTES => return Err(HeadError::Malformed("head too large".into())),
            _ => {}
        }
    }
}

/// Takes the first complete value off `buffer`; `None` when more bytes are needed.
fn take_value(buffer: &mut BytesMut) -> Result<Option<Value>, HeadError> {
    while !buffer.iter().all(u8::is_ascii_whitespace) {
        let mut values = serde_json::Deserializer::from_slice(buffer).into_iter::<Value>();
        match values.next() {
            Some(Ok(value)) => {
                let end = values.byte_offset();
                let _ = buffer.split_to(end);
                return Ok(Some(value));
            }
            Some(Err(error)) if !error.is_eof() => {
                if !replace_lone_surrogates(buffer) {
                    return Err(HeadError::Malformed(error.to_string()));
                }
            }
            _ if buffer.len() > MAX_VALUE_BYTES => return Err(HeadError::Malformed("value too large".into())),
            _ => break,
        }
    }
    Ok(None)
}

/// The bundle's JSON writer sends a lone surrogate as WTF-8, which is not UTF-8: each becomes
/// U+FFFD, three bytes for three. False when there was none.
fn replace_lone_surrogates(buffer: &mut [u8]) -> bool {
    let mut replaced = false;
    for index in 0..buffer.len().saturating_sub(2) {
        if buffer[index] == 0xED && matches!(buffer[index + 1], 0xA0..=0xBF) {
            buffer[index..index + 3].copy_from_slice("\u{FFFD}".as_bytes());
            replaced = true;
        }
    }
    replaced
}

/// Reads the next JSON value from a stream of concatenated values, keeping what follows it in
/// `buffer` for the next call. `None` at a clean END between values.
pub(crate) async fn read_json_value(pipe: &Pipe, buffer: &mut BytesMut) -> Result<Option<Value>, HeadError> {
    loop {
        if let Some(value) = take_value(buffer)? {
            return Ok(Some(value));
        }
        match pipe.receive(PIPE_CAP).await? {
            Some(chunk) => buffer.extend_from_slice(&chunk),
            None if buffer.iter().all(u8::is_ascii_whitespace) => return Ok(None),
            None => return Err(HeadError::Malformed("truncated".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_concatenated_values_and_waits_for_the_rest() {
        let mut buffer = BytesMut::from(&br#"{"a":1}{"b":"#[..]);
        assert_eq!(take_value(&mut buffer).unwrap(), Some(serde_json::json!({ "a": 1 })));
        assert_eq!(take_value(&mut buffer).unwrap(), None);
        buffer.extend_from_slice(b"2}");
        assert_eq!(take_value(&mut buffer).unwrap(), Some(serde_json::json!({ "b": 2 })));
    }

    #[test]
    fn takes_a_value_larger_than_a_head() {
        let text = "x".repeat(MAX_HEAD_BYTES + 1);
        let mut buffer = BytesMut::from(format!(r#"{{"a":"{text}""#).as_bytes());
        assert_eq!(take_value(&mut buffer).unwrap(), None);
        buffer.extend_from_slice(b"}");
        assert_eq!(take_value(&mut buffer).unwrap(), Some(serde_json::json!({ "a": text })));
    }

    #[test]
    fn replaces_a_lone_surrogate_and_rejects_other_garbage() {
        let mut buffer = BytesMut::from(&b"{\"a\":\"x\xED\xA0\x80y\"}"[..]);
        assert_eq!(take_value(&mut buffer).unwrap(), Some(serde_json::json!({ "a": "x\u{FFFD}y" })));
        assert!(take_value(&mut BytesMut::from(&b"{]"[..])).is_err());
    }
}
