//! JSON types and operations selected by the JSON-RPC backend.

#[cfg(not(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64"))))]
pub use serde_json::{
    from_reader, from_slice, from_str, json, to_string, to_value, to_vec, to_writer,
    value::{to_raw_value, RawValue},
    Deserializer, Error, Result, Value,
};

#[cfg(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64")))]
mod sonic;

#[cfg(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64")))]
pub use sonic::*;

/// Searches a JSON string or object for a matching string.
#[cfg(not(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64"))))]
pub fn find_object_string<T>(value: &Value, f: impl Fn(&str) -> Option<T> + Copy) -> Option<T> {
    match value {
        Value::String(text) => f(text),
        Value::Object(object) => object.values().find_map(|value| find_object_string(value, f)),
        _ => None,
    }
}

/// Reads the first JSON value and permits trailing text.
#[cfg(not(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64"))))]
pub fn first_value<'a, T: serde::Deserialize<'a>>(text: &'a str) -> Option<T> {
    Deserializer::from_str(text).into_iter().next()?.ok()
}

/// Decodes the first JSON value and returns its end offset.
#[cfg(not(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64"))))]
pub fn decode_prefix<T: serde::de::DeserializeOwned>(input: &[u8]) -> Option<Result<(T, usize)>> {
    let mut stream = Deserializer::from_slice(input).into_iter();
    stream.next().map(|result| result.map(|value| (value, stream.byte_offset())))
}

/// Reads, constructs, and updates generic JSON values.
pub mod dom {
    use super::{Result, Value};
    use serde::Deserialize;

    /// Decodes a generic JSON value into a Rust value.
    pub fn from_value<'a, T: Deserialize<'a>>(value: &'a Value) -> Result<T> {
        Ok(T::deserialize(value)?)
    }

    #[cfg(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64")))]
    use sonic_rs::{JsonContainerTrait, JsonValueMutTrait, JsonValueTrait};

    /// Returns true if the value is JSON null.
    pub fn is_null(value: &Value) -> bool {
        value.is_null()
    }

    /// Checks the keys of a JSON object.
    pub fn object_keys_match(value: &Value, f: impl Fn(&str) -> bool) -> bool {
        value.as_object().is_some_and(|object| object.iter().all(|(key, _)| f(key)))
    }

    /// Appends a value to parameters that can be null, an array, or a single value.
    pub fn append_param(mut params: Value, value: Value) -> Value {
        if let Some(array) = params.as_array_mut() {
            array.push(value);
            params
        } else if params.is_null() {
            super::json!([value])
        } else {
            super::json!([params, value])
        }
    }

    /// Sets an object field if it is missing or null.
    pub fn fill_missing_field(value: &mut Value, key: &str, alternate: Option<&str>, text: String) {
        if value.get(key).is_none_or(is_null)
            && alternate.is_none_or(|key| value.get(key).is_none_or(is_null))
        {
            if let Some(object) = value.as_object_mut() {
                #[cfg(all(
                    feature = "sonic-rs",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ))]
                object.insert(key, Value::from(text.as_str()));
                #[cfg(not(all(
                    feature = "sonic-rs",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                )))]
                object.insert(key.to_owned(), Value::from(text));
            }
        }
    }

    /// Recursively checks strings in an object or array.
    pub fn find_string<T>(value: &Value, f: impl Fn(&str) -> Option<T> + Copy) -> Option<T> {
        if let Some(text) = value.as_str() {
            f(text)
        } else if let Some(map) = value.as_object() {
            map.iter().find_map(|(_, value)| find_string(value, f))
        } else if let Some(array) = value.as_array() {
            array.iter().find_map(|value| find_string(value, f))
        } else {
            None
        }
    }
}

/// Returns true when the decoder reached the end of the input before reporting an error.
#[cfg(not(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64"))))]
pub fn error_at_end(error: &Error, buf: &[u8]) -> bool {
    line_start(error.line(), buf) + error.column() == buf.len()
}

fn line_start(line: usize, buf: &[u8]) -> usize {
    buf.split(|&byte| byte == b'\n').take(line.saturating_sub(1)).map(|line| line.len() + 1).sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Id, Request, RequestPacket, Response};

    #[test]
    fn batches_keep_raw_request_params() {
        let params = r#"[{ "amount": 340282366920938463463374607431768211455 }]"#;
        let raw = RawValue::from_string(params.to_owned()).unwrap();
        let first = Request::new("submit", Id::Number(1), raw).serialize().unwrap();
        let second = Request::new("submit", Id::Number(2), ()).serialize().unwrap();
        let packet = RequestPacket::Batch(vec![first, second]).serialize().unwrap();
        assert!(packet.get().contains(params));
    }

    #[test]
    fn borrowed_raw_result_keeps_original_json() {
        let response = r#"{"jsonrpc":"2.0","id":1,"result":{ "text":"a\u0020b","n":42 }}"#;
        let response: Response<&RawValue, &RawValue> = from_str(response).unwrap();
        assert_eq!(response.payload.as_success().unwrap().get(), r#"{ "text":"a\u0020b","n":42 }"#);
    }
}
