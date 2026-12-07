//! JSON encoding and decoding shared by the RPC client and subscription crates.

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// Decodes a typed JSON-RPC payload.
#[inline]
pub fn from_str<'a, T: Deserialize<'a>>(json: &'a str) -> serde_json::Result<T> {
    #[cfg(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64")))]
    if let Ok(value) = sonic_rs::from_str(json) {
        return Ok(value);
    }

    // RawValue and other serde_json-specific types can require its deserializer.
    // Keep serde_json's error details when neither backend can decode the payload.
    serde_json::from_str(json)
}

/// Encodes a typed JSON-RPC payload with the existing raw JSON representation.
#[inline]
pub fn to_raw_value<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<Box<RawValue>> {
    #[cfg(all(feature = "sonic-rs", any(target_arch = "aarch64", target_arch = "x86_64")))]
    if let Ok(json) = sonic_rs::to_string(value) {
        // serde_json uses these marker names for raw JSON and arbitrary-precision numbers.
        // Sonic may encode them as ordinary object fields, including inside a larger value.
        if !json.contains("\"$serde_json::private::") {
            return RawValue::from_string(json);
        }
    }

    serde_json::value::to_raw_value(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Id, Request};

    #[test]
    fn typed_request_matches_serde_json() {
        let params = ("0x1234", vec!["quote: \"".to_owned(), "Unicode: 🦀".to_owned()], u128::MAX);
        let request = Request::new("test", Id::Number(7), params.clone());
        let expected = serde_json::to_string(&request).unwrap();

        let request = request.serialize().unwrap();
        assert_eq!(request.serialized().get(), expected);
        assert_eq!(
            from_str::<(&str, Vec<String>, u128)>(request.params().unwrap().get()).unwrap(),
            params
        );
    }

    #[test]
    fn nested_raw_payload_is_preserved() {
        let json = r#"[{ "amount": 340282366920938463463374607431768211455 }]"#;
        let raw = from_str::<Vec<&RawValue>>(json).unwrap();
        assert_eq!(to_raw_value(&raw).unwrap().get(), json);

        let request = Request::new("test", Id::Number(7), raw);
        let expected = serde_json::to_string(&request).unwrap();
        assert_eq!(request.serialize().unwrap().serialized().get(), expected);
    }

    #[test]
    fn decode_errors_keep_serde_json_details() {
        let json = r#"["invalid"]"#;
        let expected = serde_json::from_str::<Vec<u64>>(json).unwrap_err();
        let actual = from_str::<Vec<u64>>(json).unwrap_err();
        assert_eq!(actual.classify(), expected.classify());
        assert_eq!(actual.to_string(), expected.to_string());
    }
}
