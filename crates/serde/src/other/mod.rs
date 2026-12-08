//! Support for capturing other fields.

use alloc::{collections::BTreeMap, format, string::String};
use core::{
    fmt,
    ops::{Deref, DerefMut},
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sonic_rs::{Error, JsonContainerTrait, Value};

#[cfg(any(test, feature = "arbitrary"))]
mod arbitrary_;

mod keys;

/// Generic type for capturing additional fields when deserializing structs.
///
/// For example, the [optimism `eth_getTransactionByHash` request][optimism] returns additional
/// fields that this type will capture instead.
///
/// Use `deserialize_as` or `deserialize_into` with a struct that captures the unknown fields, or
/// deserialize the individual fields manually with `get_deserialized`.
///
/// This type must be used with [`#[serde(flatten)]`][flatten].
///
/// [optimism]: https://docs.alchemy.com/alchemy/apis/optimism/eth-gettransactionbyhash
/// [flatten]: https://serde.rs/field-attrs.html#flatten
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OtherFields {
    inner: BTreeMap<String, Value>,
}

impl OtherFields {
    /// Creates a new [`OtherFields`] instance.
    pub const fn new(inner: BTreeMap<String, Value>) -> Self {
        Self { inner }
    }

    /// Inserts a given value as serialized [`Value`] into the map.
    pub fn insert_value(&mut self, key: String, value: impl Serialize) -> Result<(), Error> {
        self.inner.insert(key, sonic_rs::to_value(&value)?);
        Ok(())
    }

    /// Inserts a given value as serialized [`Value`] into the map and returns the
    /// updated instance.
    pub fn with_value(mut self, key: String, value: impl Serialize) -> Result<Self, Error> {
        self.insert_value(key, value)?;
        Ok(self)
    }

    /// Deserialized this type into another container type.
    pub fn deserialize_as<T: DeserializeOwned>(&self) -> Result<T, Error> {
        sonic_rs::to_value(&self.inner).and_then(|value| sonic_rs::from_value(&value))
    }

    /// Deserialized this type into another container type.
    pub fn deserialize_into<T: DeserializeOwned>(self) -> Result<T, Error> {
        self.deserialize_as()
    }

    /// Returns the deserialized value of the field, if it exists.
    /// Deserializes the value with the given closure
    pub fn get_with<F, V>(&self, key: impl AsRef<str>, with: F) -> Option<V>
    where
        F: FnOnce(Value) -> V,
    {
        self.inner.get(key.as_ref()).cloned().map(with)
    }

    /// Returns the deserialized value of the field, if it exists
    pub fn get_deserialized<V: DeserializeOwned>(
        &self,
        key: impl AsRef<str>,
    ) -> Option<Result<V, Error>> {
        self.inner.get(key.as_ref()).map(sonic_rs::from_value)
    }

    /// Returns the deserialized value of the field.
    ///
    /// Returns an error if the field is missing
    pub fn try_get_deserialized<V: DeserializeOwned>(
        &self,
        key: impl AsRef<str>,
    ) -> Result<V, Error> {
        let key = key.as_ref();
        self.get_deserialized(key)
            .ok_or_else(|| serde::de::Error::custom(format!("Missing field `{key}`")))?
    }

    /// Removes the deserialized value of the field, if it exists
    ///
    /// **Note:** this will also remove the value if deserializing it resulted in an error
    pub fn remove_deserialized<V: DeserializeOwned>(
        &mut self,
        key: impl AsRef<str>,
    ) -> Option<Result<V, Error>> {
        self.inner.remove(key.as_ref()).map(|value| sonic_rs::from_value(&value))
    }

    /// Removes the deserialized value of the field, if it exists.
    /// Deserializes the value with the given closure
    ///
    /// **Note:** this will also remove the value if deserializing it resulted in an error
    pub fn remove_with<F, V>(&mut self, key: impl AsRef<str>, with: F) -> Option<V>
    where
        F: FnOnce(Value) -> V,
    {
        self.inner.remove(key.as_ref()).map(with)
    }

    /// Removes the deserialized value of the field, if it exists and also returns the key
    ///
    /// **Note:** this will also remove the value if deserializing it resulted in an error
    pub fn remove_entry_deserialized<V: DeserializeOwned>(
        &mut self,
        key: impl AsRef<str>,
    ) -> Option<(String, Result<V, Error>)> {
        self.inner
            .remove_entry(key.as_ref())
            .map(|(key, value)| (key, sonic_rs::from_value(&value)))
    }
}

impl fmt::Debug for OtherFields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OtherFields ")?;
        self.inner.fmt(f)
    }
}

impl TryFrom<Value> for OtherFields {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        sonic_rs::from_value(&value).map(Self::new)
    }
}

impl<K> FromIterator<(K, Value)> for OtherFields
where
    K: Into<String>,
{
    fn from_iter<T: IntoIterator<Item = (K, Value)>>(iter: T) -> Self {
        Self { inner: iter.into_iter().map(|(key, value)| (key.into(), value)).collect() }
    }
}

impl Deref for OtherFields {
    type Target = BTreeMap<String, Value>;

    #[inline]
    fn deref(&self) -> &BTreeMap<String, Value> {
        self.as_ref()
    }
}

impl DerefMut for OtherFields {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl AsRef<BTreeMap<String, Value>> for OtherFields {
    fn as_ref(&self) -> &BTreeMap<String, Value> {
        &self.inner
    }
}

impl IntoIterator for OtherFields {
    type Item = (String, Value);
    type IntoIter = alloc::collections::btree_map::IntoIter<String, Value>;

    fn into_iter(self) -> Self::IntoIter {
        self.inner.into_iter()
    }
}

impl<'a> IntoIterator for &'a OtherFields {
    type Item = (&'a String, &'a Value);
    type IntoIter = alloc::collections::btree_map::Iter<'a, String, Value>;

    fn into_iter(self) -> Self::IntoIter {
        self.as_ref().iter()
    }
}

/// An extension to a struct that allows to capture additional fields when deserializing.
///
/// See [`OtherFields`] for more information.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
#[cfg_attr(any(test, feature = "arbitrary"), derive(arbitrary::Arbitrary))]
pub struct WithOtherFields<T> {
    /// The inner struct.
    #[serde(flatten)]
    pub inner: T,
    /// All fields not present in the inner struct.
    #[serde(flatten)]
    pub other: OtherFields,
}

impl<T, U> AsRef<U> for WithOtherFields<T>
where
    T: AsRef<U>,
{
    fn as_ref(&self) -> &U {
        self.inner.as_ref()
    }
}

impl<T> WithOtherFields<T> {
    /// Creates a new [`WithOtherFields`] instance.
    pub fn new(inner: T) -> Self {
        Self { inner, other: Default::default() }
    }

    /// Consumes the type and returns the wrapped value.
    pub fn into_inner(self) -> T {
        self.inner
    }

    /// Returns the wrapped value.
    pub const fn inner(&self) -> &T {
        &self.inner
    }
}

impl<T> Deref for WithOtherFields<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<T> DerefMut for WithOtherFields<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<'de, T> Deserialize<'de> for WithOtherFields<T>
where
    T: Deserialize<'de> + Serialize,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct WithOtherFieldsHelper<T> {
            #[serde(flatten)]
            inner: T,
            #[serde(flatten)]
            other: OtherFields,
        }

        let mut helper = WithOtherFieldsHelper::deserialize(deserializer)?;
        // remove all fields present in the inner struct from the other fields, this is to avoid
        // duplicate fields in the catch all other fields because serde flatten does not exclude
        // already deserialized fields when deserializing the other fields.
        if keys::remove_keys(&helper.inner, &mut helper.other).is_err() {
            // Not every key is a string: let `sonic_rs` stringify them.
            let value = sonic_rs::to_value(&helper.inner).map_err(serde::de::Error::custom)?;
            if let Some(map) = value.as_object() {
                for (key, _) in map.iter() {
                    helper.other.remove(key);
                }
            }
        }

        Ok(Self { inner: helper.inner, other: helper.other })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::string::ToString;
    use rand::Rng;
    use similar_asserts::assert_eq;
    use sonic_rs::json;

    #[test]
    fn other_fields_arbitrary() {
        let mut bytes = [0u8; 1024];
        rand::thread_rng().fill(bytes.as_mut_slice());

        let _ = arbitrary::Unstructured::new(&bytes).arbitrary::<OtherFields>().unwrap();
    }

    #[test]
    fn test_correct_other() {
        #[derive(Serialize, Deserialize)]
        struct Inner {
            a: u64,
        }

        #[derive(Serialize, Deserialize)]
        struct InnerWrapper {
            #[serde(flatten)]
            inner: Inner,
        }

        let with_other: WithOtherFields<InnerWrapper> =
            sonic_rs::from_str("{\"a\": 1, \"b\": 2}").unwrap();
        assert_eq!(with_other.inner.inner.a, 1);
        assert_eq!(
            with_other.other,
            OtherFields::new(BTreeMap::from_iter([("b".to_string(), sonic_rs::json!(2))]))
        );
    }

    #[test]
    fn test_other_excludes_serialized_keys() {
        #[derive(Serialize, Deserialize)]
        struct Inner {
            a: u64,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            skipped: Option<u64>,
            #[serde(flatten)]
            map: BTreeMap<String, Value>,
        }

        let with_other: WithOtherFields<Inner> =
            sonic_rs::from_str(r#"{"a": 1, "skipped": null, "x": 2}"#).unwrap();
        assert_eq!(with_other.inner.map, BTreeMap::from([("x".to_string(), json!(2))]));
        assert_eq!(
            with_other.other,
            OtherFields::new(BTreeMap::from([("skipped".to_string(), json!(null))]))
        );

        #[derive(Deserialize)]
        struct IntKeys(BTreeMap<String, Value>);

        impl Serialize for IntKeys {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_map(self.0.iter().map(|(k, v)| (k.parse::<u64>().unwrap(), v)))
            }
        }

        let with_other: WithOtherFields<IntKeys> =
            sonic_rs::from_str(r#"{"1": 2, "2": 3}"#).unwrap();
        assert_eq!(with_other.inner.0.len(), 2);
        assert!(with_other.other.is_empty());
    }

    #[test]
    fn test_with_other_fields_serialization() {
        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct Inner {
            a: u64,
            b: String,
        }

        let inner = Inner { a: 42, b: "Hello".to_string() };
        let mut other = BTreeMap::new();
        other.insert("extra".to_string(), json!(99));

        let with_other = WithOtherFields { inner, other: OtherFields::new(other) };
        let serialized = sonic_rs::to_string(&with_other).unwrap();

        let expected = r#"{"a":42,"b":"Hello","extra":99}"#;
        assert_eq!(serialized, expected);
    }
}
