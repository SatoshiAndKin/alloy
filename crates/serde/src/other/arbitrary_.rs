use crate::OtherFields;
use alloc::{collections::BTreeMap, string::String, vec::Vec};

impl arbitrary::Arbitrary<'_> for OtherFields {
    fn arbitrary(u: &mut arbitrary::Unstructured<'_>) -> arbitrary::Result<Self> {
        let mut inner = BTreeMap::new();
        for _ in 0usize..u.int_in_range(0usize..=15)? {
            inner.insert(
                u.arbitrary()?,
                sonic_rs::to_value(&u.arbitrary::<ArbitraryValue>()?)
                    .expect("generated JSON value serializes"),
            );
        }
        Ok(Self { inner })
    }
}

/// Redefinition of `sonic_rs::Value` for the purpose of implementing `Arbitrary`.
#[derive(Clone, Debug, arbitrary::Arbitrary, serde::Serialize)]
#[serde(untagged)]
enum ArbitraryValue {
    Null,
    Bool(bool),
    Number(u64),
    String(String),
    Array(Vec<Self>),
    Object(BTreeMap<String, Self>),
}
