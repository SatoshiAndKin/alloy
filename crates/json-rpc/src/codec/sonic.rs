use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sonic_rs::LazyValue;
use std::{borrow::Cow, fmt, io};

pub use sonic_rs::{json, to_value, Deserializer, Value};

/// A JSON codec error.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Sonic could not read or write the value.
    #[error(transparent)]
    Json(#[from] sonic_rs::Error),
    /// The codec could not access its input or output.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl Error {
    /// Creates an I/O error with the original cause.
    pub const fn io(error: io::Error) -> Self {
        Self::Io(error)
    }

    /// Returns the error line, with 0 for I/O errors.
    pub fn line(&self) -> usize {
        match self {
            Self::Json(error) => error.line(),
            Self::Io(_) => 0,
        }
    }

    /// Returns the error column, with 0 for I/O errors.
    pub fn column(&self) -> usize {
        match self {
            Self::Json(error) => error.column(),
            Self::Io(_) => 0,
        }
    }

    /// Returns the error category.
    pub fn classify(&self) -> sonic_rs::error::Category {
        match self {
            Self::Json(error) => error.classify(),
            Self::Io(_) => sonic_rs::error::Category::Io,
        }
    }

    /// Returns true if the input ended before the value was complete.
    pub fn is_eof(&self) -> bool {
        matches!(self, Self::Json(error) if error.is_eof())
    }

    /// Returns true if the input did not match the destination type.
    pub fn is_data(&self) -> bool {
        matches!(self, Self::Json(error) if error.is_unmatched_type())
    }

    /// Returns true if the input is malformed JSON.
    pub fn is_syntax(&self) -> bool {
        matches!(self, Self::Json(error) if error.is_syntax())
    }

    /// Returns true if the error wraps an I/O error.
    pub fn is_io(&self) -> bool {
        matches!(self, Self::Io(_)) || matches!(self, Self::Json(error) if error.is_io())
    }
}

/// The result of a JSON codec operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Decodes JSON text.
pub fn from_str<'a, T: Deserialize<'a>>(json: &'a str) -> Result<T> {
    Ok(sonic_rs::from_str(json)?)
}

/// Decodes JSON bytes.
pub fn from_slice<'a, T: Deserialize<'a>>(json: &'a [u8]) -> Result<T> {
    Ok(sonic_rs::from_slice(json)?)
}

/// Decodes JSON from a reader.
pub fn from_reader<R: io::Read, T: DeserializeOwned>(reader: R) -> Result<T> {
    Ok(sonic_rs::from_reader(reader)?)
}

/// JSON text for a single value.
///
/// Sonic's borrowed lazy value captures the exact input text. The transparent view supports both
/// borrowed and boxed values and lets transports forward existing JSON bytes directly.
#[repr(transparent)]
pub struct RawValue(str);

impl RawValue {
    /// Returns the JSON text.
    pub const fn get(&self) -> &str {
        &self.0
    }

    /// Validates a single JSON value and takes ownership of its text.
    pub fn from_string(json: String) -> Result<Box<Self>> {
        let raw: LazyValue<'_> = sonic_rs::from_str(&json)?;
        if raw.as_raw_str().len() == json.len() {
            Ok(Self::boxed(json.into_boxed_str()))
        } else {
            Ok(Self::boxed(raw.as_raw_str().into()))
        }
    }

    const fn borrowed(json: &str) -> &Self {
        // SAFETY: RawValue is a transparent view of str with the same metadata.
        unsafe { &*(std::ptr::from_ref(json) as *const Self) }
    }

    fn boxed(json: Box<str>) -> Box<Self> {
        // SAFETY: RawValue is transparent over str. Box uses the same layout and metadata.
        unsafe { Box::from_raw(Box::into_raw(json) as *mut Self) }
    }
}

impl From<Box<RawValue>> for Box<str> {
    fn from(raw: Box<RawValue>) -> Self {
        // SAFETY: RawValue is transparent over str. Box uses the same layout and metadata.
        unsafe { Self::from_raw(Box::into_raw(raw) as *mut str) }
    }
}

impl AsRef<Self> for RawValue {
    fn as_ref(&self) -> &Self {
        self
    }
}

impl ToOwned for RawValue {
    type Owned = Box<Self>;

    fn to_owned(&self) -> Self::Owned {
        Self::boxed(self.get().into())
    }
}

impl Clone for Box<RawValue> {
    fn clone(&self) -> Self {
        (**self).to_owned()
    }
}

impl Default for Box<RawValue> {
    fn default() -> Self {
        RawValue::borrowed("null").to_owned()
    }
}

impl fmt::Debug for RawValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RawValue").field(&self.get()).finish()
    }
}

impl fmt::Display for RawValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.get())
    }
}

impl Serialize for RawValue {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let raw: LazyValue<'_> =
            sonic_rs::from_str(self.get()).map_err(serde::ser::Error::custom)?;
        raw.serialize(serializer)
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for &'a RawValue {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        match LazyValue::deserialize(deserializer)?.as_raw_cow() {
            Cow::Borrowed(json) => Ok(RawValue::borrowed(json)),
            Cow::Owned(_) => Err(serde::de::Error::custom("expected borrowed JSON text")),
        }
    }
}

impl<'de> Deserialize<'de> for Box<RawValue> {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw = LazyValue::deserialize(deserializer)?;
        Ok(RawValue::boxed(raw.as_raw_str().into()))
    }
}

/// Encodes a typed value into raw JSON.
pub fn to_raw_value<T: Serialize + ?Sized>(value: &T) -> Result<Box<RawValue>> {
    let json = sonic_rs::to_string(value)?;
    Ok(RawValue::boxed(json.into_boxed_str()))
}

/// Searches a JSON string or object for a matching string.
pub fn find_object_string<T>(value: &Value, f: impl Fn(&str) -> Option<T> + Copy) -> Option<T> {
    use sonic_rs::{JsonContainerTrait, JsonValueTrait};
    if let Some(text) = value.as_str() {
        return f(text);
    }
    value.as_object()?.iter().find_map(|(_, value)| find_object_string(value, f))
}

/// Reads the first JSON value and permits trailing text.
pub fn first_value<'a, T: Deserialize<'a>>(text: &'a str) -> Option<T> {
    Deserializer::from_str(text).into_stream().next()?.ok()
}

/// Decodes the first JSON value and returns its end offset.
pub fn decode_prefix<T: DeserializeOwned>(input: &[u8]) -> Option<Result<(T, usize)>> {
    let start = input.iter().position(|byte| !matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))?;
    let mut stream = Deserializer::from_slice(input).into_stream::<T>();
    stream.next().map(|value| {
        let value = value?;
        let raw = Deserializer::from_slice(input)
            .into_stream::<LazyValue<'_>>()
            .next()
            .expect("a typed JSON value was read")?;
        Ok((value, start + raw.as_raw_str().len()))
    })
}

/// Encodes a value into JSON text.
pub fn to_string<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    Ok(sonic_rs::to_string(value)?)
}

/// Encodes a value into JSON bytes.
pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    Ok(sonic_rs::to_vec(value)?)
}

/// Writes a JSON value.
pub fn to_writer<W: io::Write, T: Serialize + ?Sized>(writer: W, value: &T) -> Result<()> {
    let mut writer = sonic_rs::writer::BufferedWriter::new(writer);
    sonic_rs::to_writer(&mut writer, value)?;
    io::Write::flush(&mut writer)?;
    Ok(())
}

/// Returns true when the decoder reached the end of the input before reporting an error.
pub fn error_at_end(error: &Error, buf: &[u8]) -> bool {
    let position = super::line_start(error.line(), buf) + error.column();
    // Sonic can point to the value before a closing delimiter instead of to the delimiter.
    position == buf.len() || (position + 1 == buf.len() && matches!(buf.last(), Some(b'}' | b']')))
}
