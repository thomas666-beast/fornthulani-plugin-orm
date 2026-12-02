use serde_json::{Map, Value};

/// One database row: column name -> JSON value.
pub type Row = Map<String, Value>;

/// The binding type: everything passed as a query parameter is a
/// [`SqlValue`]. `Binding` is the same type under the name used in the
/// docs (`Vec<Binding>` = the params of a statement).
pub type Binding = SqlValue;

/// A value bound to a `?` placeholder. Values are *never* spliced into SQL
/// text; they always travel as bound parameters.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    /// Binary data: a SQLite BLOB / PostgreSQL BYTEA parameter. Reads come
    /// back as `\\x<hex>` text on both databases.
    Bytes(Vec<u8>),
}

impl SqlValue {
    pub fn from_json(v: &Value) -> SqlValue {
        match v {
            Value::Null => SqlValue::Null,
            Value::Bool(b) => SqlValue::Bool(*b),
            Value::Number(n) => match n.as_i64() {
                Some(i) => SqlValue::Int(i),
                None => match n.as_f64() {
                    Some(f) if f.is_finite() => SqlValue::Float(f),
                    _ => SqlValue::Text(n.to_string()),
                },
            },
            Value::String(s) => SqlValue::Text(s.clone()),
            // arrays / objects are stored as JSON text
            other => SqlValue::Text(other.to_string()),
        }
    }

    /// A SQL literal, for `DEFAULT` clauses in migrations only.
    pub(crate) fn to_literal(&self, d: crate::conn::Dialect) -> String {
        match self {
            SqlValue::Null => "NULL".into(),
            SqlValue::Bool(b) => d.bool_literal(*b).into(),
            SqlValue::Int(i) => i.to_string(),
            SqlValue::Float(f) if f.is_finite() => f.to_string(),
            SqlValue::Float(_) => "NULL".into(),
            SqlValue::Text(s) => format!("'{}'", s.replace('\'', "''")),
            SqlValue::Bytes(b) => match d {
                crate::conn::Dialect::Sqlite => format!("X'{}'", hex_plain(b)),
                crate::conn::Dialect::Postgres => format!("'\\x{}'::bytea", hex_plain(b)),
                crate::conn::Dialect::Mysql => format!("X'{}'", hex_plain(b)),
            },
        }
    }
}

macro_rules! from_int {
    ($($t:ty),*) => {$(
        impl From<$t> for SqlValue {
            fn from(v: $t) -> Self { SqlValue::Int(v as i64) }
        }
    )*};
}
from_int!(i8, i16, i32, i64, u8, u16, u32, isize);

impl From<&SqlValue> for SqlValue {
    fn from(v: &SqlValue) -> Self {
        v.clone()
    }
}

impl From<bool> for SqlValue {
    fn from(v: bool) -> Self {
        SqlValue::Bool(v)
    }
}
impl From<f64> for SqlValue {
    fn from(v: f64) -> Self {
        SqlValue::Float(v)
    }
}
impl From<f32> for SqlValue {
    fn from(v: f32) -> Self {
        SqlValue::Float(v as f64)
    }
}
impl From<&str> for SqlValue {
    fn from(v: &str) -> Self {
        SqlValue::Text(v.to_string())
    }
}
impl From<String> for SqlValue {
    fn from(v: String) -> Self {
        SqlValue::Text(v)
    }
}
impl From<&String> for SqlValue {
    fn from(v: &String) -> Self {
        SqlValue::Text(v.clone())
    }
}
impl From<&Value> for SqlValue {
    fn from(v: &Value) -> Self {
        SqlValue::from_json(v)
    }
}
impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(x) => x.into(),
            None => SqlValue::Null,
        }
    }
}

impl From<Vec<u8>> for SqlValue {
    fn from(v: Vec<u8>) -> Self {
        SqlValue::Bytes(v)
    }
}
impl From<&[u8]> for SqlValue {
    fn from(v: &[u8]) -> Self {
        SqlValue::Bytes(v.to_vec())
    }
}

#[cfg(feature = "chrono")]
impl From<chrono::DateTime<chrono::Utc>> for SqlValue {
    fn from(v: chrono::DateTime<chrono::Utc>) -> Self {
        SqlValue::Text(v.format("%Y-%m-%dT%H:%M:%SZ").to_string())
    }
}
#[cfg(feature = "chrono")]
impl From<chrono::NaiveDate> for SqlValue {
    fn from(v: chrono::NaiveDate) -> Self {
        SqlValue::Text(v.format("%Y-%m-%d").to_string())
    }
}

impl SqlValue {
    /// Bytes back from the `\x<hex>` text a BLOB / BYTEA reads as.
    pub fn decode_bytes(v: &Value) -> Option<Vec<u8>> {
        v.as_str()?.strip_prefix("\\x").and_then(unhex)
    }
}

pub(crate) fn hex_plain(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        s.push_str(&format!("{x:02x}"));
    }
    s
}

pub(crate) fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

/// `\x<hex>`, PostgreSQL's text form of binary data.
pub(crate) fn hex_bytes(b: &[u8]) -> String {
    let mut s = String::with_capacity(2 + b.len() * 2);
    s.push_str("\\x");
    for x in b {
        s.push_str(&format!("{x:02x}"));
    }
    s
}

/// Exact decimal text -> JSON number when that is lossless, else a string
/// (money must never silently lose digits).
#[cfg(any(feature = "postgres", feature = "mysql"))]
pub(crate) fn decimal_to_json(s: &str) -> serde_json::Value {
    if !s.contains('.') {
        if let Ok(i) = s.parse::<i64>() {
            return serde_json::Value::from(i);
        }
        return serde_json::Value::String(s.to_string());
    }
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if !trimmed.contains('.')
        && let Ok(i) = trimmed.parse::<i64>()
    {
        return serde_json::Value::from(i);
    }
    match s.parse::<f64>() {
        Ok(f) if f.is_finite() && f.to_string() == trimmed => serde_json::Number::from_f64(f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        _ => serde_json::Value::String(s.to_string()),
    }
}
