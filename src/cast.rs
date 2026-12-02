//! Attribute casts (Laravel's `$casts`), applied on read and — for the
//! casts that change the stored form — on write.

use crate::error::{OrmError, OrmResult};
use crate::time::{days_from_civil, format_unix};
use serde_json::{Map, Value};

/// Attribute casts. Read casts run on every row loaded; write casts run on
/// `create` / `save` / `update` (not on `insert_many` / `upsert` / raw
/// query-builder writes, which are "trusted" bulk paths).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cast {
    /// `0/1`, `"t"/"f"`, `"true"/"false"` -> bool (SQLite stores 0/1).
    Bool,
    /// Numeric strings / floats -> integer.
    Int,
    /// Numeric strings (e.g. PostgreSQL NUMERIC) / integers -> float.
    Float,
    /// Numbers -> string (keep `NUMERIC` money exact: cast to String).
    String,
    /// JSON text -> JSON value (SQLite stores JSON as text; PostgreSQL JSONB
    /// already arrives as JSON and is left alone). On write, objects and
    /// arrays are stored as JSON text / JSONB.
    Json,
    /// Timestamps -> `YYYY-MM-DDTHH:MM:SSZ` (UTC, RFC 3339), which
    /// `chrono::DateTime<Utc>` deserializes. Accepts `YYYY-MM-DD HH:MM:SS`,
    /// fractions, `+hh:mm` offsets and unix seconds; normalised on write too.
    DateTime,
    /// Dates -> `YYYY-MM-DD` (`chrono::NaiveDate`); a timestamp keeps its date.
    Date,
    /// Comma-separated text <-> `Vec<String>` (`"a,b,c"`). Items may not
    /// contain commas (refused on write). Empty text = empty list.
    Array,
    /// Like `Array` for `Vec<i64>` (`"1,2,3"`).
    IntArray,
    /// A string column holding one of these values (a Rust unit enum with
    /// serde's default representation). Other values are refused on write.
    Enum(&'static [&'static str]),
    /// One-way Argon2id hash on write (passwords, API tokens). Values that
    /// already look like an Argon2 hash are kept. Feature `hashing`. Check
    /// with [`verify_hash`].
    Hashed,
    /// Encrypted at rest with XChaCha20-Poly1305 (any JSON value; key from
    /// `Db::set_encryption_key`). Feature `encryption`. Encrypted columns
    /// cannot be searched with `where_*` (every write uses a fresh nonce).
    Encrypted,
}

/// Read cast. Unparseable values are left alone (never a panic).
pub(crate) fn apply_cast(v: &mut Value, cast: Cast) {
    let new = match (cast, &*v) {
        (_, Value::Null) => return,
        (Cast::Bool, Value::Number(n)) => Value::Bool(n.as_f64().is_some_and(|f| f != 0.0)),
        (Cast::Bool, Value::String(s)) => match s.to_ascii_lowercase().as_str() {
            "1" | "t" | "true" | "yes" | "on" => Value::Bool(true),
            "0" | "f" | "false" | "no" | "off" | "" => Value::Bool(false),
            _ => return,
        },
        (Cast::Int, Value::String(s)) => match s.trim().parse::<i64>() {
            Ok(i) => Value::from(i),
            Err(_) => return,
        },
        (Cast::Int, Value::Number(n)) if n.as_i64().is_none() => match n.as_f64() {
            Some(f) if f.is_finite() => Value::from(f.trunc() as i64),
            _ => return,
        },
        (Cast::Int, Value::Bool(b)) => Value::from(i64::from(*b)),
        (Cast::Float, Value::String(s)) => match s.trim().parse::<f64>() {
            Ok(f) if f.is_finite() => Value::from(f),
            _ => return,
        },
        (Cast::Float, Value::Number(n)) => match n.as_f64() {
            Some(f) => Value::from(f),
            None => return,
        },
        (Cast::String, Value::Number(n)) => Value::String(n.to_string()),
        (Cast::String, Value::Bool(b)) => Value::String(b.to_string()),
        (Cast::Json, Value::String(s)) => match serde_json::from_str(s) {
            Ok(j) => j,
            Err(_) => return,
        },
        (Cast::DateTime, x) => match normalize_datetime(x) {
            Some(s) => Value::String(s),
            None => return,
        },
        (Cast::Date, x) => match normalize_date(x) {
            Some(s) => Value::String(s),
            None => return,
        },
        (Cast::Array, Value::String(s)) => Value::Array(
            split_list(s)
                .into_iter()
                .map(|p| Value::String(p.to_string()))
                .collect(),
        ),
        (Cast::IntArray, Value::String(s)) => {
            let mut out = Vec::new();
            for p in split_list(s) {
                match p.parse::<i64>() {
                    Ok(i) => out.push(Value::from(i)),
                    Err(_) => return,
                }
            }
            Value::Array(out)
        }
        (Cast::Encrypted, Value::String(s)) => match decrypt_value(s) {
            Ok(v) => v,
            Err(_) => return,
        },
        _ => return,
    };
    *v = new;
}

fn split_list(s: &str) -> Vec<&str> {
    if s.trim().is_empty() {
        return Vec::new();
    }
    s.split(',').map(str::trim).collect()
}

/// Write cast: turn the attribute into its stored form.
pub(crate) fn write_cast(col: &str, v: &mut Value, cast: Cast) -> OrmResult<()> {
    if v.is_null() {
        return Ok(());
    }
    let bad = |what: &str| OrmError::Invalid(format!("`{col}`: {what}"));
    let new = match (cast, &*v) {
        (Cast::DateTime, x) => {
            Value::String(normalize_datetime(x).ok_or_else(|| bad("not a date-time"))?)
        }
        (Cast::Date, x) => Value::String(normalize_date(x).ok_or_else(|| bad("not a date"))?),
        (Cast::Array | Cast::IntArray, Value::Array(items)) => {
            let mut parts = Vec::with_capacity(items.len());
            for it in items {
                let s = match it {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    Value::Bool(b) => b.to_string(),
                    _ => return Err(bad("list items must be scalars")),
                };
                if s.contains(',') {
                    return Err(bad("list items may not contain commas"));
                }
                parts.push(s.trim().to_string());
            }
            Value::String(parts.join(","))
        }
        (Cast::Enum(allowed), Value::String(s)) => {
            if !allowed.contains(&s.as_str()) {
                return Err(bad("value is not one of the allowed options"));
            }
            return Ok(());
        }
        (Cast::Enum(_), _) => return Err(bad("expected a string")),
        (Cast::Hashed, Value::String(s)) => {
            if s.starts_with("$argon2") {
                return Ok(());
            }
            Value::String(hash_value(s)?)
        }
        (Cast::Hashed, _) => return Err(bad("only strings can be hashed")),
        (Cast::Encrypted, x) => Value::String(encrypt_value(x)?),
        (Cast::Json, Value::Object(_) | Value::Array(_)) => return Ok(()),
        _ => return Ok(()),
    };
    *v = new;
    Ok(())
}

pub(crate) fn write_casts(map: &mut Map<String, Value>, casts: &[(&str, Cast)]) -> OrmResult<()> {
    for (col, cast) in casts {
        if let Some(v) = map.get_mut(*col) {
            write_cast(col, v, *cast)?;
        }
    }
    Ok(())
}

// ----------------------------------------------------------------------
// dates
// ----------------------------------------------------------------------

fn digits(s: &str) -> Option<i64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn parse_ymd(s: &str) -> Option<(i64, u32, u32)> {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let y = digits(&s[..4])?;
    let m = digits(&s[5..7])? as u32;
    let d = digits(&s[8..10])? as u32;
    let dim = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        _ => return None,
    };
    (1..=dim).contains(&d).then_some((y, m, d))
}

/// Unix seconds of a date-time text, or `None`.
pub(crate) fn parse_datetime(s: &str) -> Option<i64> {
    let s = s.trim();
    if let Some(n) = digits(s) {
        return (s.len() >= 9).then_some(n); // plain unix seconds
    }
    if s.len() < 10 {
        return None;
    }
    let (y, m, d) = parse_ymd(&s[..10])?;
    let days = days_from_civil(y, m, d);
    let rest = &s[10..];
    if rest.is_empty() {
        return Some(days * 86_400);
    }
    let rest = rest.strip_prefix(['T', 't', ' '])?;
    if rest.len() < 5 {
        return None;
    }
    let hh = digits(&rest[..2])?;
    if rest.as_bytes()[2] != b':' {
        return None;
    }
    let mi = digits(&rest[3..5])?;
    let mut i = 5;
    let mut ss = 0;
    let rb = rest.as_bytes();
    if rb.len() >= 8 && rb[5] == b':' {
        ss = digits(&rest[6..8])?;
        i = 8;
    }
    // fraction (dropped: timestamps are second precision here)
    if rb.get(i) == Some(&b'.') {
        i += 1;
        while rb.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
    }
    if hh > 23 || mi > 59 || ss > 60 {
        return None;
    }
    let tz = rest[i..].trim();
    let offset = match tz {
        "" | "Z" | "z" | "UTC" | "+00" | "+00:00" | "-00:00" => 0,
        _ => {
            let sign = match tz.as_bytes()[0] {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            let t = &tz[1..];
            let (oh, om) = match t.len() {
                2 => (digits(t)?, 0),
                4 => (digits(&t[..2])?, digits(&t[2..])?),
                5 if t.as_bytes()[2] == b':' => (digits(&t[..2])?, digits(&t[3..])?),
                _ => return None,
            };
            sign * (oh * 3600 + om * 60)
        }
    };
    Some(days * 86_400 + hh * 3600 + mi * 60 + ss - offset)
}

pub(crate) fn normalize_datetime(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => parse_datetime(s).map(format_unix),
        Value::Number(n) => n.as_i64().map(format_unix),
        _ => None,
    }
}

pub(crate) fn normalize_date(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => {
            let s = s.trim();
            if s.len() == 10 {
                return parse_ymd(s).map(|_| s.to_string());
            }
            parse_datetime(s).map(|t| format_unix(t)[..10].to_string())
        }
        Value::Number(n) => n.as_i64().map(|t| format_unix(t)[..10].to_string()),
        _ => None,
    }
}

// ----------------------------------------------------------------------
// hashing
// ----------------------------------------------------------------------

#[cfg(feature = "hashing")]
fn hash_value(s: &str) -> OrmResult<String> {
    use argon2::password_hash::{PasswordHasher, SaltString};
    let mut salt = [0u8; 16];
    getrandom::getrandom(&mut salt).map_err(|e| OrmError::Db(format!("no randomness: {e}")))?;
    let salt = SaltString::encode_b64(&salt).map_err(|e| OrmError::Db(e.to_string()))?;
    argon2::Argon2::default()
        .hash_password(s.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| OrmError::Db(format!("hashing failed: {e}")))
}

#[cfg(not(feature = "hashing"))]
fn hash_value(_s: &str) -> OrmResult<String> {
    Err(OrmError::Invalid(
        "Cast::Hashed needs the `hashing` feature of fornthulani-plugin-orm".into(),
    ))
}

/// Check `plain` against a value stored with `Cast::Hashed` (constant time).
#[cfg(feature = "hashing")]
pub fn verify_hash(plain: &str, hash: &str) -> bool {
    use argon2::password_hash::{PasswordHash, PasswordVerifier};
    match PasswordHash::new(hash) {
        Ok(h) => argon2::Argon2::default()
            .verify_password(plain.as_bytes(), &h)
            .is_ok(),
        Err(_) => false,
    }
}

// ----------------------------------------------------------------------
// encryption
// ----------------------------------------------------------------------

#[cfg(feature = "encryption")]
mod crypto {
    use super::*;
    use chacha20poly1305::aead::{Aead, KeyInit};
    use chacha20poly1305::{XChaCha20Poly1305, XNonce};
    use std::sync::RwLock;

    static KEY: RwLock<Option<[u8; 32]>> = RwLock::new(None);
    const PREFIX: &str = "enc:v1:";

    pub fn set_key(key: [u8; 32]) {
        *KEY.write().unwrap_or_else(|e| e.into_inner()) = Some(key);
    }

    fn key() -> OrmResult<[u8; 32]> {
        if let Some(k) = *KEY.read().unwrap_or_else(|e| e.into_inner()) {
            return Ok(k);
        }
        // ORM_ENCRYPTION_KEY = 64 hex characters
        let hex = std::env::var("ORM_ENCRYPTION_KEY").map_err(|_| {
            OrmError::Invalid(
                "no encryption key: call Db::set_encryption_key or set ORM_ENCRYPTION_KEY".into(),
            )
        })?;
        let bytes = crate::value::unhex(hex.trim())
            .filter(|b| b.len() == 32)
            .ok_or_else(|| OrmError::Invalid("ORM_ENCRYPTION_KEY must be 64 hex chars".into()))?;
        let mut k = [0u8; 32];
        k.copy_from_slice(&bytes);
        set_key(k);
        Ok(k)
    }

    pub fn encrypt(v: &Value) -> OrmResult<String> {
        let cipher = XChaCha20Poly1305::new((&key()?).into());
        let mut nonce = [0u8; 24];
        getrandom::getrandom(&mut nonce)
            .map_err(|e| OrmError::Db(format!("no randomness: {e}")))?;
        let plain = serde_json::to_vec(v).map_err(|e| OrmError::Invalid(e.to_string()))?;
        let ct = cipher
            .encrypt(XNonce::from_slice(&nonce), plain.as_slice())
            .map_err(|_| OrmError::Db("encryption failed".into()))?;
        let mut all = nonce.to_vec();
        all.extend(ct);
        Ok(format!("{PREFIX}{}", crate::value::hex_plain(&all)))
    }

    pub fn decrypt(s: &str) -> OrmResult<Value> {
        let body = s
            .strip_prefix(PREFIX)
            .ok_or_else(|| OrmError::Db("not an encrypted value".into()))?;
        let all = crate::value::unhex(body)
            .filter(|b| b.len() > 24)
            .ok_or_else(|| OrmError::Db("corrupt encrypted value".into()))?;
        let cipher = XChaCha20Poly1305::new((&key()?).into());
        let plain = cipher
            .decrypt(XNonce::from_slice(&all[..24]), &all[24..])
            .map_err(|_| OrmError::Db("decryption failed (wrong key or tampered)".into()))?;
        serde_json::from_slice(&plain).map_err(|_| OrmError::Db("corrupt encrypted value".into()))
    }
}

#[cfg(feature = "encryption")]
pub(crate) use crypto::set_key as set_encryption_key;

#[cfg(feature = "encryption")]
fn encrypt_value(v: &Value) -> OrmResult<String> {
    crypto::encrypt(v)
}
#[cfg(feature = "encryption")]
pub(crate) fn decrypt_value(s: &str) -> OrmResult<Value> {
    crypto::decrypt(s)
}

#[cfg(not(feature = "encryption"))]
fn encrypt_value(_v: &Value) -> OrmResult<String> {
    Err(OrmError::Invalid(
        "Cast::Encrypted needs the `encryption` feature of fornthulani-plugin-orm".into(),
    ))
}
#[cfg(not(feature = "encryption"))]
pub(crate) fn decrypt_value(_s: &str) -> OrmResult<Value> {
    Err(OrmError::Invalid("encryption feature disabled".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn read_casts() {
        let mut v = Value::from(1);
        apply_cast(&mut v, Cast::Bool);
        assert_eq!(v, Value::Bool(true));
        let mut v = Value::from("{\"a\":1}");
        apply_cast(&mut v, Cast::Json);
        assert_eq!(v["a"], 1);
        let mut v = Value::from("19.99");
        apply_cast(&mut v, Cast::Float);
        assert_eq!(v, Value::from(19.99));
        let mut v = Value::from(12.5);
        apply_cast(&mut v, Cast::String);
        assert_eq!(v, Value::from("12.5"));
        let mut v = Value::from("nope");
        apply_cast(&mut v, Cast::Int);
        assert_eq!(v, Value::from("nope"), "unparseable values are left alone");
        let mut v = Value::from("a, b,c");
        apply_cast(&mut v, Cast::Array);
        assert_eq!(v, json!(["a", "b", "c"]));
        let mut v = Value::from("");
        apply_cast(&mut v, Cast::Array);
        assert_eq!(v, json!([]));
        let mut v = Value::from("1,2,3");
        apply_cast(&mut v, Cast::IntArray);
        assert_eq!(v, json!([1, 2, 3]));
    }

    #[test]
    fn datetimes() {
        let n = |s: &str| normalize_datetime(&Value::from(s));
        assert_eq!(n("2026-03-01 10:20:30").unwrap(), "2026-03-01T10:20:30Z");
        assert_eq!(
            n("2026-03-01T10:20:30.123456Z").unwrap(),
            "2026-03-01T10:20:30Z"
        );
        assert_eq!(
            n("2026-03-01T10:20:30+02:00").unwrap(),
            "2026-03-01T08:20:30Z"
        );
        assert_eq!(
            n("2026-03-01 00:30:00-0130").unwrap(),
            "2026-03-01T02:00:00Z"
        );
        assert_eq!(n("2026-03-01").unwrap(), "2026-03-01T00:00:00Z");
        assert_eq!(n("1709210096").unwrap(), "2024-02-29T12:34:56Z");
        assert!(n("2026-02-30").is_none());
        assert!(n("yesterday").is_none());
        assert!(n("2026-03-01 25:00").is_none());
        assert_eq!(
            normalize_date(&Value::from("2026-03-01T23:59:59Z")).unwrap(),
            "2026-03-01"
        );
    }

    #[test]
    fn write_casts_shape_values() {
        let mut v = json!(["a", "b"]);
        write_cast("tags", &mut v, Cast::Array).unwrap();
        assert_eq!(v, "a,b");
        let mut v = json!(["a,b"]);
        assert!(write_cast("tags", &mut v, Cast::Array).is_err());
        let mut v = json!("draft");
        write_cast("status", &mut v, Cast::Enum(&["draft", "published"])).unwrap();
        let mut v = json!("hacked");
        assert!(write_cast("status", &mut v, Cast::Enum(&["draft"])).is_err());
        let mut v = json!("2026-01-02 03:04:05");
        write_cast("at", &mut v, Cast::DateTime).unwrap();
        assert_eq!(v, "2026-01-02T03:04:05Z");
    }

    #[cfg(feature = "hashing")]
    #[test]
    fn hashed() {
        let mut v = json!("hunter2");
        write_cast("password", &mut v, Cast::Hashed).unwrap();
        let h = v.as_str().unwrap().to_string();
        assert!(h.starts_with("$argon2id$"));
        assert!(verify_hash("hunter2", &h));
        assert!(!verify_hash("hunter3", &h));
        // already hashed: kept
        write_cast("password", &mut v, Cast::Hashed).unwrap();
        assert_eq!(v.as_str().unwrap(), h);
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn encrypted() {
        set_encryption_key([7u8; 32]);
        let mut v = json!({"iban": "DK50 0040 0440 1162 43"});
        write_cast("secret", &mut v, Cast::Encrypted).unwrap();
        let stored = v.as_str().unwrap().to_string();
        assert!(stored.starts_with("enc:v1:") && !stored.contains("DK50"));
        let mut again = json!({"iban": "DK50 0040 0440 1162 43"});
        write_cast("secret", &mut again, Cast::Encrypted).unwrap();
        assert_ne!(again, v, "fresh nonce every time");
        apply_cast(&mut v, Cast::Encrypted);
        assert_eq!(v["iban"], "DK50 0040 0440 1162 43");
        // tampering is detected (value left as ciphertext)
        let mut bad = Value::String(format!("{}00", &stored[..stored.len() - 2]));
        apply_cast(&mut bad, Cast::Encrypted);
        assert!(bad.as_str().unwrap().starts_with("enc:v1:"));
    }
}
