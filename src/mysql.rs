//! MySQL 8+ / MariaDB 10.5+ driver (feature `mysql`, TLS: `mysql-tls`).
//!
//! ```ignore
//! Db::set(MysqlConnection::connect("mysql://app:secret@localhost:3306/app")?);
//! // or tune the pool:
//! Db::set(
//!     MysqlConnection::builder("mysql://app:secret@db/app?ssl-mode=VERIFY_IDENTITY")
//!         .max_connections(20)
//!         .statement_timeout_ms(5_000)
//!         .connect()?,
//! );
//! ```
//!
//! * Every session is put in a strict, portable mode on connect:
//!   `sql_mode = ANSI_QUOTES, PIPES_AS_CONCAT, STRICT_ALL_TABLES,
//!   NO_BACKSLASH_ESCAPES, NO_ZERO_DATE, ...`, `time_zone = '+00:00'`,
//!   `utf8mb4`. So the builder's double-quoted identifiers work unchanged,
//!   bad data is an error instead of a silent truncation, and a backslash
//!   in a literal is just a backslash.
//! * Values are always bound parameters (server-side prepared statements,
//!   cached per connection). `#` comments are refused outside literals:
//!   MySQL treats `#` as "comment out the rest of the line".
//! * Affected rows are *matched* rows (`CLIENT_FOUND_ROWS`), like SQLite and
//!   PostgreSQL: updating a row to the values it already has counts as 1.
//! * MySQL has no `RETURNING`: `create`, `insert_get_id`, `upsert_returning`
//!   read the row back through `LAST_INSERT_ID()` or its key.
//! * ISO-8601 UTC strings (`2026-01-02T03:04:05Z`, the ORM's timestamp
//!   format) are sent as `2026-01-02 03:04:05` so they fit `DATETIME`
//!   columns; `DATETIME` / `TIMESTAMP` values read back as `...Z` again.
//! * `TINYINT(1)` / `BOOLEAN` reads back as `true` / `false`, `DECIMAL` as a
//!   number when lossless (else a string), `JSON` as JSON, binary columns
//!   as `\x<hex>` text (like PostgreSQL's `BYTEA`).
//! * SQLSTATE class 23 (duplicate key / FK / NOT NULL) -> `Constraint`
//!   (409), class 22 and bad-value errors -> `Invalid` (400), everything
//!   else -> `Db` (500, logged, never sent to clients).
//! * `LOAD DATA LOCAL INFILE` cannot read client files (no handler is
//!   installed), so a hostile server cannot exfiltrate them.
//! * DDL commits implicitly on MySQL: a failing migration cannot be rolled
//!   back the way it is on PostgreSQL / SQLite.

use crate::conn::{Connection, Dialect, ExecResult, Executor, PoolStats, observe};
use crate::error::{OrmError, OrmResult};
use crate::value::{Row, SqlValue, decimal_to_json, hex_bytes};
use mysql::consts::{CapabilityFlags, ColumnFlags, ColumnType};
use mysql::prelude::Queryable;
use mysql::{Column, Conn, Opts, OptsBuilder, Params, Value};
use serde_json::Value as Json;
use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Session settings applied to every new connection.
const SQL_MODE: &str = "SET SESSION sql_mode = 'ANSI_QUOTES,PIPES_AS_CONCAT,IGNORE_SPACE,\
ONLY_FULL_GROUP_BY,STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,\
ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION,NO_BACKSLASH_ESCAPES'";

/// Ping a pooled connection before reuse when it sat idle this long
/// (servers close idle sessions after `wait_timeout`).
const PING_AFTER_IDLE: Duration = Duration::from_secs(30);

// ----------------------------------------------------------------------
// public API
// ----------------------------------------------------------------------

/// How the connection is encrypted. Set with `?ssl-mode=` in the URL or
/// [`MysqlBuilder::ssl_mode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SslMode {
    /// Plain TCP (the default; fine for localhost / a private network).
    #[default]
    Disabled,
    /// TLS required, the certificate must be valid for the host
    /// (`REQUIRED`, `VERIFY_CA` and `VERIFY_IDENTITY` all verify: an
    /// unverified TLS session protects against nothing but passive
    /// sniffing, and the password would go to whoever answers).
    VerifyIdentity,
}

/// A pooled MySQL / MariaDB connection. Cheap to share: put it in `Db::set`.
pub struct MysqlConnection {
    opts: Opts,
    max: usize,
    timeout: Duration,
    /// 0 = none; applied lazily to every pooled connection on checkout.
    statement_timeout_ms: AtomicU64,
    waits: AtomicU64,
    timeouts: AtomicU64,
    state: Mutex<PoolState>,
    available: Condvar,
}

struct PoolState {
    idle: Vec<MyConn>,
    total: usize,
}

/// Configure a [`MysqlConnection`] before connecting.
pub struct MysqlBuilder {
    url: String,
    max: usize,
    timeout: Duration,
    connect_timeout: Duration,
    statement_timeout_ms: Option<u64>,
    ssl: Option<SslMode>,
    ca_file: Option<std::path::PathBuf>,
}

impl MysqlBuilder {
    /// Maximum open connections (default 10).
    pub fn max_connections(mut self, n: usize) -> Self {
        self.max = n.max(1);
        self
    }

    /// How long a request waits for a free connection (default 10 s).
    pub fn checkout_timeout(mut self, d: Duration) -> Self {
        self.timeout = d;
        self
    }

    /// TCP connect timeout (default 5 s).
    pub fn connect_timeout(mut self, d: Duration) -> Self {
        self.connect_timeout = d;
        self
    }

    /// Abort statements running longer than this (MySQL:
    /// `max_execution_time`, SELECT only; MariaDB: `max_statement_time`).
    pub fn statement_timeout_ms(mut self, ms: u64) -> Self {
        self.statement_timeout_ms = Some(ms);
        self
    }

    /// Override the URL's `ssl-mode`.
    pub fn ssl_mode(mut self, mode: SslMode) -> Self {
        self.ssl = Some(mode);
        self
    }

    /// Trust this CA (PEM) in addition to the system roots, for servers
    /// with a private CA (cloud databases usually ship one).
    pub fn ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

    pub fn connect(self) -> OrmResult<MysqlConnection> {
        let (url, url_ssl) = split_ssl_mode(&self.url)?;
        // never echo the URL: it carries the password
        let base = Opts::from_url(&url).map_err(|_| {
            OrmError::Invalid("bad MySQL URL (mysql://user:pass@host:3306/db)".into())
        })?;
        if base.get_db_name().is_none_or(str::is_empty) {
            return Err(OrmError::Invalid(
                "the MySQL URL must name a database (mysql://user:pass@host/db)".into(),
            ));
        }
        let ssl = self.ssl.or(url_ssl).unwrap_or_default();
        let mut b = OptsBuilder::from_opts(base)
            .additional_capabilities(CapabilityFlags::CLIENT_FOUND_ROWS)
            .stmt_cache_size(256)
            .tcp_connect_timeout(Some(self.connect_timeout))
            .init(vec![
                SQL_MODE.to_string(),
                "SET time_zone = '+00:00'".to_string(),
                "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci".to_string(),
            ]);
        b = apply_tls(b, ssl, self.ca_file)?;
        let pool = MysqlConnection {
            opts: b.into(),
            max: self.max,
            timeout: self.timeout,
            statement_timeout_ms: AtomicU64::new(self.statement_timeout_ms.unwrap_or(0)),
            waits: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            state: Mutex::new(PoolState {
                idle: Vec::new(),
                total: 0,
            }),
            available: Condvar::new(),
        };
        // fail fast on bad credentials / host / server version
        let first = pool.open()?;
        {
            let mut st = pool.lock();
            st.total = 1;
            st.idle.push(first);
        }
        Ok(pool)
    }
}

#[cfg(feature = "mysql-tls")]
fn apply_tls(
    b: OptsBuilder,
    ssl: SslMode,
    ca: Option<std::path::PathBuf>,
) -> OrmResult<OptsBuilder> {
    Ok(match ssl {
        SslMode::Disabled => b.ssl_opts(None),
        SslMode::VerifyIdentity => {
            let mut o = mysql::SslOpts::default();
            if let Some(p) = ca {
                o = o.with_root_cert_path(Some(p));
            }
            b.ssl_opts(Some(o))
        }
    })
}

#[cfg(not(feature = "mysql-tls"))]
fn apply_tls(
    b: OptsBuilder,
    ssl: SslMode,
    _ca: Option<std::path::PathBuf>,
) -> OrmResult<OptsBuilder> {
    match ssl {
        SslMode::Disabled => Ok(b.ssl_opts(None)),
        SslMode::VerifyIdentity => Err(OrmError::Invalid(
            "ssl-mode needs the `mysql-tls` feature of fornthulani-plugin-orm".into(),
        )),
    }
}

/// Take our own `ssl-mode` / `sslmode` parameter out of the URL (the
/// driver crate does not know it) and drop the crate's TLS switches so
/// there is exactly one way to configure TLS.
fn split_ssl_mode(url: &str) -> OrmResult<(String, Option<SslMode>)> {
    let Some((base, query)) = url.split_once('?') else {
        return Ok((url.to_string(), None));
    };
    let mut mode = None;
    let mut keep = Vec::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k.to_ascii_lowercase().as_str() {
            "ssl-mode" | "sslmode" | "ssl_mode" => {
                mode = Some(match v.to_ascii_uppercase().as_str() {
                    "DISABLED" | "DISABLE" => SslMode::Disabled,
                    "REQUIRED" | "REQUIRE" | "VERIFY_CA" | "VERIFY_IDENTITY" | "VERIFY-FULL" => {
                        SslMode::VerifyIdentity
                    }
                    _ => {
                        return Err(OrmError::Invalid(
                            "ssl-mode must be DISABLED, REQUIRED, VERIFY_CA or VERIFY_IDENTITY"
                                .into(),
                        ));
                    }
                });
            }
            "require_ssl"
            | "verify_ca"
            | "verify_identity"
            | "accept_invalid_certs"
            | "skip_domain_validation" => {
                return Err(OrmError::Invalid(format!(
                    "use ?ssl-mode=... instead of `{k}` in the MySQL URL"
                )));
            }
            _ => keep.push(pair),
        }
    }
    let url = if keep.is_empty() {
        base.to_string()
    } else {
        format!("{base}?{}", keep.join("&"))
    };
    Ok((url, mode))
}

/// Never prints the URL or password.
impl std::fmt::Debug for MysqlConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MysqlConnection")
            .field("max", &self.max)
            .field("open", &self.connections())
            .finish_non_exhaustive()
    }
}

impl MysqlConnection {
    /// Connect with defaults (10 connections). `url`:
    /// `mysql://user:pass@host:3306/db[?ssl-mode=VERIFY_IDENTITY]`
    /// (URL-encode special characters in the password).
    pub fn connect(url: &str) -> OrmResult<Self> {
        Self::builder(url).connect()
    }

    pub fn builder(url: &str) -> MysqlBuilder {
        MysqlBuilder {
            url: url.to_string(),
            max: 10,
            timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(5),
            statement_timeout_ms: None,
            ssl: None,
            ca_file: None,
        }
    }

    /// `true` when the server is MariaDB.
    pub fn is_mariadb(&self) -> OrmResult<bool> {
        let mut c = self.checkout()?;
        Ok(c.get().mariadb)
    }

    fn lock(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn open(&self) -> OrmResult<MyConn> {
        let mut conn = Conn::new(self.opts.clone()).map_err(|e| {
            // driver messages can include the host, never the password
            OrmError::Db(format!("MySQL connect failed: {}", connect_error(&e)))
        })?;
        let version: Option<String> = conn.query_first("SELECT VERSION()").map_err(map_err)?;
        let version = version.unwrap_or_default();
        let mariadb = version.to_ascii_lowercase().contains("mariadb");
        check_version(&version, mariadb)?;
        let mut c = MyConn {
            conn,
            mariadb,
            timeout_ms: 0,
            last_used: Instant::now(),
        };
        let ms = self.statement_timeout_ms.load(Ordering::Relaxed);
        c.set_timeout(ms)?;
        Ok(c)
    }

    fn checkout(&self) -> OrmResult<Pooled<'_>> {
        let mut p = self.checkout_raw()?;
        let want = self.statement_timeout_ms.load(Ordering::Relaxed);
        let c = p.get();
        if c.timeout_ms != want
            && let Err(e) = c.set_timeout(want)
        {
            p.broken = true;
            return Err(e);
        }
        Ok(p)
    }

    fn checkout_raw(&self) -> OrmResult<Pooled<'_>> {
        let mut waited = false;
        let deadline = Instant::now() + self.timeout;
        let mut st = self.lock();
        loop {
            while let Some(mut c) = st.idle.pop() {
                if c.last_used.elapsed() >= PING_AFTER_IDLE {
                    drop(st);
                    let alive = c.conn.ping().is_ok();
                    st = self.lock();
                    if !alive {
                        st.total -= 1;
                        continue;
                    }
                }
                return Ok(Pooled {
                    pool: self,
                    conn: Some(c),
                    broken: false,
                });
            }
            if st.total < self.max {
                st.total += 1;
                drop(st);
                return match self.open() {
                    Ok(c) => Ok(Pooled {
                        pool: self,
                        conn: Some(c),
                        broken: false,
                    }),
                    Err(e) => {
                        self.lock().total -= 1;
                        self.available.notify_one();
                        Err(e)
                    }
                };
            }
            let now = Instant::now();
            if !waited {
                waited = true;
                self.waits.fetch_add(1, Ordering::Relaxed);
            }
            if now >= deadline {
                self.timeouts.fetch_add(1, Ordering::Relaxed);
                return Err(OrmError::Db(
                    "timed out waiting for a MySQL connection".into(),
                ));
            }
            st = self
                .available
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// Open connections right now (idle + in use).
    pub fn connections(&self) -> usize {
        self.lock().total
    }
}

fn check_version(version: &str, mariadb: bool) -> OrmResult<()> {
    let mut it = version
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u32>().unwrap_or(0));
    let major = it.next().unwrap_or(0);
    let minor = it.next().unwrap_or(0);
    let ok = if mariadb {
        (major, minor) >= (10, 5)
    } else {
        major >= 8
    };
    if ok {
        Ok(())
    } else {
        Err(OrmError::Db(format!(
            "unsupported server `{version}`: fornthulani-plugin-orm needs MySQL 8+ or MariaDB 10.5+"
        )))
    }
}

fn connect_error(e: &mysql::Error) -> String {
    match e {
        mysql::Error::MySqlError(m) => format!("{} ({})", m.message, m.code),
        mysql::Error::IoError(io) => io.to_string(),
        mysql::Error::DriverError(d) => d.to_string(),
        mysql::Error::UrlError(_) => "bad URL".into(),
        other => other.to_string(),
    }
}

struct Pooled<'a> {
    pool: &'a MysqlConnection,
    conn: Option<MyConn>,
    broken: bool,
}

impl Pooled<'_> {
    fn get(&mut self) -> &mut MyConn {
        self.conn
            .as_mut()
            .expect("pooled connection present until drop")
    }
}

impl Drop for Pooled<'_> {
    fn drop(&mut self) {
        if let Some(mut c) = self.conn.take() {
            let mut st = self.pool.lock();
            if self.broken {
                st.total -= 1;
            } else {
                c.last_used = Instant::now();
                st.idle.push(c);
            }
            drop(st);
            self.pool.available.notify_one();
        }
    }
}

// ----------------------------------------------------------------------
// one connection
// ----------------------------------------------------------------------

struct MyConn {
    conn: Conn,
    mariadb: bool,
    timeout_ms: u64,
    last_used: Instant,
}

impl MyConn {
    fn set_timeout(&mut self, ms: u64) -> OrmResult<()> {
        let sql = if self.mariadb {
            // seconds, fractional
            format!("SET SESSION max_statement_time = {}", ms as f64 / 1000.0)
        } else {
            format!("SET SESSION max_execution_time = {ms}")
        };
        self.conn.query_drop(sql).map_err(map_err)?;
        self.timeout_ms = ms;
        Ok(())
    }

    fn query(&mut self, sql: &str, params: &[SqlValue]) -> OrmResult<Vec<Row>> {
        observe(Dialect::Mysql, sql, params, || {
            check_sql(sql)?;
            let bound = bind(params);
            let fallback = match self.conn.exec_iter(sql, bound) {
                Ok(mut result) => return collect(&mut result),
                Err(e) if params.is_empty() && is_unpreparable(&e) => true,
                Err(e) => return Err(map_err(e)),
            };
            debug_assert!(fallback);
            let mut result = self.conn.query_iter(sql).map_err(map_err)?;
            collect(&mut result)
        })
    }

    fn execute(&mut self, sql: &str, params: &[SqlValue]) -> OrmResult<ExecResult> {
        observe(Dialect::Mysql, sql, params, || {
            check_sql(sql)?;
            let bound = bind(params);
            match self.conn.exec_drop(sql, bound) {
                Ok(()) => {}
                Err(e) if params.is_empty() && is_unpreparable(&e) => {
                    self.conn.query_drop(sql).map_err(map_err)?;
                }
                Err(e) => return Err(map_err(e)),
            }
            Ok(ExecResult {
                rows_affected: self.conn.affected_rows(),
                last_insert_id: i64::try_from(self.conn.last_insert_id()).unwrap_or(0),
            })
        })
    }

    fn batch(&mut self, sql: &str) -> OrmResult<()> {
        observe(Dialect::Mysql, sql, &[], || {
            check_sql(sql)?;
            self.conn.query_drop(sql).map_err(map_err)
        })
    }
}

fn collect<P: mysql::prelude::Protocol>(
    result: &mut mysql::QueryResult<'_, '_, '_, P>,
) -> OrmResult<Vec<Row>> {
    let mut out = Vec::new();
    while let Some(set) = result.iter() {
        let cols: Vec<Column> = set.columns().as_ref().to_vec();
        for row in set {
            let row = row.map_err(map_err)?;
            let values = row.unwrap();
            let mut map = Row::new();
            for (col, v) in cols.iter().zip(values) {
                let name = col.name_str().into_owned();
                let json = decode(col, v)
                    .map_err(|e| OrmError::Db(format!("cannot decode column `{name}`: {e}")))?;
                map.insert(name, json);
            }
            out.push(map);
        }
    }
    Ok(out)
}

/// MySQL error 1295: "This command is not supported in the prepared
/// statement protocol yet".
fn is_unpreparable(e: &mysql::Error) -> bool {
    matches!(e, mysql::Error::MySqlError(m) if m.code == 1295)
}

/// Refuse `#` comments outside literals and quoted identifiers: MySQL ends
/// the statement text there, which could cut off a condition (soft deletes,
/// tenant scopes) appended after a raw fragment.
fn check_sql(sql: &str) -> OrmResult<()> {
    let b = sql.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"' | b'`') => {
                i += 1;
                while i < b.len() && b[i] != q {
                    i += 1;
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i += 1;
            }
            b'#' => {
                return Err(OrmError::Invalid(
                    "`#` starts a comment on MySQL; it is not allowed outside quotes".into(),
                ));
            }
            _ => {}
        }
        i += 1;
    }
    Ok(())
}

fn bind(params: &[SqlValue]) -> Params {
    if params.is_empty() {
        return Params::Empty;
    }
    Params::Positional(
        params
            .iter()
            .map(|p| match p {
                SqlValue::Null => Value::NULL,
                SqlValue::Bool(b) => Value::Int(i64::from(*b)),
                SqlValue::Int(i) => Value::Int(*i),
                SqlValue::Float(f) => Value::Double(*f),
                SqlValue::Text(s) => match iso_utc_to_mysql(s) {
                    Some(dt) => Value::Bytes(dt.into_bytes()),
                    None => Value::Bytes(s.clone().into_bytes()),
                },
                SqlValue::Bytes(b) => Value::Bytes(b.clone()),
            })
            .collect(),
    )
}

/// `2026-01-02T03:04:05[.123456]Z` (or `+00:00`) -> `2026-01-02 03:04:05[.123456]`.
/// Only exact UTC timestamps are rewritten; anything else is sent as is.
pub(crate) fn iso_utc_to_mysql(s: &str) -> Option<String> {
    let b = s.as_bytes();
    if b.len() < 20 || b[10] != b'T' {
        return None;
    }
    let digit = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let shape = [0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18]
        .iter()
        .all(|&i| digit(i))
        && b[4] == b'-'
        && b[7] == b'-'
        && b[13] == b':'
        && b[16] == b':';
    if !shape {
        return None;
    }
    let mut rest = &s[19..];
    let mut frac = "";
    if let Some(r) = rest.strip_prefix('.') {
        let n = r.bytes().take_while(u8::is_ascii_digit).count();
        if n == 0 || n > 9 {
            return None;
        }
        frac = &r[..n.min(6)];
        rest = &r[n..];
    }
    if rest != "Z" && rest != "+00:00" {
        return None;
    }
    let mut out = format!("{} {}", &s[..10], &s[11..19]);
    if !frac.is_empty() {
        out.push('.');
        out.push_str(frac);
    }
    Some(out)
}

const BINARY_CHARSET: u16 = 63;

fn decode(col: &Column, v: Value) -> Result<Json, String> {
    use ColumnType::*;
    let ty = col.column_type();
    Ok(match v {
        Value::NULL => Json::Null,
        Value::Int(i) => {
            if is_bool(col) {
                Json::Bool(i != 0)
            } else {
                Json::from(i)
            }
        }
        Value::UInt(u) => Json::from(u),
        Value::Float(f) => num(f64::from(f)),
        Value::Double(f) => num(f),
        Value::Date(y, mo, d, h, mi, s, us) => {
            if ty == MYSQL_TYPE_DATE || ty == MYSQL_TYPE_NEWDATE {
                Json::String(format!("{y:04}-{mo:02}-{d:02}"))
            } else {
                Json::String(datetime(y, mo, d, h, mi, s, us))
            }
        }
        Value::Time(neg, days, h, m, s, us) => {
            let hours = u64::from(days) * 24 + u64::from(h);
            let mut t = format!("{}{hours:02}:{m:02}:{s:02}", if neg { "-" } else { "" });
            if us != 0 {
                t.push_str(format!(".{us:06}").trim_end_matches('0'));
            }
            Json::String(t)
        }
        Value::Bytes(raw) => decode_bytes(col, raw)?,
    })
}

/// Text-protocol values (and strings / blobs / decimals in the binary one)
/// arrive as bytes: type them from the column metadata.
fn decode_bytes(col: &Column, raw: Vec<u8>) -> Result<Json, String> {
    use ColumnType::*;
    let ty = col.column_type();
    let text = || String::from_utf8(raw.clone()).map_err(|_| "invalid UTF-8".to_string());
    Ok(match ty {
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => decimal_to_json(&text()?),
        MYSQL_TYPE_TINY | MYSQL_TYPE_SHORT | MYSQL_TYPE_LONG | MYSQL_TYPE_INT24
        | MYSQL_TYPE_LONGLONG | MYSQL_TYPE_YEAR => {
            let t = text()?;
            if is_bool(col) {
                Json::Bool(t != "0")
            } else if let Ok(i) = t.parse::<i64>() {
                Json::from(i)
            } else if let Ok(u) = t.parse::<u64>() {
                Json::from(u)
            } else {
                Json::String(t)
            }
        }
        MYSQL_TYPE_FLOAT | MYSQL_TYPE_DOUBLE => {
            let t = text()?;
            t.parse::<f64>().map(num).unwrap_or(Json::String(t))
        }
        MYSQL_TYPE_DATETIME
        | MYSQL_TYPE_DATETIME2
        | MYSQL_TYPE_TIMESTAMP
        | MYSQL_TYPE_TIMESTAMP2 => {
            let t = text()?;
            Json::String(mysql_datetime_text_to_iso(&t))
        }
        MYSQL_TYPE_JSON => {
            serde_json::from_slice(&raw).map_err(|e| format!("invalid JSON from server: {e}"))?
        }
        MYSQL_TYPE_BIT => {
            let mut n: u64 = 0;
            for b in raw.iter().take(8) {
                n = (n << 8) | u64::from(*b);
            }
            if col.column_length() == 1 {
                Json::Bool(n != 0)
            } else {
                Json::from(n)
            }
        }
        _ if col.character_set() == BINARY_CHARSET => Json::String(hex_bytes(&raw)),
        _ => Json::String(String::from_utf8_lossy(&raw).into_owned()),
    })
}

/// `TINYINT(1)` / `BOOLEAN`.
fn is_bool(col: &Column) -> bool {
    col.column_type() == ColumnType::MYSQL_TYPE_TINY
        && col.column_length() == 1
        && !col.flags().contains(ColumnFlags::UNSIGNED_FLAG)
}

fn num(f: f64) -> Json {
    serde_json::Number::from_f64(f)
        .map(Json::Number)
        .unwrap_or(Json::Null)
}

/// `2026-01-02 03:04:50.120000` -> `2026-01-02T03:04:50.12Z`. Only the
/// fractional part loses trailing zeros, never the seconds.
fn mysql_datetime_text_to_iso(t: &str) -> String {
    let Some((d, tm)) = t.split_once(' ') else {
        return t.to_string();
    };
    let tm = match tm.split_once('.') {
        Some((hms, frac)) => {
            let frac = frac.trim_end_matches('0');
            if frac.is_empty() {
                hms.to_string()
            } else {
                format!("{hms}.{frac}")
            }
        }
        None => tm.to_string(),
    };
    format!("{d}T{tm}Z")
}

fn datetime(y: u16, mo: u8, d: u8, h: u8, mi: u8, s: u8, us: u32) -> String {
    let mut out = format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}");
    if us != 0 {
        let f = format!("{us:06}");
        out.push('.');
        out.push_str(f.trim_end_matches('0'));
    }
    out.push('Z');
    out
}

fn map_err(e: mysql::Error) -> OrmError {
    match e {
        mysql::Error::MySqlError(m) => {
            let msg = format!("{} ({}): {}", m.code, m.state, m.message);
            let bad_value = matches!(
                m.code,
                // truncated / incorrect value, out of range, bad datetime,
                // invalid JSON, data too long
                1265 | 1264 | 1292 | 1366 | 1367 | 1406 | 3140 | 4025 | 4038
            );
            if m.state.starts_with("23") {
                OrmError::Constraint(msg)
            } else if m.state.starts_with("22") || bad_value {
                OrmError::Invalid(msg)
            } else {
                OrmError::Db(msg)
            }
        }
        other => OrmError::Db(format!("MySQL: {other}")),
    }
}

// ----------------------------------------------------------------------
// Executor / Connection
// ----------------------------------------------------------------------

/// A failed I/O means the session state is unknown: never pool it again.
fn track<T>(p: &mut Pooled<'_>, r: OrmResult<T>) -> OrmResult<T> {
    if let Err(OrmError::Db(m)) = &r
        && m.starts_with("MySQL: ")
    {
        p.broken = true;
    }
    r
}

impl Executor for MysqlConnection {
    fn query(&self, sql: &str, params: &[SqlValue]) -> OrmResult<Vec<Row>> {
        let mut c = self.checkout()?;
        let r = c.get().query(sql, params);
        track(&mut c, r)
    }
    fn execute(&self, sql: &str, params: &[SqlValue]) -> OrmResult<ExecResult> {
        let mut c = self.checkout()?;
        let r = c.get().execute(sql, params);
        track(&mut c, r)
    }
    fn execute_batch(&self, sql: &str) -> OrmResult<()> {
        let mut c = self.checkout()?;
        let r = c.get().batch(sql);
        track(&mut c, r)
    }
    fn dialect(&self) -> Dialect {
        Dialect::Mysql
    }
}

/// The executor inside a transaction: one pinned connection.
struct MyTx<'a>(RefCell<&'a mut MyConn>);

impl Executor for MyTx<'_> {
    fn query(&self, sql: &str, params: &[SqlValue]) -> OrmResult<Vec<Row>> {
        self.0.borrow_mut().query(sql, params)
    }
    fn execute(&self, sql: &str, params: &[SqlValue]) -> OrmResult<ExecResult> {
        self.0.borrow_mut().execute(sql, params)
    }
    fn execute_batch(&self, sql: &str) -> OrmResult<()> {
        self.0.borrow_mut().batch(sql)
    }
    fn dialect(&self) -> Dialect {
        Dialect::Mysql
    }
}

impl Connection for MysqlConnection {
    fn as_executor(&self) -> &dyn Executor {
        self
    }

    fn pool_stats(&self) -> Option<PoolStats> {
        let st = self.lock();
        Some(PoolStats {
            max: self.max,
            open: st.total,
            idle: st.idle.len(),
            in_use: st.total - st.idle.len(),
            waits: self.waits.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
        })
    }

    fn set_statement_timeout(&self, limit: Option<Duration>) -> OrmResult<()> {
        let ms = limit.map(|d| (d.as_millis() as u64).max(1)).unwrap_or(0);
        self.statement_timeout_ms.store(ms, Ordering::Relaxed);
        Ok(())
    }

    fn transaction(&self, f: &mut dyn FnMut(&dyn Executor) -> OrmResult<()>) -> OrmResult<()> {
        let mut pooled = self.checkout()?;
        if let Err(e) = pooled.get().conn.query_drop("START TRANSACTION") {
            pooled.broken = true;
            return Err(map_err(e));
        }
        let result = {
            let tx = MyTx(RefCell::new(pooled.get()));
            catch_unwind(AssertUnwindSafe(|| f(&tx)))
        };
        let conn = &mut pooled.get().conn;
        match result {
            Ok(Ok(())) => match conn.query_drop("COMMIT") {
                Ok(()) => Ok(()),
                Err(e) => {
                    if conn.query_drop("ROLLBACK").is_err() {
                        pooled.broken = true;
                    }
                    Err(map_err(e))
                }
            },
            Ok(Err(e)) => {
                if conn.query_drop("ROLLBACK").is_err() {
                    pooled.broken = true;
                }
                Err(e)
            }
            Err(panic) => {
                if conn.query_drop("ROLLBACK").is_err() {
                    pooled.broken = true;
                }
                drop(pooled);
                resume_unwind(panic)
            }
        }
    }
}

// ----------------------------------------------------------------------
// tests (no server needed)
// ----------------------------------------------------------------------

#[cfg(test)]
mod tests {
    #[test]
    fn datetime_text_keeps_whole_seconds() {
        assert_eq!(
            mysql_datetime_text_to_iso("2026-11-18 07:42:50"),
            "2026-11-18T07:42:50Z"
        );
        assert_eq!(
            mysql_datetime_text_to_iso("2026-11-18 07:40:00.000000"),
            "2026-11-18T07:40:00Z"
        );
        assert_eq!(
            mysql_datetime_text_to_iso("2026-11-18 07:40:10.120000"),
            "2026-11-18T07:40:10.12Z"
        );
        assert_eq!(mysql_datetime_text_to_iso("2026-11-18"), "2026-11-18");
    }

    use super::*;

    #[test]
    fn iso_timestamps_become_datetime_literals() {
        assert_eq!(
            iso_utc_to_mysql("2026-01-02T03:04:05Z").as_deref(),
            Some("2026-01-02 03:04:05")
        );
        assert_eq!(
            iso_utc_to_mysql("2026-01-02T03:04:05.1234567Z").as_deref(),
            Some("2026-01-02 03:04:05.123456")
        );
        assert_eq!(
            iso_utc_to_mysql("2026-01-02T03:04:05+00:00").as_deref(),
            Some("2026-01-02 03:04:05")
        );
        for keep in [
            "2026-01-02",
            "2026-01-02T03:04:05+02:00",
            "2026-01-02T03:04:05",
            "hello world, this is long",
            "2026-01-02T03:04:05.Z",
            "2026-01-02X03:04:05Z",
        ] {
            assert_eq!(iso_utc_to_mysql(keep), None, "{keep}");
        }
    }

    #[test]
    fn hash_comments_are_refused() {
        assert!(check_sql("SELECT 1 # rest").is_err());
        assert!(check_sql("SELECT '#' AS a, \"#x\" FROM t").is_ok());
        assert!(check_sql("SELECT 1 -- # fine\n").is_ok());
        assert!(check_sql("SELECT /* # */ 1").is_ok());
    }

    #[test]
    fn ssl_mode_is_parsed_and_stripped() {
        let (u, m) = split_ssl_mode("mysql://a:b@h/db?ssl-mode=VERIFY_IDENTITY&x=1").unwrap();
        assert_eq!(u, "mysql://a:b@h/db?x=1");
        assert_eq!(m, Some(SslMode::VerifyIdentity));
        let (u, m) = split_ssl_mode("mysql://a:b@h/db").unwrap();
        assert_eq!(u, "mysql://a:b@h/db");
        assert_eq!(m, None);
        assert!(split_ssl_mode("mysql://h/db?ssl-mode=PREFERRED").is_err());
        assert!(split_ssl_mode("mysql://h/db?accept_invalid_certs=true").is_err());
    }

    #[test]
    fn versions() {
        assert!(check_version("8.0.36", false).is_ok());
        assert!(check_version("8.4.3-0ubuntu", false).is_ok());
        assert!(check_version("5.7.44", false).is_err());
        assert!(check_version("10.5.2-MariaDB", true).is_ok());
        assert!(check_version("11.8.6-MariaDB-5ubuntu", true).is_ok());
        assert!(check_version("10.4.1-MariaDB", true).is_err());
    }
}
