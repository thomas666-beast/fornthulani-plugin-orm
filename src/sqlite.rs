//! SQLite driver (feature `sqlite`, on by default).

use crate::conn::{Connection, Dialect, ExecResult, Executor, observe};
use crate::error::{OrmError, OrmResult};
use crate::value::{Row, SqlValue};
use rusqlite::types::{Value as SqlRaw, ValueRef};
use serde_json::Value as Json;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// One SQLite connection behind a mutex. SQLite serialises writers anyway;
/// for a typical JSON API this is plenty. Foreign keys are enforced and a
/// 5 s busy timeout is set; file databases use WAL.
pub struct SqliteConnection {
    inner: Mutex<rusqlite::Connection>,
    /// Statement timeout in ms (0 = none).
    timeout_ms: AtomicU64,
}

/// Arm SQLite's progress handler so a statement running past the timeout
/// is interrupted (`SQLITE_INTERRUPT`).
fn arm(conn: &rusqlite::Connection, ms: u64) {
    if ms == 0 {
        conn.progress_handler(0, None::<fn() -> bool>);
    } else {
        let deadline = Instant::now() + Duration::from_millis(ms);
        conn.progress_handler(10_000, Some(move || Instant::now() > deadline));
    }
}

impl SqliteConnection {
    /// `ATTACH DATABASE path AS schema`: query it as `schema.table`
    /// (`Query::new("archive.posts")`). The path is bound as a parameter
    /// and `schema` must be an identifier. An attached file must use the
    /// same text encoding as the main database (SQLite refuses otherwise);
    /// [`SqliteConnection::encoding`] tells you which one that is.
    pub fn attach(&self, path: &str, schema: &str) -> OrmResult<()> {
        let q = crate::query::quote_ident(schema)?;
        if schema.contains('.') {
            return Err(OrmError::Invalid("schema name may not contain `.`".into()));
        }
        let sql = format!("ATTACH DATABASE ? AS {q}");
        let g = self.lock();
        observe(
            Dialect::Sqlite,
            &sql,
            &[SqlValue::Text(path.into())],
            || g.execute(&sql, [path]).map(|_| ()).map_err(map_err),
        )
    }

    pub fn detach(&self, schema: &str) -> OrmResult<()> {
        let q = crate::query::quote_ident(schema)?;
        self.lock()
            .execute_batch(&format!("DETACH DATABASE {q}"))
            .map_err(map_err)
    }

    /// `PRAGMA encoding` of the main database (`UTF-8`, `UTF-16le`, ...).
    pub fn encoding(&self) -> OrmResult<String> {
        self.lock()
            .query_row("PRAGMA encoding", [], |r| r.get::<_, String>(0))
            .map_err(map_err)
    }

    fn ms(&self) -> u64 {
        self.timeout_ms.load(Ordering::Relaxed)
    }

    pub fn open(path: &str) -> OrmResult<Self> {
        let conn = rusqlite::Connection::open(path).map_err(map_err)?;
        conn.execute_batch(
            "PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL;",
        )
        .map_err(map_err)?;
        Ok(Self {
            inner: Mutex::new(conn),
            timeout_ms: AtomicU64::new(0),
        })
    }

    pub fn open_in_memory() -> OrmResult<Self> {
        let conn = rusqlite::Connection::open_in_memory().map_err(map_err)?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")
            .map_err(map_err)?;
        Ok(Self {
            inner: Mutex::new(conn),
            timeout_ms: AtomicU64::new(0),
        })
    }

    fn lock(&self) -> MutexGuard<'_, rusqlite::Connection> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn map_err(e: rusqlite::Error) -> OrmError {
    match &e {
        rusqlite::Error::SqliteFailure(err, msg)
            if err.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            OrmError::Constraint(msg.clone().unwrap_or_else(|| e.to_string()))
        }
        _ => OrmError::Db(e.to_string()),
    }
}

fn to_raw(v: &SqlValue) -> SqlRaw {
    match v {
        SqlValue::Null => SqlRaw::Null,
        SqlValue::Bool(b) => SqlRaw::Integer(i64::from(*b)),
        SqlValue::Int(i) => SqlRaw::Integer(*i),
        SqlValue::Float(f) => SqlRaw::Real(*f),
        SqlValue::Text(s) => SqlRaw::Text(s.clone()),
        SqlValue::Bytes(b) => SqlRaw::Blob(b.clone()),
    }
}

fn run_query(
    conn: &rusqlite::Connection,
    ms: u64,
    sql: &str,
    params: &[SqlValue],
) -> OrmResult<Vec<Row>> {
    observe(Dialect::Sqlite, sql, params, || {
        if ms > 0 {
            arm(conn, ms);
        }
        run_query_inner(conn, sql, params)
    })
}

fn run_query_inner(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[SqlValue],
) -> OrmResult<Vec<Row>> {
    let mut stmt = conn.prepare_cached(sql).map_err(map_err)?;
    let names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
    let bound: Vec<SqlRaw> = params.iter().map(to_raw).collect();
    let mut rows = stmt
        .query(rusqlite::params_from_iter(bound.iter()))
        .map_err(map_err)?;

    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(map_err)? {
        let mut map = Row::new();
        for (i, name) in names.iter().enumerate() {
            let v = match row.get_ref(i).map_err(map_err)? {
                ValueRef::Null => Json::Null,
                ValueRef::Integer(n) => Json::from(n),
                ValueRef::Real(f) => serde_json::Number::from_f64(f)
                    .map(Json::Number)
                    .unwrap_or(Json::Null),
                ValueRef::Text(t) => Json::String(String::from_utf8_lossy(t).into_owned()),
                // BLOBs come back as `\x<hex>` text, like PostgreSQL BYTEA.
                ValueRef::Blob(b) => Json::String(crate::value::hex_bytes(b)),
            };
            map.insert(name.clone(), v);
        }
        out.push(map);
    }
    Ok(out)
}

fn run_execute(
    conn: &rusqlite::Connection,
    ms: u64,
    sql: &str,
    params: &[SqlValue],
) -> OrmResult<ExecResult> {
    observe(Dialect::Sqlite, sql, params, || {
        if ms > 0 {
            arm(conn, ms);
        }
        run_execute_inner(conn, sql, params)
    })
}

fn run_execute_inner(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[SqlValue],
) -> OrmResult<ExecResult> {
    let bound: Vec<SqlRaw> = params.iter().map(to_raw).collect();
    let mut stmt = conn.prepare_cached(sql).map_err(map_err)?;
    let n = stmt
        .execute(rusqlite::params_from_iter(bound.iter()))
        .map_err(map_err)?;
    Ok(ExecResult {
        rows_affected: n as u64,
        last_insert_id: conn.last_insert_rowid(),
    })
}

impl Executor for SqliteConnection {
    fn query(&self, sql: &str, params: &[SqlValue]) -> OrmResult<Vec<Row>> {
        run_query(&self.lock(), self.ms(), sql, params)
    }
    fn execute(&self, sql: &str, params: &[SqlValue]) -> OrmResult<ExecResult> {
        run_execute(&self.lock(), self.ms(), sql, params)
    }
    fn execute_batch(&self, sql: &str) -> OrmResult<()> {
        observe(Dialect::Sqlite, sql, &[], || {
            let g = self.lock();
            if self.ms() > 0 {
                arm(&g, self.ms());
            }
            g.execute_batch(sql).map_err(map_err)
        })
    }
}

/// The executor handed to a transaction closure: it borrows the already
/// locked connection, so it never tries to lock again.
struct Tx<'a>(&'a rusqlite::Connection, u64);

impl Executor for Tx<'_> {
    fn query(&self, sql: &str, params: &[SqlValue]) -> OrmResult<Vec<Row>> {
        run_query(self.0, self.1, sql, params)
    }
    fn execute(&self, sql: &str, params: &[SqlValue]) -> OrmResult<ExecResult> {
        run_execute(self.0, self.1, sql, params)
    }
    fn execute_batch(&self, sql: &str) -> OrmResult<()> {
        observe(Dialect::Sqlite, sql, &[], || {
            self.0.execute_batch(sql).map_err(map_err)
        })
    }
}

impl Connection for SqliteConnection {
    fn as_executor(&self) -> &dyn Executor {
        self
    }

    fn set_statement_timeout(&self, limit: Option<Duration>) -> OrmResult<()> {
        let ms = limit.map(|d| (d.as_millis() as u64).max(1)).unwrap_or(0);
        self.timeout_ms.store(ms, Ordering::Relaxed);
        if ms == 0 {
            arm(&self.lock(), 0);
        }
        Ok(())
    }

    fn transaction(&self, f: &mut dyn FnMut(&dyn Executor) -> OrmResult<()>) -> OrmResult<()> {
        let guard = self.lock();
        guard.execute_batch("BEGIN IMMEDIATE").map_err(map_err)?;
        let tx = Tx(&guard, self.ms());
        match catch_unwind(AssertUnwindSafe(|| f(&tx))) {
            Ok(Ok(())) => guard.execute_batch("COMMIT").map_err(map_err),
            Ok(Err(e)) => {
                let _ = guard.execute_batch("ROLLBACK");
                Err(e)
            }
            Err(panic) => {
                let _ = guard.execute_batch("ROLLBACK");
                resume_unwind(panic)
            }
        }
    }
}
