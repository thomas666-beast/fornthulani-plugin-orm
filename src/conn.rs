use crate::error::{OrmError, OrmResult};
use crate::query::Query;
use crate::value::{Row, SqlValue};
use std::cell::RefCell;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Default)]
pub struct ExecResult {
    pub rows_affected: u64,
    /// SQLite (`last_insert_rowid`) and MySQL (`LAST_INSERT_ID()`).
    /// PostgreSQL has no equivalent; the builder uses `INSERT ... RETURNING`
    /// there instead.
    pub last_insert_id: i64,
}

/// The SQL flavour a connection speaks. The builder always emits `?`
/// placeholders and double-quoted identifiers; the dialect only changes
/// the few things that really differ (DDL types, `ILIKE`, `FOR UPDATE`,
/// JSON paths, boolean literals, catalog queries).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dialect {
    #[default]
    Sqlite,
    Postgres,
    /// MySQL 8+ and MariaDB 10.5+ (the session runs in `ANSI_QUOTES` mode,
    /// so the builder's double-quoted identifiers work unchanged).
    Mysql,
}

impl Dialect {
    pub(crate) fn bool_literal(self, b: bool) -> &'static str {
        match (self, b) {
            (Dialect::Postgres, true) => "TRUE",
            (Dialect::Postgres, false) => "FALSE",
            (Dialect::Sqlite | Dialect::Mysql, true) => "1",
            (Dialect::Sqlite | Dialect::Mysql, false) => "0",
        }
    }

    /// Human name, for messages.
    pub fn name(self) -> &'static str {
        match self {
            Dialect::Sqlite => "SQLite",
            Dialect::Postgres => "PostgreSQL",
            Dialect::Mysql => "MySQL",
        }
    }
}

/// Something that can run SQL: a connection, or a transaction in progress.
/// Every `*_on(&dyn Executor)` method takes one of these.
pub trait Executor {
    fn query(&self, sql: &str, params: &[SqlValue]) -> OrmResult<Vec<Row>>;
    fn execute(&self, sql: &str, params: &[SqlValue]) -> OrmResult<ExecResult>;
    fn execute_batch(&self, sql: &str) -> OrmResult<()>;
    /// Defaults to SQLite so third-party drivers written for 0.1 keep working.
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }
}

/// A database connection (or pool). Implement this to add a database; the
/// SQL the builder emits uses `?` placeholders and double-quoted
/// identifiers (translate in your driver if your database needs something
/// else, as the PostgreSQL driver does with `$1, $2, ...`).
pub trait Connection: Executor + Send + Sync {
    fn as_executor(&self) -> &dyn Executor;

    /// Run `f` atomically: commit on `Ok`, roll back on `Err` or panic.
    /// Use the executor you are handed *inside* `f`; calling the global
    /// `Db` / model methods there would use a different connection.
    fn transaction(&self, f: &mut dyn FnMut(&dyn Executor) -> OrmResult<()>) -> OrmResult<()>;

    /// Pool numbers, for drivers that pool (see [`Db::stats`]).
    fn pool_stats(&self) -> Option<PoolStats> {
        None
    }

    /// See [`Db::set_statement_timeout`].
    fn set_statement_timeout(&self, _limit: Option<Duration>) -> OrmResult<()> {
        Err(OrmError::Invalid(
            "this driver has no statement timeout".into(),
        ))
    }
}

static CONN: RwLock<Option<Arc<dyn Connection>>> = RwLock::new(None);
static NAMED: LazyLock<RwLock<HashMap<String, Arc<dyn Connection>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

// ----------------------------------------------------------------------
// query listeners (Laravel's DB::listen) and statistics
// ----------------------------------------------------------------------

/// What a query listener sees. `params` are the bound values — treat them
/// as sensitive (they can contain passwords or tokens) if you log them.
pub struct QueryEvent<'a> {
    pub sql: &'a str,
    pub params: &'a [SqlValue],
    pub elapsed: Duration,
    pub dialect: Dialect,
    pub ok: bool,
}

/// A registered listener (closures and plain `fn`s both work).
pub type QueryListener = Arc<dyn Fn(&QueryEvent<'_>) + Send + Sync>;

/// Handle returned by [`Db::listen`], for [`Db::forget_listener`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ListenerId(u64);

static LISTENERS: RwLock<Vec<(u64, QueryListener)>> = RwLock::new(Vec::new());
static HAS_LISTENERS: AtomicBool = AtomicBool::new(false);
static NEXT_LISTENER: AtomicU64 = AtomicU64::new(1);

static QUERIES: AtomicU64 = AtomicU64::new(0);
static FAILED: AtomicU64 = AtomicU64::new(0);
static QUERY_NANOS: AtomicU64 = AtomicU64::new(0);
static TRANSACTIONS: AtomicU64 = AtomicU64::new(0);
static ROLLBACKS: AtomicU64 = AtomicU64::new(0);
static SAVEPOINTS: AtomicU64 = AtomicU64::new(0);

/// Pool numbers reported by a driver (PostgreSQL).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStats {
    pub max: usize,
    pub open: usize,
    pub idle: usize,
    pub in_use: usize,
    /// Checkouts that had to wait for a free connection.
    pub waits: u64,
    /// Checkouts that gave up after the checkout timeout.
    pub timeouts: u64,
}

/// Process-wide counters ([`Db::stats`]).
#[derive(Debug, Clone, Default)]
pub struct DbStats {
    pub queries: u64,
    pub failed: u64,
    pub total_time: Duration,
    pub transactions: u64,
    pub rollbacks: u64,
    pub savepoints: u64,
    /// Pool of the default connection, if the driver has one.
    pub pool: Option<PoolStats>,
}

/// Drivers call this around every statement: counts it and notifies the
/// listeners.
pub fn observe<T>(
    dialect: Dialect,
    sql: &str,
    params: &[SqlValue],
    f: impl FnOnce() -> OrmResult<T>,
) -> OrmResult<T> {
    let start = Instant::now();
    let r = f();
    let elapsed = start.elapsed();
    QUERIES.fetch_add(1, Ordering::Relaxed);
    QUERY_NANOS.fetch_add(
        elapsed.as_nanos().min(u64::MAX as u128) as u64,
        Ordering::Relaxed,
    );
    if r.is_err() {
        FAILED.fetch_add(1, Ordering::Relaxed);
    }
    if HAS_LISTENERS.load(Ordering::Acquire) {
        // clone out so a listener may itself (un)register listeners
        let ls: Vec<QueryListener> = LISTENERS
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(_, l)| l.clone())
            .collect();
        let ev = QueryEvent {
            sql,
            params,
            elapsed,
            dialect,
            ok: r.is_ok(),
        };
        for l in ls {
            l(&ev);
        }
    }
    r
}

// ----------------------------------------------------------------------
// transaction context
// ----------------------------------------------------------------------
//
// While `Db::transaction` runs, this thread remembers the transaction's
// executor. Model methods and `Db::table(..)` calls on the same connection
// then run *inside* the transaction automatically (no `_on(tx)` needed, and
// no deadlock on SQLite's single connection). A nested `Db::transaction`
// becomes a SAVEPOINT.

struct Frame {
    conn: usize,
    ex: *const (dyn Executor + 'static),
    depth: usize,
}

type AfterCommit = Box<dyn FnOnce()>;

thread_local! {
    static TX: RefCell<Vec<Frame>> = const { RefCell::new(Vec::new()) };
    static AFTER: RefCell<Vec<(usize, usize, AfterCommit)>> = const { RefCell::new(Vec::new()) };
}

fn conn_addr(c: &dyn Connection) -> usize {
    c as *const dyn Connection as *const () as usize
}

fn current_frame(conn: usize) -> Option<(*const (dyn Executor + 'static), usize)> {
    TX.with(|t| {
        t.borrow()
            .iter()
            .rev()
            .find(|f| f.conn == conn)
            .map(|f| (f.ex, f.depth))
    })
}

/// Pops the frame even if the closure panics.
struct FrameGuard;
impl Drop for FrameGuard {
    fn drop(&mut self) {
        TX.with(|t| {
            t.borrow_mut().pop();
        });
    }
}

fn push_frame(conn: usize, ex: &dyn Executor, depth: usize) -> FrameGuard {
    let ptr: *const (dyn Executor + '_) = ex;
    // SAFETY: only the lifetime is erased. The frame is popped by the guard
    // before `ex` goes out of scope, and frames are only dereferenced on this
    // thread while the guard is alive (see `with_conn`).
    let ptr: *const (dyn Executor + 'static) = unsafe { std::mem::transmute(ptr) };
    TX.with(|t| {
        t.borrow_mut().push(Frame {
            conn,
            ex: ptr,
            depth,
        })
    });
    FrameGuard
}

fn take_after(conn: usize, min_depth: usize) -> Vec<AfterCommit> {
    AFTER.with(|a| {
        let mut a = a.borrow_mut();
        let mut out = Vec::new();
        let mut keep = Vec::new();
        for (c, d, f) in a.drain(..) {
            if c == conn && d >= min_depth {
                out.push(f);
            } else {
                keep.push((c, d, f));
            }
        }
        *a = keep;
        out
    })
}

fn lower_after(conn: usize, from_depth: usize) {
    AFTER.with(|a| {
        for (c, d, _) in a.borrow_mut().iter_mut() {
            if *c == conn && *d >= from_depth {
                *d = from_depth - 1;
            }
        }
    });
}

/// `true` while this thread is inside a transaction on any connection.
pub fn in_transaction() -> bool {
    TX.with(|t| !t.borrow().is_empty())
}

/// The global database handle (Laravel's `DB` facade).
pub struct Db;

impl Db {
    /// Install the default connection every model and `Db::table` call uses.
    pub fn set<C: Connection + 'static>(conn: C) {
        Self::set_arc(Arc::new(conn));
    }

    pub fn set_arc(conn: Arc<dyn Connection>) {
        let mut g = CONN.write().unwrap_or_else(|e| e.into_inner());
        *g = Some(conn);
    }

    pub fn get() -> OrmResult<Arc<dyn Connection>> {
        CONN.read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or(OrmError::NoConnection)
    }

    /// Register an extra, named connection (Laravel's `connections` config).
    /// Models pick it with `const CONNECTION: Option<&str> = Some("name")`,
    /// queries with `.on("name")`.
    pub fn add_connection<C: Connection + 'static>(name: &str, conn: C) {
        Self::add_connection_arc(name, Arc::new(conn));
    }

    pub fn add_connection_arc(name: &str, conn: Arc<dyn Connection>) {
        NAMED
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.to_string(), conn);
    }

    pub fn has_connection(name: &str) -> bool {
        NAMED
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(name)
    }

    /// A named connection (`None` = the default one).
    pub fn connection(name: Option<&str>) -> OrmResult<Arc<dyn Connection>> {
        match name {
            None => Self::get(),
            Some(n) => NAMED
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(n)
                .cloned()
                .ok_or_else(|| OrmError::Invalid(format!("unknown connection `{n}`"))),
        }
    }

    /// Start an untyped query on a table: `Db::table("users").where_eq(..).get()`.
    pub fn table(name: &str) -> Query {
        Query::new(name)
    }

    /// Run raw SQL. Takes `&'static str` on purpose: the statement must be
    /// a literal in your source, so request data cannot end up in it.
    /// Pass values through `params`.
    /// Exactly one statement (a trailing `;` is fine): SQLite would
    /// otherwise silently ignore everything after the first one.
    pub fn select(sql: &'static str, params: &[SqlValue]) -> OrmResult<Vec<Row>> {
        let sql = single_statement(sql)?;
        with_db(|ex| ex.query(sql, params))
    }

    /// Raw `INSERT`/`UPDATE`/`DELETE`/DDL (literal SQL only, see [`Db::select`]).
    pub fn statement(sql: &'static str, params: &[SqlValue]) -> OrmResult<ExecResult> {
        let sql = single_statement(sql)?;
        with_db(|ex| ex.execute(sql, params))
    }

    /// Run `f` in a transaction on the default connection.
    ///
    /// ```ignore
    /// Db::transaction(|tx| {
    ///     let order = Order::create_on(tx, &new_order)?;
    ///     Item::create_on(tx, &item_for(&order))?;
    ///     Ok(order)
    /// })?;
    /// ```
    pub fn transaction<T>(f: impl FnOnce(&dyn Executor) -> OrmResult<T>) -> OrmResult<T> {
        Self::transaction_on(None, f)
    }

    /// `transaction` on a named connection.
    pub fn transaction_on<T>(
        connection: Option<&str>,
        f: impl FnOnce(&dyn Executor) -> OrmResult<T>,
    ) -> OrmResult<T> {
        let conn = Db::connection(connection)?;
        transaction_in(&*conn, f)
    }

    /// Call `listener` after every statement (all connections). Use it for
    /// query logs, metrics or tests that count queries:
    /// `Db::listen(|q| eprintln!("{} ({:?})", q.sql, q.elapsed))`.
    pub fn listen(listener: impl Fn(&QueryEvent<'_>) + Send + Sync + 'static) -> ListenerId {
        let id = NEXT_LISTENER.fetch_add(1, Ordering::Relaxed);
        let mut g = LISTENERS.write().unwrap_or_else(|e| e.into_inner());
        g.push((id, Arc::new(listener)));
        HAS_LISTENERS.store(true, Ordering::Release);
        ListenerId(id)
    }

    /// Remove one listener.
    pub fn forget_listener(id: ListenerId) {
        let mut g = LISTENERS.write().unwrap_or_else(|e| e.into_inner());
        g.retain(|(i, _)| *i != id.0);
        HAS_LISTENERS.store(!g.is_empty(), Ordering::Release);
    }

    /// Remove every listener.
    pub fn stop_listening() {
        let mut g = LISTENERS.write().unwrap_or_else(|e| e.into_inner());
        g.clear();
        HAS_LISTENERS.store(false, Ordering::Release);
    }

    /// Call `f` for statements that take at least `threshold`.
    pub fn on_slow_query(
        threshold: Duration,
        f: impl Fn(&QueryEvent<'_>) + Send + Sync + 'static,
    ) -> ListenerId {
        Self::listen(move |e| {
            if e.elapsed >= threshold {
                f(e)
            }
        })
    }

    /// Log statements slower than `threshold` to stderr (SQL only, never
    /// the bound values).
    pub fn log_slow_queries(threshold: Duration) -> ListenerId {
        Self::on_slow_query(threshold, |e| {
            eprintln!(
                "[orm] slow query ({} ms, {:?}): {}",
                e.elapsed.as_millis(),
                e.dialect,
                e.sql
            )
        })
    }

    /// Counters since start (or [`Db::reset_stats`]) plus the default
    /// connection's pool numbers.
    pub fn stats() -> DbStats {
        DbStats {
            queries: QUERIES.load(Ordering::Relaxed),
            failed: FAILED.load(Ordering::Relaxed),
            total_time: Duration::from_nanos(QUERY_NANOS.load(Ordering::Relaxed)),
            transactions: TRANSACTIONS.load(Ordering::Relaxed),
            rollbacks: ROLLBACKS.load(Ordering::Relaxed),
            savepoints: SAVEPOINTS.load(Ordering::Relaxed),
            pool: Self::get().ok().and_then(|c| c.pool_stats()),
        }
    }

    pub fn reset_stats() {
        for c in [
            &QUERIES,
            &FAILED,
            &QUERY_NANOS,
            &TRANSACTIONS,
            &ROLLBACKS,
            &SAVEPOINTS,
        ] {
            c.store(0, Ordering::Relaxed);
        }
    }

    /// Abort statements on the default connection that run longer than
    /// `limit` (`None` = no limit). PostgreSQL: `statement_timeout`;
    /// SQLite: interrupted through a progress handler. The error maps to 500.
    pub fn set_statement_timeout(limit: Option<Duration>) -> OrmResult<()> {
        Self::get()?.set_statement_timeout(limit)
    }

    /// Key for `Cast::Encrypted` (32 random bytes; keep it out of the code,
    /// e.g. 64 hex chars in `ORM_ENCRYPTION_KEY`, which is read if this is
    /// never called). Changing it makes existing values unreadable.
    #[cfg(feature = "encryption")]
    pub fn set_encryption_key(key: [u8; 32]) {
        crate::cast::set_encryption_key(key)
    }

    /// Run `f` after the current transaction commits (outermost commit, on
    /// this thread). Dropped if the transaction — or the savepoint it was
    /// registered in — rolls back. Outside a transaction it runs now.
    /// Use it for e-mails, cache busting, queue jobs.
    pub fn after_commit(f: impl FnOnce() + 'static) {
        let top = TX.with(|t| t.borrow().last().map(|f| (f.conn, f.depth)));
        match top {
            Some((conn, depth)) => AFTER.with(|a| a.borrow_mut().push((conn, depth, Box::new(f)))),
            None => f(),
        }
    }
}

/// Run `f` in a transaction on `conn`, returning its value. Inside another
/// transaction on the same connection (same thread) this becomes a
/// SAVEPOINT: an error rolls back only the inner part.
pub fn transaction_in<T>(
    conn: &dyn Connection,
    f: impl FnOnce(&dyn Executor) -> OrmResult<T>,
) -> OrmResult<T> {
    let addr = conn_addr(conn);
    if let Some((ex, depth)) = current_frame(addr) {
        // SAFETY: see `push_frame`; we are inside the outer transaction.
        let ex: &dyn Executor = unsafe { &*ex };
        return savepoint(addr, ex, depth + 1, f);
    }
    let mut f = Some(f);
    let mut out: Option<T> = None;
    TRANSACTIONS.fetch_add(1, Ordering::Relaxed);
    let r = conn.transaction(&mut |ex| {
        let f = f
            .take()
            .ok_or_else(|| OrmError::Invalid("transaction closure re-entered".into()))?;
        let _g = push_frame(addr, ex, 0);
        out = Some(f(ex)?);
        Ok(())
    });
    match r {
        Ok(()) => {
            for cb in take_after(addr, 0) {
                cb();
            }
            out.ok_or_else(|| OrmError::Db("transaction produced no value".into()))
        }
        Err(e) => {
            ROLLBACKS.fetch_add(1, Ordering::Relaxed);
            drop(take_after(addr, 0));
            Err(e)
        }
    }
}

fn savepoint<T>(
    addr: usize,
    ex: &dyn Executor,
    depth: usize,
    f: impl FnOnce(&dyn Executor) -> OrmResult<T>,
) -> OrmResult<T> {
    let name = format!("orm_sp_{depth}");
    SAVEPOINTS.fetch_add(1, Ordering::Relaxed);
    ex.execute_batch(&format!("SAVEPOINT {name}"))?;
    let r = {
        let _g = push_frame(addr, ex, depth);
        catch_unwind(AssertUnwindSafe(|| f(ex)))
    };
    let undo = |ex: &dyn Executor| {
        ROLLBACKS.fetch_add(1, Ordering::Relaxed);
        drop(take_after(addr, depth));
        let _ = ex.execute_batch(&format!(
            "ROLLBACK TO SAVEPOINT {name}; RELEASE SAVEPOINT {name}"
        ));
    };
    match r {
        Ok(Ok(v)) => {
            ex.execute_batch(&format!("RELEASE SAVEPOINT {name}"))?;
            lower_after(addr, depth);
            Ok(v)
        }
        Ok(Err(e)) => {
            undo(ex);
            Err(e)
        }
        Err(p) => {
            undo(ex);
            resume_unwind(p)
        }
    }
}

/// Run `f` against the default connection.
/// `sql` without a trailing `;`, or an error if it holds more than one
/// statement (`;` outside quotes, identifiers and comments).
fn single_statement(sql: &str) -> OrmResult<&str> {
    let t = sql.trim_end();
    let t = t.strip_suffix(';').unwrap_or(t);
    let b = t.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"') => {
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
            b';' => {
                return Err(OrmError::Invalid(
                    "Db::select / Db::statement run exactly one statement; split it up \
                     (or use execute_batch on an Executor for trusted scripts)"
                        .into(),
                ));
            }
            _ => {}
        }
        i += 1;
    }
    Ok(t)
}

pub(crate) fn with_db<T>(f: impl FnOnce(&dyn Executor) -> OrmResult<T>) -> OrmResult<T> {
    with_conn(None, f)
}

/// Run `f` against a named (or the default) connection.
pub(crate) fn with_conn<T>(
    name: Option<&str>,
    f: impl FnOnce(&dyn Executor) -> OrmResult<T>,
) -> OrmResult<T> {
    let conn = Db::connection(name)?;
    if let Some((ex, _)) = current_frame(conn_addr(&*conn)) {
        // SAFETY: the frame belongs to a transaction running further up
        // this thread's stack, so its executor is alive.
        return f(unsafe { &*ex });
    }
    f(conn.as_executor())
}

#[cfg(test)]
mod single_statement_tests {
    use super::single_statement;

    #[test]
    fn one_statement_only() {
        assert_eq!(single_statement("SELECT 1;  ").unwrap(), "SELECT 1");
        assert!(single_statement("SELECT 1; SELECT 2").is_err());
        assert!(single_statement("SELECT ';' AS x").is_ok());
        assert!(single_statement("SELECT 1 -- a; b\n").is_ok());
        assert!(single_statement("SELECT /* ; */ 1").is_ok());
        assert!(single_statement("SELECT \"a;b\" FROM t").is_ok());
    }
}
