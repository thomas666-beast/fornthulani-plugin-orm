# fornthulani-plugin-orm

Eloquent-style models, relations with eager loading, query builder,
schema builder and migrations for
[fornthulani](https://github.com/thomas666-beast/fornthulani).
Drivers for **SQLite** (bundled, default) and **PostgreSQL** (feature
`postgres`, with a built-in connection pool). The same model code runs
on both.

```toml
[dependencies]
fornthulani-plugin-orm = { version = "0.4", features = ["postgres"] }
```

```rust
Db::set(PgConnection::connect(&std::env::var("DATABASE_URL")?)?);
// or: Db::set(SqliteConnection::open("app.db")?);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Post {
    id: Option<i64>,
    user_id: i64,
    title: String,
    published: bool,
    meta: serde_json::Value,
    created_at: Option<String>,
    updated_at: Option<String>,
    deleted_at: Option<String>,
    // relations and aggregates, filled when asked for
    #[serde(default, skip_serializing_if = "Option::is_none")]
    author: Option<Box<User>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    comments: Option<Vec<Comment>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    comments_count: Option<i64>,
}

impl Model for Post {
    const TABLE: &'static str = "posts";
    const SOFT_DELETES: bool = true;
    const FILLABLE: &'static [&'static str] = &["user_id", "title", "published", "meta"];
    const CASTS: &'static [(&'static str, Cast)] = &[("published", Cast::Bool), ("meta", Cast::Json)];
    fn id(&self) -> Option<i64> { self.id }

    fn relations() -> Vec<Relation> {
        vec![
            Relation::belongs_to::<User>("author", "user_id"),
            Relation::has_many::<Comment>("comments", "post_id"),
            Relation::belongs_to_many::<Tag>("tags", "post_tag", "post_id", "tag_id").with_pivot(&["role"]),
        ]
    }
}

let page = Post::with(&["author", "comments.author"])            // nested eager loading, no N+1
    .with_where("comments", |q| q.where_eq("approved", true))   // constrained eager load
    .with_count(&["comments"])                                  // comments_count
    .where_has("tags", |q| q.where_eq("name", "rust"))          // relationship existence
    .where_json("meta->lang", "=", "en")
    .sort_by(req.query_param("sort").as_deref(), &["title", "id"], ("id", "desc"))
    .paginate(1, 20)?;                                          // per_page capped at 100
Ok(page.json_response())                                       // HIDDEN stripped, recursively
```

## Security by construction

| Risk | What stops it |
|---|---|
| SQL injection via values | values are always bound `?` parameters |
| …via column/table names | identifiers validated (`[A-Za-z_][A-Za-z0-9_]*`, at most `a.b`, `t.*`) and quoted; JSON paths validated too |
| …via operators / sort direction | fixed whitelists |
| …via raw SQL | `where_raw`, `select_raw`, `having_raw`, `order_by_raw`, `Db::select/statement` take `&'static str`: only literals compile |
| client-chosen `?sort=` | `sort_by(requested, allowed, default)` whitelist, else 400 |
| mass assignment (`is_admin`) | `FILLABLE` allow-list, **empty by default** |
| leaking `password` | `HIDDEN` columns removed by `public_json()` / `Page::to_json()` |
| `DELETE FROM users` by accident | `update`/`delete` with no condition is refused (`all_rows()` to confirm) |
| `IN ()` matching everything | empty `IN` matches nothing |
| `?per_page=10000000` | `paginate` clamps to 1..=100 |
| leaking SQL/schema in errors | `OrmError` → `ThulaniError`: `NotFound`→404, constraint→409, bad query→400, DB failure→500 (logged, generic body) |
| forged pagination cursors | cursors are decoded and type-checked; garbage → 400 |
| `{"$ne": 1}` style payloads in validation | `unique`/`exists` reject objects and nulls, and fail closed on any DB error |
| leaking hidden fields of related models | `HIDDEN` is applied recursively to eager-loaded relations |
| upsert overwriting guarded columns | `upsert` / `insert_many` go through `FILLABLE` (Laravel's don't) |

## Models

Constants: `TABLE`, `PRIMARY_KEY` (`"id"`, integer), `TIMESTAMPS`
(`created_at`/`updated_at`), `SOFT_DELETES` (`deleted_at`), `FILLABLE`
(mass-assignment allow-list, empty by default), `HIDDEN`, `CASTS`, `BOOLS`
(shorthand for bool casts), `MORPH_NAME` (value stored in `*_type`
columns, defaults to `TABLE`), `CONNECTION` (a named connection), `PER_PAGE`.

| Task | Call |
|---|---|
| create | `create(&attrs)` (FILLABLE), `force_create`, `create_on(tx, ..)` |
| find | `find`, `find_or_fail` (→ 404), `find_many` (keeps the order of the ids), `first_where`, `all`, `sole` |
| write | `save` (insert or update the struct), `update(&attrs)` (FILLABLE), instance `increment` / `decrement`, `touch` |
| find-or-* | `first_or_create(&search, &extra)`, `first_or_new` (unsaved; `save()` it), `update_or_create` |
| bulk | `insert_many`, `insert_get_ids` → `Vec<i64>`, `upsert`, `upsert_returning` → `Vec<Self>`, `truncate` |
| delete | `delete` (soft when `SOFT_DELETES`), `destroy(&ids)`, `force_delete`, `restore`, `prune_deleted(older_than)` |
| soft deletes | `with_trashed()`, `only_trashed()`; soft-deleted rows are hidden from relations and `where_has` too |
| relations | `load`, `load_missing`, `relation_loaded`, `load_many`, statics `has` / `doesnt_have` / `where_has` / `where_doesnt_have` |
| pages | statics `paginate`, `simple_paginate`, `cursor_paginate` (same on any builder) |
| output | `public_json` / `to_json` (without `HIDDEN`, recursively), `json_response` |
| other | `fresh`, `replicate` (an unsaved copy: `let mut c = p.replicate()?; c.save()?`) |

### Casts

| Cast | Database | Rust field |
|---|---|---|
| `Bool`, `Int`, `Float`, `String` | anything coercible | `bool`, `i64`, `f64`, `String` |
| `Json` | JSON text (SQLite) / JSONB | `serde_json::Value` or any `Deserialize` type |
| `DateTime` | text / `TIMESTAMPTZ`, normalised to `YYYY-MM-DDTHH:MM:SSZ` | `String` or `chrono::DateTime<Utc>` |
| `Date` | `YYYY-MM-DD` | `String` or `chrono::NaiveDate` |
| `Array` / `IntArray` | comma text `"a,b"` | `Vec<String>` / `Vec<i64>` (commas inside items are refused) |
| `Enum(&["draft", "live"])` | text, other values refused on write | a unit enum with `#[serde(rename_all = "lowercase")]` |
| `Hashed` (feature `hashing`) | Argon2id PHC string, written once | `String`; check with `verify_hash(plain, &stored)` |
| `Encrypted` (feature `encryption`) | `enc:v1:` + XChaCha20-Poly1305, hex | the plain value; key from `Db::set_encryption_key` or `ORM_ENCRYPTION_KEY` (64 hex chars) |

Casts run on read and before every INSERT / UPDATE (including `upsert` / `insert_many`).

### Events and observers

Hooks on the model (override any; return `Err` to abort the write — inside
a transaction everything is rolled back):
`saving`, `creating` (can change the row, e.g. set a slug), `created`,
`updating`, `updated`, `saved`, `deleting`, `deleted`, `restoring`, `restored`.
Order as in Laravel: `saving → creating → INSERT → created → saved`.
To refuse a change with a message for the client, return
`Err(OrmError::Rejected("paid orders can not be deleted".into()))`: it maps to `422`
with that text (all other ORM errors keep their details in the log).

```rust
struct Audit;
impl ModelObserver<Post> for Audit {
    fn created(&self, post: &Post, tx: &dyn Executor) -> OrmResult<()> { /* ... */ Ok(()) }
}
impl Model for Post {
    fn boot() { Self::observe(Audit); }          // runs once, before first use (thread-safe)
    // ...
}
Post::without_events(|| Post::create(&attrs)); // observers muted (hooks still run)
ModelEvent::Created.fired_for("posts");        // counters: fired(), fired_for(), counters(), reset_counters()
```

Global scopes: `fn global_scope(q: Query) -> Query { q.where_eq("tenant_id", current_tenant()) }`,
applied to every query (including eager loads and `where_has` subqueries)
unless `without_global_scope()`.

## Relations

```rust
Relation::has_many::<Post>("posts", "user_id")
Relation::has_one::<Profile>("profile", "user_id")
Relation::belongs_to::<User>("author", "user_id")                // .owner_key("uuid")
Relation::belongs_to_many::<Tag>("tags", "post_tag", "post_id", "tag_id")
    .with_pivot(&["role", "expires_at"]).with_timestamps()       // tag.pivot.role
Relation::has_many_through::<Post>("posts", "users", "country_id", "user_id")
Relation::has_one_through::<Profile>("profile", "users", "country_id", "user_id")
// polymorphic: comments(commentable_type, commentable_id)
Relation::morph_many::<Self, Comment>("comments", "commentable")  // on Post and on Video
Relation::morph_one::<Self, Image>("cover", "imageable")
Relation::morph_to("commentable", "commentable")                  // on Comment
    .morph_type::<Post>().morph_type::<Video>()                   // every allowed parent type
```

- Eager loading: `with(&["author", "comments.user"])` (nested), `with_where` /
  `with_closure(rel, |q| ..)`, `load` / `load_missing` on an instance.
  One query per relation level (two for many-to-many, one per parent type
  for `morph_to`), chunked for large `IN` lists. Nested paths under a
  `morph_to` load only on the parent types that have that relation.
- Existence: `has`, `doesnt_have`, `where_has`, `or_where_has`,
  `where_doesnt_have(rel, |q| q)` (correlated `EXISTS`);
  `where_has_morph("commentable", &["post"], |q| ..)` for `morph_to`.
- Aggregates: `with_count`, `with_count_where` / `with_count_closure`,
  `with_sum` / `with_avg` / `with_min` / `with_max` (`comments_sum_likes`),
  `with_exists` (`tags_exists`, a bool).
- Querying a relation: `post.related::<Comment>("comments").where_eq("approved", true).count()`.
- Pivots: `attach`, `attach_with(&ids, &json!({"role": "owner"}))`, `detach` (empty = all), `sync` (atomic, returns attached/detached).
- `morph_to` only resolves the types you list with `morph_type`, so a
  forged `*_type` value can never point a query at another table.

## Query builder

Typed via `Model::query()` / `with(..)`, untyped (rows as JSON) via `Db::table("t")`.

- Where: `where_` `where_eq` `or_where` `where_in` (alias `where_any_of`) `where_not_in` `where_null`
  `where_between` `where_not_between` `where_like` / `or_where_like` (case-insensitive: `ILIKE`
  on PostgreSQL, `LIKE` on SQLite) `where_column` / `or_where_column`
  `where_any(&cols, op, v)` / `where_all_of(&cols, op, v)` `where_json("meta->a->b", op, v)`
  `where_in_sub` `where_exists` `where_group` (alias `where_nested`) / `or_where_group`
  `where_all(&json)` `where_raw`.
- Dates: `where_date`, `where_year` / `where_month` / `where_day` (`EXTRACT` on
  PostgreSQL, `strftime` on SQLite), `where_time("at", ">", "12:00:00")`.
- Full text: `where_full_text(&["title", "body"], "rust orm")` — every word must match.
  PostgreSQL: `to_tsvector('simple', ...) @@ plainto_tsquery('simple', ?)`
  (`where_full_text_lang(.., "english")` for stemming; index the same expression with GIN).
  SQLite: per-word `LIKE` across the columns. For real SQLite full text, opt in to
  FTS5: create the virtual table yourself, then `where_fts5("id", "posts_fts", "rust NEAR orm")`.
- Select: `select`, `select_raw`, `distinct`, `join`, `left_join`, `alias`, `group_by`, `having_raw`.
- Order / limit: `order_by`, `order_by_desc`, `order_by_json("meta->order", "asc")`,
  `latest` / `oldest` (`created_at`), `latest_by(col)` / `oldest_by(col)`,
  `in_random_order`, `random(n)`, `reorder`, `order_by_raw`,
  `sort_by` (whitelisted client sort), `limit`/`take`, `offset`/`skip`.
- Locks (PostgreSQL): `lock_for_update`, `shared_lock`; no-ops on SQLite (it locks the whole db).
- Conditional: `when(cond, |q| ..)`, `scope(fn)`.
- Results: `get` `first` `first_or_fail` `sole` `count` `exists` `doesnt_exist`
  `sum` `avg` `min` `max` `pluck` `pluck_keyed::<i64, String>("id", "name")` → `HashMap` `value`.
- Conditional aggregates: `sum_if("total", |q| q.where_eq("paid", true))`,
  `count_if(|q| ..)` → `SUM(col) FILTER (WHERE ...)` (SQLite ≥ 3.30 and PostgreSQL).
- Big results: `chunk_by_id` (keyset, preferred), `chunk_by_offset`,
  `lazy(n)` (an `Iterator<Item = OrmResult<M>>`, keyset, one query per `n` rows),
  `cursor(n, |m| ..)` (PostgreSQL server-side cursor `DECLARE` / `FETCH n` inside a
  transaction or savepoint; on SQLite pages inside one transaction).
- Pagination: `paginate` (with total), `simple_paginate` (no COUNT),
  `cursor_paginate` / `cursor_paginate_desc` (keyset on the primary key, stable under inserts).
- Writes: `update`, `increment`, `decrement`, `delete`, `force_delete`,
  `insert`, `insert_get_id`, `insert_get_ids`, `insert_many`, `insert_or_ignore`,
  `upsert`, `upsert_returning`, `truncate` (PostgreSQL `TRUNCATE .. RESTART IDENTITY`;
  SQLite `DELETE` + `sqlite_sequence` reset), `truncate_cascade`.
- Debugging: `to_sql()` / `to_select_sql_for(dialect)`, `dump()` (prints SQL + params to stderr, runs nothing).

`update(&attrs)` writes every key you pass (`null` writes NULL). With a
typed input struct use `#[serde(skip_serializing_if = "Option::is_none")]`.

### Safety limits

- `IN` lists: 10,000 values per list by default; `max_in_list(n)` lowers it per query
  (raising it above 10,000 also needs `max_in_list`).
- Joins: at most 16 per query; `max_joins(n)` changes it.
- Raw SQL (`where_raw`, `select_raw`, `having_raw`, `order_by_raw`, `Db::select`,
  `Db::statement`) only accepts `&'static str` — request data cannot be passed as
  SQL text without `Box::leak`, which stands out in review. Fragments are also
  refused if they contain `;`, `--` or `/*` outside a string literal (they could only end the
  statement or comment out the conditions the ORM appends, such as soft deletes).
  `Db::select` / `Db::statement` refuse more than one statement (`"a; b"`) — SQLite
  would otherwise run `a` and silently ignore `b`. Trusted multi-statement scripts
  go through `Executor::execute_batch`.
- Bindings: every value is a `Binding` (= `SqlValue`: `Null`, `Bool`, `Int`, `Float`,
  `Text`, `Json`, `Bytes`), always sent as a bound parameter.

## PostgreSQL

```rust
Db::set(
    PgConnection::builder("postgres://app:secret@db/app?sslmode=require")
        .max_connections(20)                     // default 10
        .checkout_timeout(Duration::from_secs(5))
        .statement_timeout_ms(5_000)             // kill runaway queries
        .connect()?,                             // fails fast on bad credentials
);
Db::add_connection("analytics", PgConnection::connect(&analytics_url)?); // + const CONNECTION
```

- Built-in thread-safe pool; dead connections are replaced, a failed
  `ROLLBACK` discards the connection instead of returning it dirty.
- `?` placeholders become `$1..$n` (never inside strings, quoted identifiers, comments or `$$` bodies).
- Values are bound in text format and typed by the server, so form strings
  like `"42"` compare against `BIGINT`, ISO strings go into `TIMESTAMPTZ`, JSON into `JSONB`.
- Results decode to natural JSON: integers, `NUMERIC` (number when exact,
  else a string, so money never silently loses precision), `TIMESTAMPTZ`
  (`2026-03-01T12:30:00.25Z`), `DATE`, `TIME`, `UUID`, `JSONB`, arrays, `BYTEA` (`\x..`), `INET`, enums,
  `INTERVAL` (ISO 8601 `P1Y2M3DT4H5M6.5S`), `MONEY` (exact string `"-12.34"`, assuming 2 fraction digits),
  `MACADDR` / `MACADDR8` (`08:00:2b:01:02:03`), `XML` (text), `BIT` / `VARBIT` (`"0101"`),
  ranges (`{"lower": 1, "upper": 10, "bounds": "[)"}`, unbounded side `null`, or `"empty"`).
  Any other type: an error telling you to cast it to text in SQL.
- Errors: SQLSTATE class 23 (unique, FK, not-null, check) → 409, class 22 (bad input) → 400, other → 500.
- Schema builder emits native types: `BIGINT GENERATED BY DEFAULT AS IDENTITY`,
  `BOOLEAN`, `TIMESTAMPTZ`, `JSONB`, `UUID`, `NUMERIC(p,s)`, `BYTEA`, `DOUBLE PRECISION`.
- TLS with feature `postgres-tls`: `sslmode=prefer` (default) encrypts when the
  server offers it, like libpq; `sslmode=require` also verifies the certificate
  and host name (libpq's `verify-full`). Without the feature, `require` is an error.

## MySQL / MariaDB

Supports MySQL 8.0+ and MariaDB 10.5+ (feature `mysql`, TLS with `mysql-tls`).

```rust
Db::set(
    MysqlConnection::builder("mysql://app:secret@db/app?ssl-mode=VERIFY_IDENTITY")
        .max_connections(20)                       // default 10
        .checkout_timeout(Duration::from_secs(5))
        .statement_timeout_ms(5_000)               // max_statement_time / max_execution_time
        .connect()?,                               // fails fast on bad credentials or old servers
);
```

- Pure-Rust client (no `libmysqlclient`), built-in pool with health checks
  after 30 s idle, bounded checkout wait, and a redacted `Debug` (no password in logs).
- Every session is pinned to a strict, predictable mode: `ANSI_QUOTES`
  (so the same `"quoted"` identifiers work on all three drivers),
  `STRICT_ALL_TABLES`, `NO_BACKSLASH_ESCAPES`, `NO_ZERO_DATE`,
  `ONLY_FULL_GROUP_BY`, UTC time zone and `utf8mb4`. Bad data is an error,
  never silently truncated.
- Updates report matched rows (`CLIENT_FOUND_ROWS`), so "update with the same
  value" behaves like SQLite and PostgreSQL.
- `#` comments in SQL are refused (they hide injected tails); use `--` or `/* */`.
- ISO UTC strings (`2026-03-01T12:30:00Z`) are converted for `DATETIME`
  columns and read back as ISO UTC, matching the other drivers.
- `DECIMAL` decodes exactly (number when lossless, else a string); `JSON`, `BIT`,
  `DATE`, `TIME`, binary types are decoded too.
- Errors: SQLSTATE class 23 → 409, class 22 and strict-mode data errors → 400, other → 500.
- TLS: `?ssl-mode=DISABLED` or `VERIFY_IDENTITY` (`REQUIRED` and `VERIFY_CA` are
  upgraded to full verification; certificate + host name
  verified, optional `.ca_file(..)`). Other driver TLS URL parameters are refused
  so a typo can never silently disable verification.
- `LOAD DATA LOCAL INFILE` cannot read client files (no local-infile handler).

## Eloquent comparison

| | Eloquent | this ORM |
|---|---|---|
| models, timestamps, soft deletes, casts, hidden | yes | yes, as typed Rust structs |
| has_one / has_many / belongs_to / belongs_to_many / has_many_through | yes | yes |
| nested + constrained eager loading, `withCount`/`withSum`/`withExists` | yes | yes |
| `whereHas` / `doesntHave`, pivots with `attach`/`sync`/`detach` | yes | yes |
| `firstOrCreate`, `updateOrCreate`, `upsert`, `increment`, chunking | yes | yes |
| `paginate` / `simplePaginate` / `cursorPaginate` | yes | yes |
| global scopes, model events, `DB::listen`, named connections | yes | yes |
| raw SQL only from literals | no (`whereRaw($input)` compiles) | **yes**: `&'static str`, checked at compile time |
| mass assignment | opt-in `$fillable` / `$guarded` | **empty allow-list by default**, also enforced by `upsert` / `insert_many` |
| update/delete without `WHERE` | runs | **refused** unless `all_rows()` |
| client `?per_page` / `?sort` | up to you | **capped / whitelisted** |
| error leaks | depends on debug mode | **always** mapped to safe HTTP status codes |
| row ↔ model mapping | magic properties (typos read as `null`) | **typed structs**: a missing or mistyped column is an error, not a silent `null` |
| polymorphic (`morphTo` / `morphMany` / `morphOne`), `hasOneThrough` | yes | yes; `morph_to` limited to declared types |
| observers, `boot`, `saving`/`saved`, `restoring`/`restored` | yes | yes, plus per-event counters |
| implicit transactions, savepoints, `DB::afterCommit` | yes | yes |
| `migrate:fresh/reset/refresh/status --seed`, seeders | yes | yes, via `Migrator::command(conn, &args)` |
| casts incl. `datetime`, `date`, `array`, enums, `hashed`, `encrypted` | yes | yes (hashing / encryption behind features) |
| MySQL / MariaDB | yes | yes (strict mode enforced) |
| accessors/mutators, factories, SQL Server, async | yes | not yet (see Limits) |

## Transactions

```rust
let order = Db::transaction(|tx| {
    let order = Order::query().where_eq("id", id).lock_for_update().first_on(tx)?.ok_or(..)?;
    Item::create(&item_for(&order))?;        // joins the open transaction automatically
    Db::transaction(|_| Audit::create(&a))?; // nested: SAVEPOINT / RELEASE / ROLLBACK TO
    Db::after_commit(move || mailer::send_receipt(id)); // only after the outer COMMIT
    Ok(order)                                // Db::transaction returns OrmResult<T>
})?;
Db::transaction_on("analytics", |tx| ..)?;
```
Commit on `Ok`, rollback on `Err` or panic. Inside the closure, model and
`Db::table` calls on the same connection reuse the transaction (per thread),
so the `*_on(tx)` variants are optional. A failing nested transaction rolls
back only to its savepoint. `after_commit` callbacks are dropped on
rollback and run immediately when no transaction is open. `in_transaction()` tells you which case you are in.

## Observability

```rust
let id = Db::listen(|e: &QueryEvent<'_>| eprintln!("{:?} {} {:?} ok={}", e.dialect, e.sql, e.elapsed, e.ok));
Db::forget_listener(id);                       // or Db::stop_listening()
Db::log_slow_queries(Duration::from_millis(200));             // eprintln! for slow queries
Db::on_slow_query(Duration::from_millis(200), |e| metrics::slow(e.sql));
let s = Db::stats();   // queries, failed, total_time, transactions, rollbacks, savepoints,
                       // pool: Some(PoolStats { max, open, idle, in_use, waits, timeouts }) on PostgreSQL
Db::set_statement_timeout(Some(Duration::from_secs(5)))?;    // every driver
```
`QueryEvent { sql, params, elapsed, dialect, ok }`. `e.params` holds the
bound values: treat them as sensitive (passwords, tokens). The statement
timeout is `SET statement_timeout` on PostgreSQL (applied on checkout) and a
progress handler that interrupts the statement on SQLite.

## Migrations

```rust
pub fn up(db: &dyn Executor) -> OrmResult<()> {
    Schema::create(db, "posts", |t| {
        t.id();                                  // INTEGER PRIMARY KEY AUTOINCREMENT / BIGINT IDENTITY
        t.foreign_id("user_id").constrained("users").cascade_on_delete();
        t.string("title", 200).unique();
        t.boolean("published").default(false);
        t.json("meta").nullable();
        t.decimal("price", 10, 2).default(0);
        t.timestamps();
        t.soft_deletes();
        t.index(&["user_id", "published"]);
        // t.strict();                           // SQLite STRICT table (opt-in)
    })
}
pub fn down(db: &dyn Executor) -> OrmResult<()> { Schema::drop_if_exists(db, "posts") }

// ALTER TABLE
Schema::table(db, "posts", |t| {
    t.string("subtitle", 100).nullable();         // or t.add_column("subtitle", ColumnType::Text)
    t.rename_column("body", "content");
    t.drop_column("legacy");
    t.add_index(&["published"]);
    t.index_named("posts_title_idx", &["title"]);
    t.drop_index("posts_old_idx");               // by name, or t.drop_index(&["user_id"]) by columns
})?;

let conn = Db::get()?;
let migrator = Migrator::new(vec![
    Migration::new("2026_01_01_000000_create_posts", up, down),
    Migration::new("2026_02_01_000000_posts_title_idx", up2, down2).without_transaction(),
])
.seeders(vec![Box::new(UserSeeder)]);           // impl Seeder { fn run(&self, db) }
migrator.run(&*conn)?;

// artisan-style, e.g. from `std::env::args()`
let out = migrator.command(&*conn, &["migrate:fresh", "--seed"])?;
print!("{out}");
```

Commands: `migrate [--seed]`, `migrate:rollback [--step=N]`, `migrate:reset`,
`migrate:refresh [--seed]`, `migrate:fresh [--seed] [--force]`,
`migrate:status` (batch and applied-at date per migration, and migrations
recorded in the database but missing from the code), `db:seed [--class=Name]`.
The same as methods: `run`, `run_and_seed`, `rollback`, `rollback_steps`,
`reset`, `refresh`, `fresh`, `fresh_force`, `seed`, `seed_one`, `status_detailed`.
`migrate:fresh` drops **every** table and refuses to run when
`APP_ENV` / `FORNTHULANI_ENV` is `production` (unless `--force` / `fresh_force`).

- Order: migrations run sorted by name (byte order), so prefix names with a
  sortable timestamp (`YYYY_MM_DD_HHMMSS_`); the order of the `vec!` does not matter.
- Each migration runs in its own transaction (DDL is transactional on
  SQLite and PostgreSQL; MySQL/MariaDB commit DDL implicitly, so a failing
  migration there can leave a half-applied change: keep each migration small). Use `.without_transaction()` for statements that
  refuse to run in one: PostgreSQL `CREATE INDEX CONCURRENTLY`, SQLite
  `VACUUM` / `PRAGMA foreign_keys` (needed when rebuilding a table that
  other tables reference).
- `drop_column` on SQLite: native `ALTER TABLE DROP COLUMN` when SQLite
  allows it; for columns it refuses (UNIQUE, indexed, PRIMARY KEY, FK) the
  table is rebuilt transparently — columns, AUTOINCREMENT, STRICT, uniques,
  foreign keys and the other indexes are preserved, and `PRAGMA foreign_key_check` is verified afterwards.

## Validation integration

Enable feature `validation` and call `register_validation_rules()` once.
The rules run through the ORM, so they work on SQLite, PostgreSQL and MySQL/MariaDB alike.

```rust
req.validate([
    ("email",    "required|email|unique:users"),                 // column = attribute
    ("team_id",  "required|integer|exists:teams,id"),
    ("tags",     "array|exists:tags,id"),                        // every element must exist
    ("plan",     "exists:billing.plans,code,active,true"),       // PG schema + extra where
])?;
// editing: ignore the current row, and soft-deleted rows
("email", format!("required|email|unique:users,email,{id},id,deleted_at,NULL"))
```

`unique:[connection.]table[,column[,ignore[,id_column[,col,val]...]]]` and
`exists:[connection.]table[,column[,col,val]...]`. Where values: `NULL`,
`NOT_NULL`, `!value` (not equal), `true`/`false`, integers. A prefix is a
named connection if one is registered under that name, otherwise a
PostgreSQL schema. Both rules fail closed.

## Testing

```sh
cargo test                       # SQLite
cargo test --all-features        # + validation, hashing, encryption, chrono; PostgreSQL tests skip without a database
ORM_PG_URL=postgres://postgres:postgres@localhost/orm_test cargo test --all-features
ORM_MYSQL_URL=mysql://root:root@localhost/orm_test cargo test --all-features
```
The same end-to-end scenarios (`tests/common`, `tests/features`) run on all three drivers.

## Cargo features

| Feature | Adds |
|---|---|
| `sqlite` (default) | bundled SQLite driver |
| `postgres` | PostgreSQL driver + pool |
| `postgres-tls` | TLS for PostgreSQL (native-tls) |
| `mysql` | MySQL 8+ / MariaDB 10.5+ driver + pool |
| `mysql-tls` | TLS for MySQL / MariaDB (rustls) |
| `validation` | `unique:` / `exists:` rules for fornthulani-plugin-validate |
| `hashing` | `Cast::Hashed`, `verify_hash` (argon2) |
| `encryption` | `Cast::Encrypted`, `Db::set_encryption_key` (chacha20poly1305) |
| `chrono` | `From<chrono::DateTime<Utc>>` / `NaiveDate` for `SqlValue` |

## Limits (v0.4)

- Integer primary keys (`i64`). No composite keys on models.
- No accessors/mutators or factories yet (use casts, hooks and seeders).
- No SQL Server driver (implement the small `Connection` trait).
- Synchronous: run queries from fornthulani's worker threads, not an async runtime.
- In raw SQL every `?` is a placeholder; for PostgreSQL's jsonb `?` operator
  use `jsonb_exists(col, key)` instead.
- Bulk operations (`insert_many`, `upsert`, `prune_deleted`, query `update`/`delete`) do not fire model hooks, as in Laravel.
- `lazy` and `cursor` do not apply eager loads (`with`); call `load` per item or use `chunk_by_id`.
- `where_full_text` on SQLite is a `LIKE` scan; use `where_fts5` with your own FTS5 table for large data.
- `MONEY` is decoded assuming 2 fraction digits; prefer `NUMERIC(p, 2)` for money.
- SQLite: one connection behind a mutex; `lock_for_update` is a no-op.

## Checklist answers

Items you asked to verify, and what was found:

| Item | Status |
|---|---|
| timestamp-sorted migration filenames | yes: sorted by name before running (tested with an out-of-order list) |
| `Db::transaction` returns `Result<T>` | yes, `OrmResult<T>` (tested) |
| `force_delete` | yes, on instances and builders; `restore`, `with_trashed`, `only_trashed` too |
| soft-deleted rows invisible to `has_many` | yes, for eager loads, `related()`, `where_has` and `with_count` |
| `json` cast | yes; objects / arrays are written as JSON text (SQLite) or JSONB |
| `bool` cast | yes (`Cast::Bool` or `BOOLS`) |
| AUTOINCREMENT vs INTEGER PRIMARY KEY | `t.id()` is `INTEGER PRIMARY KEY AUTOINCREMENT` on SQLite (ids are never reused) and `BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY` on PostgreSQL |
| `QueryListener` signature | `Fn(&QueryEvent<'_>)` with `sql`, `params`, `elapsed`, `dialect`, `ok` — one struct instead of three arguments, so fields can be added without breaking listeners |
| raw SQL not bypassable | `&'static str` only; bypass requires `Box::leak`. Fragments now refuse `;`, `--`, `/*`; `Db::select` / `Db::statement` refuse a second statement |
| `Model::all`, `Model::query().get()` | yes |
| `paginate`, `simple_paginate`, `cursor_paginate` | yes, now also as `Model::` statics |
| `Db::table("x").to_sql()` | yes (`to_select_sql`, `to_select_sql_for(dialect)`) |
| `where_nested` | `where_group`, now also aliased as `where_nested` |
| `where_any_of` | alias of `where_in`; `where_any(&cols, op, v)` is Laravel's `whereAny` |
| `with_pivot` | yes, multiple columns, under `pivot` |
| nested `with(&["author", "comments.user"])` | yes |
| SQLite blobs | `SqlValue::Bytes` binds as BLOB and reads back as `\x..` hex; `attach` / `detach` of other database files plus `encoding()` on `SqliteConnection` |
| "SQLite can't DDL in a transaction" | not true: SQLite DDL is transactional. What cannot run in a transaction is `PRAGMA foreign_keys` / `VACUUM`, and on PostgreSQL `CREATE INDEX CONCURRENTLY` — hence `.without_transaction()` |
