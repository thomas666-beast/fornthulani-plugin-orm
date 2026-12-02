//! The shared Eloquent-style scenario on MySQL / MariaDB.
//!
//! Needs a scratch database:
//! `ORM_MYSQL_URL=mysql://user:pass@localhost/orm_test cargo test --all-features`.
//! Skipped (passes) when `ORM_MYSQL_URL` is not set.
#![cfg(feature = "mysql")]

mod common;

use fornthulani_plugin_orm::{
    Connection, Db, Dialect, Executor, MysqlConnection, OrmError, Query, SqlValue,
};
use std::sync::Arc;

fn url() -> Option<String> {
    let u = std::env::var("ORM_MYSQL_URL").ok();
    if u.is_none() {
        eprintln!("ORM_MYSQL_URL not set; skipping MySQL test");
    }
    u
}

#[test]
fn eloquent_on_mysql() {
    let Some(url) = url() else { return };
    let conn = MysqlConnection::builder(&url)
        .max_connections(4)
        .connect()
        .unwrap();
    common::reset_schema(&conn).unwrap();
    Db::set(conn);
    common::run(Dialect::Mysql);
}

#[test]
fn mysql_pool_types_and_errors() {
    let Some(url) = url() else { return };
    let pool = Arc::new(
        MysqlConnection::builder(&url)
            .max_connections(2)
            .connect()
            .unwrap(),
    );

    // 8 threads share 2 connections
    let handles: Vec<_> = (0..8)
        .map(|i| {
            let pool = pool.clone();
            std::thread::spawn(move || {
                let rows = pool
                    .query("SELECT ? * 2 AS n, SLEEP(0.02) AS s", &[SqlValue::Int(i)])
                    .unwrap();
                assert_eq!(rows[0]["n"], i * 2);
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert!(pool.connections() <= 2);
    let stats = pool.pool_stats().unwrap();
    assert_eq!(stats.max, 2);

    pool.execute_batch(
        "DROP TABLE IF EXISTS my_types; CREATE TABLE my_types (\
         id BIGINT AUTO_INCREMENT PRIMARY KEY, price DECIMAL(10,2), big DECIMAL(30,0), \
         at DATETIME(6), d DATE, t TIME, flag BOOLEAN, j JSON, b LONGBLOB, \
         small TINYINT, name VARCHAR(20) NOT NULL) ENGINE=InnoDB",
    )
    .unwrap();
    let ins = pool
        .execute(
            "INSERT INTO my_types (price, big, at, d, t, flag, j, b, small, name) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            &[
                SqlValue::Text("19.99".into()),
                SqlValue::Text("12345678901234567890".into()),
                SqlValue::Text("2026-03-01T12:30:00.25Z".into()),
                SqlValue::Text("2026-03-01".into()),
                SqlValue::Text("08:15:00".into()),
                SqlValue::Bool(true),
                SqlValue::Text("{\"a\":1}".into()),
                SqlValue::Bytes(vec![1, 2]),
                SqlValue::Int(7),
                SqlValue::Text("x".into()),
            ],
        )
        .unwrap();
    assert_eq!(ins.rows_affected, 1);
    assert!(ins.last_insert_id > 0);
    let r = &pool.query("SELECT * FROM my_types", &[]).unwrap()[0];
    assert_eq!(r["price"], 19.99);
    assert_eq!(r["big"], "12345678901234567890");
    assert_eq!(r["at"], "2026-03-01T12:30:00.25Z");
    assert_eq!(r["d"], "2026-03-01");
    assert_eq!(r["t"], "08:15:00");
    assert_eq!(r["flag"], true);
    // MySQL types the column as JSON; MariaDB's JSON is LONGTEXT
    let j = match &r["j"] {
        serde_json::Value::String(s) => serde_json::from_str(s).unwrap(),
        v => v.clone(),
    };
    assert_eq!(j["a"], 1);
    assert_eq!(r["b"], "\\x0102");
    assert_eq!(r["small"], 7);
    assert_eq!(r["name"], "x");

    // the same through the text protocol (no params)
    let r = &pool
        .query(
            "SELECT CAST('2026-03-01 12:30:00' AS DATETIME) AS at, 1.50 AS n",
            &[],
        )
        .unwrap()[0];
    assert_eq!(r["at"], "2026-03-01T12:30:00Z");
    assert_eq!(r["n"], 1.5);

    // matched rows, not changed rows (like SQLite / PostgreSQL)
    let same = pool.execute("UPDATE my_types SET name = 'x'", &[]).unwrap();
    assert_eq!(same.rows_affected, 1);

    // strict mode: too long -> Invalid (400), not a silent truncation
    let e = pool
        .execute(
            "INSERT INTO my_types (name) VALUES (?)",
            &[SqlValue::Text("x".repeat(50))],
        )
        .unwrap_err();
    assert!(matches!(e, OrmError::Invalid(_)), "{e:?}");
    // NOT NULL -> Constraint (409)
    let e = pool
        .execute("INSERT INTO my_types (name) VALUES (NULL)", &[])
        .unwrap_err();
    assert!(matches!(e, OrmError::Constraint(_)), "{e:?}");
    // bad value for a typed column -> Invalid
    let e = Query::new("my_types")
        .where_eq("at", "not-a-date")
        .update_on(&*pool, vec![("name".into(), "y".into())])
        .unwrap_err();
    assert!(matches!(e, OrmError::Invalid(_)), "{e:?}");

    // NO_BACKSLASH_ESCAPES: a backslash is just a backslash
    let r = &pool
        .query("SELECT 'a\\b' AS s, 'a' || 'b' AS c", &[])
        .unwrap()[0];
    assert_eq!(r["s"], "a\\b");
    assert_eq!(r["c"], "ab");

    // `#` comments are refused
    assert!(pool.query("SELECT 1 # x", &[]).is_err());

    // a broken transaction is rolled back and the connection reused
    let r: Result<(), _> = pool.transaction(&mut |ex: &dyn Executor| {
        ex.execute("INSERT INTO my_types (name) VALUES ('tx')", &[])?;
        ex.query("SELECT * FROM no_such_table", &[]).map(|_| ())
    });
    assert!(r.is_err());
    let n = &pool
        .query("SELECT COUNT(*) AS n FROM my_types WHERE name = 'tx'", &[])
        .unwrap()[0];
    assert_eq!(n["n"], 0);
    assert_eq!(pool.query("SELECT 1 AS one", &[]).unwrap()[0]["one"], 1);
    pool.execute_batch("DROP TABLE my_types").unwrap();

    // bad URLs never echo the password
    let e = MysqlConnection::connect("mysql://u:s3cret@127.0.0.1:1/x").unwrap_err();
    assert!(!format!("{e:?}").contains("s3cret"), "{e:?}");
}
