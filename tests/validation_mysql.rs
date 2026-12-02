//! `unique` / `exists` validation rules on MySQL / MariaDB (skipped without `ORM_MYSQL_URL`).
#![cfg(all(feature = "validation", feature = "mysql"))]

mod validation_common;

use fornthulani_plugin_orm::{Db, MysqlConnection};

#[test]
fn unique_and_exists_rules_mysql() {
    let Ok(url) = std::env::var("ORM_MYSQL_URL") else {
        eprintln!("ORM_MYSQL_URL not set; skipping MySQL test");
        return;
    };
    let conn = MysqlConnection::connect(&url).unwrap();
    validation_common::reset(&conn).unwrap();
    Db::set(conn);
    Db::add_connection("second", MysqlConnection::connect(&url).unwrap());
    validation_common::run();
}
