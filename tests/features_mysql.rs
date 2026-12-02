//! Phase-3 feature scenario on MySQL / MariaDB (needs `ORM_MYSQL_URL`, else skipped).
#![cfg(feature = "mysql")]

mod features;

use fornthulani_plugin_orm::{Db, Dialect, MysqlConnection};

#[test]
fn features_on_mysql() {
    let Ok(url) = std::env::var("ORM_MYSQL_URL") else {
        eprintln!("ORM_MYSQL_URL not set; skipping MySQL test");
        return;
    };
    let conn = MysqlConnection::builder(&url)
        .max_connections(4)
        .connect()
        .unwrap();
    features::reset_schema(&conn).unwrap();
    Db::set(conn);
    features::run(Dialect::Mysql);
}
