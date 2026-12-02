//! Phase-3 feature scenario on SQLite.
#![cfg(feature = "sqlite")]

mod features;

use fornthulani_plugin_orm::{Db, Dialect, SqliteConnection};

#[test]
fn features_on_sqlite() {
    let conn = SqliteConnection::open_in_memory().unwrap();
    features::reset_schema(&conn).unwrap();
    Db::set(conn);
    features::run(Dialect::Sqlite);
}
