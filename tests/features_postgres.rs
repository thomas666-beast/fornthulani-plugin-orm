//! Phase-3 feature scenario on PostgreSQL (needs `ORM_PG_URL`, else skipped).
#![cfg(feature = "postgres")]

mod features;

use fornthulani_plugin_orm::{Db, Dialect, PgConnection};

#[test]
fn features_on_postgres() {
    let Ok(url) = std::env::var("ORM_PG_URL") else {
        eprintln!("ORM_PG_URL not set; skipping PostgreSQL test");
        return;
    };
    let conn = PgConnection::builder(&url)
        .max_connections(4)
        .connect()
        .unwrap();
    features::reset_schema(&conn).unwrap();
    Db::set(conn);
    features::run(Dialect::Postgres);
}
