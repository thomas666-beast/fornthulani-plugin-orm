//! Phase-3 features, one scenario run against every driver
//! (tests/features_sqlite.rs, tests/features_postgres.rs): transactions,
//! events, migrations, casts, morphs, query-builder additions.

#![allow(dead_code)]

use fornthulani_plugin_orm::{
    Cast, Connection, Db, Dialect, Executor, Migration, Migrator, Model, ModelEvent, ModelObserver,
    OrmError, OrmResult, Query, Relation, Schema, Seeder, SqlValue,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

// ---------------------------------------------------------------- models

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FCountry {
    pub id: Option<i64>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<Value>,
}

impl Model for FCountry {
    const TABLE: &'static str = "f_countries";
    const TIMESTAMPS: bool = false;
    const FILLABLE: &'static [&'static str] = &["name"];
    fn id(&self) -> Option<i64> {
        self.id
    }
    fn relations() -> Vec<Relation> {
        vec![Relation::has_one_through::<FProfile>(
            "profile",
            "f_authors",
            "country_id",
            "author_id",
        )]
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FAuthor {
    pub id: Option<i64>,
    pub country_id: Option<i64>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub articles: Option<Vec<FArticle>>,
}

impl Model for FAuthor {
    const TABLE: &'static str = "f_authors";
    const TIMESTAMPS: bool = false;
    const FILLABLE: &'static [&'static str] = &["name", "country_id"];
    fn id(&self) -> Option<i64> {
        self.id
    }
    fn relations() -> Vec<Relation> {
        vec![Relation::has_many::<FArticle>("articles", "author_id")]
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FProfile {
    pub id: Option<i64>,
    pub author_id: i64,
    pub bio: String,
}

impl Model for FProfile {
    const TABLE: &'static str = "f_profiles";
    const TIMESTAMPS: bool = false;
    const FILLABLE: &'static [&'static str] = &["author_id", "bio"];
    fn id(&self) -> Option<i64> {
        self.id
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Draft,
    Live,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FArticle {
    pub id: Option<i64>,
    pub author_id: i64,
    pub title: String,
    pub body: String,
    pub meta: Value,
    pub total: i64,
    pub paid: bool,
    pub published_at: Option<String>,
    pub labels: Vec<String>,
    pub status: Status,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    pub deleted_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comments: Option<Vec<FComment>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_comment: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<Box<FAuthor>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comments_count: Option<i64>,
}

pub static EVENTS: Mutex<Vec<String>> = Mutex::new(Vec::new());
pub static BOOTS: AtomicUsize = AtomicUsize::new(0);

struct Audit;
impl ModelObserver<FArticle> for Audit {
    fn saving(&self, _a: &mut Map<String, Value>, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("saving".into());
        Ok(())
    }
    fn creating(&self, a: &mut Map<String, Value>, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("creating".into());
        if a.get("title").and_then(Value::as_str) == Some("forbidden") {
            return Err(OrmError::Invalid("forbidden title".into()));
        }
        Ok(())
    }
    fn created(&self, _m: &FArticle, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("created".into());
        Ok(())
    }
    fn saved(&self, _m: &FArticle, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("saved".into());
        Ok(())
    }
    fn updating(
        &self,
        _m: &FArticle,
        _c: &mut Map<String, Value>,
        _ex: &dyn Executor,
    ) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("updating".into());
        Ok(())
    }
    fn updated(&self, _m: &FArticle, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("updated".into());
        Ok(())
    }
    fn deleting(&self, _m: &FArticle, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("deleting".into());
        Ok(())
    }
    fn deleted(&self, _m: &FArticle, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("deleted".into());
        Ok(())
    }
    fn restored(&self, _m: &FArticle, _ex: &dyn Executor) -> OrmResult<()> {
        EVENTS.lock().unwrap().push("restored".into());
        Ok(())
    }
}

fn take_events() -> Vec<String> {
    std::mem::take(&mut *EVENTS.lock().unwrap())
}

const STATUSES: &[&str] = &["draft", "live"];

impl Model for FArticle {
    const TABLE: &'static str = "f_articles";
    const MORPH_NAME: &'static str = "article";
    const SOFT_DELETES: bool = true;
    const FILLABLE: &'static [&'static str] = &[
        "author_id",
        "title",
        "body",
        "meta",
        "total",
        "paid",
        "published_at",
        "labels",
        "status",
    ];
    const CASTS: &'static [(&'static str, Cast)] = &[
        ("meta", Cast::Json),
        ("paid", Cast::Bool),
        ("published_at", Cast::DateTime),
        ("labels", Cast::Array),
        ("status", Cast::Enum(STATUSES)),
    ];
    fn id(&self) -> Option<i64> {
        self.id
    }
    fn relations() -> Vec<Relation> {
        vec![
            Relation::belongs_to::<FAuthor>("author", "author_id"),
            Relation::morph_many::<Self, FComment>("comments", "commentable"),
            Relation::morph_one::<Self, FComment>("latest_comment", "commentable"),
        ]
    }
    fn boot() {
        BOOTS.fetch_add(1, Ordering::SeqCst);
        Self::observe(Audit);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FVideo {
    pub id: Option<i64>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comments: Option<Vec<FComment>>,
}

impl Model for FVideo {
    const TABLE: &'static str = "f_videos";
    const MORPH_NAME: &'static str = "video";
    const TIMESTAMPS: bool = false;
    const FILLABLE: &'static [&'static str] = &["title"];
    fn id(&self) -> Option<i64> {
        self.id
    }
    fn relations() -> Vec<Relation> {
        vec![Relation::morph_many::<Self, FComment>(
            "comments",
            "commentable",
        )]
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FComment {
    pub id: Option<i64>,
    pub commentable_type: String,
    pub commentable_id: i64,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commentable: Option<Value>,
}

impl Model for FComment {
    const TABLE: &'static str = "f_comments";
    const TIMESTAMPS: bool = false;
    const FILLABLE: &'static [&'static str] = &["commentable_type", "commentable_id", "body"];
    fn id(&self) -> Option<i64> {
        self.id
    }
    fn relations() -> Vec<Relation> {
        vec![
            Relation::morph_to("commentable", "commentable")
                .morph_type::<FArticle>()
                .morph_type::<FVideo>(),
        ]
    }
}

// ---------------------------------------------------------------- schema

pub fn reset_schema(db: &dyn Executor) -> OrmResult<()> {
    for t in [
        "f_comments",
        "f_videos",
        "f_articles",
        "f_profiles",
        "f_authors",
        "f_countries",
        "m_items",
        "m_owners",
        "m_seeded",
        "_migrations",
    ] {
        Schema::drop_if_exists(db, t)?;
    }
    Schema::create(db, "f_countries", |t| {
        t.id();
        t.string("name", 100);
    })?;
    Schema::create(db, "f_authors", |t| {
        t.id();
        t.foreign_id("country_id")
            .nullable()
            .constrained("f_countries");
        t.string("name", 100);
    })?;
    Schema::create(db, "f_profiles", |t| {
        t.id();
        t.foreign_id("author_id")
            .constrained("f_authors")
            .cascade_on_delete();
        t.string("bio", 200);
    })?;
    Schema::create(db, "f_articles", |t| {
        t.id();
        t.foreign_id("author_id")
            .constrained("f_authors")
            .cascade_on_delete();
        t.string("title", 200);
        t.text("body");
        t.json("meta").nullable();
        t.big_integer("total").default(0);
        t.boolean("paid").default(false);
        t.timestamp("published_at").nullable();
        t.text("labels").nullable();
        t.string("status", 10).default("draft");
        t.timestamps();
        t.soft_deletes();
    })?;
    Schema::create(db, "f_videos", |t| {
        t.id();
        t.string("title", 200);
    })?;
    Schema::create(db, "f_comments", |t| {
        t.id();
        t.string("commentable_type", 50);
        t.big_integer("commentable_id");
        t.text("body");
        t.index(&["commentable_type", "commentable_id"]);
    })?;
    Ok(())
}

// ---------------------------------------------------------------- migrations

fn m1_up(db: &dyn Executor) -> OrmResult<()> {
    Schema::create(db, "m_owners", |t| {
        t.id();
        t.string("name", 50);
    })
}
fn m1_down(db: &dyn Executor) -> OrmResult<()> {
    Schema::drop_if_exists(db, "m_owners")
}
fn m2_up(db: &dyn Executor) -> OrmResult<()> {
    Schema::create(db, "m_items", |t| {
        t.id();
        t.foreign_id("owner_id")
            .constrained("m_owners")
            .cascade_on_delete();
        t.string("code", 20).unique();
        t.string("note", 50).nullable();
        t.index(&["owner_id"]);
    })
}
fn m2_down(db: &dyn Executor) -> OrmResult<()> {
    Schema::drop_if_exists(db, "m_items")
}
/// ALTER: add / rename / index, then drop a UNIQUE column (SQLite rebuild).
fn m3_up(db: &dyn Executor) -> OrmResult<()> {
    Schema::table(db, "m_items", |t| {
        t.integer("qty").default(1);
        t.rename_column("note", "remark");
        t.index_named("m_items_qty_idx", &["qty"]);
    })?;
    Schema::table(db, "m_items", |t| t.drop_column("code"))
}
fn m3_down(db: &dyn Executor) -> OrmResult<()> {
    Schema::table(db, "m_items", |t| {
        t.drop_index("m_items_qty_idx");
        t.drop_column("qty");
        t.rename_column("remark", "note");
    })?;
    Schema::table(db, "m_items", |t| {
        t.string("code", 20).nullable();
    })
}
fn m4_up(db: &dyn Executor) -> OrmResult<()> {
    Schema::create(db, "m_seeded", |t| {
        t.id();
        t.string("label", 50);
    })
}
fn m4_down(db: &dyn Executor) -> OrmResult<()> {
    Schema::drop_if_exists(db, "m_seeded")
}

struct LabelSeeder;
impl Seeder for LabelSeeder {
    fn run(&self, db: &dyn Executor) -> OrmResult<()> {
        Db::table("m_seeded")
            .insert_many_on(db, &[json!({"label": "a"}), json!({"label": "b"})])?;
        Ok(())
    }
}

fn migrator() -> Migrator {
    // deliberately out of order: the migrator sorts by name
    Migrator::new(vec![
        Migration::new("2026_01_03_000000_alter_items", m3_up, m3_down),
        Migration::new("2026_01_01_000000_owners", m1_up, m1_down),
        Migration::new("2026_01_04_000000_seeded", m4_up, m4_down),
        Migration::new("2026_01_02_000000_items", m2_up, m2_down),
    ])
    .seeders(vec![Box::new(LabelSeeder)])
}

fn table_count(t: &str) -> u64 {
    Db::table(t).count().unwrap()
}

// ---------------------------------------------------------------- scenario

pub fn run(dialect: Dialect) {
    let conn = Db::get().unwrap();
    assert_eq!(conn.as_executor().dialect(), dialect);

    transactions();
    events_and_casts();
    relations();
    query_builder(dialect);
    migrations(&*conn, dialect);
    observability();
}

fn transactions() {
    let dk = FCountry::create(&json!({"name": "Denmark"})).unwrap();

    // model calls inside Db::transaction join it: rollback undoes them
    let r: OrmResult<()> = Db::transaction(|_ex| {
        FCountry::create(&json!({"name": "Rolled back"}))?;
        assert!(fornthulani_plugin_orm::in_transaction());
        Err(OrmError::Invalid("abort".into()))
    });
    assert!(r.is_err());
    assert_eq!(
        FCountry::query()
            .where_eq("name", "Rolled back")
            .count()
            .unwrap(),
        0,
        "implicit transaction"
    );

    // nested = savepoint: inner failure keeps the outer work
    static AFTER: AtomicUsize = AtomicUsize::new(0);
    let out = Db::transaction(|_ex| {
        FCountry::create(&json!({"name": "Outer"}))?;
        Db::after_commit(|| {
            AFTER.fetch_add(1, Ordering::SeqCst);
        });
        let inner: OrmResult<()> = Db::transaction(|_ex| {
            FCountry::create(&json!({"name": "Inner"}))?;
            Err(OrmError::Invalid("inner".into()))
        });
        assert!(inner.is_err());
        assert_eq!(AFTER.load(Ordering::SeqCst), 0, "not before commit");
        Ok(42)
    })
    .unwrap();
    assert_eq!(out, 42, "Db::transaction returns the closure's value");
    assert_eq!(AFTER.load(Ordering::SeqCst), 1, "after_commit ran");
    assert_eq!(
        FCountry::query().where_eq("name", "Outer").count().unwrap(),
        1
    );
    assert_eq!(
        FCountry::query().where_eq("name", "Inner").count().unwrap(),
        0
    );

    // after_commit is dropped on rollback
    let _ = Db::transaction(|_ex| -> OrmResult<()> {
        Db::after_commit(|| {
            AFTER.fetch_add(100, Ordering::SeqCst);
        });
        Err(OrmError::Invalid("no".into()))
    });
    assert_eq!(AFTER.load(Ordering::SeqCst), 1);
    // ... and runs immediately outside a transaction
    Db::after_commit(|| {
        AFTER.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(AFTER.load(Ordering::SeqCst), 2);

    let ada = FAuthor::create(&json!({"name": "Ada", "country_id": dk.id})).unwrap();
    FProfile::create(&json!({"author_id": ada.id, "bio": "math"})).unwrap();
}

fn article(author: i64, title: &str, total: i64, paid: bool, extra: Value) -> FArticle {
    let mut v = json!({
        "author_id": author, "title": title, "body": format!("{title} body text"),
        "meta": {"order": total % 7, "tag": title}, "total": total, "paid": paid,
        "labels": ["x", "y"], "status": "draft",
    });
    if let (Value::Object(m), Value::Object(e)) = (&mut v, extra) {
        m.extend(e);
    }
    FArticle::create(&v).unwrap()
}

fn events_and_casts() {
    let ada = FAuthor::query().where_eq("name", "Ada").sole().unwrap();
    let aid = ada.id.unwrap();
    ModelEvent::reset_counters();

    let mut a = article(
        aid,
        "First",
        10,
        true,
        json!({"published_at": "2026-03-01 12:30:00", "status": "live"}),
    );
    assert_eq!(BOOTS.load(Ordering::SeqCst), 1, "boot() once");
    assert_eq!(
        take_events(),
        ["saving", "creating", "created", "saved"],
        "create order"
    );
    // casts
    assert_eq!(a.published_at.as_deref(), Some("2026-03-01T12:30:00Z"));
    assert_eq!(a.labels, vec!["x", "y"]);
    assert_eq!(a.status, Status::Live);
    assert_eq!(a.meta["tag"], "First");
    assert!(a.paid);
    let raw = Db::table("f_articles")
        .where_eq("id", a.id.unwrap())
        .first()
        .unwrap()
        .unwrap();
    assert_eq!(raw["labels"], "x,y", "array cast stores comma text");
    let bad = FArticle::create(&json!({
        "author_id": aid, "title": "Bad", "body": "b", "meta": {}, "status": "nope", "labels": []
    }));
    assert!(
        matches!(bad, Err(OrmError::Invalid(_))),
        "enum cast refuses"
    );
    take_events();

    // observer can abort
    let r = FArticle::create(&json!({
        "author_id": aid, "title": "forbidden", "body": "b", "meta": {}, "labels": []
    }));
    assert!(r.is_err());
    take_events();

    a.update(&json!({"title": "First!"})).unwrap();
    assert_eq!(take_events(), ["saving", "updating", "updated", "saved"]);
    assert_eq!(ModelEvent::Created.fired_for("f_articles"), 1);
    assert!(ModelEvent::Saving.fired() >= 2);

    // instance increment / touch / replicate
    a.increment("total", 5).unwrap();
    assert_eq!(a.total, 15);
    a.decrement("total", 3).unwrap();
    assert_eq!(a.total, 12);
    a.touch().unwrap();
    let copy = a.replicate().unwrap();
    assert!(copy.id.is_none());

    // without_events mutes observers
    FArticle::without_events(|| article(aid, "Quiet", 1, false, json!({})));
    assert!(take_events().is_empty());

    // soft delete / restore / force delete
    let mut q = FArticle::query().where_eq("title", "Quiet").sole().unwrap();
    q.delete().unwrap();
    assert_eq!(take_events(), ["deleting", "deleted"]);
    assert_eq!(FArticle::only_trashed().count().unwrap(), 1);
    assert_eq!(FArticle::with_trashed().count().unwrap(), 2);
    q.restore().unwrap();
    assert!(take_events().contains(&"restored".to_string()));
    q.force_delete().unwrap();
    assert_eq!(FArticle::with_trashed().count().unwrap(), 1);
    take_events();

    // prune_deleted: only rows deleted longer ago than the threshold
    let p = article(aid, "Old", 1, false, json!({}));
    Db::table("f_articles")
        .where_eq("id", p.id.unwrap())
        .update(vec![("deleted_at".into(), "2020-01-01T00:00:00Z".into())])
        .unwrap();
    let fresh = article(aid, "Recent", 1, false, json!({}));
    fresh.delete().unwrap();
    let pruned = FArticle::prune_deleted(std::time::Duration::from_secs(86_400)).unwrap();
    assert_eq!(pruned, 1);
    assert_eq!(
        FArticle::only_trashed().count().unwrap(),
        1,
        "recent one kept"
    );
    FArticle::only_trashed().force_delete().unwrap();
    take_events();
}

fn relations() {
    let ada = FAuthor::query().where_eq("name", "Ada").sole().unwrap();
    let aid = ada.id.unwrap();
    let a1 = FArticle::query()
        .where_eq("title", "First!")
        .sole()
        .unwrap();
    let v1 = FVideo::create(&json!({"title": "Clip"})).unwrap();
    for (t, id, body) in [
        ("article", a1.id, "nice"),
        ("article", a1.id, "great"),
        ("video", v1.id, "fun"),
    ] {
        FComment::create(&json!({"commentable_type": t, "commentable_id": id, "body": body}))
            .unwrap();
    }
    let lonely = article(aid, "Lonely", 3, false, json!({}));

    // morph_many / morph_one eager load
    let arts = FArticle::with(&["comments", "latest_comment"])
        .order_by("id", "asc")
        .get()
        .unwrap();
    let first = &arts[0];
    assert_eq!(first.comments.as_ref().unwrap().len(), 2);
    assert!(first.latest_comment.as_ref().unwrap().is_object());
    assert_eq!(arts[1].comments.as_ref().unwrap().len(), 0);
    let vids = FVideo::with(&["comments"]).get().unwrap();
    assert_eq!(vids[0].comments.as_ref().unwrap()[0].body, "fun");

    // morph_to: each comment gets its own parent type; nested only where it exists
    let cs = FComment::with(&["commentable", "commentable.author"])
        .order_by("id", "asc")
        .get()
        .unwrap();
    assert_eq!(cs[0].commentable.as_ref().unwrap()["title"], "First!");
    assert_eq!(cs[0].commentable.as_ref().unwrap()["author"]["name"], "Ada");
    assert_eq!(cs[2].commentable.as_ref().unwrap()["title"], "Clip");
    assert!(cs[2].commentable.as_ref().unwrap().get("author").is_none());

    // existence
    assert_eq!(FArticle::has("comments").count().unwrap(), 1);
    assert_eq!(FArticle::doesnt_have("comments").count().unwrap(), 1);
    assert_eq!(
        FArticle::where_doesnt_have("comments", |q| q.where_eq("body", "nice"))
            .count()
            .unwrap(),
        1
    );
    assert_eq!(
        FComment::query()
            .where_has_morph("commentable", &["article"], |q| q
                .where_like("title", "first%"))
            .count()
            .unwrap(),
        2
    );
    assert_eq!(
        FComment::query()
            .where_has_morph("commentable", &[], |q| q)
            .count()
            .unwrap(),
        3
    );
    assert!(
        FComment::has("commentable").count().is_err(),
        "morph_to has() is refused"
    );

    // with_count with a constraint, with_closure
    let counted = FArticle::query()
        .with_count_closure("comments", |q| q.where_eq("body", "nice"))
        .order_by("id", "asc")
        .get()
        .unwrap();
    assert_eq!(counted[0].comments_count, Some(1));
    let only_great = FArticle::query()
        .with_closure("comments", |q| q.where_eq("body", "great"))
        .where_eq("id", a1.id.unwrap())
        .sole()
        .unwrap();
    assert_eq!(only_great.comments.unwrap().len(), 1);

    // load / load_missing / relation_loaded
    let mut l = FArticle::find(lonely.id.unwrap()).unwrap().unwrap();
    assert!(!l.relation_loaded("comments"));
    l.load_missing(&["comments", "author"]).unwrap();
    assert!(l.relation_loaded("comments") && l.relation_loaded("author"));
    let before = Db::stats().queries;
    l.load_missing(&["comments", "author"]).unwrap();
    assert_eq!(Db::stats().queries, before, "nothing missing -> no query");

    // has_one_through
    let c = FCountry::with(&["profile"])
        .where_eq("name", "Denmark")
        .sole()
        .unwrap();
    assert_eq!(c.profile.unwrap()["bio"], "math");

    // morph JSON keeps hidden columns out per target type
    let j = cs[0].to_json();
    assert_eq!(j["commentable"]["title"], "First!");
}

fn query_builder(dialect: Dialect) {
    let ada = FAuthor::query().where_eq("name", "Ada").sole().unwrap();
    let aid = ada.id.unwrap();
    let ids = FArticle::insert_get_ids(&[
        json!({"author_id": aid, "title": "Bulk A", "body": "alpha beta", "meta": {"order": 3},
               "total": 100, "paid": true, "labels": [], "status": "live",
               "published_at": "2025-12-24T08:15:00Z"}),
        json!({"author_id": aid, "title": "Bulk B", "body": "beta gamma", "meta": {"order": 1},
               "total": 50, "paid": false, "labels": [], "status": "draft",
               "published_at": "2026-06-02T22:45:10Z"}),
    ])
    .unwrap();
    assert_eq!(ids.len(), 2);
    assert!(ids[1] > ids[0]);

    // find_many preserves order
    let fm = FArticle::find_many(&[ids[1], 999_999, ids[0]]).unwrap();
    assert_eq!(
        fm.iter().map(|a| a.id.unwrap()).collect::<Vec<_>>(),
        [ids[1], ids[0]]
    );

    // dates
    let bulk = || FArticle::query().where_like("title", "Bulk%");
    assert_eq!(
        bulk()
            .where_year("published_at", "=", 2025)
            .count()
            .unwrap(),
        1
    );
    assert_eq!(
        bulk().where_month("published_at", "=", 6).count().unwrap(),
        1
    );
    assert_eq!(
        bulk().where_day("published_at", ">=", 24).count().unwrap(),
        1
    );
    assert_eq!(
        bulk()
            .where_time("published_at", ">", "12:00:00")
            .count()
            .unwrap(),
        1
    );

    // or_where_like / or_where_column / where_any / where_any_of / where_nested
    assert_eq!(
        FArticle::query()
            .where_eq("title", "nope")
            .or_where_like("title", "bulk a")
            .count()
            .unwrap(),
        1
    );
    assert!(
        FArticle::query()
            .where_eq("id", -1)
            .or_where_column("created_at", "=", "updated_at")
            .count()
            .unwrap()
            >= 2
    );
    assert_eq!(
        FArticle::query()
            .where_any(&["title", "body"], "like", "%gamma%")
            .count()
            .unwrap(),
        1
    );
    assert_eq!(
        FArticle::query()
            .where_any_of("id", ids.clone())
            .count()
            .unwrap(),
        2
    );
    assert_eq!(
        FArticle::query()
            .where_nested(|q| q.where_eq("total", 100).or_where_eq("total", 50))
            .count()
            .unwrap(),
        2
    );

    // full text
    assert_eq!(
        FArticle::query()
            .where_full_text(&["title", "body"], "beta")
            .count()
            .unwrap(),
        2
    );
    assert_eq!(
        FArticle::query()
            .where_full_text(&["title", "body"], "beta gamma")
            .count()
            .unwrap(),
        1
    );
    assert_eq!(
        FArticle::query()
            .where_full_text(&["body"], "  ")
            .count()
            .unwrap(),
        0
    );

    // ordering
    let by_json = bulk().order_by_json("meta->order", "asc").get().unwrap();
    assert_eq!(by_json[0].title, "Bulk B");
    let latest = bulk().latest_by("published_at").first().unwrap().unwrap();
    assert_eq!(latest.title, "Bulk B");
    assert_eq!(
        bulk()
            .oldest_by("published_at")
            .first()
            .unwrap()
            .unwrap()
            .title,
        "Bulk A"
    );
    assert_eq!(FArticle::query().random(2).get().unwrap().len(), 2);
    assert!(
        FArticle::query()
            .in_random_order()
            .first()
            .unwrap()
            .is_some()
    );

    // pluck_keyed
    let titles: HashMap<i64, String> = bulk().pluck_keyed("id", "title").unwrap();
    assert_eq!(titles[&ids[0]], "Bulk A");

    // sum_if / count_if (FILTER)
    let all_total = bulk().sum("total").unwrap();
    let paid_total = bulk()
        .sum_if("total", |q| q.where_eq("paid", true))
        .unwrap();
    assert_eq!((all_total, paid_total), (150.0, 100.0));
    assert_eq!(bulk().count_if(|q| q.where_("total", ">", 60)).unwrap(), 1);

    // chunk_by_offset / lazy / cursor
    let total = FArticle::query().count().unwrap();
    let mut seen = 0;
    FArticle::query()
        .chunk_by_offset(2, |rows| {
            seen += rows.len() as u64;
            Ok(true)
        })
        .unwrap();
    assert_eq!(seen, total);
    let lazy: Vec<i64> = FArticle::query()
        .lazy(1)
        .map(|r| r.unwrap().id.unwrap())
        .collect();
    assert_eq!(lazy.len() as u64, total);
    assert!(lazy.windows(2).all(|w| w[0] < w[1]));
    let mut streamed = 0;
    FArticle::query()
        .cursor(1, |_a| {
            streamed += 1;
            Ok(true)
        })
        .unwrap();
    assert_eq!(streamed, total);
    let sqls = std::sync::Arc::new(Mutex::new(Vec::<String>::new()));
    let sq = sqls.clone();
    let lid = Db::listen(move |e| sq.lock().unwrap().push(e.sql.to_string()));
    let mut stopped = 0;
    Db::table("f_articles")
        .where_("total", ">", 0)
        .cursor(1, |_r| {
            stopped += 1;
            Ok(stopped < 2)
        })
        .unwrap();
    assert_eq!(stopped, 2, "cursor stops early");
    Db::forget_listener(lid);
    let sqls = sqls.lock().unwrap().clone();
    if dialect == Dialect::Postgres {
        assert!(
            sqls.iter().any(|q| q.starts_with("DECLARE orm_cur_")),
            "{sqls:?}"
        );
        assert!(sqls.iter().any(|q| q.starts_with("FETCH 1 FROM")));
        assert!(sqls.iter().any(|q| q.starts_with("CLOSE")));
    }

    // first_or_new (unsaved), to_json, paginate statics, sole
    let n = FVideo::first_or_new(&json!({"title": "Not yet"}), &json!({})).unwrap();
    assert!(n.id.is_none());
    assert_eq!(
        FVideo::query()
            .where_eq("title", "Not yet")
            .count()
            .unwrap(),
        0
    );
    let existing = FVideo::first_or_new(&json!({"title": "Clip"}), &json!({})).unwrap();
    assert!(existing.id.is_some());
    assert_eq!(existing.to_json()["title"], "Clip");
    assert_eq!(FArticle::paginate(1, 2).unwrap().data.len(), 2);
    assert!(FArticle::simple_paginate(1, 2).is_ok());
    assert!(FArticle::cursor_paginate(2, None).is_ok());

    // upsert_returning
    let conn = Db::get().unwrap();
    Schema::drop_if_exists(conn.as_executor(), "f_kv").unwrap();
    Schema::create(conn.as_executor(), "f_kv", |t| {
        t.id();
        t.string("k", 20).unique();
        t.integer("v");
    })
    .unwrap();
    let kv = Db::table("f_kv");
    kv.insert_many(&[json!({"k": "a", "v": 1})]).unwrap();
    let rows = kv
        .upsert_returning(
            &[json!({"k": "a", "v": 2}), json!({"k": "b", "v": 3})],
            &["k"],
            &["v"],
        )
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["v"], 2);
    assert_eq!(
        kv.clone().where_eq("k", "a").value("v").unwrap(),
        Some(json!(2))
    );

    // truncate resets the id sequence
    kv.truncate().unwrap();
    assert_eq!(kv.count().unwrap(), 0);
    let new_id = kv
        .insert_get_id(vec![("k".into(), "z".into()), ("v".into(), 0.into())], "id")
        .unwrap();
    assert_eq!(new_id, 1);

    // safety: per-query IN cap, join cap, raw fragments
    let many: Vec<i64> = (0..50).collect();
    assert!(
        FArticle::query()
            .max_in_list(10)
            .where_in("id", many.clone())
            .count()
            .is_err()
    );
    assert!(FArticle::query().where_in("id", many).count().is_ok());
    let mut q = Db::table("f_articles").max_joins(1);
    q = q.join("f_authors", "f_authors.id", "=", "f_articles.author_id");
    assert!(q.clone().count().is_ok());
    q = q.join("f_countries", "f_countries.id", "=", "f_authors.country_id");
    assert!(q.count().is_err(), "max_joins");
    assert!(
        Db::table("f_articles")
            .where_raw("1 = 1; DROP TABLE x", vec![])
            .count()
            .is_err()
    );
    assert!(
        Db::table("f_articles")
            .where_raw("1 = 1 --", vec![])
            .count()
            .is_err()
    );
    assert!(
        Db::table("f_articles")
            .where_raw("title <> 'a;b'", vec![])
            .count()
            .is_ok(),
        "`;` inside a literal is fine"
    );

    // dump() does not run
    let before = Db::stats().queries;
    let _ = Db::table("f_articles").where_eq("id", 1).dump();
    assert_eq!(Db::stats().queries, before);

    // where_fts5 (SQLite opt-in)
    match dialect {
        Dialect::Sqlite => {
            let ex = conn.as_executor();
            ex.execute_batch(
                "CREATE VIRTUAL TABLE f_articles_fts USING fts5(title, body, content='f_articles', content_rowid='id');\
                 INSERT INTO f_articles_fts(f_articles_fts) VALUES('rebuild');",
            )
            .unwrap();
            assert_eq!(
                FArticle::query()
                    .where_fts5("id", "f_articles_fts", "gamma")
                    .count()
                    .unwrap(),
                1
            );
        }
        Dialect::Postgres | Dialect::Mysql => {
            assert!(
                FArticle::query()
                    .where_fts5("id", "x", "y")
                    .count()
                    .is_err()
            );
        }
    }
    let _ = SqlValue::Null;
    let _ = Query::new("x");
}

fn migrations(conn: &dyn Connection, dialect: Dialect) {
    let m = migrator();
    let ran = m.run(conn).unwrap();
    assert_eq!(
        ran,
        [
            "2026_01_01_000000_owners",
            "2026_01_02_000000_items",
            "2026_01_03_000000_alter_items",
            "2026_01_04_000000_seeded"
        ],
        "sorted by name"
    );
    let ex = conn.as_executor();
    assert!(Schema::has_column(ex, "m_items", "qty").unwrap());
    assert!(Schema::has_column(ex, "m_items", "remark").unwrap());
    assert!(!Schema::has_column(ex, "m_items", "note").unwrap());
    assert!(
        !Schema::has_column(ex, "m_items", "code").unwrap(),
        "UNIQUE column dropped"
    );
    // the FK survived the (SQLite) rebuild
    if dialect == Dialect::Sqlite {
        ex.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    }
    let bad = Db::table("m_items").insert(vec![("owner_id".into(), 12345.into())]);
    assert!(matches!(bad, Err(OrmError::Constraint(_))), "{bad:?}");
    let owner = Db::table("m_owners")
        .insert_get_id(vec![("name".into(), "o".into())], "id")
        .unwrap();
    Db::table("m_items")
        .insert(vec![("owner_id".into(), SqlValue::from_json(&owner))])
        .unwrap();
    assert_eq!(table_count("m_items"), 1);

    let st = m.status_detailed(conn).unwrap();
    assert!(
        st.iter()
            .all(|s| s.applied && s.applied_at.is_some() && s.batch == Some(1))
    );
    let out = m.command(conn, &["migrate:status"]).unwrap();
    assert_eq!(out.lines.len(), 4, "{out}");
    assert!(out.lines[0].contains("batch 1"));

    // seeders
    m.command(conn, &["db:seed", "--class=LabelSeeder"])
        .unwrap();
    assert_eq!(table_count("m_seeded"), 2);
    assert!(m.command(conn, &["db:seed", "--class=Nope"]).is_err());
    assert!(m.command(conn, &["migrate:wat"]).is_err());

    // rollback the last batch, then refresh + seed
    m.rollback(conn).unwrap();
    assert!(!Schema::has_table(ex, "m_items").unwrap());
    let again = m.command(conn, &["migrate", "--seed"]).unwrap();
    assert!(!again.lines.is_empty());
    assert_eq!(table_count("m_seeded"), 2);
    assert!(Schema::has_column(ex, "m_items", "qty").unwrap());

    m.refresh(conn).unwrap();
    assert_eq!(table_count("m_seeded"), 0, "refresh does not seed");
    m.command(conn, &["migrate:refresh", "--seed"]).unwrap();
    assert_eq!(table_count("m_seeded"), 2);

    // reset rolls everything back
    let undone = m.reset(conn).unwrap();
    assert_eq!(undone.len(), 4);
    assert!(!Schema::has_table(ex, "m_owners").unwrap());
    assert!(m.status_detailed(conn).unwrap().iter().all(|s| !s.applied));

    // fresh drops *all* tables (dev only), then migrates
    m.command(conn, &["migrate:fresh", "--seed"]).unwrap();
    assert_eq!(table_count("m_seeded"), 2);
    assert!(
        !Schema::has_table(ex, "f_articles").unwrap(),
        "fresh dropped other tables"
    );
}

fn observability() {
    let hits = std::sync::Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let id = Db::listen(move |e| {
        assert!(!e.sql.is_empty());
        let _ = (e.params, e.elapsed, e.ok);
        h.fetch_add(1, Ordering::SeqCst);
    });
    Db::table("m_seeded").count().unwrap();
    Db::forget_listener(id);
    Db::table("m_seeded").count().unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    let slow = std::sync::Arc::new(AtomicUsize::new(0));
    let s = slow.clone();
    let sid = Db::on_slow_query(std::time::Duration::ZERO, move |_e| {
        s.fetch_add(1, Ordering::SeqCst);
    });
    Db::table("m_seeded").count().unwrap();
    Db::forget_listener(sid);
    assert!(slow.load(Ordering::SeqCst) >= 1);

    let st = Db::stats();
    assert!(st.queries > 50 && st.transactions > 0 && st.savepoints > 0 && st.rollbacks > 0);
    Db::set_statement_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
    Db::table("m_seeded").count().unwrap();
    Db::set_statement_timeout(None).unwrap();
}
