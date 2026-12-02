//! Relationships: definitions, eager loading (no N+1), existence queries
//! and pivot-table helpers.
//!
//! ```ignore
//! impl Model for Post {
//!     // ...
//!     fn relations() -> Vec<Relation> {
//!         vec![
//!             Relation::belongs_to::<User>("author", "user_id"),
//!             Relation::has_many::<Comment>("comments", "post_id"),
//!             Relation::belongs_to_many::<Tag>("tags", "post_tag", "post_id", "tag_id").with_pivot(&["role"]),
//!         ]
//!     }
//! }
//!
//! // struct Post { ..., #[serde(default, skip_serializing_if = "Option::is_none")] comments: Option<Vec<Comment>> }
//! let posts = Post::query().with(&["author", "comments.author", "tags"]).get()?;   // 4 queries total
//! ```
//!
//! Eager loading works on rows before they are deserialised: the related
//! rows are attached under the relation name, so a struct field with that
//! name (usually `Option<Vec<R>>` / `Option<R>` with `#[serde(default)]`)
//! receives them. Relation keys and `<name>_count` keys are never written
//! back by `save()`.

use crate::conn::Executor;
use crate::error::{OrmError, OrmResult};
use crate::model::Model;
use crate::query::{Agg, Joiner, Query, SubSelect};
use crate::value::{Row, SqlValue};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::Arc;

/// A constraint applied to an eager load or an existence query.
pub type Constraint = Arc<dyn Fn(Query) -> Query + Send + Sync>;

/// Batch size for `WHERE key IN (...)` during eager loading.
const EAGER_CHUNK: usize = 1000;

/// What we need to know about the related model, captured as plain data and
/// function pointers so relations can be nested and recursive.
#[derive(Clone, Copy)]
pub(crate) struct RelatedMeta {
    pub table: &'static str,
    pub pk: &'static str,
    pub soft: bool,
    pub hidden: &'static [&'static str],
    pub cast: fn(&mut Row),
    pub relations: fn() -> Vec<Relation>,
    pub scope: fn(Query) -> Query,
}

impl std::fmt::Debug for RelatedMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelatedMeta")
            .field("table", &self.table)
            .finish()
    }
}

impl RelatedMeta {
    fn of<R: Model>() -> Self {
        RelatedMeta {
            table: R::TABLE,
            pk: R::PRIMARY_KEY,
            soft: R::SOFT_DELETES,
            hidden: R::HIDDEN,
            cast: R::cast_row,
            relations: R::relations,
            scope: R::global_scope,
        }
    }

    /// A query on the related table: soft-delete filter, the user's
    /// constraint, then the related model's global scope, each grouped.
    fn base(&self, constraint: Option<&Constraint>) -> Query {
        let mut q = Query::new(self.table);
        if self.soft {
            q = q.soft_deletes("deleted_at");
        }
        if let Some(c) = constraint {
            q = c(q).grouped();
        }
        q.with_scope(self.scope)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Kind {
    HasMany {
        foreign_key: &'static str,
        local_key: &'static str,
    },
    HasOne {
        foreign_key: &'static str,
        local_key: &'static str,
    },
    BelongsTo {
        foreign_key: &'static str,
        owner_key: &'static str,
    },
    BelongsToMany {
        pivot: &'static str,
        foreign_pivot_key: &'static str,
        related_pivot_key: &'static str,
        parent_key: &'static str,
        related_key: &'static str,
        pivot_columns: &'static [&'static str],
        pivot_timestamps: bool,
    },
    HasManyThrough {
        through: &'static str,
        first_key: &'static str,
        second_key: &'static str,
        local_key: &'static str,
        through_key: &'static str,
        /// `has_one_through`: a single row instead of a list
        one: bool,
    },
    /// `comments.commentable_type = '<parent morph name>' AND
    /// comments.commentable_id = parent.id`
    MorphMany {
        type_col: String,
        id_col: String,
        type_value: &'static str,
        local_key: &'static str,
        one: bool,
    },
    /// The inverse: `comment.commentable` is a Post or a Video, chosen by
    /// `commentable_type`.
    MorphTo {
        type_col: String,
        id_col: String,
        targets: Vec<(&'static str, RelatedMeta)>,
    },
}

/// One relationship of a model. Build with the constructors and return the
/// list from `Model::relations()`.
#[derive(Clone)]
pub struct Relation {
    pub(crate) name: &'static str,
    pub(crate) kind: Kind,
    pub(crate) meta: RelatedMeta,
}

impl std::fmt::Debug for Relation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relation")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("related", &self.meta.table)
            .finish()
    }
}

impl Relation {
    /// `posts.user_id -> users.id`, seen from `User`: `has_many::<Post>("posts", "user_id")`.
    pub fn has_many<R: Model>(name: &'static str, foreign_key: &'static str) -> Self {
        Relation {
            name,
            kind: Kind::HasMany {
                foreign_key,
                local_key: "id",
            },
            meta: RelatedMeta::of::<R>(),
        }
    }

    pub fn has_one<R: Model>(name: &'static str, foreign_key: &'static str) -> Self {
        Relation {
            name,
            kind: Kind::HasOne {
                foreign_key,
                local_key: "id",
            },
            meta: RelatedMeta::of::<R>(),
        }
    }

    /// Seen from `Post`: `belongs_to::<User>("author", "user_id")`.
    pub fn belongs_to<R: Model>(name: &'static str, foreign_key: &'static str) -> Self {
        Relation {
            name,
            kind: Kind::BelongsTo {
                foreign_key,
                owner_key: R::PRIMARY_KEY,
            },
            meta: RelatedMeta::of::<R>(),
        }
    }

    /// Many-to-many through a pivot table:
    /// `belongs_to_many::<Tag>("tags", "post_tag", "post_id", "tag_id")`.
    pub fn belongs_to_many<R: Model>(
        name: &'static str,
        pivot: &'static str,
        foreign_pivot_key: &'static str,
        related_pivot_key: &'static str,
    ) -> Self {
        Relation {
            name,
            kind: Kind::BelongsToMany {
                pivot,
                foreign_pivot_key,
                related_pivot_key,
                parent_key: "id",
                related_key: R::PRIMARY_KEY,
                pivot_columns: &[],
                pivot_timestamps: false,
            },
            meta: RelatedMeta::of::<R>(),
        }
    }

    /// `Country -> users(country_id) -> posts(user_id)`, seen from `Country`:
    /// `has_many_through::<Post>("posts", "users", "country_id", "user_id")`.
    pub fn has_many_through<R: Model>(
        name: &'static str,
        through: &'static str,
        first_key: &'static str,
        second_key: &'static str,
    ) -> Self {
        Relation {
            name,
            kind: Kind::HasManyThrough {
                through,
                first_key,
                second_key,
                local_key: "id",
                through_key: "id",
                one: false,
            },
            meta: RelatedMeta::of::<R>(),
        }
    }

    /// `Country -> users(country_id) -> profile(user_id)`, one row:
    /// `has_one_through::<Profile>("profile", "users", "country_id", "user_id")`.
    pub fn has_one_through<R: Model>(
        name: &'static str,
        through: &'static str,
        first_key: &'static str,
        second_key: &'static str,
    ) -> Self {
        let mut r = Self::has_many_through::<R>(name, through, first_key, second_key);
        if let Kind::HasManyThrough { one, .. } = &mut r.kind {
            *one = true;
        }
        r
    }

    /// Polymorphic one-to-many, seen from the parent `P` (usually `Self`):
    /// `Relation::morph_many::<Self, Comment>("comments", "commentable")`
    /// uses `comments.commentable_type = P::MORPH_NAME` and
    /// `comments.commentable_id = P.id`.
    pub fn morph_many<P: Model, R: Model>(name: &'static str, morph: &'static str) -> Self {
        Relation {
            name,
            kind: Kind::MorphMany {
                type_col: format!("{morph}_type"),
                id_col: format!("{morph}_id"),
                type_value: P::MORPH_NAME,
                local_key: P::PRIMARY_KEY,
                one: false,
            },
            meta: RelatedMeta::of::<R>(),
        }
    }

    /// Polymorphic one-to-one (`morph_many` returning a single row).
    pub fn morph_one<P: Model, R: Model>(name: &'static str, morph: &'static str) -> Self {
        let mut r = Self::morph_many::<P, R>(name, morph);
        if let Kind::MorphMany { one, .. } = &mut r.kind {
            *one = true;
        }
        r
    }

    /// The inverse of `morph_many` / `morph_one`, seen from the child:
    /// `Relation::morph_to("commentable", "commentable").morph_type::<Post>().morph_type::<Video>()`.
    /// Every possible parent type must be listed (rows of other types load
    /// as `null`), so a client-controlled `*_type` can never reach an
    /// arbitrary table.
    pub fn morph_to(name: &'static str, morph: &'static str) -> Self {
        Relation {
            name,
            kind: Kind::MorphTo {
                type_col: format!("{morph}_type"),
                id_col: format!("{morph}_id"),
                targets: Vec::new(),
            },
            meta: RelatedMeta {
                table: "",
                pk: "id",
                soft: false,
                hidden: &[],
                cast: |_| {},
                relations: Vec::new,
                scope: |q| q,
            },
        }
    }

    /// A possible target of a `morph_to` (stored as `R::MORPH_NAME`).
    pub fn morph_type<R: Model>(mut self) -> Self {
        if let Kind::MorphTo { targets, .. } = &mut self.kind {
            targets.push((R::MORPH_NAME, RelatedMeta::of::<R>()));
        }
        self
    }

    /// The parent's key column when it is not `id` (has_many / has_one /
    /// has_many_through / belongs_to_many).
    pub fn local_key(mut self, key: &'static str) -> Self {
        match &mut self.kind {
            Kind::HasMany { local_key, .. }
            | Kind::HasOne { local_key, .. }
            | Kind::HasManyThrough { local_key, .. }
            | Kind::MorphMany { local_key, .. } => *local_key = key,
            Kind::BelongsToMany { parent_key, .. } => *parent_key = key,
            Kind::BelongsTo { .. } | Kind::MorphTo { .. } => {}
        }
        self
    }

    /// The related model's key column a `belongs_to` points at.
    pub fn owner_key(mut self, key: &'static str) -> Self {
        if let Kind::BelongsTo { owner_key, .. } = &mut self.kind {
            *owner_key = key;
        }
        self
    }

    /// Extra pivot columns to return under `"pivot"` on each related row:
    /// `.with_pivot(&["role", "created_at"])`.
    pub fn with_pivot(mut self, cols: &'static [&'static str]) -> Self {
        if let Kind::BelongsToMany { pivot_columns, .. } = &mut self.kind {
            *pivot_columns = cols;
        }
        self
    }

    /// Fill `created_at` / `updated_at` on the pivot table in `attach`.
    pub fn with_timestamps(mut self) -> Self {
        if let Kind::BelongsToMany {
            pivot_timestamps, ..
        } = &mut self.kind
        {
            *pivot_timestamps = true;
        }
        self
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn related_table(&self) -> &'static str {
        self.meta.table
    }

    /// The parent column whose value identifies the related rows.
    pub(crate) fn parent_key(&self) -> &str {
        match &self.kind {
            Kind::HasMany { local_key, .. }
            | Kind::HasOne { local_key, .. }
            | Kind::HasManyThrough { local_key, .. }
            | Kind::MorphMany { local_key, .. } => local_key,
            Kind::BelongsTo { foreign_key, .. } => foreign_key,
            Kind::BelongsToMany { parent_key, .. } => parent_key,
            Kind::MorphTo { id_col, .. } => id_col,
        }
    }

    /// Correlated sub-query matching related rows of the outer `parent`
    /// table (for `where_has`, `with_count`, ...).
    pub(crate) fn existence_query(&self, parent: &str, constraint: Option<&Constraint>) -> Query {
        if let Kind::MorphTo { .. } = self.kind {
            let mut q = Query::new("_morph");
            q.fail(OrmError::Invalid(format!(
                "`{}` is a morph_to relation: use where_has_morph",
                self.name
            )));
            return q;
        }
        let rt = self.meta.table;
        // self-referencing relation: give the inner table an alias
        let mut q = self.meta.base(constraint);
        let inner = if rt == parent {
            q = q.alias("_rel");
            "_rel".to_string()
        } else {
            rt.to_string()
        };
        match &self.kind {
            Kind::HasMany {
                foreign_key,
                local_key,
            }
            | Kind::HasOne {
                foreign_key,
                local_key,
            } => q.where_column(
                &format!("{inner}.{foreign_key}"),
                "=",
                &format!("{parent}.{local_key}"),
            ),
            Kind::BelongsTo {
                foreign_key,
                owner_key,
            } => q.where_column(
                &format!("{inner}.{owner_key}"),
                "=",
                &format!("{parent}.{foreign_key}"),
            ),
            Kind::BelongsToMany {
                pivot,
                foreign_pivot_key,
                related_pivot_key,
                parent_key,
                related_key,
                ..
            } => q
                .join(
                    pivot,
                    &format!("{pivot}.{related_pivot_key}"),
                    "=",
                    &format!("{inner}.{related_key}"),
                )
                .where_column(
                    &format!("{pivot}.{foreign_pivot_key}"),
                    "=",
                    &format!("{parent}.{parent_key}"),
                ),
            Kind::MorphMany {
                type_col,
                id_col,
                type_value,
                local_key,
                ..
            } => q
                .where_eq(&format!("{inner}.{type_col}"), *type_value)
                .where_column(
                    &format!("{inner}.{id_col}"),
                    "=",
                    &format!("{parent}.{local_key}"),
                ),
            Kind::MorphTo { .. } => unreachable!("handled above"),
            Kind::HasManyThrough {
                through,
                first_key,
                second_key,
                local_key,
                through_key,
                ..
            } => q
                .join(
                    through,
                    &format!("{through}.{through_key}"),
                    "=",
                    &format!("{inner}.{second_key}"),
                )
                .where_column(
                    &format!("{through}.{first_key}"),
                    "=",
                    &format!("{parent}.{local_key}"),
                ),
        }
    }
}

pub(crate) fn find_relation(rels: &[Relation], name: &str, table: &str) -> OrmResult<Relation> {
    rels.iter()
        .find(|r| r.name == name)
        .cloned()
        .ok_or_else(|| OrmError::Invalid(format!("`{table}` has no relation `{name}`")))
}

/// `where_has` / `doesnt_have` on a parent query.
pub(crate) fn add_has(
    q: Query,
    rels: &[Relation],
    parent: &str,
    name: &str,
    constraint: Option<Constraint>,
    negate: bool,
    joiner: Joiner,
) -> Query {
    match find_relation(rels, name, parent) {
        Ok(rel) => q.add_exists(
            joiner,
            rel.existence_query(parent, constraint.as_ref()),
            negate,
        ),
        Err(e) => {
            let mut q = q;
            q.fail(e);
            q
        }
    }
}

/// `where_has_morph("commentable", &["post"], |q| ...)`: rows whose
/// polymorphic parent is one of `types` (all registered types when empty)
/// and matches the constraint.
pub(crate) fn add_has_morph(
    q: Query,
    rels: &[Relation],
    parent: &str,
    name: &str,
    types: &[&str],
    constraint: Option<Constraint>,
    joiner: Joiner,
) -> Query {
    let rel = match find_relation(rels, name, parent) {
        Ok(r) => r,
        Err(e) => {
            let mut q = q;
            q.fail(e);
            return q;
        }
    };
    let Kind::MorphTo {
        type_col,
        id_col,
        targets,
    } = &rel.kind
    else {
        let mut q = q;
        q.fail(OrmError::Invalid(format!(
            "`{name}` is not a morph_to relation"
        )));
        return q;
    };
    let mut group = Query::new("_group");
    let mut any = false;
    for (tv, meta) in targets {
        if !types.is_empty() && !types.contains(tv) {
            continue;
        }
        any = true;
        let mut sub = meta.base(constraint.as_ref());
        let inner = if meta.table == parent {
            sub = sub.alias("_rel");
            "_rel".to_string()
        } else {
            meta.table.to_string()
        };
        let sub = sub.where_column(
            &format!("{inner}.{}", meta.pk),
            "=",
            &format!("{parent}.{id_col}"),
        );
        let tcol = format!("{parent}.{type_col}");
        group =
            group.or_where_group(|g| g.where_eq(&tcol, *tv).add_exists(Joiner::And, sub, false));
    }
    if !any {
        // no allowed type: matches nothing
        group = group.where_raw("1 = 0", Vec::new());
    }
    match joiner {
        Joiner::And => q.where_group(|_| group),
        Joiner::Or => q.or_where_group(|_| group),
    }
}

/// `with_count` / `with_sum` / ... on a parent query.
pub(crate) fn add_aggregate(
    q: Query,
    rels: &[Relation],
    parent: &str,
    name: &str,
    agg: Agg,
    col: Option<&str>,
    constraint: Option<Constraint>,
) -> Query {
    match find_relation(rels, name, parent) {
        Ok(rel) => {
            let alias = match col {
                None => format!("{name}_count"),
                Some(c) => format!("{name}_{}_{c}", agg.name()),
            };
            let sub = rel.existence_query(parent, constraint.as_ref());
            let col = col.map(|c| {
                format!(
                    "{}.{c}",
                    if rel.meta.table == parent {
                        "_rel"
                    } else {
                        rel.meta.table
                    }
                )
            });
            q.select_sub(sub, SubSelect::Agg(agg, col), alias)
        }
        Err(e) => {
            let mut q = q;
            q.fail(e);
            q
        }
    }
}

/// `with_exists`: adds `EXISTS (...) AS "<name>_exists"`.
pub(crate) fn add_exists_select(q: Query, rels: &[Relation], parent: &str, name: &str) -> Query {
    match find_relation(rels, name, parent) {
        Ok(rel) => q.select_sub(
            rel.existence_query(parent, None),
            SubSelect::Exists,
            format!("{name}_exists"),
        ),
        Err(e) => {
            let mut q = q;
            q.fail(e);
            q
        }
    }
}

// ----------------------------------------------------------------------
// eager loading
// ----------------------------------------------------------------------

/// A requested eager load: `"comments.author"` plus an optional constraint
/// for its last segment.
#[derive(Clone)]
pub(crate) struct With {
    pub path: String,
    pub constraint: Option<Constraint>,
}

/// Value -> comparable key (`5` and `"5"` match, as they do in SQL).
fn key_of(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(match n.as_i64() {
            Some(i) => i.to_string(),
            None => n.to_string(),
        }),
        Value::Bool(b) => Some(if *b { "1" } else { "0" }.to_string()),
        other => Some(other.to_string()),
    }
}

fn collect_keys(rows: &[Row], col: &str) -> Vec<SqlValue> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for r in rows {
        if let Some(v) = r.get(col)
            && let Some(k) = key_of(v)
            && seen.insert(k)
        {
            out.push(SqlValue::from_json(v));
        }
    }
    out
}

/// `SELECT related WHERE col IN (keys)`, in chunks.
fn fetch_in(
    ex: &dyn Executor,
    base: &Query,
    col: &str,
    keys: &[SqlValue],
    pk: &str,
) -> OrmResult<Vec<Row>> {
    let mut out = Vec::new();
    let base = if base.has_orders() {
        base.clone()
    } else {
        base.clone().order_by(pk, "asc")
    };
    for chunk in keys.chunks(EAGER_CHUNK) {
        out.extend(
            base.clone()
                .where_in(col, chunk.iter().cloned())
                .get_on(ex)?,
        );
    }
    Ok(out)
}

pub(crate) fn eager_load(
    ex: &dyn Executor,
    rows: &mut [Row],
    rels: &[Relation],
    table: &str,
    with: &[With],
) -> OrmResult<()> {
    if rows.is_empty() || with.is_empty() {
        return Ok(());
    }
    // group "a", "a.b", "a.c" under "a"
    let mut groups: Vec<(String, Option<Constraint>, Vec<With>)> = Vec::new();
    for w in with {
        let (first, rest) = match w.path.split_once('.') {
            Some((f, r)) => (f.to_string(), Some(r.to_string())),
            None => (w.path.clone(), None),
        };
        let idx = match groups.iter().position(|g| g.0 == first) {
            Some(i) => i,
            None => {
                groups.push((first, None, Vec::new()));
                groups.len() - 1
            }
        };
        match rest {
            None => {
                if w.constraint.is_some() {
                    groups[idx].1 = w.constraint.clone();
                }
            }
            Some(r) => groups[idx].2.push(With {
                path: r,
                constraint: w.constraint.clone(),
            }),
        }
    }
    for (name, constraint, nested) in groups {
        let rel = find_relation(rels, &name, table)?;
        load_relation(ex, rows, &rel, constraint.as_ref(), &nested)?;
    }
    Ok(())
}

fn finish_related(
    ex: &dyn Executor,
    rel: &Relation,
    related: &mut [Row],
    nested: &[With],
) -> OrmResult<()> {
    eager_load(ex, related, &(rel.meta.relations)(), rel.meta.table, nested)?;
    for r in related.iter_mut() {
        (rel.meta.cast)(r);
    }
    Ok(())
}

fn load_relation(
    ex: &dyn Executor,
    rows: &mut [Row],
    rel: &Relation,
    constraint: Option<&Constraint>,
    nested: &[With],
) -> OrmResult<()> {
    let meta = rel.meta;
    let base = meta.base(constraint);
    match &rel.kind {
        Kind::HasMany {
            foreign_key,
            local_key,
        }
        | Kind::HasOne {
            foreign_key,
            local_key,
        } => {
            let keys = collect_keys(rows, local_key);
            let mut related = fetch_in(ex, &base, foreign_key, &keys, meta.pk)?;
            finish_related(ex, rel, &mut related, nested)?;
            let mut by: HashMap<String, Vec<Value>> = HashMap::new();
            for r in related {
                if let Some(k) = r.get(*foreign_key).and_then(key_of) {
                    by.entry(k).or_default().push(Value::Object(r));
                }
            }
            let one = matches!(rel.kind, Kind::HasOne { .. });
            for row in rows.iter_mut() {
                let list = row
                    .get(*local_key)
                    .and_then(key_of)
                    .and_then(|k| by.get(&k))
                    .cloned()
                    .unwrap_or_default();
                let v = if one {
                    list.into_iter().next().unwrap_or(Value::Null)
                } else {
                    Value::Array(list)
                };
                row.insert(rel.name.to_string(), v);
            }
        }
        Kind::BelongsTo {
            foreign_key,
            owner_key,
        } => {
            let keys = collect_keys(rows, foreign_key);
            let mut related = fetch_in(ex, &base, owner_key, &keys, meta.pk)?;
            finish_related(ex, rel, &mut related, nested)?;
            let by: HashMap<String, Value> = related
                .into_iter()
                .filter_map(|r| Some((r.get(*owner_key).and_then(key_of)?, Value::Object(r))))
                .collect();
            for row in rows.iter_mut() {
                let v = row
                    .get(*foreign_key)
                    .and_then(key_of)
                    .and_then(|k| by.get(&k))
                    .cloned()
                    .unwrap_or(Value::Null);
                row.insert(rel.name.to_string(), v);
            }
        }
        Kind::BelongsToMany {
            pivot,
            foreign_pivot_key,
            related_pivot_key,
            parent_key,
            related_key,
            pivot_columns,
            ..
        } => {
            let keys = collect_keys(rows, parent_key);
            let mut cols: Vec<&str> = vec![foreign_pivot_key, related_pivot_key];
            cols.extend(pivot_columns.iter().copied());
            let pq = Query::new(pivot).select(cols);
            let mut pivots = Vec::new();
            for chunk in keys.chunks(EAGER_CHUNK) {
                pivots.extend(
                    pq.clone()
                        .where_in(foreign_pivot_key, chunk.iter().cloned())
                        .get_on(ex)?,
                );
            }
            let rkeys = collect_keys(&pivots, related_pivot_key);
            let mut related = fetch_in(ex, &base, related_key, &rkeys, meta.pk)?;
            finish_related(ex, rel, &mut related, nested)?;
            let by_id: HashMap<String, Row> = related
                .into_iter()
                .filter_map(|r| Some((r.get(*related_key).and_then(key_of)?, r)))
                .collect();
            let mut by_parent: HashMap<String, Vec<Value>> = HashMap::new();
            for p in pivots {
                let (Some(pk), Some(rk)) = (
                    p.get(*foreign_pivot_key).and_then(key_of),
                    p.get(*related_pivot_key).and_then(key_of),
                ) else {
                    continue;
                };
                if let Some(r) = by_id.get(&rk) {
                    let mut r = r.clone();
                    r.insert("pivot".into(), Value::Object(p));
                    by_parent.entry(pk).or_default().push(Value::Object(r));
                }
            }
            for row in rows.iter_mut() {
                let list = row
                    .get(*parent_key)
                    .and_then(key_of)
                    .and_then(|k| by_parent.get(&k))
                    .cloned()
                    .unwrap_or_default();
                row.insert(rel.name.to_string(), Value::Array(list));
            }
        }
        Kind::MorphMany {
            type_col,
            id_col,
            type_value,
            local_key,
            one,
        } => {
            let keys = collect_keys(rows, local_key);
            let base = base.where_eq(type_col, *type_value);
            let mut related = fetch_in(ex, &base, id_col, &keys, meta.pk)?;
            finish_related(ex, rel, &mut related, nested)?;
            let mut by: HashMap<String, Vec<Value>> = HashMap::new();
            for r in related {
                if let Some(k) = r.get(id_col.as_str()).and_then(key_of) {
                    by.entry(k).or_default().push(Value::Object(r));
                }
            }
            for row in rows.iter_mut() {
                let list = row
                    .get(*local_key)
                    .and_then(key_of)
                    .and_then(|k| by.get(&k))
                    .cloned()
                    .unwrap_or_default();
                let v = if *one {
                    list.into_iter().next().unwrap_or(Value::Null)
                } else {
                    Value::Array(list)
                };
                row.insert(rel.name.to_string(), v);
            }
        }
        Kind::MorphTo {
            type_col,
            id_col,
            targets,
        } => {
            // (type, id) -> row, one query per type present
            let mut found: HashMap<(String, String), Value> = HashMap::new();
            for (tv, tmeta) in targets {
                let of_type: Vec<Row> = rows
                    .iter()
                    .filter(|r| r.get(type_col.as_str()).and_then(|v| v.as_str()) == Some(tv))
                    .cloned()
                    .collect();
                if of_type.is_empty() {
                    continue;
                }
                let keys = collect_keys(&of_type, id_col);
                let tbase = tmeta.base(constraint);
                let mut related = fetch_in(ex, &tbase, tmeta.pk, &keys, tmeta.pk)?;
                // nested loads only for types that have that relation
                let trels = (tmeta.relations)();
                let applicable: Vec<With> = nested
                    .iter()
                    .filter(|w| {
                        let first = w.path.split('.').next().unwrap_or("");
                        trels.iter().any(|r| r.name == first)
                    })
                    .cloned()
                    .collect();
                eager_load(ex, &mut related, &trels, tmeta.table, &applicable)?;
                for r in related.iter_mut() {
                    (tmeta.cast)(r);
                }
                for r in related {
                    if let Some(k) = r.get(tmeta.pk).and_then(key_of) {
                        found.insert((tv.to_string(), k), Value::Object(r));
                    }
                }
            }
            for row in rows.iter_mut() {
                let t = row
                    .get(type_col.as_str())
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                let v = row
                    .get(id_col.as_str())
                    .and_then(key_of)
                    .and_then(|k| found.get(&(t, k)))
                    .cloned()
                    .unwrap_or(Value::Null);
                row.insert(rel.name.to_string(), v);
            }
        }
        Kind::HasManyThrough {
            through,
            first_key,
            second_key,
            local_key,
            through_key,
            one,
        } => {
            let keys = collect_keys(rows, local_key);
            let tq = Query::new(through).select([*through_key, *first_key]);
            let mut mids = Vec::new();
            for chunk in keys.chunks(EAGER_CHUNK) {
                mids.extend(
                    tq.clone()
                        .where_in(first_key, chunk.iter().cloned())
                        .get_on(ex)?,
                );
            }
            let mid_to_parent: HashMap<String, String> = mids
                .iter()
                .filter_map(|m| {
                    Some((
                        m.get(*through_key).and_then(key_of)?,
                        m.get(*first_key).and_then(key_of)?,
                    ))
                })
                .collect();
            let tkeys = collect_keys(&mids, through_key);
            let mut related = fetch_in(ex, &base, second_key, &tkeys, meta.pk)?;
            finish_related(ex, rel, &mut related, nested)?;
            let mut by_parent: HashMap<String, Vec<Value>> = HashMap::new();
            for r in related {
                if let Some(parent) = r
                    .get(*second_key)
                    .and_then(key_of)
                    .and_then(|k| mid_to_parent.get(&k))
                {
                    by_parent
                        .entry(parent.clone())
                        .or_default()
                        .push(Value::Object(r));
                }
            }
            for row in rows.iter_mut() {
                let list = row
                    .get(*local_key)
                    .and_then(key_of)
                    .and_then(|k| by_parent.get(&k))
                    .cloned()
                    .unwrap_or_default();
                let v = if *one {
                    list.into_iter().next().unwrap_or(Value::Null)
                } else {
                    Value::Array(list)
                };
                row.insert(rel.name.to_string(), v);
            }
        }
    }
    Ok(())
}

/// Remove `HIDDEN` columns, recursively through loaded relations.
pub(crate) fn strip_hidden(v: &mut Value, hidden: &[&str], rels: &[Relation]) {
    match v {
        Value::Object(m) => {
            for h in hidden {
                m.remove(*h);
            }
            for r in rels {
                let meta = match &r.kind {
                    Kind::MorphTo {
                        type_col, targets, ..
                    } => {
                        let t = m.get(type_col.as_str()).and_then(|v| v.as_str());
                        match targets.iter().find(|(tv, _)| Some(*tv) == t) {
                            Some((_, meta)) => *meta,
                            None => continue,
                        }
                    }
                    _ => r.meta,
                };
                if let Some(child) = m.get_mut(r.name) {
                    let child_rels = (meta.relations)();
                    strip_hidden(child, meta.hidden, &child_rels);
                }
            }
        }
        Value::Array(a) => {
            for x in a {
                strip_hidden(x, hidden, rels);
            }
        }
        _ => {}
    }
}

/// Keys that are relation data, not columns (never written by `save`).
pub(crate) fn non_column_keys(rels: &[Relation], m: &mut Map<String, Value>) {
    for r in rels {
        m.remove(r.name);
        m.remove(&format!("{}_count", r.name));
        let aggs: Vec<String> = ["sum", "avg", "min", "max"]
            .iter()
            .map(|a| format!("{}_{a}_", r.name))
            .collect();
        m.retain(|k, _| !aggs.iter().any(|p| k.starts_with(p.as_str())));
    }
    m.remove("pivot");
}

/// Result of `sync`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SyncResult {
    pub attached: Vec<i64>,
    pub detached: Vec<i64>,
}
