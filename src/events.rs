//! Model lifecycle events: observers (Laravel's `Model::observe`), `boot()`
//! and per-event counters.
//!
//! Order of events, as in Laravel:
//!
//! * create: `saving` -> `creating` -> INSERT -> `created` -> `saved`
//! * update: `saving` -> `updating` -> UPDATE -> `updated` -> `saved`
//! * delete: `deleting` -> DELETE / soft delete -> `deleted`
//! * restore: `restoring` -> UPDATE -> `restored`
//!
//! For every event the model's own hook method (`Model::creating`, ...) runs
//! first, then each registered observer in registration order. Any of them
//! may return an error to abort the write (inside a transaction everything
//! is rolled back).

use crate::conn::Executor;
use crate::error::OrmResult;
use crate::model::Model;
use serde_json::{Map, Value};
use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, RwLock};

/// A model lifecycle event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ModelEvent {
    Creating,
    Created,
    Updating,
    Updated,
    Saving,
    Saved,
    Deleting,
    Deleted,
    Restoring,
    Restored,
}

impl ModelEvent {
    pub const ALL: [ModelEvent; 10] = [
        ModelEvent::Creating,
        ModelEvent::Created,
        ModelEvent::Updating,
        ModelEvent::Updated,
        ModelEvent::Saving,
        ModelEvent::Saved,
        ModelEvent::Deleting,
        ModelEvent::Deleted,
        ModelEvent::Restoring,
        ModelEvent::Restored,
    ];

    pub fn name(self) -> &'static str {
        match self {
            ModelEvent::Creating => "creating",
            ModelEvent::Created => "created",
            ModelEvent::Updating => "updating",
            ModelEvent::Updated => "updated",
            ModelEvent::Saving => "saving",
            ModelEvent::Saved => "saved",
            ModelEvent::Deleting => "deleting",
            ModelEvent::Deleted => "deleted",
            ModelEvent::Restoring => "restoring",
            ModelEvent::Restored => "restored",
        }
    }

    /// How often this event fired (all models) since start or
    /// [`ModelEvent::reset_counters`]. A debugging aid.
    pub fn fired(self) -> u64 {
        lock(&FIRED)
            .iter()
            .filter(|((_, e), _)| *e == self)
            .map(|(_, n)| *n)
            .sum()
    }

    /// How often this event fired for one table.
    pub fn fired_for(self, table: &str) -> u64 {
        lock(&FIRED)
            .iter()
            .filter(|((t, e), _)| *e == self && *t == table)
            .map(|(_, n)| *n)
            .sum()
    }

    /// Every `(table, event) -> count`.
    pub fn counters() -> HashMap<(&'static str, ModelEvent), u64> {
        lock(&FIRED).clone()
    }

    pub fn reset_counters() {
        lock(&FIRED).clear();
    }
}

/// Receives the lifecycle events of model `M`. Implement only what you
/// need; register with `M::observe(MyObserver)`.
///
/// ```ignore
/// struct AuditPosts;
/// impl ModelObserver<Post> for AuditPosts {
///     fn created(&self, post: &Post, ex: &dyn Executor) -> OrmResult<()> {
///         Query::new("audit").insert_on(ex, vec![("post_id".into(), post.id.into())])?;
///         Ok(())
///     }
/// }
/// Post::observe(AuditPosts);
/// ```
#[allow(unused_variables)]
pub trait ModelObserver<M: Model>: Send + Sync + 'static {
    /// Before INSERT or UPDATE; `attrs` are the columns about to be written.
    fn saving(&self, attrs: &mut Map<String, Value>, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn saved(&self, model: &M, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn creating(&self, attrs: &mut Map<String, Value>, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn created(&self, model: &M, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn updating(
        &self,
        model: &M,
        changes: &mut Map<String, Value>,
        ex: &dyn Executor,
    ) -> OrmResult<()> {
        Ok(())
    }
    fn updated(&self, model: &M, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn deleting(&self, model: &M, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn deleted(&self, model: &M, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn restoring(&self, model: &M, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
    fn restored(&self, model: &M, ex: &dyn Executor) -> OrmResult<()> {
        Ok(())
    }
}

type Erased = Arc<dyn Any + Send + Sync>;

static OBSERVERS: LazyLock<RwLock<HashMap<TypeId, Vec<Erased>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));
static BOOTED: LazyLock<RwLock<HashSet<TypeId>>> = LazyLock::new(|| RwLock::new(HashSet::new()));
static FIRED: LazyLock<Mutex<HashMap<(&'static str, ModelEvent), u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

thread_local! {
    static MUTED: RefCell<HashMap<TypeId, usize>> = RefCell::new(HashMap::new());
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

static BOOT_LOCK: Mutex<()> = Mutex::new(());

thread_local! {
    /// Models whose `boot()` is running on this thread (re-entrancy).
    static BOOTING: RefCell<HashSet<TypeId>> = RefCell::new(HashSet::new());
}

/// Call `M::boot()` the first time `M` is used (once per process). Other
/// threads wait until it has finished, so no write can slip past an
/// observer that `boot()` registers. `boot()` may itself use models.
pub(crate) fn ensure_booted<M: Model>() {
    let id = TypeId::of::<M>();
    if BOOTED
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .contains(&id)
    {
        return;
    }
    if BOOTING.with(|b| b.borrow().contains(&id)) {
        return; // M::boot() is using M
    }
    let nested = BOOTING.with(|b| !b.borrow().is_empty());
    // a boot() that touches another model already holds the lock
    let _g = if nested { None } else { Some(lock(&BOOT_LOCK)) };
    if BOOTED
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .contains(&id)
    {
        return;
    }
    struct Done(TypeId);
    impl Drop for Done {
        fn drop(&mut self) {
            BOOTING.with(|b| b.borrow_mut().remove(&self.0));
            BOOTED
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(self.0);
        }
    }
    BOOTING.with(|b| b.borrow_mut().insert(id));
    let _done = Done(id);
    M::boot();
}

pub(crate) fn register<M: Model>(obs: Arc<dyn ModelObserver<M>>) {
    let erased: Erased = Arc::new(obs);
    OBSERVERS
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .entry(TypeId::of::<M>())
        .or_default()
        .push(erased);
}

pub(crate) fn forget<M: Model>() {
    OBSERVERS
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&TypeId::of::<M>());
}

pub(crate) fn observers<M: Model>() -> Vec<Arc<dyn ModelObserver<M>>> {
    if MUTED.with(|m| m.borrow().get(&TypeId::of::<M>()).copied().unwrap_or(0) > 0) {
        return Vec::new();
    }
    OBSERVERS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&TypeId::of::<M>())
        .map(|v| {
            v.iter()
                .filter_map(|e| e.downcast_ref::<Arc<dyn ModelObserver<M>>>().cloned())
                .collect()
        })
        .unwrap_or_default()
}

/// Count the event, then run the model hook and the observers.
pub(crate) fn fire<M: Model>(
    ev: ModelEvent,
    hook: impl FnOnce() -> OrmResult<()>,
    mut each: impl FnMut(&dyn ModelObserver<M>) -> OrmResult<()>,
) -> OrmResult<()> {
    *lock(&FIRED).entry((M::TABLE, ev)).or_insert(0) += 1;
    hook()?;
    for o in observers::<M>() {
        each(&*o)?;
    }
    Ok(())
}

/// Observers of `M` are skipped while `f` runs (on this thread). The
/// model's own hook methods still run: they usually enforce invariants.
pub(crate) fn muted<M: Model, T>(f: impl FnOnce() -> T) -> T {
    struct Unmute(TypeId);
    impl Drop for Unmute {
        fn drop(&mut self) {
            MUTED.with(|m| {
                if let Some(n) = m.borrow_mut().get_mut(&self.0) {
                    *n = n.saturating_sub(1);
                }
            });
        }
    }
    let id = TypeId::of::<M>();
    MUTED.with(|m| *m.borrow_mut().entry(id).or_insert(0) += 1);
    let _u = Unmute(id);
    f()
}
