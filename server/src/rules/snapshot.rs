//! Snapshot types for rules evaluation.
//!
//! LazySnapshot provides lazy access to tree data - navigation is free, only val() triggers lookup.
//! Snapshot provides eager access for pre-materialized values (used for newData).

use super::expr::{OBJECT_SENTINEL_MARKER, Snapshot as SnapshotTrait};
use super::write_set::{WriteNode, WriteSet, Written};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;

/// Error returned when rules evaluation hits data that hasn't been loaded from blob storage.
/// The caller should load the data from BlobSession and retry evaluation.
#[derive(Debug, Clone)]
pub struct NeedsPromotion {
    /// The path that needs to be loaded from blob storage.
    pub path: String,
}

impl std::fmt::Display for NeedsPromotion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "path needs promotion from blob: {}", self.path)
    }
}

impl std::error::Error for NeedsPromotion {}

/// Every unloaded path one evaluation of a write's rules ran into. The
/// children of a write are validated independently, so a child waiting on a
/// load doesn't stop its siblings from being checked: the caller loads all of
/// these and evaluates again, and the number of evaluations depends on how
/// many lookups the rules chain together, not on how many children the write
/// has. A path can appear more than once.
#[derive(Debug, Clone, Default)]
pub struct NeedsPromotions {
    pub paths: Vec<String>,
}

impl From<NeedsPromotion> for NeedsPromotions {
    fn from(needs: NeedsPromotion) -> Self {
        Self {
            paths: vec![needs.path],
        }
    }
}

/// Maximum size (in bytes) of data that val() will return.
/// Larger values return null to prevent memory exhaustion in rules.
/// This protects against rules like: root.child('hugeCollection').val()
const MAX_VAL_SIZE: usize = 100 * 1024; // 100KB

/// TreeGetter provides lazy access to tree values.
/// Implemented by Tree to avoid circular dependencies.
pub trait TreeGetter: Send + Sync {
    /// Returns the value at the given path, or None if not found.
    /// This materializes the value (creates JsonValue from the tree).
    fn get_value(&self, path: &str) -> Option<JsonValue>;

    /// Returns the raw node value at path without deep-copying children: a
    /// container can come back with none. Used to check type.
    fn get_node_value(&self, path: &str) -> Option<JsonValue>;

    /// Returns true if a node exists at the given path.
    fn node_exists(&self, path: &str) -> bool;

    /// Returns true if the node at path has a child with the given name.
    fn node_has_child(&self, path: &str, child_name: &str) -> bool;

    /// Returns true if data at the path outlives deleting its children that
    /// `deleted` is true for: it is a primitive, or a container with another
    /// child. Asks for a child that isn't loaded if the answer depends on it.
    /// The default says any data does.
    fn outlives_deleting(
        &self,
        path: &str,
        deleted: &dyn Fn(&str) -> bool,
    ) -> Result<bool, NeedsPromotion> {
        let _ = deleted;
        Ok(self.node_exists(path))
    }

    /// Returns true if a node has been loaded at this path — even if it's Null.
    /// This distinguishes "not loaded yet" (false) from "loaded and empty" (true).
    /// Default returns same as node_exists for backwards compat.
    fn node_is_loaded(&self, path: &str) -> bool {
        self.node_exists(path)
    }

    /// Returns true if this tree is backed by blob storage (data may need promotion).
    fn is_blob_backed(&self) -> bool {
        false
    }
}

/// LazySnapshot provides lazy access to tree data for rules evaluation.
///
/// Unlike Snapshot which holds a pre-materialized value, LazySnapshot only
/// fetches data from the tree when val() is called. This avoids deep-copying
/// the entire database on every write just to create the "root" snapshot.
///
/// When the tree contains Sentinel nodes (data not yet loaded from blob),
/// LazySnapshot returns NeedsPromotion errors so the database can load
/// from BlobSession and retry.
#[derive(Clone)]
pub struct LazySnapshot {
    tree: Arc<dyn TreeGetter>,
    path: String,
}

impl std::fmt::Debug for LazySnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazySnapshot")
            .field("path", &self.path)
            .finish()
    }
}

impl LazySnapshot {
    /// Creates a lazy snapshot that only materializes on val() calls.
    pub fn new(tree: Arc<dyn TreeGetter>, path: String) -> Self {
        Self { tree, path }
    }

    /// Check if accessing this path requires promotion (loading from blob).
    /// Returns Err(NeedsPromotion) if the data hasn't been loaded yet.
    fn check_promotion(&self) -> Result<(), NeedsPromotion> {
        // If not blob-backed, data is always available
        if !self.tree.is_blob_backed() {
            return Ok(());
        }

        // If data has been loaded at this path (even Null), no promotion needed
        if self.tree.node_is_loaded(&self.path) {
            return Ok(());
        }

        // Data not loaded yet — request promotion
        Err(NeedsPromotion {
            path: self.path.clone(),
        })
    }

    /// Build the canonical path string for a child of `self.path`. Mirrors
    /// `LazySnapshot::child`'s path-joining rules.
    fn child_path(&self, name: &str) -> String {
        if self.path.is_empty() {
            name.to_string()
        } else if name.is_empty() {
            self.path.clone()
        } else {
            format!("{}/{}", self.path, name)
        }
    }

    /// Check if a *child* of self.path needs promotion before
    /// `node_has_child` can produce a correct answer. Required because
    /// `tree.node_has_child` calls `c.exists()` on the immediate child
    /// node, and `exists()` on a `Sentinel` returns `false` regardless of
    /// whether the child has data in the blob — so without this guard a
    /// freshly-shallow-loaded container child would report as missing.
    fn check_child_promotion(&self, name: &str) -> Result<(), NeedsPromotion> {
        if !self.tree.is_blob_backed() {
            return Ok(());
        }
        let child = self.child_path(name);
        if self.tree.node_is_loaded(&child) {
            return Ok(());
        }
        Err(NeedsPromotion { path: child })
    }

    /// Returns the value at this path, materializing it from the tree.
    /// Returns None if the value exceeds MAX_VAL_SIZE to prevent memory exhaustion.
    /// For objects/arrays, returns a sentinel marker instead of the actual data.
    fn val_internal(&self) -> Option<JsonValue> {
        let value = self.tree.get_value(&self.path)?;

        // Return sentinel for objects/arrays
        if value.is_object() || value.is_array() {
            return Some(JsonValue::String(OBJECT_SENTINEL_MARKER.to_string()));
        }

        // Check size before returning to prevent huge data from being loaded
        if estimate_size(&value, 0, MAX_VAL_SIZE) > MAX_VAL_SIZE {
            return None; // Too large, return null
        }

        Some(value)
    }

    /// Returns the value at this path.
    pub fn val(&self) -> Option<JsonValue> {
        self.val_internal()
    }

    /// Returns true if a node exists at this path.
    pub fn exists(&self) -> bool {
        self.tree.node_exists(&self.path)
    }

    /// Checks if the node at this path has a specific child.
    pub fn has_child(&self, name: &str) -> bool {
        self.tree.node_has_child(&self.path, name)
    }

    /// Checks if the node has all the specified children.
    pub fn has_children(&self, names: &[String]) -> bool {
        names
            .iter()
            .all(|name| self.tree.node_has_child(&self.path, name))
    }

    /// Returns a lazy snapshot for a child path.
    /// This is a cheap operation - no tree access occurs.
    pub fn child(&self, child_path: &str) -> LazySnapshot {
        let new_path = if self.path.is_empty() {
            child_path.to_string()
        } else if child_path.is_empty() {
            self.path.clone()
        } else {
            format!("{}/{}", self.path, child_path)
        };

        LazySnapshot {
            tree: Arc::clone(&self.tree),
            path: new_path,
        }
    }

    /// Returns a lazy snapshot for the parent path.
    pub fn parent(&self) -> LazySnapshot {
        let new_path = match self.path.rfind('/') {
            Some(idx) if idx > 0 => self.path[..idx].to_string(),
            _ => String::new(),
        };

        LazySnapshot {
            tree: Arc::clone(&self.tree),
            path: new_path,
        }
    }

    /// Returns true if the value at this path is a string.
    pub fn is_string(&self) -> bool {
        self.tree
            .get_node_value(&self.path)
            .map(|v| v.is_string())
            .unwrap_or(false)
    }

    /// Returns true if the value at this path is a number.
    pub fn is_number(&self) -> bool {
        self.tree
            .get_node_value(&self.path)
            .map(|v| v.is_number())
            .unwrap_or(false)
    }

    /// Returns true if the value at this path is a boolean.
    pub fn is_boolean(&self) -> bool {
        self.tree
            .get_node_value(&self.path)
            .map(|v| v.is_boolean())
            .unwrap_or(false)
    }
}

/// Snapshot represents a data snapshot with pre-materialized value.
/// Used for newData where the value is already known.
#[derive(Debug, Clone)]
pub struct Snapshot {
    value: Option<JsonValue>,
    path: String,
}

impl Snapshot {
    /// Creates a new snapshot from a value.
    pub fn new(value: Option<JsonValue>, path: String) -> Self {
        Self { value, path }
    }

    /// Returns the raw value of this snapshot.
    /// Returns None if the value exceeds MAX_VAL_SIZE.
    pub fn val(&self) -> Option<JsonValue> {
        let value = self.value.as_ref()?;

        // Check size before returning
        if estimate_size(value, 0, MAX_VAL_SIZE) > MAX_VAL_SIZE {
            return None;
        }

        Some(value.clone())
    }

    /// Returns true if the value exists (is not null/None).
    pub fn exists(&self) -> bool {
        self.value.is_some() && !self.value.as_ref().unwrap().is_null()
    }

    /// Checks if the snapshot has all the specified children.
    pub fn has_children(&self, names: &[String]) -> bool {
        match &self.value {
            Some(JsonValue::Object(obj)) => names.iter().all(|name| obj.contains_key(name)),
            _ => false,
        }
    }

    /// Checks if the snapshot has a specific child.
    pub fn has_child(&self, name: &str) -> bool {
        match &self.value {
            Some(JsonValue::Object(obj)) => obj.contains_key(name),
            _ => false,
        }
    }

    /// Returns a snapshot for a child path.
    pub fn child(&self, child_path: &str) -> Snapshot {
        let mut value = self.value.clone();

        // Traverse path segments
        for segment in child_path.split('/').filter(|s| !s.is_empty()) {
            value = match value {
                Some(JsonValue::Object(obj)) => obj.get(segment).cloned(),
                _ => None,
            };
        }

        let new_path = if self.path.is_empty() {
            child_path.to_string()
        } else {
            format!("{}/{}", self.path, child_path)
        };

        Snapshot {
            value,
            path: new_path,
        }
    }

    /// Returns a snapshot for the parent path.
    /// Note: This returns a snapshot with None value since we don't track parent values.
    pub fn parent(&self) -> Snapshot {
        let new_path = match self.path.rfind('/') {
            Some(idx) if idx > 0 => self.path[..idx].to_string(),
            _ => String::new(),
        };

        Snapshot {
            value: None,
            path: new_path,
        }
    }

    /// Returns true if the value is a string.
    pub fn is_string(&self) -> bool {
        matches!(&self.value, Some(JsonValue::String(_)))
    }

    /// Returns true if the value is a number.
    pub fn is_number(&self) -> bool {
        matches!(&self.value, Some(JsonValue::Number(_)))
    }

    /// Returns true if the value is a boolean.
    pub fn is_boolean(&self) -> bool {
        matches!(&self.value, Some(JsonValue::Bool(_)))
    }
}

// Implement the expression Snapshot trait for LazySnapshot
impl SnapshotTrait for LazySnapshot {
    fn val(&self) -> Result<Option<JsonValue>, NeedsPromotion> {
        self.check_promotion()?;
        Ok(self.val_internal())
    }

    fn exists(&self) -> Result<bool, NeedsPromotion> {
        self.check_promotion()?;
        Ok(self.tree.node_exists(&self.path))
    }

    fn has_child(&self, name: &str) -> Result<bool, NeedsPromotion> {
        self.check_promotion()?;
        self.check_child_promotion(name)?;
        Ok(self.tree.node_has_child(&self.path, name))
    }

    fn has_children(&self, names: &[String]) -> Result<bool, NeedsPromotion> {
        self.check_promotion()?;
        for name in names {
            self.check_child_promotion(name)?;
        }
        Ok(names
            .iter()
            .all(|name| self.tree.node_has_child(&self.path, name)))
    }

    fn child(&self, path: &str) -> Box<dyn SnapshotTrait> {
        Box::new(LazySnapshot::child(self, path))
    }

    fn parent(&self) -> Box<dyn SnapshotTrait> {
        Box::new(LazySnapshot::parent(self))
    }

    fn is_string(&self) -> Result<bool, NeedsPromotion> {
        self.check_promotion()?;
        Ok(self.is_string())
    }

    fn is_number(&self) -> Result<bool, NeedsPromotion> {
        self.check_promotion()?;
        Ok(self.is_number())
    }

    fn is_boolean(&self) -> Result<bool, NeedsPromotion> {
        self.check_promotion()?;
        Ok(self.is_boolean())
    }

    fn get_priority(&self) -> Result<Option<JsonValue>, NeedsPromotion> {
        // Priority is stored as a .priority child
        // Must use the trait method to get Result return type
        <Self as SnapshotTrait>::child(self, ".priority").val()
    }
}

// Implement the expression Snapshot trait for Snapshot
impl SnapshotTrait for Snapshot {
    fn val(&self) -> Result<Option<JsonValue>, NeedsPromotion> {
        Ok(Snapshot::val(self))
    }

    fn exists(&self) -> Result<bool, NeedsPromotion> {
        Ok(Snapshot::exists(self))
    }

    fn has_child(&self, name: &str) -> Result<bool, NeedsPromotion> {
        Ok(Snapshot::has_child(self, name))
    }

    fn has_children(&self, names: &[String]) -> Result<bool, NeedsPromotion> {
        Ok(Snapshot::has_children(self, names))
    }

    fn child(&self, path: &str) -> Box<dyn SnapshotTrait> {
        Box::new(Snapshot::child(self, path))
    }

    fn parent(&self) -> Box<dyn SnapshotTrait> {
        Box::new(Snapshot::parent(self))
    }

    fn is_string(&self) -> Result<bool, NeedsPromotion> {
        Ok(Snapshot::is_string(self))
    }

    fn is_number(&self) -> Result<bool, NeedsPromotion> {
        Ok(Snapshot::is_number(self))
    }

    fn is_boolean(&self) -> Result<bool, NeedsPromotion> {
        Ok(Snapshot::is_boolean(self))
    }

    fn get_priority(&self) -> Result<Option<JsonValue>, NeedsPromotion> {
        // Priority is stored as a .priority child
        // Must use the trait method to get Result return type
        <Self as SnapshotTrait>::child(self, ".priority").val()
    }
}

/// LazyUpdateSnapshot is the `newData` view of a write.
///
/// It lays the request's `WriteSet` over the live tree without materializing
/// the merge. What `view_path` holds comes from one of three places:
///
/// 1. **A written value**, when `view_path` is at or inside one. The tree isn't
///    read.
/// 2. **Both**, when something is written below `view_path`: it is a container
///    with the tree's children and the written ones. Reading it as a value
///    gives the object marker; descending ends in one of the three cases.
/// 3. **The tree**, when no write reaches `view_path`. Returns `NeedsPromotion`
///    if the data isn't loaded, as `LazySnapshot` does.
///
/// Empty containers aren't stored, so one that loses its last child is gone,
/// and so is one above it that held nothing else.
///
/// Path convention: empty string == root. Non-root paths have a leading
/// "/" (`"/a/b"`). Matches the convention used by `LazySnapshot`.
#[derive(Clone)]
pub struct LazyUpdateSnapshot {
    tree: Arc<dyn TreeGetter>,
    writes: Arc<WriteSet>,
    /// The path being snapshotted. Always absolute (or empty for root).
    view_path: String,
}

impl std::fmt::Debug for LazyUpdateSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyUpdateSnapshot")
            .field("view_path", &self.view_path)
            .field("writes", &self.writes)
            .finish()
    }
}

/// What a write leaves at a snapshot's `view_path`.
enum ViewValue {
    /// Nothing, or a value over `MAX_VAL_SIZE`.
    Missing,
    /// A container that isn't materialized: it is, or is merged with, data in
    /// the tree. `val()` returns the object marker for it, which is a string,
    /// so type checks go by this and not by what `val()` returns.
    Container,
    /// A primitive, or an object that comes whole from the write.
    Value(JsonValue),
}

impl ViewValue {
    fn of(value: Option<&JsonValue>) -> Self {
        match value {
            Some(v) if !v.is_null() && estimate_size(v, 0, MAX_VAL_SIZE) <= MAX_VAL_SIZE => {
                ViewValue::Value(v.clone())
            }
            _ => ViewValue::Missing,
        }
    }
}

impl LazyUpdateSnapshot {
    /// The view of an update of `updates` at `base_path`.
    #[cfg(test)]
    fn with_view_path(
        tree: Arc<dyn TreeGetter>,
        base_path: String,
        updates: Arc<serde_json::Map<String, JsonValue>>,
        view_path: String,
    ) -> Self {
        Self {
            tree,
            writes: NewData::from_update(base_path, (*updates).clone()).writes,
            view_path: normalize_path(&view_path),
        }
    }

    /// Resolves what the write leaves at `view_path`.
    fn view_value(&self) -> Result<ViewValue, NeedsPromotion> {
        match self.writes.at(&self.view_path) {
            // Written values are in memory and bounded by the write payload, so
            // they are returned as they are: `newData.hasChildren()` sees an
            // actual Object there.
            Written::Value(value) => Ok(ViewValue::of(value)),
            // Something lands below view_path, so it holds a container whatever
            // the tree has there. Rules that look at its children use
            // `child(name)` and `has_child(name)`, which don't materialize it.
            Written::Below(node) if node.leaves_data() => Ok(ViewValue::Container),
            // Only deletes land below view_path, so what is there stays, unless
            // they delete all of it. A primitive has no children to lose.
            Written::Below(node) if !self.outlives_deletes(&self.view_path, node)? => {
                Ok(ViewValue::Missing)
            }
            Written::Below(_) | Written::Untouched => {
                self.check_tree_promotion(&self.view_path)?;
                Ok(match self.tree.get_node_value(&self.view_path) {
                    Some(v) if v.is_object() || v.is_array() => ViewValue::Container,
                    v => ViewValue::of(v.as_ref()),
                })
            }
        }
    }

    /// Whether the writes leave data at `path`.
    fn exists_at(&self, path: &str) -> Result<bool, NeedsPromotion> {
        match self.writes.at(path) {
            Written::Value(value) => Ok(value.is_some()),
            // The writes are asked first, so a write's ancestors resolve
            // without tree access.
            Written::Below(node) => Ok(node.leaves_data() || self.outlives_deletes(path, node)?),
            Written::Untouched => {
                self.check_tree_promotion(path)?;
                Ok(self.tree.node_exists(path))
            }
        }
    }

    /// Whether the data stored at `path` outlives the deletes below it, which
    /// are all that `node` holds.
    fn outlives_deletes(&self, path: &str, node: &WriteNode) -> Result<bool, NeedsPromotion> {
        if node.is_written() {
            return Ok(false);
        }
        if let Some(known) = node.outlives_deletes.get() {
            return Ok(*known);
        }
        self.check_tree_promotion(path)?;
        let mut outlives = self
            .tree
            .outlives_deleting(path, &|name| node.children().contains_key(name))?;
        if !outlives && self.tree.node_exists(path) {
            // Every child is in `node`, but it may only lose something below.
            // One that isn't loaded doesn't stop the search: another may settle
            // it, and if none does they are all loaded at once.
            let mut unloaded = Vec::new();
            for (name, child) in node.children() {
                match self.outlives_deletes(&format!("{path}/{name}"), child) {
                    Ok(false) => {}
                    Ok(true) => {
                        outlives = true;
                        break;
                    }
                    Err(needs) => unloaded.push(needs),
                }
            }
            if !outlives && let Some(needs) = unloaded.pop() {
                let mut also_needed = self.writes.also_needed.lock().unwrap();
                also_needed.extend(unloaded.into_iter().map(|n| n.path));
                return Err(needs);
            }
        }
        Ok(*node.outlives_deletes.get_or_init(|| outlives))
    }

    /// Build a child snapshot at `view_path/name`.
    fn child_snapshot(&self, name: &str) -> LazyUpdateSnapshot {
        LazyUpdateSnapshot {
            tree: Arc::clone(&self.tree),
            writes: Arc::clone(&self.writes),
            view_path: format!("{}/{}", self.view_path, name),
        }
    }

    fn parent_snapshot(&self) -> LazyUpdateSnapshot {
        let new_view = match self.view_path.rfind('/') {
            Some(idx) if idx > 0 => self.view_path[..idx].to_string(),
            _ => String::new(),
        };
        LazyUpdateSnapshot {
            tree: Arc::clone(&self.tree),
            writes: Arc::clone(&self.writes),
            view_path: new_view,
        }
    }

    /// Tree-side `node_is_loaded` check, for paths that need a tree
    /// fetch. Returns Err(NeedsPromotion) if blob-backed and unloaded.
    fn check_tree_promotion(&self, path: &str) -> Result<(), NeedsPromotion> {
        if !self.tree.is_blob_backed() {
            return Ok(());
        }
        if self.tree.node_is_loaded(path) {
            return Ok(());
        }
        Err(NeedsPromotion {
            path: path.to_string(),
        })
    }
}

/// Normalize a path for `LazyUpdateSnapshot`: root becomes empty string,
/// otherwise has a single leading '/' and no trailing '/'.
fn normalize_path(p: &str) -> String {
    let trimmed = p.trim_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else {
        format!("/{}", trimmed)
    }
}

impl SnapshotTrait for LazyUpdateSnapshot {
    fn val(&self) -> Result<Option<JsonValue>, NeedsPromotion> {
        Ok(match self.view_value()? {
            ViewValue::Missing => None,
            ViewValue::Container => Some(JsonValue::String(OBJECT_SENTINEL_MARKER.to_string())),
            ViewValue::Value(v) => Some(v),
        })
    }

    fn exists(&self) -> Result<bool, NeedsPromotion> {
        self.exists_at(&self.view_path)
    }

    fn has_child(&self, name: &str) -> Result<bool, NeedsPromotion> {
        if name.is_empty() {
            return Ok(false);
        }
        let child_path = format!("{}/{}", self.view_path, name);
        if let Written::Untouched = self.writes.at(&child_path) {
            self.check_tree_promotion(&self.view_path)?;
        }
        self.exists_at(&child_path)
    }

    fn has_children(&self, names: &[String]) -> Result<bool, NeedsPromotion> {
        for name in names {
            if !self.has_child(name)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn child(&self, path: &str) -> Box<dyn SnapshotTrait> {
        // Walk segment-by-segment so ".." stays out and multi-segment
        // paths like "a/b/c" land at the right place.
        let mut current = self.clone();
        for seg in path.split('/').filter(|s| !s.is_empty()) {
            current = current.child_snapshot(seg);
        }
        Box::new(current)
    }

    fn parent(&self) -> Box<dyn SnapshotTrait> {
        Box::new(self.parent_snapshot())
    }

    fn is_string(&self) -> Result<bool, NeedsPromotion> {
        Ok(matches!(
            self.view_value()?,
            ViewValue::Value(JsonValue::String(_))
        ))
    }

    fn is_number(&self) -> Result<bool, NeedsPromotion> {
        Ok(matches!(
            self.view_value()?,
            ViewValue::Value(JsonValue::Number(_))
        ))
    }

    fn is_boolean(&self) -> Result<bool, NeedsPromotion> {
        Ok(matches!(
            self.view_value()?,
            ViewValue::Value(JsonValue::Bool(_))
        ))
    }

    fn get_priority(&self) -> Result<Option<JsonValue>, NeedsPromotion> {
        <Self as SnapshotTrait>::child(self, ".priority").val()
    }
}

/// `EmptyTree` is a no-op `TreeGetter` used as a fallback when a context
/// has no `root_tree` (e.g. tests that exercise rules without a backing
/// tree). All accessors return "nothing here" — `node_exists` is false,
/// `get_value` is None, `is_blob_backed` is false (so no NeedsPromotion
/// errors). Production paths always have a real tree.
pub struct EmptyTree;

impl TreeGetter for EmptyTree {
    fn get_value(&self, _: &str) -> Option<JsonValue> {
        None
    }
    fn get_node_value(&self, _: &str) -> Option<JsonValue> {
        None
    }
    fn node_exists(&self, _: &str) -> bool {
        false
    }
    fn node_has_child(&self, _: &str, _: &str) -> bool {
        false
    }
    fn node_is_loaded(&self, _: &str) -> bool {
        true
    }
    fn is_blob_backed(&self) -> bool {
        false
    }
}

/// What a request writes, for a rules evaluation: it produces the `newData`
/// snapshot at any path on demand. Cheap to clone, so one `NewData` serves every
/// rule the request is checked against.
///
/// A request with several writes is one `NewData`, made with `from_writes`, so
/// a rule that is checked for one of them sees what the others leave too.
#[derive(Clone)]
pub struct NewData {
    writes: Arc<WriteSet>,
}

impl std::fmt::Debug for NewData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("NewData").field(&self.writes).finish()
    }
}

impl NewData {
    /// Build NewData for a SET write.
    pub fn from_set(set_path: String, value: JsonValue) -> Self {
        let mut writes = WriteSet::default();
        writes.set(&set_path, value);
        Self::from_writes(writes)
    }

    /// Build NewData for an UPDATE write. Keys may contain '/' (multi-path).
    pub fn from_update(base_path: String, updates: serde_json::Map<String, JsonValue>) -> Self {
        let mut writes = WriteSet::default();
        for (key, value) in updates {
            writes.set(&format!("{base_path}/{key}"), value);
        }
        Self::from_writes(writes)
    }

    /// Build NewData for everything a request writes.
    pub fn from_writes(mut writes: WriteSet) -> Self {
        writes.finish();
        Self {
            writes: Arc::new(writes),
        }
    }

    /// Produce a Snapshot-trait view at `view_path`. Always returns a
    /// `LazyUpdateSnapshot` — no eager materialization.
    pub fn snapshot_at(
        &self,
        tree: Arc<dyn TreeGetter>,
        view_path: &str,
    ) -> Box<dyn SnapshotTrait> {
        Box::new(LazyUpdateSnapshot {
            tree,
            writes: Arc::clone(&self.writes),
            view_path: normalize_path(view_path),
        })
    }

    /// Takes the unloaded paths lookups came across besides those they reported.
    pub(super) fn take_also_needed(&self) -> Vec<String> {
        std::mem::take(&mut self.writes.also_needed.lock().unwrap())
    }

    /// The names of the children of `view_path` that are being written. The
    /// `.validate` rules run on these, and not on children that are only in the
    /// tree.
    pub fn written_children(&self, view_path: &str) -> Vec<&str> {
        self.writes.children(view_path)
    }
}

/// Estimates the JSON-serialized size of a value.
/// Stops early once max_size is exceeded to avoid wasting time on huge values.
fn estimate_size(value: &JsonValue, current: usize, max_size: usize) -> usize {
    if current > max_size {
        return current; // Already exceeded, bail out early
    }

    match value {
        JsonValue::Null => current + 4,                // "null"
        JsonValue::Bool(_) => current + 5,             // "true" or "false"
        JsonValue::String(s) => current + s.len() + 2, // quotes + content
        JsonValue::Number(_) => current + 20,          // conservative estimate for numbers
        JsonValue::Array(arr) => {
            let mut size = current + 2; // []
            for v in arr {
                size = estimate_size(v, size, max_size);
                if size > max_size {
                    return size;
                }
            }
            size
        }
        JsonValue::Object(obj) => {
            let mut size = current + 2; // {}
            for (k, v) in obj {
                size += k.len() + 3; // "key":
                size = estimate_size(v, size, max_size);
                if size > max_size {
                    return size;
                }
            }
            size
        }
    }
}

/// AuthInfo holds authentication information for rules evaluation.
#[derive(Debug, Clone, Default)]
pub struct AuthInfo {
    /// User ID (uid claim from token).
    pub uid: Option<String>,
    /// Auth provider (password, anonymous, google, etc.).
    pub provider: Option<String>,
    /// ID token claims.
    pub token: Option<serde_json::Map<String, JsonValue>>,
    /// True if token was signed with admin_secret_key (bypasses rules).
    pub is_true_admin: bool,
    /// Cached JSON representation for rules evaluation (computed once, reused many times).
    /// Stored as Arc<HashMap> so cloning is O(1) - critical for per-write rules evaluation.
    cached_json: Option<Arc<HashMap<String, JsonValue>>>,
}

impl AuthInfo {
    /// Creates a new AuthInfo with all fields, pre-computing the cached JSON.
    pub fn new(
        uid: Option<String>,
        provider: Option<String>,
        token: Option<serde_json::Map<String, JsonValue>>,
        is_true_admin: bool,
    ) -> Self {
        let mut info = Self {
            uid,
            provider,
            token,
            is_true_admin,
            cached_json: None,
        };
        info.cached_json = info.compute_json();
        info
    }

    /// Creates a new AuthInfo with the given UID.
    pub fn with_uid(uid: String) -> Self {
        Self::new(Some(uid), None, None, false)
    }

    /// Creates an admin AuthInfo that bypasses all rules.
    pub fn admin() -> Self {
        Self {
            is_true_admin: true,
            ..Default::default()
        }
    }

    /// Converts auth info to a JSON value for use in expressions.
    /// Returns cached value if available, otherwise computes it.
    /// Token claims are hoisted to the top level:
    /// - auth.player_id (hoisted from token)
    /// - auth.token.player_id (original location)
    ///
    /// Returns Arc<HashMap> so cloning is O(1) for per-write rules evaluation.
    pub fn to_json(&self) -> Option<Arc<HashMap<String, JsonValue>>> {
        // Return cached value - Arc::clone is O(1)
        if let Some(ref cached) = self.cached_json {
            return Some(Arc::clone(cached));
        }
        self.compute_json()
    }

    /// Compute the JSON representation (internal helper).
    /// Returns Arc<HashMap> for O(1) cloning during rules evaluation.
    fn compute_json(&self) -> Option<Arc<HashMap<String, JsonValue>>> {
        if self.uid.is_none() && self.token.is_none() {
            return None;
        }

        let mut map = HashMap::new();

        // Hoist custom token claims to the top level FIRST, so rules can use both
        // auth.player_id and auth.token.player_id.
        if let Some(ref token) = self.token {
            for (k, v) in token {
                map.insert(k.clone(), v.clone());
            }
        }

        // Then write the authoritative identity LAST, so a custom claim named
        // `uid`/`provider`/`token` can never shadow the verified values that
        // rules depend on for access decisions.
        if let Some(ref uid) = self.uid {
            map.insert("uid".to_string(), JsonValue::String(uid.clone()));
        }
        if let Some(ref provider) = self.provider {
            map.insert("provider".to_string(), JsonValue::String(provider.clone()));
        }
        if let Some(ref token) = self.token {
            // Keep the full claims object at auth.token for explicit access.
            map.insert("token".to_string(), JsonValue::Object(token.clone()));
        }

        Some(Arc::new(map))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// Test implementation of TreeGetter
    struct TestTree {
        data: HashMap<String, JsonValue>,
    }

    impl TestTree {
        fn new() -> Self {
            Self {
                data: HashMap::new(),
            }
        }

        fn set(&mut self, path: &str, value: JsonValue) {
            self.data.insert(path.to_string(), value);
        }
    }

    impl TreeGetter for TestTree {
        fn get_value(&self, path: &str) -> Option<JsonValue> {
            self.data.get(path).cloned()
        }

        fn get_node_value(&self, path: &str) -> Option<JsonValue> {
            self.data.get(path).cloned()
        }

        fn node_exists(&self, path: &str) -> bool {
            self.data.contains_key(path)
        }

        fn node_has_child(&self, path: &str, child_name: &str) -> bool {
            let child_path = if path.is_empty() {
                child_name.to_string()
            } else {
                format!("{}/{}", path, child_name)
            };
            self.data.contains_key(&child_path)
        }
    }

    #[test]
    fn test_lazy_snapshot_val() {
        let mut tree = TestTree::new();
        tree.set("users/abc", serde_json::json!({"name": "Alice"}));
        tree.set("users/abc/name", serde_json::json!("Alice"));

        let tree: Arc<dyn TreeGetter> = Arc::new(tree);
        let snap = LazySnapshot::new(tree.clone(), "users/abc".to_string());

        // Objects return a sentinel marker instead of actual data
        let val = snap.val().unwrap();
        assert_eq!(val, serde_json::json!(OBJECT_SENTINEL_MARKER));

        // Primitive values are returned directly
        let snap_name = LazySnapshot::new(tree, "users/abc/name".to_string());
        let name_val = snap_name.val().unwrap();
        assert_eq!(name_val, serde_json::json!("Alice"));
    }

    #[test]
    fn test_lazy_snapshot_exists() {
        let mut tree = TestTree::new();
        tree.set("users/abc", serde_json::json!({"name": "Alice"}));

        let tree: Arc<dyn TreeGetter> = Arc::new(tree);
        let snap1 = LazySnapshot::new(Arc::clone(&tree), "users/abc".to_string());
        let snap2 = LazySnapshot::new(Arc::clone(&tree), "users/xyz".to_string());

        assert!(snap1.exists());
        assert!(!snap2.exists());
    }

    #[test]
    fn test_lazy_snapshot_child() {
        let mut tree = TestTree::new();
        tree.set("users/abc/name", JsonValue::String("Alice".to_string()));

        let tree: Arc<dyn TreeGetter> = Arc::new(tree);
        let snap = LazySnapshot::new(tree, "users".to_string());
        let child = snap.child("abc").child("name");

        assert_eq!(child.val().unwrap(), JsonValue::String("Alice".to_string()));
    }

    #[test]
    fn test_lazy_snapshot_parent() {
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let snap = LazySnapshot::new(tree, "users/abc/name".to_string());

        let parent = snap.parent();
        assert_eq!(parent.path, "users/abc");

        let grandparent = parent.parent();
        assert_eq!(grandparent.path, "users");

        let root = grandparent.parent();
        assert_eq!(root.path, "");
    }

    #[test]
    fn test_snapshot_val() {
        let snap = Snapshot::new(
            Some(serde_json::json!({"name": "Alice"})),
            "users/abc".to_string(),
        );
        let val = snap.val().unwrap();
        assert_eq!(val, serde_json::json!({"name": "Alice"}));
    }

    #[test]
    fn test_snapshot_exists() {
        let snap1 = Snapshot::new(Some(serde_json::json!({"name": "Alice"})), "".to_string());
        let snap2 = Snapshot::new(None, "".to_string());
        let snap3 = Snapshot::new(Some(JsonValue::Null), "".to_string());

        assert!(snap1.exists());
        assert!(!snap2.exists());
        assert!(!snap3.exists());
    }

    #[test]
    fn test_snapshot_child() {
        let snap = Snapshot::new(
            Some(serde_json::json!({
                "users": {
                    "abc": {"name": "Alice"}
                }
            })),
            "".to_string(),
        );

        let child = snap.child("users").child("abc").child("name");
        assert_eq!(child.val().unwrap(), JsonValue::String("Alice".to_string()));
    }

    #[test]
    fn test_snapshot_has_child() {
        let snap = Snapshot::new(
            Some(serde_json::json!({
                "name": "Alice",
                "age": 30
            })),
            "".to_string(),
        );

        assert!(snap.has_child("name"));
        assert!(snap.has_child("age"));
        assert!(!snap.has_child("email"));
    }

    #[test]
    fn test_snapshot_has_children() {
        let snap = Snapshot::new(
            Some(serde_json::json!({
                "name": "Alice",
                "age": 30
            })),
            "".to_string(),
        );

        assert!(snap.has_children(&["name".to_string(), "age".to_string()]));
        assert!(!snap.has_children(&["name".to_string(), "email".to_string()]));
    }

    #[test]
    fn test_snapshot_type_checks() {
        let str_snap = Snapshot::new(Some(JsonValue::String("hello".to_string())), "".to_string());
        let num_snap = Snapshot::new(Some(serde_json::json!(42)), "".to_string());
        let bool_snap = Snapshot::new(Some(JsonValue::Bool(true)), "".to_string());

        assert!(str_snap.is_string());
        assert!(!str_snap.is_number());

        assert!(num_snap.is_number());
        assert!(!num_snap.is_string());

        assert!(bool_snap.is_boolean());
        assert!(!bool_snap.is_string());
    }

    #[test]
    fn test_estimate_size() {
        let small = serde_json::json!({"name": "Alice"});
        assert!(estimate_size(&small, 0, MAX_VAL_SIZE) < MAX_VAL_SIZE);

        // Create a large value
        let large_string = "x".repeat(MAX_VAL_SIZE + 1000);
        let large = JsonValue::String(large_string);
        assert!(estimate_size(&large, 0, MAX_VAL_SIZE) > MAX_VAL_SIZE);
    }

    #[test]
    fn test_auth_info_to_json() {
        let auth = AuthInfo::new(
            Some("user123".to_string()),
            Some("password".to_string()),
            None,
            false,
        );

        let json = auth.to_json().unwrap();
        assert_eq!(json.get("uid").unwrap(), "user123");
        assert_eq!(json.get("provider").unwrap(), "password");
    }

    #[test]
    fn test_auth_info_null_when_empty() {
        let auth = AuthInfo::default();
        assert!(auth.to_json().is_none());
    }

    #[test]
    fn test_custom_claims_cannot_shadow_authenticated_identity() {
        // Custom claims named `uid`/`provider`/`token` must NOT override the
        // verified identity that rules use for access decisions.
        let mut token = serde_json::Map::new();
        token.insert("uid".to_string(), JsonValue::String("victim".to_string()));
        token.insert(
            "provider".to_string(),
            JsonValue::String("spoofed".to_string()),
        );
        token.insert("token".to_string(), JsonValue::String("hijack".to_string()));
        token.insert("role".to_string(), JsonValue::String("gm".to_string()));

        let auth = AuthInfo::new(
            Some("attacker".to_string()),
            Some("custom".to_string()),
            Some(token),
            false,
        );

        let json = auth.to_json().unwrap();
        // Authoritative identity wins over the same-named custom claims.
        assert_eq!(json.get("uid").unwrap(), "attacker");
        assert_eq!(json.get("provider").unwrap(), "custom");
        // auth.token stays the full claims object, not a hoisted `token` claim.
        assert!(json.get("token").unwrap().is_object());
        // Non-colliding custom claims are still hoisted to the top level.
        assert_eq!(json.get("role").unwrap(), "gm");
        // The original claim values remain visible under auth.token.*.
        assert_eq!(json.get("token").unwrap().get("uid").unwrap(), "victim");
    }

    #[test]
    fn test_auth_info_token_hoisting() {
        // Token claims should be available at both auth.X and auth.token.X
        let mut token = serde_json::Map::new();
        token.insert(
            "player_id".to_string(),
            JsonValue::String("-abc123".to_string()),
        );
        token.insert("is_gm".to_string(), JsonValue::Bool(true));

        let auth = AuthInfo::new(
            Some("user123".to_string()),
            Some("custom".to_string()),
            Some(token),
            false,
        );

        let json = auth.to_json().unwrap();

        // Standard fields
        assert_eq!(json.get("uid").unwrap(), "user123");
        assert_eq!(json.get("provider").unwrap(), "custom");

        // Hoisted token claims at top level (auth.player_id)
        assert_eq!(json.get("player_id").unwrap(), "-abc123");
        assert_eq!(json.get("is_gm").unwrap(), true);

        // Also available at auth.token.X
        let token_obj = json.get("token").unwrap().as_object().unwrap();
        assert_eq!(token_obj.get("player_id").unwrap(), "-abc123");
        assert_eq!(token_obj.get("is_gm").unwrap(), true);
    }

    #[test]
    fn test_lazy_snapshot_without_sentinel_never_needs_promotion() {
        // Without any sentinels, all paths should be accessible
        let mut test_tree = TestTree::new();
        test_tree.set("users/-abc123/name", serde_json::json!("Alice"));

        let tree: Arc<dyn TreeGetter> = Arc::new(test_tree);
        let snap = LazySnapshot::new(tree, "users/-abc123/name".to_string());

        // val() should work fine
        let result = <LazySnapshot as SnapshotTrait>::val(&snap);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), Some(serde_json::json!("Alice")));
    }

    // =========================================================================
    // LazyUpdateSnapshot tests
    // =========================================================================

    /// TreeGetter that simulates blob-backed mode: paths in `unloaded`
    /// trigger NeedsPromotion via `node_is_loaded` returning false.
    struct LazyTestTree {
        loaded: HashMap<String, JsonValue>,
        unloaded: std::collections::HashSet<String>,
        blob_backed: bool,
    }

    impl LazyTestTree {
        fn new() -> Self {
            Self {
                loaded: HashMap::new(),
                unloaded: std::collections::HashSet::new(),
                blob_backed: true,
            }
        }
        #[allow(dead_code)] // mock parity with the loaded-tree helper above
        fn set(&mut self, path: &str, value: JsonValue) {
            self.loaded.insert(path.to_string(), value);
        }
        fn mark_unloaded(&mut self, path: &str) {
            self.unloaded.insert(path.to_string());
        }
    }

    impl TreeGetter for LazyTestTree {
        fn get_value(&self, path: &str) -> Option<JsonValue> {
            self.loaded.get(path).cloned()
        }
        fn get_node_value(&self, path: &str) -> Option<JsonValue> {
            self.loaded.get(path).cloned()
        }
        fn node_exists(&self, path: &str) -> bool {
            self.loaded.contains_key(path)
        }
        fn node_has_child(&self, path: &str, child_name: &str) -> bool {
            let child_path = if path.is_empty() {
                format!("/{}", child_name)
            } else {
                format!("{}/{}", path, child_name)
            };
            self.loaded.contains_key(&child_path)
        }
        fn node_is_loaded(&self, path: &str) -> bool {
            !self.unloaded.contains(path)
        }
        fn is_blob_backed(&self) -> bool {
            self.blob_backed
        }
    }

    fn updates_arc(items: &[(&str, JsonValue)]) -> Arc<serde_json::Map<String, JsonValue>> {
        let mut map = serde_json::Map::new();
        for (k, v) in items {
            map.insert((*k).to_string(), v.clone());
        }
        Arc::new(map)
    }

    #[test]
    fn lazy_update_at_leaf_returns_update_value() {
        // base="/", updates={"foo": 5}. view_path="/foo" lands AtUpdateLeaf.
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("foo", serde_json::json!(5))]);
        let snap =
            LazyUpdateSnapshot::with_view_path(tree, "/".to_string(), updates, "/foo".to_string());

        assert_eq!(snap.val().unwrap(), Some(serde_json::json!(5)));
        assert!(snap.exists().unwrap());
        assert!(snap.is_number().unwrap());
    }

    #[test]
    fn lazy_update_at_leaf_container_returns_value() {
        // val() on an AtUpdateLeaf container returns the actual Object —
        // the value is in-memory and bounded by payload, so we don't need
        // the lazy-tree marker. This is what makes `newData.hasChildren()`
        // (no-arg) work on update values.
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("core", serde_json::json!({"level": 30}))]);
        let snap = LazyUpdateSnapshot::with_view_path(
            tree,
            "/characters/abc".to_string(),
            updates,
            "/characters/abc/core".to_string(),
        );

        assert_eq!(snap.val().unwrap(), Some(serde_json::json!({"level": 30})));
        assert!(snap.exists().unwrap());
        assert!(snap.has_child("level").unwrap());
        assert!(!snap.has_child("missing").unwrap());
    }

    #[test]
    fn lazy_update_inside_update_value() {
        // base="/", updates={"core": {"level": 30, "zone_id": "g"}}.
        // view_path="/core/level" descends into the update value.
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[(
            "core",
            serde_json::json!({"level": 30, "zone_id": "greenhollow"}),
        )]);
        let snap = LazyUpdateSnapshot::with_view_path(
            tree,
            "/".to_string(),
            updates,
            "/core/level".to_string(),
        );

        assert_eq!(snap.val().unwrap(), Some(serde_json::json!(30)));
        assert!(snap.exists().unwrap());
        assert!(snap.is_number().unwrap());
        assert!(!snap.is_string().unwrap());
    }

    #[test]
    fn lazy_update_multi_path_keys() {
        // Production shape: base="/", updates with multi-path keys
        // "characters/abc/core" -> {full core}.
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[(
            "characters/abc/core",
            serde_json::json!({"level": 30, "zone_id": "greenhollow"}),
        )]);

        // At the deep path: container, returns the actual value (in-memory,
        // bounded by payload), and reports its children.
        let at_core = LazyUpdateSnapshot::with_view_path(
            Arc::clone(&tree),
            "/".to_string(),
            Arc::clone(&updates),
            "/characters/abc/core".to_string(),
        );
        assert_eq!(
            at_core.val().unwrap(),
            Some(serde_json::json!({"level": 30, "zone_id": "greenhollow"}))
        );
        assert!(at_core.has_child("level").unwrap());
        assert!(at_core.has_child("zone_id").unwrap());

        // Inside the update value: leaf primitive.
        let at_level = LazyUpdateSnapshot::with_view_path(
            Arc::clone(&tree),
            "/".to_string(),
            Arc::clone(&updates),
            "/characters/abc/core/level".to_string(),
        );
        assert_eq!(at_level.val().unwrap(), Some(serde_json::json!(30)));
    }

    #[test]
    fn lazy_update_overlay_root_has_child_from_updates() {
        // base="/", updates={"characters/abc/core": ...}. view_path="/" is
        // overlay; should have child "characters" (from update key).
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("characters/abc/core", serde_json::json!({"level": 30}))]);
        let snap =
            LazyUpdateSnapshot::with_view_path(tree, "/".to_string(), updates, "".to_string());

        assert!(snap.has_child("characters").unwrap());
        assert!(!snap.has_child("missing").unwrap());
    }

    #[test]
    fn lazy_update_overlay_descends_into_update_path() {
        // From the root snapshot, navigate down into an update path via child().
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("characters/abc/core", serde_json::json!({"level": 30}))]);
        let root =
            LazyUpdateSnapshot::with_view_path(tree, "/".to_string(), updates, "".to_string());
        let level = root
            .child("characters")
            .child("abc")
            .child("core")
            .child("level");
        assert_eq!(level.val().unwrap(), Some(serde_json::json!(30)));
    }

    #[test]
    fn lazy_update_outside_update_defers_to_tree() {
        // Untouched-by-update sibling: defer to tree.
        let mut tree = TestTree::new();
        tree.set("/sibling", serde_json::json!("untouched"));
        let tree: Arc<dyn TreeGetter> = Arc::new(tree);
        let updates = updates_arc(&[("foo", serde_json::json!(5))]);

        let snap = LazyUpdateSnapshot::with_view_path(
            tree,
            "/".to_string(),
            updates,
            "/sibling".to_string(),
        );

        // base="/", updates only at "/foo". "/sibling" is in the overlay
        // region (root contains it) — has_child for "sibling" goes to tree;
        // val() at /sibling returns the tree value.
        assert_eq!(snap.val().unwrap(), Some(serde_json::json!("untouched")));
    }

    #[test]
    fn lazy_update_delete_via_null() {
        // updates={"foo": null} represents a delete of /foo.
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("foo", JsonValue::Null)]);
        let snap = LazyUpdateSnapshot::with_view_path(
            Arc::clone(&tree),
            "/".to_string(),
            Arc::clone(&updates),
            "/foo".to_string(),
        );

        assert!(!snap.exists().unwrap());
        assert_eq!(snap.val().unwrap(), None);

        // And the parent should NOT see "foo" as a child.
        let root =
            LazyUpdateSnapshot::with_view_path(tree, "/".to_string(), updates, "".to_string());
        assert!(!root.has_child("foo").unwrap());
    }

    #[test]
    fn lazy_update_blob_backed_unloaded_path_returns_needs_promotion() {
        // Reading a tree-only path in a blob-backed tree where data isn't
        // loaded should bubble up NeedsPromotion.
        let mut tree = LazyTestTree::new();
        tree.mark_unloaded("/sibling");
        let tree: Arc<dyn TreeGetter> = Arc::new(tree);

        let updates = updates_arc(&[("foo", serde_json::json!(5))]);
        let snap = LazyUpdateSnapshot::with_view_path(
            tree,
            "/".to_string(),
            updates,
            "/sibling".to_string(),
        );

        let err = snap.val().unwrap_err();
        assert_eq!(err.path, "/sibling");
    }

    #[test]
    fn lazy_update_blob_backed_inside_update_no_promotion() {
        // Inside the update region, no tree access happens — should never
        // trigger NeedsPromotion even with everything unloaded.
        let mut tree = LazyTestTree::new();
        tree.mark_unloaded("");
        tree.mark_unloaded("/characters");
        tree.mark_unloaded("/characters/abc");
        tree.mark_unloaded("/characters/abc/core");
        let tree: Arc<dyn TreeGetter> = Arc::new(tree);

        let updates = updates_arc(&[("characters/abc/core", serde_json::json!({"level": 30}))]);
        let snap = LazyUpdateSnapshot::with_view_path(
            tree,
            "/".to_string(),
            updates,
            "/characters/abc/core/level".to_string(),
        );

        // Reading a value entirely inside the update should succeed without
        // any promotion errors.
        assert_eq!(snap.val().unwrap(), Some(serde_json::json!(30)));
        assert!(snap.exists().unwrap());
    }

    #[test]
    fn lazy_update_parent_navigation() {
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("foo/bar", serde_json::json!(5))]);
        let snap = LazyUpdateSnapshot::with_view_path(
            tree,
            "/".to_string(),
            updates,
            "/foo/bar".to_string(),
        );

        // parent() walks up one segment.
        let parent = snap.parent();
        // The parent's val() should be the container marker.
        assert_eq!(
            parent.val().unwrap(),
            Some(JsonValue::String(OBJECT_SENTINEL_MARKER.to_string()))
        );
    }

    #[test]
    fn lazy_update_has_children_aggregates() {
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("core", serde_json::json!({"level": 30, "zone_id": "g"}))]);
        let snap =
            LazyUpdateSnapshot::with_view_path(tree, "/".to_string(), updates, "/core".to_string());

        assert!(
            snap.has_children(&["level".to_string(), "zone_id".to_string()])
                .unwrap()
        );
        assert!(
            !snap
                .has_children(&["level".to_string(), "missing".to_string()])
                .unwrap()
        );
    }

    #[test]
    fn lazy_update_overlay_exists_when_updates_create_path() {
        // /characters doesn't exist in tree, but updates writes
        // /characters/abc/core. exists() at /characters should be true.
        let tree: Arc<dyn TreeGetter> = Arc::new(TestTree::new());
        let updates = updates_arc(&[("characters/abc/core", serde_json::json!({"level": 30}))]);
        let snap = LazyUpdateSnapshot::with_view_path(
            tree,
            "/".to_string(),
            updates,
            "/characters".to_string(),
        );

        assert!(snap.exists().unwrap());
    }

    #[test]
    fn lazy_update_normalize_path() {
        assert_eq!(normalize_path(""), "");
        assert_eq!(normalize_path("/"), "");
        assert_eq!(normalize_path("a/b"), "/a/b");
        assert_eq!(normalize_path("/a/b"), "/a/b");
        assert_eq!(normalize_path("/a/b/"), "/a/b");
    }
}
