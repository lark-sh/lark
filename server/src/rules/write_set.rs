//! Everything one request writes, merged into what it leaves behind.

use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

/// The writes of one request, merged in the order they are applied: a write
/// replaces the earlier ones at and below its path, and changes the value of an
/// earlier one above it. The rules check this, so they see the state all the
/// writes leave together.
///
/// It is a tree of path segments, so looking up a path takes as long as the
/// path is deep, however many writes there are.
#[derive(Debug, Default)]
pub struct WriteSet {
    root: WriteNode,
    /// Unloaded paths a lookup came across besides the one it reported, so they
    /// can all be loaded before the next evaluation.
    pub(super) also_needed: Mutex<Vec<String>>,
}

#[derive(Debug, Default)]
pub(super) struct WriteNode {
    /// The whole value this location is given, in the form it's stored in. Null
    /// deletes it. `children` is empty then: what is written below later goes
    /// into the value.
    value: Option<JsonValue>,
    /// Locations below this one that hold a write or lead to one.
    children: HashMap<String, WriteNode>,
    /// Whether a write at or below this location leaves data. Set by `finish`.
    leaves_data: bool,
    /// For a location with only deletes below it, whether data stored there
    /// outlives them. Working it out can take a look at each child, and every
    /// write below the location asks.
    pub(super) outlives_deletes: OnceLock<bool>,
}

/// What a `WriteSet` has for a path.
pub(super) enum Written<'a> {
    /// The path is at or inside a written value, and this is what it holds.
    Value(Option<&'a JsonValue>),
    /// Writes land below the path and none at or above it.
    Below(&'a WriteNode),
    /// No write reaches the path.
    Untouched,
}

fn segments(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').filter(|s| !s.is_empty())
}

impl WriteSet {
    /// Adds a write of `value` at `path`, null for a delete. Returns whether it
    /// overlaps an earlier write: one at, above or below the same path.
    pub fn set(&mut self, path: &str, value: JsonValue) -> bool {
        let value = as_stored(value);
        let mut node = &mut self.root;
        let mut rest = segments(path);
        loop {
            if let Some(written) = &mut node.value {
                let rest: Vec<&str> = rest.collect();
                set_inside(written, &rest, value);
                return true;
            }
            let Some(segment) = rest.next() else {
                let overlaps = !node.children.is_empty();
                node.children.clear();
                node.value = Some(value);
                return overlaps;
            };
            node = node.children.entry(segment.to_string()).or_default();
        }
    }

    /// What the writes give `path`, or None if none of them decides its value.
    pub fn get(&self, path: &str) -> Option<&JsonValue> {
        match self.at(path) {
            Written::Value(v) => Some(v.unwrap_or(&JsonValue::Null)),
            _ => None,
        }
    }

    /// The merged writes, ordered by path. No two of them overlap.
    pub fn merged(&self) -> Vec<(String, &JsonValue)> {
        fn walk<'a>(node: &'a WriteNode, path: String, out: &mut Vec<(String, &'a JsonValue)>) {
            if let Some(value) = &node.value {
                out.push((if path.is_empty() { "/".into() } else { path }, value));
                return;
            }
            for (key, child) in &node.children {
                walk(child, format!("{path}/{key}"), out);
            }
        }
        let mut writes = Vec::new();
        walk(&self.root, String::new(), &mut writes);
        writes.sort_by(|a, b| a.0.cmp(&b.0));
        writes
    }

    /// Fills in what the lookups below read. Call it after the last `set`.
    pub(super) fn finish(&mut self) {
        fn walk(node: &mut WriteNode) -> bool {
            let mut leaves_data = node.value.as_ref().is_some_and(|v| !v.is_null());
            for child in node.children.values_mut() {
                leaves_data |= walk(child);
            }
            node.leaves_data = leaves_data;
            leaves_data
        }
        walk(&mut self.root);
    }

    pub(super) fn at(&self, path: &str) -> Written<'_> {
        let mut node = &self.root;
        let mut rest = segments(path);
        loop {
            if let Some(value) = &node.value {
                let found = rest.try_fold(value, |v, segment| v.as_object()?.get(segment));
                return Written::Value(found.filter(|v| !v.is_null()));
            }
            let Some(segment) = rest.next() else {
                break;
            };
            match node.children.get(segment) {
                Some(child) => node = child,
                None => return Written::Untouched,
            }
        }
        if node.children.is_empty() {
            Written::Untouched
        } else {
            Written::Below(node)
        }
    }

    /// The names of the children of `path` that are written, or that something
    /// is written below. For a path inside a written value those are the
    /// children it has there.
    pub(super) fn children(&self, path: &str) -> Vec<&str> {
        match self.at(path) {
            Written::Value(Some(JsonValue::Object(map))) => {
                map.keys().map(String::as_str).collect()
            }
            Written::Below(node) => node.children.keys().map(String::as_str).collect(),
            _ => Vec::new(),
        }
    }
}

impl WriteNode {
    pub(super) fn leaves_data(&self) -> bool {
        self.leaves_data
    }

    /// Whether this location is itself written, rather than one below it.
    pub(super) fn is_written(&self) -> bool {
        self.value.is_some()
    }

    pub(super) fn children(&self) -> &HashMap<String, WriteNode> {
        &self.children
    }
}

/// `value` in the form it is stored in: arrays are integer-keyed objects (see
/// the array contract in lark-blob's `arc_value.rs`), and nulls and containers
/// that hold nothing are gone. Null if that leaves nothing.
fn as_stored(value: JsonValue) -> JsonValue {
    let children: serde_json::Map<String, JsonValue> = match value {
        JsonValue::Array(items) => items
            .into_iter()
            .enumerate()
            .map(|(i, v)| (i.to_string(), as_stored(v)))
            .filter(|(_, v)| !v.is_null())
            .collect(),
        JsonValue::Object(map) => map
            .into_iter()
            .map(|(k, v)| (k, as_stored(v)))
            .filter(|(_, v)| !v.is_null())
            .collect(),
        primitive => return primitive,
    };
    if children.is_empty() {
        JsonValue::Null
    } else {
        JsonValue::Object(children)
    }
}

/// Writes `new` at `path` inside `value`. Data written below a primitive
/// replaces it. A delete leaves no empty containers behind, and one below a
/// primitive changes nothing.
fn set_inside(value: &mut JsonValue, path: &[&str], new: JsonValue) {
    let Some((key, rest)) = path.split_first() else {
        *value = new;
        return;
    };
    if new.is_null() {
        let JsonValue::Object(map) = value else {
            return;
        };
        if let Some(child) = map.get_mut(*key) {
            set_inside(child, rest, new);
            if child.is_null() {
                map.remove(*key);
            }
        }
        if map.is_empty() {
            *value = JsonValue::Null;
        }
        return;
    }
    if !value.is_object() {
        *value = JsonValue::Object(serde_json::Map::new());
    }
    if let JsonValue::Object(map) = value {
        let child = map.entry(*key).or_insert(JsonValue::Null);
        set_inside(child, rest, new);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn merged(writes: &[(&str, JsonValue)]) -> (Vec<(String, JsonValue)>, bool) {
        let mut set = WriteSet::default();
        let mut overlap = false;
        for (path, value) in writes {
            overlap |= set.set(path, value.clone());
        }
        let writes = set.merged().into_iter().map(|(p, v)| (p, v.clone()));
        (writes.collect(), overlap)
    }

    #[test]
    fn merges_writes_in_the_order_they_are_applied() {
        let null = JsonValue::Null;
        for (writes, expected, overlap) in [
            // Apart from each other.
            (
                vec![
                    ("/a/x", json!(1)),
                    ("/a/y", null.clone()),
                    ("/ab", json!(2)),
                ],
                vec![
                    ("/a/x", json!(1)),
                    ("/a/y", null.clone()),
                    ("/ab", json!(2)),
                ],
                false,
            ),
            // The same path twice.
            (
                vec![("/a", json!(1)), ("/a", json!(2))],
                vec![("/a", json!(2))],
                true,
            ),
            // Below an earlier write, and above one.
            (
                vec![("/a", json!({"x": 1, "y": 1})), ("/a/x/z", json!(2))],
                vec![("/a", json!({"x": {"z": 2}, "y": 1}))],
                true,
            ),
            (
                vec![("/a/x", json!(1)), ("/a", json!({"y": 1}))],
                vec![("/a", json!({"y": 1}))],
                true,
            ),
            // Deletes, on either side.
            (
                vec![("/a", null.clone()), ("/a/x", json!(1))],
                vec![("/a", json!({"x": 1}))],
                true,
            ),
            (
                vec![("/a", json!({"x": {"y": 1}})), ("/a/x/y", null.clone())],
                vec![("/a", null.clone())],
                true,
            ),
            (
                vec![("/a", json!("text")), ("/a/x", null.clone())],
                vec![("/a", json!("text"))],
                true,
            ),
            (
                vec![("/a/x", json!(1)), ("/", null.clone())],
                vec![("/", null.clone())],
                true,
            ),
        ] {
            let expected: Vec<(String, JsonValue)> = expected
                .into_iter()
                .map(|(p, v)| (p.to_string(), v))
                .collect();
            assert_eq!(merged(&writes), (expected, overlap), "{writes:?}");
        }
    }

    #[test]
    fn values_are_held_as_they_are_stored() {
        let value = json!({"list": ["a", null, "c"], "gone": {"x": [null, {}]}, "n": null});
        assert_eq!(
            merged(&[("a", value)]).0,
            [("/a".to_string(), json!({"list": {"0": "a", "2": "c"}}))]
        );
        assert_eq!(merged(&[("/a/", json!({}))]).0[0].1, JsonValue::Null);
    }

    #[test]
    fn children_are_the_ones_written() {
        let mut set = WriteSet::default();
        set.set("/a/b/x", json!({"k": 1}));
        set.set("/a/b/y/z", json!(2));
        set.set("/a/c", JsonValue::Null);
        let children = |path: &str| {
            let mut names = set.children(path);
            names.sort_unstable();
            names
        };
        assert_eq!(children(""), ["a"]);
        assert_eq!(children("/a"), ["b", "c"]);
        assert_eq!(children("/a/b"), ["x", "y"]);
        assert_eq!(children("/a/b/x"), ["k"]);
        for path in ["/a/c", "/a/b/y/z", "/a/b/x/k", "/other", "/a/b/other"] {
            assert!(children(path).is_empty(), "{path}");
        }
        assert_eq!(set.get("/a/b/x/k"), Some(&json!(1)));
        assert_eq!(set.get("/a/b/x/other"), Some(&JsonValue::Null));
        assert_eq!(set.get("/a/c"), Some(&JsonValue::Null));
        assert_eq!(set.get("/a/b"), None);
    }
}
