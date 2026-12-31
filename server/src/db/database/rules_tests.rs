//! Security rules as requests meet them: each test sends wire messages and
//! checks the answer and what is stored.

use super::tests::{MockConnection, block_on, make_blob_backed_db};
use super::*;
use serde_json::json;
use std::sync::Mutex;

/// A database with one client on it, under `rules`.
struct Fixture {
    db: Database,
    sent: Arc<Mutex<Vec<Vec<u8>>>>,
    requests: usize,
    _dir: Option<tempfile::TempDir>,
}

impl Fixture {
    fn new(rules: Value, data: Value) -> Self {
        let db = Database::new("test".to_string(), "test-project".to_string(), true);
        db.tree.write().unwrap().set(&Path::root(), data);
        Self::with_db(db, None, rules)
    }

    /// The same, with `data` in a blob and none of it loaded.
    async fn on_blob(rules: Value, data: Value) -> Self {
        let (db, dir) = make_blob_backed_db(data).await;
        Self::with_db(db, Some(dir), rules)
    }

    fn with_db(mut db: Database, dir: Option<tempfile::TempDir>, rules: Value) -> Self {
        let (conn, sent) = MockConnection::new();
        db.add_client_internal("client1", None, "conn1", conn);
        db.set_rules(crate::rules::parse_rules(&json!({ "rules": rules })).unwrap());
        Self {
            db,
            sent,
            requests: 0,
            _dir: dir,
        }
    }

    /// Sends `msg` and returns "ok" or the error code of its answer.
    async fn send(&mut self, mut msg: Value) -> String {
        self.requests += 1;
        let id = format!("r{}", self.requests);
        msg["r"] = json!(id);
        let msg = ClientMessage::parse(&serde_json::to_vec(&msg).unwrap(), false).unwrap();
        self.sent.lock().unwrap().clear();
        self.db.handle_protocol_message("client1", msg).await;
        for frame in self.sent.lock().unwrap().iter() {
            let frame: Value = serde_json::from_slice(frame).unwrap();
            if frame["n"] == json!(id) {
                return frame["e"].as_str().unwrap().to_string();
            }
            if frame["a"] == json!(id) || frame["oc"] == json!(id) {
                return "ok".to_string();
            }
        }
        panic!("no answer to {id}: {:?}", self.sent.lock().unwrap());
    }

    async fn tx(&mut self, ops: Value) -> String {
        self.send(json!({"o": "tx", "ops": ops})).await
    }

    fn stored(&self, path: &str) -> Value {
        let tree = self.db.tree.read().unwrap();
        tree.get_value_str(path).unwrap_or(Value::Null)
    }
}

const OK: &str = "ok";
const DENIED: &str = "permission_denied";
const INVALID: &str = "invalid_data";

#[test]
fn transaction_op_names_all_get_the_same_checks() {
    block_on(async {
        let rules = json!({
            "n": {".write": true, ".validate": "newData.isNumber()"},
            "o": {".write": true, "n": {".validate": "newData.isNumber()"}},
            "kept": {".write": "newData.exists()"}
        });
        let data = json!({"n": 1, "o": {"n": 1}, "kept": 1});

        for (op, path, bad, good) in [
            ("s", "/n", json!("bad"), json!(2)),
            ("set", "/n", json!("bad"), json!(2)),
            ("u", "/o", json!({"n": "bad"}), json!({"n": 2})),
            ("update", "/o", json!({"n": "bad"}), json!({"n": 2})),
        ] {
            let mut f = Fixture::new(rules.clone(), data.clone());
            assert_eq!(
                f.tx(json!([{"o": op, "p": path, "v": bad}])).await,
                DENIED,
                "{op}"
            );
            assert_eq!(f.stored("/"), data, "{op}");
            assert_eq!(
                f.tx(json!([{"o": op, "p": path, "v": good}])).await,
                OK,
                "{op}"
            );
            assert_ne!(f.stored("/"), data, "{op}");
        }

        for op in ["d", "remove"] {
            let mut f = Fixture::new(rules.clone(), data.clone());
            assert_eq!(f.tx(json!([{"o": op, "p": "/kept"}])).await, DENIED, "{op}");
            assert_eq!(f.tx(json!([{"o": op, "p": "/o"}])).await, OK, "{op}");
            assert_eq!(f.stored("/"), json!({"n": 1, "kept": 1}), "{op}");
        }
    })
}

#[test]
fn a_transaction_with_an_unknown_op_is_refused_whole() {
    block_on(async {
        let mut f = Fixture::new(json!({".read": true, ".write": true}), json!({"n": 1}));
        for op in ["condition", "delete", "S", ""] {
            let ops = json!([{"o": op, "p": "/n", "v": 5}, {"o": "s", "p": "/m", "v": 1}]);
            assert_eq!(f.tx(ops).await, INVALID, "{op}");
        }
        assert_eq!(f.stored("/"), json!({"n": 1}));
    })
}

#[test]
fn a_path_means_the_same_however_its_slashes_are_written() {
    block_on(async {
        let rules = json!({"a": {"b": {
            ".read": true,
            ".write": true,
            "num": {".validate": "newData.isNumber()"},
            "once": {".validate": "!data.exists()"}
        }}});
        let data = json!({"a": {"b": {"once": "original"}}});

        for path in ["/a/b", "/a/b/", "a/b", "a/b/", "//a/b//"] {
            for value in [json!({"num": "bad"}), json!({"once": "changed"})] {
                let mut f = Fixture::new(rules.clone(), data.clone());
                for (name, msg) in [
                    ("set", json!({"o": "s", "p": path, "v": value})),
                    ("update", json!({"o": "u", "p": path, "v": value})),
                    (
                        "onDisconnect",
                        json!({"o": "od", "a": "u", "p": path, "v": value}),
                    ),
                    (
                        "transaction set",
                        json!({"o": "tx", "ops": [{"o": "s", "p": path, "v": value}]}),
                    ),
                    (
                        "transaction update",
                        json!({"o": "tx", "ops": [{"o": "u", "p": path, "v": value}]}),
                    ),
                ] {
                    assert_eq!(f.send(msg).await, DENIED, "{name} {value} at {path}");
                }
                assert_eq!(f.stored("/"), data, "{value} at {path}");
            }

            let mut f = Fixture::new(rules.clone(), data.clone());
            assert_eq!(
                f.send(json!({"o": "u", "p": path, "v": {"num": 5}})).await,
                OK
            );
            assert_eq!(f.stored("/a/b"), json!({"num": 5, "once": "original"}));
            assert_eq!(f.send(json!({"o": "o", "p": path})).await, OK);
        }

        // An empty segment inside a path is still refused.
        let mut f = Fixture::new(json!({".write": true}), Value::Null);
        assert_eq!(
            f.send(json!({"o": "s", "p": "/a//b/", "v": 1})).await,
            INVALID
        );
    })
}

#[test]
fn a_container_is_never_a_string() {
    block_on(async {
        let rules = json!({
            ".read": true,
            "name": {
                ".write": true,
                ".validate": "newData.isString() && newData.val().length < 20"
            },
            // Judged by what a write elsewhere leaves in place.
            "other": {".write": "newData.parent().child('name').isString()"},
            "stored": {".write": "root.child('name').isString()"}
        });

        for data in [json!({"name": "ann"}), json!({"name": {"first": "ann"}})] {
            let is_string = data["name"].is_string();
            for mut f in [
                Fixture::new(rules.clone(), data.clone()),
                Fixture::on_blob(rules.clone(), data.clone()).await,
            ] {
                let long = "y".repeat(100);
                for msg in [
                    json!({"o": "s", "p": "/name", "v": {"x": long}}),
                    json!({"o": "s", "p": "/name/x", "v": long}),
                    json!({"o": "u", "p": "/name", "v": {"x": long}}),
                    json!({"o": "s", "p": "/name/x/y", "v": 1}),
                ] {
                    assert_eq!(f.send(msg.clone()).await, DENIED, "{msg} over {data}");
                }
                let expected = if is_string { OK } else { DENIED };
                for path in ["/other", "/stored"] {
                    assert_eq!(
                        f.send(json!({"o": "s", "p": path, "v": 1})).await,
                        expected,
                        "{path} over {data}"
                    );
                }
                assert_eq!(
                    f.send(json!({"o": "s", "p": "/name", "v": "bob"})).await,
                    OK
                );
            }
        }
    })
}

#[test]
fn deleting_below_a_primitive_leaves_it_as_it_was() {
    block_on(async {
        let rules = json!({"name": {".write": true, ".validate": "newData.isString()"}});
        let data = json!({"name": "ann"});
        for mut f in [
            Fixture::new(rules.clone(), data.clone()),
            Fixture::on_blob(rules, data).await,
        ] {
            assert_eq!(f.send(json!({"o": "d", "p": "/name/x"})).await, OK);
            assert_eq!(
                f.send(json!({"o": "s", "p": "/name/x", "v": 1})).await,
                DENIED
            );
        }
    })
}

#[test]
fn has_children_sees_the_children_of_a_container() {
    block_on(async {
        let rules = json!({
            ".read": true,
            // A write below an item leaves a container there.
            "items": {"$id": {".write": true, ".validate": "newData.hasChildren()"}},
            // Only while there is nothing below /items.
            "init": {".write": "!root.child('items').hasChildren()"}
        });
        let data = json!({"items": {"a": {"n": 1}}});
        for mut f in [
            Fixture::new(rules.clone(), data.clone()),
            Fixture::on_blob(rules.clone(), data).await,
        ] {
            assert_eq!(
                f.send(json!({"o": "s", "p": "/init", "v": 1})).await,
                DENIED
            );
            assert_eq!(
                f.send(json!({"o": "s", "p": "/items/a/n", "v": 2})).await,
                OK
            );
            assert_eq!(
                f.send(json!({"o": "s", "p": "/items/a", "v": 2})).await,
                DENIED
            );
        }
        let mut f = Fixture::new(rules, json!({"items": "none"}));
        assert_eq!(f.send(json!({"o": "s", "p": "/init", "v": 1})).await, OK);
    })
}

#[test]
fn a_string_that_reads_like_the_object_marker_is_a_string() {
    block_on(async {
        let marker = crate::rules::expr::OBJECT_SENTINEL_MARKER;
        let rules = json!({
            "name": {".write": true, ".validate": "newData.isString() && newData.val().length < 20"},
            "list": {".write": true, ".validate": "newData.hasChildren()"}
        });
        let mut f = Fixture::new(rules, Value::Null);
        for path in ["/name", "/list"] {
            assert_eq!(
                f.send(json!({"o": "s", "p": path, "v": marker})).await,
                DENIED,
                "{path}"
            );
        }
    })
}

#[test]
fn a_condition_needs_read_permission_on_its_path() {
    block_on(async {
        let rules = json!({
            "secret": {".read": false, ".write": true},
            "open": {".read": true, ".write": false},
            "mine": {".read": true, ".write": true}
        });
        let data = json!({"secret": "hunter2", "open": 1, "mine": 1});
        let hash = compute_value_hash(&json!("hunter2"));
        for mut f in [
            Fixture::new(rules.clone(), data.clone()),
            Fixture::on_blob(rules.clone(), data).await,
        ] {
            // Right and wrong guesses get the same answer, alone or next to a
            // write the client may make, at the same path or another.
            for guess in [
                json!({"o": "c", "p": "/secret", "v": "wrong"}),
                json!({"o": "c", "p": "/secret", "v": "hunter2"}),
                json!({"o": "c", "p": "/secret", "h": "wrong"}),
                json!({"o": "c", "p": "/secret", "h": hash}),
                json!({"o": "c", "p": "/secret"}),
                json!({"o": "c", "p": "/secret/child"}),
            ] {
                assert_eq!(f.tx(json!([guess])).await, DENIED, "{guess}");
                for path in ["/secret", "/mine"] {
                    let ops = json!([guess, {"o": "s", "p": path, "v": 2}]);
                    assert_eq!(f.tx(ops).await, DENIED, "{guess} with a write at {path}");
                }
            }

            // With read permission the condition decides.
            let ops = |guess: i32| {
                json!([
                    {"o": "c", "p": "/open", "v": guess},
                    {"o": "c", "p": "/mine", "v": 1},
                    {"o": "s", "p": "/mine", "v": 2}
                ])
            };
            assert_eq!(f.tx(ops(5)).await, "condition_failed");
            assert_eq!(f.tx(ops(1)).await, OK);
        }
    })
}

#[test]
fn a_negative_query_limit_is_refused() {
    block_on(async {
        let data = json!({"l": {"a": 1, "b": 2, "c": 3, "d": 4}});
        for limit in ["limitToFirst", "limitToLast"] {
            let limited = json!({"l": {".read": format!("query.{limit} <= 2")}});
            for op in ["o", "sb"] {
                let query = |n: i32| json!({"o": op, "p": "/l", "orderBy": "key", limit: n});
                for n in [-1, i32::MIN] {
                    for rules in [&limited, &json!({".read": true})] {
                        let mut f = Fixture::new(rules.clone(), data.clone());
                        assert_eq!(f.send(query(n)).await, INVALID, "{op} {limit} {n}");
                    }
                }
                let mut f = Fixture::new(limited.clone(), data.clone());
                assert_eq!(f.send(query(3)).await, DENIED, "{op} {limit}");
                assert_eq!(f.send(query(2)).await, OK, "{op} {limit}");
            }
        }
    })
}
