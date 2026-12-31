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

/// Conditions on the same path share what was read for the first one.
#[test]
fn repeated_conditions_each_decide() {
    block_on(async {
        let data = json!({"a": {"n": 1}});
        let value = |v: Value| json!({"o": "c", "p": "/a", "v": v});
        let hash = |v: Value| json!({"o": "c", "p": "/a", "h": compute_value_hash(&v)});
        let empty = |p: &str| json!({"o": "c", "p": p});
        let (right, wrong) = (json!({"n": 1}), json!({"n": 2}));
        for (ops, holds) in [
            (json!([value(right.clone()), value(right.clone())]), true),
            (json!([value(right.clone()), hash(right.clone())]), true),
            (json!([hash(right.clone()), value(right.clone())]), true),
            (json!([value(right.clone()), value(wrong.clone())]), false),
            (json!([value(right.clone()), hash(wrong.clone())]), false),
            (json!([hash(right.clone()), hash(wrong.clone())]), false),
            (json!([hash(right.clone()), value(wrong.clone())]), false),
            (json!([value(right.clone()), empty("/a")]), false),
            (json!([empty("/a")]), false),
            (
                json!([empty("/b"), empty("/b"), value(right.clone())]),
                true,
            ),
        ] {
            for mut f in [
                Fixture::new(json!({".read": true}), data.clone()),
                Fixture::on_blob(json!({".read": true}), data.clone()).await,
            ] {
                let expected = if holds { OK } else { "condition_failed" };
                assert_eq!(f.tx(ops.clone()).await, expected, "{ops}");
            }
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

/// The rules see every parameter of a query, so a read that would leave one out
/// is refused before they do.
#[test]
fn rules_only_approve_the_query_that_is_served() {
    block_on(async {
        let data = json!({"l": {"a": 1, "b": 2, "c": 3, "d": 4}});
        for (rule, query, extra) in [
            (
                "query.limitToLast === 1",
                json!({"limitToLast": 1}),
                json!({"limitToFirst": 100}),
            ),
            (
                "query.startAt >= 3",
                json!({"startAfter": 3}),
                json!({"startAtKey": ""}),
            ),
            (
                "query.startAt >= 3",
                json!({"startAt": 3}),
                json!({"equalTo": 1}),
            ),
            (
                "query.endAt === 2",
                json!({"endBefore": 2}),
                json!({"endAtKey": "z"}),
            ),
            (
                "query.endAt === 2",
                json!({"endAt": 2}),
                json!({"equalToKey": "d"}),
            ),
            (
                "query.equalTo === 1",
                json!({"equalTo": 1}),
                json!({"sh": true}),
            ),
        ] {
            let rules = json!({"l": {".read": format!("query.orderByValue && {rule}")}});
            let message = |op: &str, parts: &[&Value]| {
                let mut msg = json!({"o": op, "p": "/l", "orderBy": "value"});
                for part in parts {
                    for (key, value) in part.as_object().unwrap() {
                        msg[key] = value.clone();
                    }
                }
                msg
            };
            for op in ["o", "sb"] {
                // Only a one-time read can be shallow.
                if op == "sb" && extra.get("sh").is_some() {
                    continue;
                }
                let mut f = Fixture::new(rules.clone(), data.clone());
                assert_eq!(f.send(message(op, &[])).await, DENIED, "{op} {rule}");
                let both = message(op, &[&query, &extra]);
                assert_eq!(f.send(both.clone()).await, INVALID, "{both}");
                assert_eq!(f.send(message(op, &[&query])).await, OK, "{op} {query}");
            }
        }

        // A shallow read without a query still works, with or without a tag.
        let mut f = Fixture::new(json!({".read": true}), data.clone());
        for msg in [
            json!({"o": "o", "p": "/l", "sh": true}),
            json!({"o": "o", "p": "/l", "sh": true, "tag": 1}),
        ] {
            assert_eq!(f.send(msg.clone()).await, OK, "{msg}");
        }
    })
}

/// A comparison with a bound the query doesn't have is false, whichever way
/// round it is written.
#[test]
fn a_rule_on_a_query_bound_needs_the_bound() {
    block_on(async {
        let data = json!({"l": {"a": 1, "b": 2, "c": 3}});
        for (rule, query, allowed) in [
            ("query.limitToFirst <= 2", json!({}), false),
            ("query.limitToFirst <= 2", json!({"limitToLast": 1}), false),
            ("query.limitToFirst <= 2", json!({"limitToFirst": 2}), true),
            ("query.limitToFirst <= 2", json!({"limitToFirst": 3}), false),
            ("2 >= query.limitToLast", json!({}), false),
            ("2 >= query.limitToLast", json!({"limitToLast": 2}), true),
            ("query.limitToFirst < 2", json!({}), false),
            ("query.endAt <= 2", json!({}), false),
            ("query.endAt <= 2", json!({"endAt": 2}), true),
            ("query.startAt >= 0", json!({}), false),
            ("query.startAt >= 0", json!({"startAt": 0}), true),
            ("query.startAt > -1", json!({}), false),
            // Leaving a bound out can still be allowed on purpose.
            (
                "query.limitToFirst === null || query.limitToFirst <= 2",
                json!({}),
                true,
            ),
        ] {
            let rules = json!({"l": {".read": rule}});
            for op in ["o", "sb"] {
                let mut msg = json!({"o": op, "p": "/l", "orderBy": "value"});
                for (key, value) in query.as_object().unwrap() {
                    msg[key] = value.clone();
                }
                let mut f = Fixture::new(rules.clone(), data.clone());
                let expected = if allowed { OK } else { DENIED };
                assert_eq!(f.send(msg.clone()).await, expected, "{rule}: {msg}");
            }
        }

        // The same without a query.
        let mut f = Fixture::new(json!({"l": {".read": "query.limitToFirst <= 2"}}), data);
        assert_eq!(f.send(json!({"o": "o", "p": "/l"})).await, DENIED);
    })
}

/// `equalTo` in a rule holds for a Lark client, which sends it as such, and for
/// a Firebase SDK, which sends a start and an end with the same value.
#[test]
fn an_equal_to_rule_holds_for_every_sdk() {
    use crate::transport::firebase_adapter::FirebaseAdapter;
    block_on(async {
        let data = json!({"notes": {"n1": {"owner": "alice"}, "n2": {"owner": "bob"}}});
        let firebase = |query: Value| {
            let frame = json!({"t": "d", "d": {"r": 1, "a": "q", "b": {"p": "/notes", "q": query, "t": 1, "h": ""}}});
            let adapter = FirebaseAdapter::new("p", "h");
            let (msg, _) = adapter
                .translate_incoming(&serde_json::to_vec(&frame).unwrap())
                .unwrap();
            serde_json::to_value(msg.unwrap()).unwrap()
        };
        let lark = |bounds: Value| {
            let mut msg = json!({"o": "o", "p": "/notes", "orderByChild": "owner"});
            for (key, value) in bounds.as_object().unwrap() {
                msg[key] = value.clone();
            }
            msg
        };
        let owner = "query.orderByChild === 'owner' && query.equalTo === 'alice'";
        for (rule, msg, allowed) in [
            (owner, lark(json!({"equalTo": "alice"})), true),
            (owner, lark(json!({"equalTo": "bob"})), false),
            (
                owner,
                firebase(json!({"sp": "alice", "ep": "alice", "i": "owner"})),
                true,
            ),
            (
                owner,
                firebase(json!({"sp": "bob", "ep": "bob", "i": "owner"})),
                false,
            ),
            (
                owner,
                firebase(json!({"sp": "alice", "ep": "bob", "i": "owner"})),
                false,
            ),
            // Not the same value: one end leaves it out.
            (
                owner,
                firebase(json!({"sp": "alice", "sin": false, "ep": "alice", "i": "owner"})),
                false,
            ),
            (owner, firebase(json!({"sp": "alice", "i": "owner"})), false),
            (owner, firebase(json!({"i": "owner"})), false),
            // A rule on the range holds for an equalTo in it.
            (
                "query.startAt >= 'a' && query.endAt <= 'b'",
                lark(json!({"equalTo": "alice"})),
                true,
            ),
            (
                "query.startAt >= 'a' && query.endAt <= 'b'",
                lark(json!({"equalTo": "bob"})),
                false,
            ),
        ] {
            let mut f = Fixture::new(json!({"notes": {".read": rule}}), data.clone());
            let expected = if allowed { OK } else { DENIED };
            assert_eq!(f.send(msg.clone()).await, expected, "{rule}: {msg}");
        }
    })
}

/// A query ordered by a child called `key` or `value` isn't the one ordered by
/// the children's own keys or values.
#[test]
fn ordering_by_a_child_called_key_is_its_own_query() {
    block_on(async {
        let data = json!({"l": {"a": {"key": 9, "value": 9}, "b": {"key": 1, "value": 1}}});
        for name in ["key", "value"] {
            let mut f = Fixture::new(json!({".read": true}), data.clone());
            let by_own =
                json!({"o": "sb", "p": "/l", "orderBy": name, "limitToFirst": 1, "tag": 1});
            let by_child =
                json!({"o": "sb", "p": "/l", "orderByChild": name, "limitToFirst": 1, "tag": 2});
            assert_eq!(f.send(by_own).await, OK);
            assert_eq!(f.send(by_child).await, OK);
            let sent = f.sent.lock().unwrap();
            let shown: Vec<Value> = sent
                .iter()
                .map(|frame| serde_json::from_slice::<Value>(frame).unwrap())
                .filter(|frame| frame["ev"] == "put")
                .collect();
            assert_eq!(
                shown.last().unwrap()["v"],
                json!({"b": {"key": 1, "value": 1}}),
                "{name}: {shown:?}"
            );
        }
    })
}

// =============================================================================
// Requests with several writes are checked against what they leave together
// =============================================================================

/// The ways to send several writes in one request: a transaction of sets and
/// deletes (which is how a multi-path update from a Firebase SDK arrives), a
/// transaction with one update, and an update at the root.
fn multi_path(writes: &Value) -> [(&'static str, Value); 3] {
    let writes = writes.as_object().unwrap();
    let ops: Vec<Value> = writes
        .iter()
        .map(|(path, value)| match value {
            Value::Null => json!({"o": "d", "p": format!("/{path}")}),
            value => json!({"o": "s", "p": format!("/{path}"), "v": value}),
        })
        .collect();
    [
        ("sets", json!({"o": "tx", "ops": ops})),
        (
            "transaction update",
            json!({"o": "tx", "ops": [{"o": "u", "p": "/", "v": writes}]}),
        ),
        ("update", json!({"o": "u", "p": "/", "v": writes})),
    ]
}

/// Sends `writes` in each of those ways, to a database in memory and to one on
/// a blob, and expects `answer` every time. An update in a transaction needs
/// write access at its own path, so it is left out if the root doesn't give it.
async fn check_multi_path(rules: &Value, data: &Value, writes: Value, answer: &str) {
    for (name, msg) in multi_path(&writes) {
        if name == "transaction update" && rules.get(".write").is_none() {
            continue;
        }
        for on_blob in [false, true] {
            let mut f = if on_blob {
                Fixture::on_blob(rules.clone(), data.clone()).await
            } else {
                Fixture::new(rules.clone(), data.clone())
            };
            assert_eq!(
                f.send(msg.clone()).await,
                answer,
                "{name}, blob {on_blob}: {writes} over {data}"
            );
        }
    }
}

#[test]
fn writes_that_break_a_rule_together_are_denied() {
    block_on(async {
        // Access is granted at the root, and below it: the update handler then
        // checks its keys one at a time.
        let sum = "newData.child('a').val() + newData.child('b').val() <= 100";
        for rules in [
            json!({".write": true, "g": {".validate": sum}}),
            json!({"g": {".validate": sum, "$k": {".write": true}}}),
            json!({"g": {"$k": {".write":
                "newData.parent().child('a').val() + newData.parent().child('b').val() <= 100"
            }}}),
        ] {
            let data = json!({"g": {"a": 40, "b": 40}});
            check_multi_path(&rules, &data, json!({"g/a": 60, "g/b": 60}), DENIED).await;
            check_multi_path(&rules, &data, json!({"g/a": 70, "g/b": 30}), OK).await;
            check_multi_path(&rules, &data, json!({"g/a": 60}), OK).await;
        }
    })
}

#[test]
fn writes_that_are_only_valid_together_pass() {
    block_on(async {
        let rules = json!({
            ".write": true,
            "posts": {"$id": {
                ".validate": "newData.parent().parent().child('index').child($id).val() === true"
            }},
            "index": {"$id": {
                ".validate": "newData.parent().parent().child('posts').child($id).exists()"
            }}
        });
        let data = json!({"posts": {"p0": "t"}, "index": {"p0": true}});
        let both = json!({"posts/p1": "t", "index/p1": true});
        check_multi_path(&rules, &data, both, OK).await;
        check_multi_path(&rules, &data, json!({"posts/p1": "t"}), DENIED).await;
        check_multi_path(&rules, &data, json!({"index/p1": true}), DENIED).await;
        // Each is there, for the other id.
        let crossed = json!({"posts/p1": "t", "index/p2": true});
        check_multi_path(&rules, &data, crossed, DENIED).await;
        // Taking both away together, and an index entry from a post that stays.
        check_multi_path(
            &rules,
            &data,
            json!({"posts/p0": null, "index/p0": null}),
            OK,
        )
        .await;
        let half = json!({"posts/p0": "new", "index/p0": null});
        check_multi_path(&rules, &data, half, DENIED).await;
    })
}

#[test]
fn a_nested_validate_sees_its_siblings() {
    block_on(async {
        // Below the path that is written, where the rules are found by walking
        // the written value.
        let rules = json!({"room": {
            ".write": true,
            "$id": {
                "min": {".validate": "newData.val() <= newData.parent().child('max').val()"},
                "max": {".validate": "newData.val() >= newData.parent().child('min').val()"},
                "info": {"note": {
                    ".validate": "newData.parent().parent().child('max').val() < 100"
                }}
            }
        }});
        let data = json!({"room": {"r": {"min": 1, "max": 5}}});
        for (writes, answer) in [
            (json!({"min": 10, "max": 20}), OK),
            (json!({"min": 20, "max": 10}), DENIED),
            (json!({"min": 10}), DENIED),
            (json!({"max": 200, "info": {"note": "x"}}), DENIED),
            (json!({"max": 50, "info": {"note": "x"}}), OK),
            // `max` stays as it is stored.
            (json!({"info": {"note": "x"}}), OK),
        ] {
            let mut f = Fixture::new(rules.clone(), data.clone());
            let msg = json!({"o": "u", "p": "/room/r", "v": writes});
            assert_eq!(f.send(msg).await, answer, "update of {writes}");
            let keyed: serde_json::Map<String, Value> = writes
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (format!("room/r/{k}"), v.clone()))
                .collect();
            check_multi_path(&rules, &data, Value::Object(keyed), answer).await;
        }
        // A set replaces the room, so a value it leaves out is gone.
        let mut f = Fixture::new(rules, data);
        let set = |value: Value| json!({"o": "s", "p": "/room/r", "v": value});
        assert_eq!(f.send(set(json!({"min": 10, "max": 20}))).await, OK);
        assert_eq!(f.send(set(json!({"min": 10}))).await, DENIED);
        assert_eq!(
            f.send(set(json!({"max": 200, "info": {"note": "x"}})))
                .await,
            DENIED
        );
    })
}

#[test]
fn overlapping_operations_are_checked_and_applied_as_their_result() {
    block_on(async {
        let rules = json!({
            ".read": true,
            "n": {".write": true, ".validate": "newData.isNumber()"},
            "item": {
                ".write": true,
                ".validate": "newData.hasChildren(['name'])",
                "name": {".validate": "newData.isString()"}
            }
        });
        let data = json!({"n": 1, "item": {"name": "old", "extra": 1}});
        let set = |path: &str, value: Value| json!({"o": "s", "p": path, "v": value});
        let delete = |path: &str| json!({"o": "d", "p": path});
        for (ops, expected) in [
            // The last write to a path decides.
            (
                vec![set("/n", json!("bad")), set("/n", json!(2))],
                Some(json!({"n": 2})),
            ),
            (vec![set("/n", json!(2)), set("/n", json!("bad"))], None),
            // Delete and write again, in either order.
            (
                vec![delete("/item"), set("/item/name", json!("new"))],
                Some(json!({"item": {"name": "new"}})),
            ),
            (vec![delete("/item"), set("/item/extra", json!(2))], None),
            (
                vec![set("/item/name", json!("new")), delete("/item")],
                Some(json!({"item": null})),
            ),
            // A write inside an earlier one, by a set and by an update.
            (
                vec![
                    set("/item", json!({"name": "new"})),
                    set("/item/name", json!(5)),
                ],
                None,
            ),
            (
                vec![
                    set("/item", json!({"name": 5, "extra": 3})),
                    json!({"o": "u", "p": "/item", "v": {"name": "new", "extra": null}}),
                ],
                Some(json!({"item": {"name": "new"}})),
            ),
        ] {
            for mut f in [
                Fixture::new(rules.clone(), data.clone()),
                Fixture::on_blob(rules.clone(), data.clone()).await,
            ] {
                assert_eq!(f.send(json!({"o": "sb", "p": "/"})).await, OK);
                let answer = f.tx(json!(ops)).await;
                let mut stored = data.clone();
                let Some(expected) = &expected else {
                    assert_eq!(answer, DENIED, "{ops:?}");
                    assert_eq!(f.stored("/"), stored, "{ops:?}");
                    continue;
                };
                assert_eq!(answer, OK, "{ops:?}");
                for (key, value) in expected.as_object().unwrap() {
                    match value {
                        Value::Null => stored.as_object_mut().unwrap().remove(key),
                        value => stored
                            .as_object_mut()
                            .unwrap()
                            .insert(key.clone(), value.clone()),
                    };
                }
                assert_eq!(f.stored("/"), stored, "{ops:?}");
                // Values that were replaced on the way were never sent.
                let sent = f.sent.lock().unwrap();
                let frames: Vec<_> = sent.iter().map(|m| String::from_utf8_lossy(m)).collect();
                assert!(
                    !frames.iter().any(|m| m.contains("bad") || m.contains(":5")),
                    "{ops:?} sent {frames:?}"
                );
            }
        }
    })
}

#[test]
fn overlapping_operations_send_arrays_as_arrays() {
    block_on(async {
        let mut f = Fixture::new(json!({".read": true, ".write": true}), json!({"x": 1}));
        assert_eq!(f.send(json!({"o": "sb", "p": "/list"})).await, OK);
        let set = |path: &str, value: Value| json!({"o": "s", "p": path, "v": value});
        let ops = json!([set("/list", json!(["a", "b"])), set("/list/1", json!("c"))]);
        assert_eq!(f.tx(ops).await, OK);
        let sent = f.sent.lock().unwrap();
        let event: Value = serde_json::from_slice(&sent[0]).unwrap();
        assert_eq!(event["v"], json!(["a", "c"]), "{event}");
    })
}

#[test]
fn deleting_the_last_children_deletes_their_parents() {
    block_on(async {
        // An item can't be deleted, and has a name while it exists.
        let kept = json!({"items": {"$id": {"$k": {".write": "newData.parent().exists()"}}}});
        let named = json!({
            ".write": true,
            "items": {"$id": {".validate": "newData.hasChildren(['name'])"}}
        });
        let data = json!({"items": {"a": {"name": "x", "deep": {"n": 1}}, "b": {"name": "y"}}});

        for gone in [
            json!({"items/a/name": null, "items/a/deep": null}),
            json!({"items/b/name": null}),
        ] {
            check_multi_path(&kept, &data, gone.clone(), DENIED).await;
            check_multi_path(&named, &data, gone, OK).await;
        }
        let deep = json!({"items/a/name": null, "items/a/deep/n": null});
        check_multi_path(&named, &data, deep, OK).await;
        for (writes, named_answer) in [
            (json!({"items/a/deep": null}), OK),
            (json!({"items/a/name": null}), DENIED),
            (
                json!({"items/a/name": null, "items/a/deep/other": null}),
                DENIED,
            ),
            (json!({"items/b/name": null, "items/b/other": 1}), DENIED),
        ] {
            check_multi_path(&named, &data, writes.clone(), named_answer).await;
            if !writes.to_string().contains("deep/other") {
                check_multi_path(&kept, &data, writes, OK).await;
            }
        }
    })
}

#[test]
fn many_unloaded_items_are_emptied_by_one_request() {
    block_on(async {
        // Whether /items is left depends on every item, and none is loaded.
        let rules = json!({".write": true, "items": {".validate": "newData.hasChild('kept')"}});
        let items: serde_json::Map<String, Value> = (0..200)
            .map(|i| (format!("i{i}"), json!({"deep": {"n": i}})))
            .collect();
        let writes: serde_json::Map<String, Value> = (0..200)
            .map(|i| (format!("items/i{i}/deep/n"), Value::Null))
            .collect();
        let data = json!({"items": items, "other": 1});
        check_multi_path(&rules, &data, Value::Object(writes.clone()), OK).await;
        let mut some = writes;
        some.remove("items/i7/deep/n");
        check_multi_path(&rules, &data, Value::Object(some), DENIED).await;
    })
}

#[test]
fn rules_see_the_server_values_a_transaction_stores() {
    block_on(async {
        let rules = json!({
            ".write": true,
            "count": {".validate": "newData.isNumber() && newData.val() <= 10"},
            "at": {".validate": "newData.isNumber()"},
            "object": {".validate": "newData.hasChildren()"}
        });
        let data = json!({"count": 5, "keep": 1});
        let add = |n: i32| json!({"o": "s", "p": "/count", "v": {".sv": {"increment": n}}});
        let time = json!({".sv": "timestamp"});
        for mut f in [
            Fixture::new(rules.clone(), data.clone()),
            Fixture::on_blob(rules.clone(), data).await,
        ] {
            assert_eq!(f.tx(json!([add(6)])).await, DENIED);
            assert_eq!(f.tx(json!([add(3), add(3)])).await, DENIED);
            assert_eq!(
                f.tx(json!([{"o": "s", "p": "/object", "v": time}])).await,
                DENIED
            );
            let ops = json!([add(1), add(2), {"o": "s", "p": "/at", "v": time}]);
            assert_eq!(f.tx(ops).await, OK);
            assert_eq!(f.stored("/count"), json!(8));
            assert!(f.stored("/at").is_number());
            let set_then_add = json!([{"o": "s", "p": "/count", "v": 1}, add(4)]);
            assert_eq!(f.tx(set_then_add).await, OK);
            assert_eq!(f.stored("/count"), json!(5));
        }
    })
}

#[test]
fn a_transaction_loads_the_values_it_increments() {
    block_on(async {
        let counts = |n: usize, value: &dyn Fn(usize) -> Value| -> Value {
            let map = (0..n).map(|i| (format!("c{i}"), value(i)));
            Value::Object(map.collect())
        };
        let increments = |n: usize| {
            let add = counts(n, &|_| json!({"deep": {".sv": {"increment": 1}}}));
            json!([{"o": "u", "p": "/counts", "v": add}])
        };
        let rules = json!({".write": true});
        let data = json!({"counts": counts(1001, &|i| json!({"deep": i}))});

        let mut f = Fixture::on_blob(rules.clone(), data.clone()).await;
        assert_eq!(f.tx(increments(20)).await, OK);
        assert_eq!(f.stored("/counts/c7/deep"), json!(8));

        // As many as a transaction may have operations, and no more.
        let mut f = Fixture::on_blob(rules, data).await;
        assert_eq!(f.tx(increments(1001)).await, "payload_too_large");
        assert_eq!(f.tx(increments(1000)).await, OK);
    })
}

#[test]
fn a_path_outside_the_rules_isnt_checked_by_its_ancestors_children() {
    block_on(async {
        let rules = json!({"a": {".write": true, "c": {".validate": "newData.isNumber()"}}});
        let mut f = Fixture::new(rules, Value::Null);
        assert_eq!(
            f.send(json!({"o": "s", "p": "/a/x", "v": {"c": "text"}}))
                .await,
            OK
        );
        assert_eq!(
            f.send(json!({"o": "s", "p": "/a", "v": {"c": "text"}}))
                .await,
            DENIED
        );
    })
}

#[test]
fn a_set_or_update_loads_the_values_it_increments() {
    block_on(async {
        let add = |n: i32| json!({".sv": {"increment": n}});
        let rules = json!({
            ".write": true,
            "capped": {".validate": "newData.val() <= 10"}
        });
        let data = json!({"n": 41, "deep": {"a": {"n": 5}, "b": 7}, "capped": 9, "s": "text"});
        for (msg, expected) in [
            (json!({"o": "s", "p": "/n", "v": add(1)}), json!({"/n": 42})),
            (
                json!({"o": "u", "p": "/", "v": {"n": add(-1)}}),
                json!({"/n": 40}),
            ),
            (
                json!({"o": "u", "p": "/", "v": {"deep/a/n": add(1), "deep/b": add(2)}}),
                json!({"/deep/a/n": 6, "/deep/b": 9}),
            ),
            (
                json!({"o": "s", "p": "/deep", "v": {"a": {"n": add(1)}, "c": 1}}),
                json!({"/deep": {"a": {"n": 6}, "c": 1}}),
            ),
            (json!({"o": "s", "p": "/s", "v": add(3)}), json!({"/s": 3})),
            (
                json!({"o": "s", "p": "/new", "v": add(3)}),
                json!({"/new": 3}),
            ),
        ] {
            for mut f in [
                Fixture::new(rules.clone(), data.clone()),
                Fixture::on_blob(rules.clone(), data.clone()).await,
            ] {
                assert_eq!(f.send(msg.clone()).await, OK, "{msg}");
                for (path, value) in expected.as_object().unwrap() {
                    assert_eq!(&f.stored(path), value, "{msg} at {path}");
                }
            }
        }

        // The rules see the sum with the stored value.
        for msg in [
            json!({"o": "s", "p": "/capped", "v": add(2)}),
            json!({"o": "u", "p": "/", "v": {"capped": add(2)}}),
        ] {
            let mut f = Fixture::on_blob(rules.clone(), data.clone()).await;
            assert_eq!(f.send(msg.clone()).await, DENIED, "{msg}");
        }

        // One request can only load so many.
        let many: serde_json::Map<String, Value> =
            (0..1001).map(|i| (format!("c{i}"), add(1))).collect();
        for op in ["s", "u"] {
            let mut f = Fixture::on_blob(rules.clone(), data.clone()).await;
            let msg = json!({"o": op, "p": "/deep", "v": many});
            assert_eq!(f.send(msg).await, "payload_too_large", "{op}");
        }
    })
}
