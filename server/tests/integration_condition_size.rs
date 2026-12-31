//! A transaction condition obeys the read size limit. The limit is set for the
//! whole process, so this has a test binary to itself.

mod common;

use common::{TestServer, TransactionOp, run_test};
use lark_blob::{ArcValue, StdBlobIO, write_blob};
use serde_json::{Value, json};
use tempfile::TempDir;

#[test]
fn test_condition_on_a_subtree_over_the_read_limit_is_refused() {
    run_test(|| async {
        lark_server::protocol::set_max_response_size(10_000);

        let temp_dir = TempDir::new().unwrap();
        let data_dir = temp_dir.path().to_str().unwrap();
        let db_dir = temp_dir.path().join("test-project/big");
        std::fs::create_dir_all(&db_dir).unwrap();
        // Many different values, so the blob can't compress them to under the limit.
        let big: Vec<String> = (0..3_000_u64)
            .map(|i| format!("{:016x}", (i + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)))
            .collect();
        let data = json!({"big": big, "small": 1});
        futures::executor::block_on(async {
            let io = StdBlobIO::create(&db_dir.join("blob.lark")).unwrap();
            write_blob(&io, &ArcValue::from_value(data)).await.unwrap();
        });

        let server = TestServer::with_persistence(data_dir);
        let rules = json!({"rules": {".read": true, ".write": true}});
        server
            .set_rules_with_ephemeral("test-project", rules, false)
            .unwrap();
        let mut client = server.client();
        client.connect("test-project/big").await;

        let write_if = |path: &str, expected: Option<Value>| {
            let op = |op: &str, path: &str, value| TransactionOp {
                op: op.to_string(),
                path: path.to_string(),
                value,
                hash: None,
            };
            vec![op("c", path, expected), op("s", "/done", Some(json!(path)))]
        };

        let condition = client
            .transaction(write_if("/big", Some(json!(1))))
            .await
            .unwrap_err();
        assert!(condition.contains("Subtree too large"), "{condition}");
        assert_eq!(client.once("/done").await.unwrap(), Value::Null);

        client
            .transaction(write_if("/small", Some(json!(1))))
            .await
            .unwrap();
        assert_eq!(client.once("/done").await.unwrap(), json!("/small"));
    });
}
