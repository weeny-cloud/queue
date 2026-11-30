use crate::{api::Context, db::Db};
use rusqlite::params;
use serde_json::{Value, json};
use std::{fs, io::Write, path::Path, process::Command};
use uuid::Uuid;

struct Fixture(std::path::PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("weeny-queue-test-{}", Uuid::new_v4())))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn call(db: &mut Db, op: &str, p: Value, t: i64) -> Value {
    let context = Context {
        base: "http://localhost".into(),
        region: "us-east-1".into(),
    };
    let tx = db.conn.transaction().unwrap();
    let value = context.run(&tx, &mut db.segments, op, &p, t).unwrap();
    if let Some(s) = &mut db.segments {
        s.flush().unwrap();
    }
    tx.commit().unwrap();
    value
}
#[test]
fn retains_data_directory_exclusivity_and_engine_format() {
    // A concurrent crash test can fork while this process holds writer.lock.
    // Run the immediate-close/reopen assertion in a process that never forks.
    if std::env::var_os("WQ_TEST_LOCK_CHILD").is_none() {
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage_tests::retains_data_directory_exclusivity_and_engine_format",
            ])
            .env("WQ_TEST_LOCK_CHILD", "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let dir = Fixture::new();
    let db = Db::open(&dir.0, false).unwrap();
    let busy = Db::open(&dir.0, false).err().expect("second writer opened");
    assert_eq!(busy.message, "Data directory already in use");
    drop(db);
    let format = Db::open(&dir.0, true).err().expect("wrong engine opened");
    assert_eq!(
        format.message,
        "Unsupported data format or different storage engine"
    );
    Db::open(&dir.0, false).unwrap();
}
#[test]
fn retention_change_and_batch_size_are_enforced() {
    let dir = Fixture::new();
    let mut db = Db::open(&dir.0, false).unwrap();
    let url = call(&mut db, "CreateQueue", json!({"QueueName":"test"}), 100)["QueueUrl"].clone();
    call(
        &mut db,
        "SendMessage",
        json!({"QueueUrl":url,"MessageBody":"expire"}),
        100,
    );
    call(
        &mut db,
        "SetQueueAttributes",
        json!({"QueueUrl":url,"Attributes":{"MessageRetentionPeriod":"60"}}),
        200,
    );
    assert_eq!(
        call(&mut db, "ReceiveMessage", json!({"QueueUrl":url}), 60100)["Messages"],
        json!([])
    );
    let c = Context {
        base: "http://localhost".into(),
        region: "us-east-1".into(),
    };
    let body = "x".repeat(600000);
    let p = json!({"QueueUrl":url,"Entries":[{"Id":"one","MessageBody":body},{"Id":"two","MessageBody":body}]});
    assert_eq!(
        c.run(&db.conn, &mut db.segments, "SendMessageBatch", &p, 100)
            .unwrap_err()
            .code,
        "BatchRequestTooLong"
    );
}
#[test]
fn increasing_retention_after_restart_preserves_only_live_messages() {
    let dir = Fixture::new();
    let mut db = Db::open(&dir.0, false).unwrap();
    let url = call(
        &mut db,
        "CreateQueue",
        json!({
            "QueueName":"test","Attributes":{"MessageRetentionPeriod":"60"}
        }),
        0,
    )["QueueUrl"]
        .clone();
    for (body, sent) in [("expired", 0), ("live", 30_000)] {
        call(
            &mut db,
            "SendMessage",
            json!({"QueueUrl":url,"MessageBody":body}),
            sent,
        );
    }
    drop(db);

    let mut db = Db::open(&dir.0, false).unwrap();
    call(
        &mut db,
        "SetQueueAttributes",
        json!({"QueueUrl":url,"Attributes":{"MessageRetentionPeriod":"600"}}),
        69_000,
    );
    let reply = call(
        &mut db,
        "ReceiveMessage",
        json!({"QueueUrl":url,"MaxNumberOfMessages":10}),
        91_000,
    );
    let messages = reply["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["Body"], "live");
}

fn seed_segments(path: &Path) {
    let mut db = Db::open(path, true).unwrap();
    let url = call(&mut db, "CreateQueue", json!({"QueueName":"jobs"}), 1000)["QueueUrl"].clone();
    let body = "s".repeat(262144);
    for i in 0..22 {
        call(
            &mut db,
            "SendMessage",
            json!({"QueueUrl":url,"MessageBody":format!("{i}:{body}")}),
            1000,
        );
    }
    let survivor: i64 = db
        .conn
        .query_row("SELECT min(seq) FROM messages", [], |r| r.get(0))
        .unwrap();
    db.conn
        .execute("DELETE FROM messages WHERE seq!=?", params![survivor])
        .unwrap();
}
#[test]
fn interrupted_segment_reclamation_and_torn_tail() {
    let child = std::env::var_os("WQ_TEST_CHILD_DIR");
    if let Some(child) = child {
        let mut db = Db::open(Path::new(&child), true).unwrap();
        db.maintain(1001).unwrap();
        panic!("expected fault hook to terminate this subprocess");
    }
    for cut in ["copied", "committed"] {
        let dir = Fixture::new();
        seed_segments(&dir.0);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage_tests::interrupted_segment_reclamation_and_torn_tail",
            ])
            .env("WQ_TEST_CHILD_DIR", &dir.0)
            .env("WQ_TEST_COMPACTION_CUT", cut)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86));
        let last = fs::read_dir(dir.0.join("segments"))
            .unwrap()
            .map(|r| r.unwrap().path())
            .max()
            .unwrap();
        let mut file = fs::OpenOptions::new().append(true).open(last).unwrap();
        file.write_all(&[0xff, 0x3f, 0x88]).unwrap();
        file.sync_all().unwrap();
        let mut db = Db::open(&dir.0, true).unwrap();
        db.maintain(1001).unwrap();
        let result = call(
            &mut db,
            "ReceiveMessage",
            json!({"QueueUrl":"http://localhost/000000000000/jobs"}),
            1001,
        );
        assert!(
            result["Messages"][0]["Body"]
                .as_str()
                .unwrap()
                .starts_with("0:")
        );
    }
}

#[test]
fn interrupted_lease_delete_and_dead_letter_are_atomic() {
    let ctx = Context {
        base: "http://localhost".into(),
        region: "us-east-1".into(),
    };
    if let Some(path) = std::env::var_os("WQ_TEST_TRANSACTION_DIR") {
        let mut db = Db::open(Path::new(&path), false).unwrap();
        let command = std::env::var("WQ_TEST_COMMAND").unwrap();
        let p = json!({"QueueUrl":"http://localhost/000000000000/source","ReceiptHandle":std::env::var("WQ_TEST_RECEIPT").unwrap(),"VisibilityTimeout":10});
        let tx = db.conn.transaction().unwrap();
        ctx.run(&tx, &mut db.segments, &command, &p, 1001).unwrap();
        if std::env::var("WQ_TEST_COMMIT").unwrap() == "true" {
            tx.commit().unwrap();
        }
        std::process::exit(86);
    }
    for operation in ["lease", "delete", "redrive"] {
        for committed in [false, true] {
            let dir = Fixture::new();
            let mut db = Db::open(&dir.0, false).unwrap();
            let dest =
                call(&mut db, "CreateQueue", json!({"QueueName":"dead"}), 1000)["QueueUrl"].clone();
            let redrive = json!({"maxReceiveCount":"1","deadLetterTargetArn":"arn:aws:sqs:us-east-1:000000000000:dead"});
            let source = call(
                &mut db,
                "CreateQueue",
                json!({"QueueName":"source","Attributes":{"RedrivePolicy":redrive.to_string()}}),
                1000,
            )["QueueUrl"]
                .clone();
            call(
                &mut db,
                "SendMessage",
                json!({"QueueUrl":source,"MessageBody":"job"}),
                1000,
            );
            let mut handle = String::new();
            if operation != "lease" {
                let visibility = if operation == "redrive" { 0 } else { 10 };
                let r = call(
                    &mut db,
                    "ReceiveMessage",
                    json!({"QueueUrl":source,"VisibilityTimeout":visibility}),
                    1000,
                );
                handle = r["Messages"][0]["ReceiptHandle"]
                    .as_str()
                    .unwrap()
                    .to_owned();
            }
            drop(db);
            let command = if operation == "delete" {
                "DeleteMessage"
            } else {
                "ReceiveMessage"
            };
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage_tests::interrupted_lease_delete_and_dead_letter_are_atomic",
                ])
                .env("WQ_TEST_TRANSACTION_DIR", &dir.0)
                .env("WQ_TEST_COMMAND", command)
                .env("WQ_TEST_COMMIT", committed.to_string())
                .env("WQ_TEST_RECEIPT", &handle)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(86));
            let mut db = Db::open(&dir.0, false).unwrap();
            let count = |db: &mut Db, url: &Value, key: &str| {
                call(
                    db,
                    "GetQueueAttributes",
                    json!({"QueueUrl":url,"AttributeNames":[key]}),
                    1002,
                )["Attributes"][key]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap()
            };
            let ready = count(&mut db, &source, "ApproximateNumberOfMessages");
            let leased = count(&mut db, &source, "ApproximateNumberOfMessagesNotVisible");
            let dead = count(&mut db, &dest, "ApproximateNumberOfMessages");
            let expected = match (operation, committed) {
                ("lease", true) | ("delete", false) => (0, 1, 0),
                ("delete", true) => (0, 0, 0),
                ("redrive", true) => (0, 0, 1),
                _ => (1, 0, 0),
            };
            assert_eq!(
                (ready, leased, dead),
                expected,
                "{operation} committed={committed}"
            );
        }
    }
}
