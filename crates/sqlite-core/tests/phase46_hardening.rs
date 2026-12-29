//! Cross-engine application snapshots and defensive format validation.
#![forbid(unsafe_code)]
#[path = "common/phase46.rs"]
mod support;
use sqlite_core::{BackupStep, Database, PageSize, Value};
use std::{fs, path::Path, process::Command};
use support::Scratch;

fn cli(bin: &Path, path: &Path, sql: &str) -> String {
    let result = Command::new(bin)
        .arg("-batch")
        .arg("-bail")
        .arg(path)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout)
        .unwrap()
        .replace("\r\n", "\n")
}

fn round_trip(id: usize, schema: &str, write: &str, query: &str, expected: &str) {
    let Some(bin) = support::pinned() else {
        return;
    };
    let dir = Scratch::new(id);
    let live = dir.0.join("live.db");
    cli(&bin, &live, schema);
    let mut db = Database::open(&live).unwrap();
    if schema.contains("journal_mode=WAL") {
        assert_eq!(
            db.query("PRAGMA journal_mode").unwrap().rows[0][0],
            Value::Text("wal".into())
        );
    }
    db.execute("PRAGMA foreign_keys=ON").unwrap();
    db.execute(write).unwrap();
    let check = |rows: Vec<Vec<Value>>| {
        let mut text = String::new();
        for row in rows {
            text.push_str(
                &row.iter()
                    .map(|v| match v {
                        Value::Text(s) => s.clone(),
                        Value::Integer(n) => n.to_string(),
                        _ => panic!("unexpected {v:?}"),
                    })
                    .collect::<Vec<_>>()
                    .join("|"),
            );
            text.push('\n');
        }
        assert_eq!(text, expected);
    };
    check(db.query(query).unwrap().rows);
    let copy = dir.0.join("copy.db");
    let mut dst = Database::open_or_create(&copy, PageSize::new(4096).unwrap()).unwrap();
    assert_eq!(db.backup_to(&mut dst).step(-1).unwrap(), BackupStep::Done);
    drop(dst);
    let image = db.serialize().unwrap();
    let exported = dir.0.join("serialized.db");
    fs::write(&exported, &image).unwrap();
    let mut mem = Database::deserialize(&image).unwrap();
    check(mem.query(query).unwrap().rows);
    db.execute("VACUUM").unwrap();
    check(db.query(query).unwrap().rows);
    drop(db);
    for path in [&live, &copy, &exported] {
        let observed = cli(
            &bin,
            path,
            &format!("{query};PRAGMA integrity_check;PRAGMA foreign_key_check;"),
        );
        assert_eq!(observed, format!("{expected}ok\n"), "{}", path.display());
    }
}
#[test]
fn places() {
    round_trip(
        21,
        r"
 CREATE TABLE places(id INTEGER PRIMARY KEY,url TEXT UNIQUE,n INTEGER DEFAULT 0);
 CREATE TABLE visits(id INTEGER PRIMARY KEY,pid INTEGER REFERENCES places ON DELETE CASCADE,stamp INTEGER);
 CREATE TABLE tags(pid INTEGER REFERENCES places(id),tag TEXT,PRIMARY KEY(pid,tag)) WITHOUT ROWID;
 CREATE TRIGGER track AFTER INSERT ON visits BEGIN UPDATE places SET n=n+1 WHERE id=new.pid; END;
 CREATE VIEW history AS SELECT p.id,p.url,p.n,max(v.stamp) AS latest FROM places p JOIN visits v ON p.id=v.pid GROUP BY p.id,p.url,p.n;
 INSERT INTO places(id,url) VALUES(1,'site/a'),(2,'site/b');
 INSERT INTO visits VALUES(1,1,40);
 INSERT INTO tags VALUES(1,'docs');",
        "BEGIN;INSERT INTO visits VALUES(2,1,41),(3,2,99);INSERT INTO tags VALUES(2,'code');COMMIT;",
        "SELECT h.url,h.n,h.latest,t.tag FROM history h JOIN tags t ON h.id=t.pid ORDER BY h.id",
        "site/a|2|41|docs\nsite/b|1|99|code\n",
    );
}
#[test]
fn notes() {
    round_trip(
        22,
        r#"PRAGMA journal_mode=WAL;
 CREATE TABLE notes(id INTEGER PRIMARY KEY,meta TEXT NOT NULL,body BLOB,kind TEXT GENERATED ALWAYS AS (json_extract(meta,'$.kind')) STORED) STRICT;
 CREATE INDEX note_by_owner ON notes(json_extract(meta,'$.owner'));
 INSERT INTO notes(id,meta,body) VALUES(1,'{"kind":"note","owner":"ada"}',zeroblob(72000));"#,
        r#"PRAGMA wal_autocheckpoint=0; BEGIN;INSERT INTO notes(id,meta,body) VALUES(2,'{"kind":"memo","owner":"ada"}',zeroblob(90000));UPDATE notes SET meta=json_set(meta,'$.kind','task') WHERE id=1;COMMIT;"#,
        "SELECT id,kind,length(body),json_extract(meta,'$.owner') FROM notes WHERE json_extract(meta,'$.owner')='ada' ORDER BY id",
        "1|task|72000|ada\n2|memo|90000|ada\n",
    );
}

fn fixture() -> Vec<u8> {
    let mut db = Database::open_memory(PageSize::new(512).unwrap()).unwrap();
    db.execute("CREATE TABLE sample(id INTEGER PRIMARY KEY,p BLOB);CREATE TABLE big(p BLOB);INSERT INTO big VALUES(zeroblob(5000));").unwrap();
    db.with_transaction(|tx| {
        for id in 1..=40 {
            tx.execute(&format!("INSERT INTO sample VALUES({id},zeroblob(95))"))?;
        }
        Ok(())
    })
    .unwrap();
    db.serialize().unwrap()
}
// A valid image can contain changed user data. Reject structural corruption,
// while accepting payload changes when both readers see a consistent file.
fn inspect(file: &Path, image: &[u8]) -> (bool, bool) {
    fn rejected<
        S: sqlite_core::__internal::LockableStore + sqlite_core::__internal::WritablePageStore,
        J: sqlite_core::__internal::JournalStore,
    >(
        opened: Result<Database<S, J>, sqlite_core::Error>,
    ) -> bool {
        let Ok(mut db) = opened else {
            return true;
        };
        let scan = db.query("SELECT id,p FROM sample ORDER BY id");
        let overflow = db.query("SELECT p FROM big");
        let integrity = db.query("PRAGMA integrity_check");
        scan.is_err()
            || overflow.is_err()
            || !matches!(integrity,Ok(q) if q.rows==[vec![Value::Text("ok".into())]])
    }
    fs::write(file, image).unwrap();
    (
        rejected(Database::open_read_only(file)),
        rejected(Database::deserialize(image)),
    )
}

#[test]
fn invalid_structures() {
    let dir = Scratch::new(23);
    let file = dir.0.join("image.db");
    let original = fixture();
    assert_eq!(inspect(&file, &original), (false, false));
    for len in [0, 1, 16, 99, 100, 511, original.len() - 1] {
        assert_eq!(
            inspect(&file, &original[..len]),
            (true, true),
            "length {len}"
        );
    }
    assert_eq!(original[512], 5);
    let mut failures = vec![];
    let mut check = |name: &str, off: usize, bytes: &[u8]| {
        let mut image = original.clone();
        image[off..off + bytes.len()].copy_from_slice(bytes);
        let rejected = inspect(&file, &image);
        if rejected != (true, true) {
            failures.push((name.to_owned(), rejected));
        }
    };
    check("magic", 0, b"!");
    // Page size is a two-byte field. 131072 truncates to the invalid zero encoding.
    for n in [0u32, 256, 513, 131_072] {
        check("page size", 16, &n.to_be_bytes()[2..]);
    }
    check("reserved", 20, &[33]);
    for n in [2u32, 3] {
        check("encoding", 56, &n.to_be_bytes());
    }
    check("page count", 28, &u32::MAX.to_be_bytes());
    check("cell pointer", 108, &[0, 1]);
    check("freeblock outside page", 101, &[1, 255]);
    check("freeblock overlaps cell", 101, &original[108..110]);
    check("cyclic child", 512 + 8, &2u32.to_be_bytes());
    let overflow = original
        .as_chunks::<512>()
        .0
        .iter()
        .enumerate()
        .skip(3)
        .find(|(_, b)| b[0..3] == [0, 0, 0] && b[3] != 0)
        .unwrap()
        .0;
    check(
        "overflow loop",
        overflow * 512,
        &u32::try_from(overflow + 1).unwrap().to_be_bytes(),
    );
    // Force the last byte of the page to request a varint continuation.
    let mut truncated = original.clone();
    truncated[108..110].copy_from_slice(&511u16.to_be_bytes());
    truncated[511] = 0x80;
    assert_eq!(inspect(&file, &truncated), (true, true));
    let first = usize::from(u16::from_be_bytes([original[108], original[109]]));
    check("record header", first + 2, &[0xff; 9]);
    assert_eq!(failures.len(), 0, "{failures:?}");
}
#[test]
fn seeded_images() {
    let dir = Scratch::new(24);
    let file = dir.0.join("damage.db");
    let original = fixture();
    let mut state = 0x46ac_1725_u32;
    let mut rejected = 0;
    for n in 0..500 {
        let mut bytes = original.clone();
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let pos = if n % 2 == 0 {
            state as usize % 112
        } else {
            state as usize % bytes.len()
        };
        bytes[pos] ^= if n % 3 == 0 {
            state.to_be_bytes()[0] | 1
        } else {
            1 << (state >> 29)
        };
        let (disk, memory) = inspect(&file, &bytes);
        if disk || memory {
            rejected += 1;
        }
    }
    println!("500 seeded images, {rejected} rejected by one or both readers");
    assert!(rejected > 0);
}
