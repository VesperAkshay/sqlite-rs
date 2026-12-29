//! Search contracts.
#![forbid(unsafe_code)]
use sqlite_core::{Database, Error, Value::Integer as I};
use sqlite_fts::{FtsConfig, FtsIndex};
#[test]
fn lifecycle() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT); INSERT INTO docs VALUES(1,'rust rust sql'),(2,'sql')")?;
    let index = FtsIndex::create(&mut db, FtsConfig::new("test", "docs", &["body"]))?;
    assert_eq!(
        db.query("SELECT doc_count,total_tokens FROM _fts_test_meta")?
            .rows,
        [vec![I(2), I(4)]]
    );
    db.execute("UPDATE docs SET body='new' WHERE id=1; DELETE FROM docs WHERE id=2;INSERT INTO docs VALUES(3,'new new')")?;
    index.sync(&mut db)?;
    assert_eq!(
        db.query("SELECT df FROM _fts_test_terms")?.rows,
        [vec![I(2)]]
    );
    index.rebuild(&mut db)?;
    index.drop(&mut db)?;
    Ok(())
}

use sqlite_core::{
    ExecutionResult, MemoryVfs, OpenOptions,
    Value::{Real, Text as T},
};
use sqlite_fts::{HybridSearch, Tokenizer, register};
#[test]
fn lexical() -> Result<(), Error> {
    assert_eq!(
        Tokenizer::Code.tokenize("rustLang snake_case 世界 42"),
        ["rust", "lang", "snake", "case", "世界", "42"]
    );
    assert_eq!(
        Tokenizer::Porter.tokenize("running ponies relational caresses agreed"),
        ["run", "poni", "relat", "caress", "agre"]
    );
    let mut db = Database::open_in_memory()?;
    register(&mut db)?;
    db.execute("CREATE TABLE docs(body TEXT); INSERT INTO docs VALUES('rust rust sql'),('sql'),('rusty red sql')")?;
    FtsIndex::create(&mut db, FtsConfig::new("test", "docs", &["body"]))?;
    let row = db.query("SELECT * FROM bm25_search('test','rust',5)")?;
    let expected = (1.0_f64 + 2.5 / 1.5).ln() * 4.4 / (2. + 1.2 * (0.25 + 0.75 * 9. / 7.));
    let Real(score) = row.rows[0][1] else {
        panic!()
    };
    assert!((score - expected).abs() < 1e-12);
    for (q, ids) in [
        ("rust*", vec![1, 3]),
        ("\"rust sql\"", vec![1]),
        ("rust AND sql", vec![1]),
        ("rust OR rusty", vec![1, 3]),
        ("sql NOT rust*", vec![2]),
        ("sql -rust", vec![2, 3]),
        ("!!!", vec![]),
        ("", vec![]),
    ] {
        let mut stmt = db.prepare("SELECT rowid FROM bm25_search('test',?,10) ORDER BY rowid")?;
        let rows = db.query_prepared(stmt.bind(1, q)?)?.rows;
        assert_eq!(
            rows,
            ids.into_iter().map(|id| vec![I(id)]).collect::<Vec<_>>(),
            "{q}"
        );
    }
    assert_eq!(db.query("SELECT fts_highlight('Rust SQL','ru*','[',']'), fts_snippet('a b c Rust SQL','rust','[',']','...',2)")?.rows[0],[T("[Rust] SQL".into()),T("...[Rust] SQL".into())]);
    Ok(())
}
#[test]
fn live() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    register(&mut db)?;
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT); INSERT INTO docs VALUES(1,'rust'),(2,'rust')")?;
    let idx = FtsIndex::create(&mut db, FtsConfig::new("test", "docs", &["body"]))?;
    let sql = "SELECT rowid,score FROM bm25_search('test','rust',5)";
    let before = db.query(sql)?;
    let dml = "UPDATE docs SET body='sql' WHERE id=1;DELETE FROM docs WHERE id=2;INSERT INTO docs VALUES(3,'rust')";
    let results = db.execute(&format!("BEGIN;{dml};{sql};ROLLBACK"))?;
    assert!(
        results
            .iter()
            .any(|r| matches!(r,ExecutionResult::Query(q) if q.rows.len()==1&&q.rows[0][0]==I(3)))
    );
    assert_eq!(before, db.query(sql)?);
    db.execute(&format!("BEGIN;{dml};COMMIT"))?;
    let pending = db.query(sql)?;
    idx.sync(&mut db)?;
    assert_eq!(pending, db.query(sql)?);
    assert_eq!(
        db.query("SELECT count(*) FROM _fts_test_pending")?.rows,
        [vec![I(0)]]
    );
    Ok(())
}
#[test]
fn hybrid() -> Result<(), Error> {
    let mut db = OpenOptions::new()
        .vfs(std::sync::Arc::new(MemoryVfs::new()))
        .open("search")?;
    register(&mut db)?;
    sqlite_vec::register(&mut db)?;
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT,v BLOB,tag INTEGER,bits BLOB GENERATED ALWAYS AS(vec_quantize_bit(v)) STORED);
 INSERT INTO docs(id,body,v,tag) VALUES(1,'rust',vec_f32('[1,0,0,0,0,0,0,0]'),1),(2,'rust rust',NULL,2),(3,'sql',vec_f32('[0,1,0,0,0,0,0,0]'),1)")?;
    FtsIndex::create(&mut db, FtsConfig::new("test", "docs", &["body"]))?;
    let q = sqlite_vec::VectorF32::parse_json("[1,0,0,0,0,0,0,0]")?;
    let hits =
        HybridSearch::new("test", "docs", "v")
            .depth(2)
            .search(&mut db, "rust", q.as_bytes(), 3)?;
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0].rowid, 1);
    assert!((hits[0].rrf_score - 1. / 62. - 1. / 61.).abs() < 1e-12);
    assert!(hits.iter().any(|h| h.vec_distance.is_none()));
    assert!(hits.iter().any(|h| h.bm25_score.is_none()));
    let other = HybridSearch::new("test", "docs", "v")
        .depth(2)
        .binary("bits", 3)
        .filter("tag", I(1))
        .search(&mut db, "rust", q.as_bytes(), 3)?;
    assert_eq!(other.iter().map(|h| h.rowid).collect::<Vec<_>>(), [1, 3]);
    assert_eq!(
        db.query("SELECT rrf_score(NULL,NULL),rrf_score(NULL,1,1,1,4)")?
            .rows[0],
        [Real(0.), Real(2.)]
    );
    Ok(())
}
#[test]
fn portable() -> Result<(), Error> {
    let file = std::env::temp_dir().join(format!(
        "fts-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let mut db = OpenOptions::new().open(&file)?;
        register(&mut db)?;
        sqlite_vec::register(&mut db)?;
        db.execute(
            "CREATE TABLE docs(body TEXT,v BLOB); INSERT INTO docs VALUES('rust',vec_f32('[1,2]'))",
        )?;
        let mut cfg = FtsConfig::new("test", "docs", &["body"]);
        cfg.tokenizer = Tokenizer::Porter;
        let idx = FtsIndex::create(&mut db, cfg)?;
        db.execute("INSERT INTO docs VALUES('running',NULL)")?;
        idx.sync(&mut db)?;
    }
    let output=std::process::Command::new(std::env::var_os("SQLITE3_BIN").unwrap_or_else(||"sqlite3".into())).arg(&file).arg("PRAGMA integrity_check; SELECT count(*) FROM _fts_test_postings;SELECT length(v) FROM docs WHERE rowid=1;INSERT INTO docs VALUES('runner',NULL);SELECT doc_id FROM _fts_test_pending").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .replace('\r', ""),
        "ok\n2\n8\n3"
    );
    {
        let mut db = OpenOptions::new().open(&file)?;
        register(&mut db)?;
        assert_eq!(
            db.query("SELECT rowid FROM bm25_search('test','runs',10)")?
                .rows,
            [vec![I(2)]]
        );
        assert_eq!(
            db.query("SELECT rowid FROM bm25_search('test','runner',10)")?
                .rows,
            [vec![I(3)]]
        );
        FtsIndex::open("test")?.sync(&mut db)?;
    }
    std::fs::remove_file(file).unwrap();
    Ok(())
}

#[test]
fn fields_and_atomic_sync() -> Result<(), Error> {
    let mut db = OpenOptions::new()
        .vfs(std::sync::Arc::new(MemoryVfs::new()))
        .open("multi.db")?;
    register(&mut db)?;
    db.execute(
        "PRAGMA journal_mode=WAL;CREATE TABLE notes(id INTEGER PRIMARY KEY,title TEXT,body TEXT);
        INSERT INTO notes VALUES(1,'Rust','language'),(2,'Rust language','guide')",
    )?;
    let idx = FtsIndex::create(
        &mut db,
        FtsConfig::new("multi", "notes", &["title", "body"]),
    )?;
    assert_eq!(
        db.query("SELECT rowid FROM bm25_search('multi','\"Rust language\"',10)")?
            .rows,
        [vec![I(2)]]
    );
    db.execute(
        "UPDATE notes SET body='updated' WHERE id=1;
        UPDATE notes SET body=x'ff' WHERE id=2",
    )?;
    assert!(idx.sync(&mut db).is_err());
    assert_eq!(
        db.query("SELECT df FROM _fts_multi_terms WHERE term='guide'")?
            .rows,
        [vec![I(1)]]
    );
    assert_eq!(
        db.query("SELECT count(*) FROM _fts_multi_pending")?.rows,
        [vec![I(4)]]
    );
    db.execute("UPDATE notes SET body='updated' WHERE id=2")?;
    let sql = "SELECT rowid,score FROM bm25_search('multi','updated',10,0.8,0.25)";
    let live = db.query(sql)?;
    assert_eq!(live.rows.len(), 2);
    idx.sync(&mut db)?;
    assert_eq!(db.query(sql)?, live);
    for bad in [
        "SELECT * FROM bm25_search('multi','a',0)",
        "SELECT * FROM bm25_search('multi','a',1,1.2,2)",
        "SELECT * FROM bm25_search('x;drop table notes','a',1)",
        "SELECT rrf_score(0,2)",
    ] {
        assert!(db.query(bad).is_err(), "{bad}");
    }
    Ok(())
}
