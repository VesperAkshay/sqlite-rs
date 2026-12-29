//! SQLite sqllogictest compatibility runner. Each file gets a fresh database.
#![forbid(unsafe_code)]
#[path = "sqllogictest/md5.rs"]
mod md5;
#[path = "sqllogictest/oracle.rs"]
mod oracle;
#[path = "common/phase46.rs"]
mod support;
use sqlite_core::{Database, ExecutionResult, PageSize, Value};
use std::{
    collections::HashMap,
    env, fs,
    path::{Path, PathBuf},
};
struct Record {
    line: usize,
    sql: String,
    kind: Kind,
}
enum Kind {
    Statement(bool),
    Query {
        types: String,
        sort: String,
        label: Option<String>,
        expected: Vec<String>,
        threshold: usize,
    },
}
fn parse(source: &str) -> Vec<Record> {
    let mut lines = source.lines().enumerate();
    let mut records = Vec::new();
    let mut skip = false;
    let mut threshold = 8;
    while let Some((pos, line)) = lines.next() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields = line.split_whitespace().collect::<Vec<_>>();
        match fields.as_slice() {
            ["onlyif" | "skipif", db] => {
                skip |= db.eq_ignore_ascii_case("sqlite") == (fields[0] == "skipif");
                continue;
            }
            ["hash-threshold", n] => {
                threshold = n.parse().unwrap();
                continue;
            }
            ["halt"] => break,
            _ => {}
        }
        let mut sql = Vec::new();
        let mut results = false;
        for (_, s) in lines.by_ref() {
            if s.trim().is_empty() {
                break;
            }
            if s.trim() == "----" {
                results = true;
                break;
            }
            sql.push(s);
        }
        let mut expected = Vec::new();
        if results {
            for (_, s) in lines.by_ref() {
                if s.is_empty() {
                    break;
                }
                expected.push(s.to_owned());
            }
        }
        if std::mem::take(&mut skip) {
            continue;
        }
        let kind = match fields.as_slice() {
            ["statement", status, ..] if matches!(*status, "ok" | "error") => {
                Kind::Statement(*status == "ok")
            }
            ["query", types, opts @ ..] if opts.len() <= 2 => {
                assert!(types.chars().all(|t| matches!(t, 'I' | 'T' | 'R')));
                let sort = opts.first().copied().unwrap_or("nosort");
                assert!(matches!(sort, "nosort" | "rowsort" | "valuesort"));
                Kind::Query {
                    types: (*types).into(),
                    sort: sort.into(),
                    label: opts.get(1).map(|s| (*s).into()),
                    expected,
                    threshold,
                }
            }
            _ => panic!("line {} unsupported directive {line}", pos + 1),
        };
        assert!(!sql.is_empty(), "line {} missing SQL", pos + 1);
        records.push(Record {
            line: pos + 1,
            sql: sql.join("\n"),
            kind,
        });
    }
    records
}
fn cell(value: &Value, t: u8) -> String {
    let text = match value {
        Value::Null => return "NULL".into(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
        Value::Integer(n) => n.to_string(),
        Value::Real(r) => sqlite_core::__internal::format_sqlite_real(*r),
        Value::Text(s) => s.clone(),
    };
    match t {
        b'I' => text
            .parse::<i64>()
            .unwrap_or_else(|_| {
                let s = text.trim_start();
                let n = s
                    .trim_start_matches(['+', '-'])
                    .bytes()
                    .take_while(u8::is_ascii_digit)
                    .count();
                s[..n + usize::from(s.starts_with(['+', '-']))]
                    .parse()
                    .unwrap_or_default()
            })
            .to_string(),
        b'R' => format!("{:.3}", text.parse::<f64>().unwrap_or_default()),
        _ if text.is_empty() => "(empty)".into(),
        _ => text
            .bytes()
            .take_while(|b| *b != 0)
            .map(|b| {
                if (32..127).contains(&b) {
                    char::from(b)
                } else {
                    '@'
                }
            })
            .collect(),
    }
}
type Rows = Vec<Vec<Value>>;
fn verify(
    rec: &Record,
    result: Result<Rows, String>,
    labels: &mut HashMap<String, String>,
) -> Result<(), String> {
    let Kind::Query {
        types,
        sort,
        label,
        expected,
        threshold,
    } = &rec.kind
    else {
        if matches!(rec.kind, Kind::Statement(false)) {
            return result
                .err()
                .map(|_| ())
                .ok_or_else(|| "expected a statement error".into());
        }
        return result.map(|_| ());
    };
    let mut rows = vec![];
    for row in result? {
        if row.len() != types.len() {
            return Err(format!(
                "expected {} columns, got {}",
                types.len(),
                row.len()
            ));
        }
        rows.push(
            row.iter()
                .zip(types.bytes())
                .map(|(v, t)| cell(v, t))
                .collect::<Vec<_>>(),
        );
    }
    if sort == "rowsort" {
        rows.sort_unstable();
    }
    let mut flat: Vec<_> = rows.into_iter().flatten().collect();
    if sort == "valuesort" {
        flat.sort_unstable();
    }
    let hashed = expected.len() == 1
        && expected[0]
            .split_once(" values hashing to ")
            .is_some_and(|(n, h)| n.parse::<usize>().is_ok() && h.len() == 32);
    if hashed || label.is_some() || (*threshold > 0 && flat.len() > *threshold) {
        let bytes = flat
            .iter()
            .flat_map(|s| s.bytes().chain(std::iter::once(b'\n')))
            .collect::<Vec<_>>();
        let hash = format!("{} values hashing to {}", flat.len(), md5::digest(&bytes));
        if let Some(name) = label
            && labels.entry(name.clone()).or_insert_with(|| hash.clone()) != &hash
        {
            return Err(format!("label {name} changed"));
        }
        if hashed {
            flat = vec![hash];
        } else if *threshold > 0 && flat.len() > *threshold && &flat != expected {
            return Err(format!(
                "expected {} literal values, got {hash}",
                expected.len()
            ));
        }
    }
    if &flat != expected {
        return Err(format!("expected {expected:?}, got {flat:?}"));
    }
    Ok(())
}
fn run(db_path: &Path, mode: &str, records: &[Record]) -> Vec<Result<Rows, String>> {
    let mut db = Database::open_or_create(db_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(&format!("PRAGMA journal_mode={mode}")).unwrap();
    assert_eq!(
        db.query("PRAGMA journal_mode").unwrap().rows[0][0],
        Value::Text(mode.to_lowercase())
    );
    let mut results = Vec::new();
    let mut iter = records.iter();
    while let Some(rec) = iter.next() {
        if rec
            .sql
            .split_whitespace()
            .next()
            .unwrap()
            .trim_end_matches(';')
            .eq_ignore_ascii_case("BEGIN")
        {
            let mut tx = db.begin_deferred().unwrap();
            results.push(Ok(vec![]));
            for next in iter.by_ref() {
                let cmd = next.sql.trim_end_matches(';').to_ascii_uppercase();
                if matches!(
                    cmd.as_str(),
                    "END"
                        | "END TRANSACTION"
                        | "COMMIT"
                        | "COMMIT TRANSACTION"
                        | "ROLLBACK"
                        | "ROLLBACK TRANSACTION"
                ) {
                    let res = if cmd.starts_with("ROLLBACK") {
                        tx.rollback()
                    } else {
                        tx.commit()
                    };
                    results.push(res.map(|()| vec![]).map_err(|e| e.to_string()));
                    break;
                }
                results.push(outcome(tx.execute(&next.sql), next));
            }
        } else {
            results.push(outcome(db.execute(&rec.sql), rec));
        }
    }
    results
}
fn outcome(
    res: Result<Vec<ExecutionResult>, sqlite_core::Error>,
    rec: &Record,
) -> Result<Rows, String> {
    let mut results = res.map_err(|e| e.to_string())?;
    match results.pop() {
        Some(ExecutionResult::Query(q)) => {
            if let Kind::Query { types, .. } = &rec.kind
                && q.columns.len() != types.len()
            {
                return Err("column count mismatch".into());
            }
            Ok(q.rows)
        }
        _ if matches!(rec.kind, Kind::Statement(_)) => Ok(vec![]),
        _ => Err("expected query".into()),
    }
}
fn collect(root: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            collect(&path, files);
        } else if path.extension().is_some_and(|s| s == "test") {
            files.push(path);
        }
    }
}
#[test]
fn corpus() {
    let mut files = vec![];
    collect(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sqllogictest"),
        &mut files,
    );
    if let Some(root) = env::var_os("SQLITE_RS_SLT_DIR") {
        let initial = files.len();
        collect(Path::new(&root), &mut files);
        assert!(files.len() > initial, "empty external SLT corpus");
    }
    files.sort();
    let bin = support::pinned();
    let mut queries = 0;
    let mut errors = vec![];
    for (n, file) in files.iter().enumerate() {
        let records = parse(&fs::read_to_string(file).unwrap());
        let dir = support::Scratch::new(n);
        let count = records
            .iter()
            .filter(|r| matches!(r.kind, Kind::Query { .. }))
            .count();
        queries += count;
        let mut check = |name: &str, output: Vec<Result<Rows, String>>| {
            assert_eq!(output.len(), records.len());
            let mut labels = HashMap::new();
            for (rec, res) in records.iter().zip(output) {
                if let Err(e) = verify(rec, res, &mut labels) {
                    errors.push(format!(
                        "{name} {}:{} {} {e}",
                        file.display(),
                        rec.line,
                        rec.sql
                    ));
                }
            }
        };
        if let Some(bin) = &bin {
            check("sqlite3", oracle::execute(bin, &dir.0, &records));
        }
        for mode in ["delete", "wal"] {
            check(mode, run(&dir.0.join(mode), mode, &records));
        }
        eprintln!("{} {count} queries", file.display());
    }
    assert!(queries >= 200);
    eprintln!(
        "{} files, {queries} queries, DELETE + WAL, oracle={bin:?}, {} errors",
        files.len(),
        errors.len()
    );
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn directives_and_mismatch_diagnostics() {
    let records = parse(
        "onlyif mysql\nstatement ok\nSELECT 1\n\nskipif sqlite\nstatement error\nSELECT 2\n\nhash-threshold 1\nonlyif sqlite\nquery I valuesort x\nSELECT 3\n----\n3\n\nhalt\n\nbogus\n",
    );
    assert_eq!(records.len(), 1);
    let mut labels = HashMap::new();
    verify(&records[0], Ok(vec![vec![Value::Integer(3)]]), &mut labels).unwrap();
    let error = verify(&records[0], Ok(vec![vec![Value::Integer(4)]]), &mut labels).unwrap_err();
    assert!(error.contains("label x changed"));
}
