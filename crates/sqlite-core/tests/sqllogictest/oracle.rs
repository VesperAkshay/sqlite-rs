//! Batch the reference run while preserving connection and transaction state.
use super::{Record, Rows, Value};
use std::{fs, io::Write, path::Path, process::Command};
pub fn execute(bin: &Path, dir: &Path, records: &[Record]) -> Vec<Result<Rows, String>> {
    let path = dir.join("input.sql");
    let mut script = fs::File::create(&path).unwrap();
    let mut starts = vec![];
    let marker = format!("__slt_{}__", std::process::id());
    writeln!(script, ".mode quote --escape off").unwrap();
    let mut line = 2;
    for rec in records {
        assert!(
            !rec.sql.lines().any(|s| s.trim_start().starts_with('.')),
            "shell commands are not SLT inputs"
        );
        starts.push(line + 1);
        writeln!(script, ".print {marker}\n{}\n;", rec.sql).unwrap();
        line += rec.sql.lines().count() + 2;
    }
    drop(script);
    let result = Command::new(bin)
        .args(["-batch", "-init"])
        .arg(if cfg!(windows) { "NUL" } else { "/dev/null" })
        .arg(":memory:")
        .current_dir(dir)
        .stdin(fs::File::open(path).unwrap())
        .output()
        .unwrap();
    let text = String::from_utf8(result.stdout)
        .unwrap()
        .replace("\r\n", "\n");
    let mut outputs = text
        .split(&format!("{marker}\n"))
        .skip(1)
        .map(|s| Ok(decode(s)))
        .collect::<Vec<_>>();
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert_eq!(outputs.len(), records.len(), "{stderr}");
    let mut errors = 0;
    for msg in stderr.lines() {
        if let Some((_, loc)) = msg.split_once(" near line ")
            && let Some((num, _)) = loc.split_once(':')
        {
            let pos = num.parse::<usize>().unwrap();
            let idx = starts.partition_point(|n| *n <= pos) - 1;
            outputs[idx] = Err(msg.to_owned());
            errors += 1;
        }
    }
    assert!(result.status.success() || errors > 0, "{stderr}");
    outputs
}
fn decode(s: &str) -> Rows {
    let mut input = s.chars().peekable();
    let mut rows = Vec::new();
    let mut row = vec![];
    while input.peek().is_some() {
        let blob = input.next_if_eq(&'x').is_some();
        let mut buf = String::new();
        let val = if input.next_if_eq(&'\'').is_some() {
            loop {
                let c = input.next().unwrap();
                if c == '\'' && input.next_if_eq(&'\'').is_none() {
                    break;
                }
                buf.push(c);
            }
            if blob {
                Value::Blob(
                    (0..buf.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(&buf[i..i + 2], 16).unwrap())
                        .collect(),
                )
            } else {
                Value::Text(buf)
            }
        } else {
            while input.peek().is_some_and(|&c| c != ',' && c != '\n') {
                buf.push(input.next().unwrap());
            }
            if buf == "NULL" {
                Value::Null
            } else if let Ok(n) = buf.parse() {
                Value::Integer(n)
            } else {
                Value::Real(buf.parse().unwrap())
            }
        };
        row.push(val);
        match input.next() {
            Some(',') => {}
            Some('\n') | None => rows.push(std::mem::take(&mut row)),
            other => panic!("invalid oracle output {other:?}"),
        }
    }
    rows
}
