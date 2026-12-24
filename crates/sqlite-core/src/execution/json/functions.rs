use super::{
    Doc, EvalVal, Result, Value, ValueRef, Write, argument, error, parse, quoted, value_to_text_cow,
};
pub(crate) fn arity(name: &str, n: usize) -> bool {
    match name {
        "JSON" | "JSON_ERROR_POSITION" | "JSON_QUOTE" => n == 1,
        "JSON_VALID" | "JSON_TYPE" | "JSON_ARRAY_LENGTH" | "JSON_PRETTY" => (1..=2).contains(&n),
        "JSON_PATCH" | "->" | "->>" => n == 2,
        "JSON_ARRAY" | "JSON_OBJECT" => true,
        "JSON_EXTRACT" | "JSON_SET" | "JSON_INSERT" | "JSON_REPLACE" | "JSON_REMOVE"
        | "JSON_ARRAY_INSERT" => n >= 1,
        _ => false,
    }
}
use super::path::{Part, path};
type Output = EvalVal<'static>;
fn plain(v: Value) -> Output {
    EvalVal::Owned(v)
}
fn json(s: String) -> Output {
    EvalVal::Json(Value::Text(s))
}
fn text(v: &EvalVal) -> String {
    value_to_text_cow(v.as_ref()).into_owned()
}
fn null(v: &EvalVal) -> bool {
    matches!(v.as_ref(), ValueRef::Null)
}
fn sql_quote(v: ValueRef) -> String {
    match v {
        ValueRef::Null => "NULL".into(),
        ValueRef::Blob(bytes) => {
            let mut s = String::from("X'");
            for b in bytes {
                write!(s, "{b:02X}").unwrap();
            }
            s.push('\'');
            s
        }
        ValueRef::Text(t) => format!(
            "'{}'",
            t.split('\0').next().unwrap_or("").replace('\'', "''")
        ),
        ValueRef::Real(n) if n.is_infinite() => if n.is_sign_negative() {
            "-9.0e+999"
        } else {
            "9.0e+999"
        }
        .into(),
        x => value_to_text_cow(x).into_owned(),
    }
}
fn construct(object: bool, args: &[EvalVal]) -> Result<Output> {
    if object && !args.len().is_multiple_of(2) {
        return Err(error("json_object() requires an even number of arguments"));
    }
    let mut s = String::from(if object { "{" } else { "[" });
    for (i, chunk) in args.chunks(if object { 2 } else { 1 }).enumerate() {
        if i != 0 {
            s.push(',');
        }
        if object {
            let ValueRef::Text(k) = chunk[0].as_ref() else {
                return Err(error("json_object() labels must be TEXT"));
            };
            s.push_str(&quoted(k));
            s.push(':');
        }
        s.push_str(&argument(&chunk[usize::from(object)])?);
    }
    s.push(if object { '}' } else { ']' });
    Ok(json(s))
}
fn extract(doc: &Doc, op: &str, args: &[EvalVal]) -> Result<Output> {
    let multi = args.len() > 1;
    let mut list = Vec::new();
    for arg in args {
        if null(arg) {
            return Ok(plain(Value::Null));
        }
        let key = text(arg);
        let parts = if op.starts_with('-') && !key.starts_with('$') {
            match arg.as_ref() {
                ValueRef::Integer(n) if n < 0 => vec![Part::Tail(
                    usize::try_from(n.unsigned_abs()).unwrap_or(usize::MAX),
                )],
                ValueRef::Integer(n) => vec![Part::Index(usize::try_from(n).unwrap_or(usize::MAX))],
                _ if key.starts_with('[') => path(&format!("${key}"))?,
                _ => vec![Part::Key(key)],
            }
        } else {
            path(&key)?
        };
        let Some(i) = doc.find(0, &parts) else {
            if multi {
                list.push("null".into());
                continue;
            }
            return Ok(plain(Value::Null));
        };
        let n = &doc.nodes[i];
        if multi {
            list.push(doc.render(i, None)?);
            continue;
        }
        return Ok(if op == "->" || n.nested() && op != "->>" {
            json(doc.render(i, None)?)
        } else if n.nested() {
            plain(Value::Text(doc.render(i, None)?))
        } else {
            plain(n.atom.clone())
        });
    }
    Ok(if multi {
        json(format!("[{}]", list.join(",")))
    } else {
        plain(Value::Null)
    })
}

fn edit(doc: &mut Doc, op: &str, args: &[EvalVal]) -> Result<Output> {
    let step = if op == "JSON_REMOVE" { 1 } else { 2 };
    if !args.len().is_multiple_of(step) {
        return Err(error("JSON edits require path/value pairs"));
    }
    let mut root = 0;
    for pair in args.chunks(step) {
        if null(&pair[0]) {
            if step == 1 {
                return Ok(plain(Value::Null));
            }
            continue;
        }
        let key = text(&pair[0]);
        let parts = path(&key)?;
        if op == "JSON_ARRAY_INSERT" && matches!(parts.last(), Some(Part::Key(_))) {
            return Err(error(&format!("not an array element: '{key}'")));
        }
        let value = if step == 1 {
            None
        } else {
            Some(doc.append(&argument(&pair[1])?)?)
        };
        let Some(next) = doc.change(root, &parts, op, value) else {
            return Ok(plain(Value::Null));
        };
        root = next;
    }
    Ok(json(doc.render(root, None)?))
}

pub(crate) fn eval(name: &str, args: &[EvalVal]) -> Result<Output> {
    match name {
        "QUOTE" => return Ok(plain(Value::Text(sql_quote(args[0].as_ref())))),
        "SUBTYPE" => {
            return Ok(plain(Value::Integer(
                if matches!(args[0], EvalVal::Json(_)) {
                    74
                } else {
                    0
                },
            )));
        }
        "JSON_ARRAY" | "JSON_OBJECT" => return construct(name == "JSON_OBJECT", args),
        "JSON_QUOTE" => return Ok(json(argument(&args[0])?)),
        _ => {}
    }
    let flags = if name == "JSON_VALID" && args.len() == 2 {
        let n = super::super::expression::cast_to_i64(args[1].as_ref());
        if !(1..=15).contains(&n) {
            return Err(error(
                "FLAGS parameter to json_valid() must be between 1 and 15",
            ));
        }
        n
    } else {
        1
    };
    if null(&args[0]) {
        return Ok(plain(Value::Null));
    }
    let s = text(&args[0]);
    let mut doc = Doc::default();
    let parsed = parse::parse(&mut doc, &s);
    if name == "JSON_VALID" {
        let ok = parsed.is_ok_and(|strict| flags & 2 != 0 || strict && flags & 1 != 0);
        return Ok(plain(Value::Integer(i64::from(ok))));
    }
    if name == "JSON_ERROR_POSITION" {
        return Ok(plain(Value::Integer(
            i64::try_from(parsed.err().unwrap_or(0)).unwrap_or(i64::MAX),
        )));
    }
    parsed.map_err(|_| error("malformed JSON"))?;
    match name {
        "JSON" => Ok(json(doc.render(0, None)?)),
        "JSON_PRETTY" => {
            let indent = args.get(1).filter(|v| !null(v)).map(text);
            Ok(plain(Value::Text(
                doc.render(0, Some(indent.as_deref().unwrap_or("    ")))?,
            )))
        }
        "JSON_TYPE" | "JSON_ARRAY_LENGTH" => {
            let id = if let Some(arg) = args.get(1) {
                if null(arg) {
                    return Ok(plain(Value::Null));
                }
                let Some(id) = doc.find(0, &path(&text(arg))?) else {
                    return Ok(plain(Value::Null));
                };
                id
            } else {
                0
            };
            let n = &doc.nodes[id];
            Ok(plain(if name == "JSON_TYPE" {
                Value::Text(n.kind.into())
            } else {
                Value::Integer(if n.kind == "array" {
                    i64::try_from(n.children.len()).unwrap_or(i64::MAX)
                } else {
                    0
                })
            }))
        }
        "JSON_EXTRACT" | "->" | "->>" => extract(&doc, name, &args[1..]),
        "JSON_PATCH" => {
            if null(&args[1]) {
                return Ok(plain(Value::Null));
            }
            let patch = doc.append(&text(&args[1]))?;
            let root = doc.patch(0, patch);
            Ok(json(doc.render(root, None)?))
        }
        _ => edit(&mut doc, name, &args[1..]),
    }
}
