//! Vector storage and SQL contracts.
#![forbid(unsafe_code)]
use sqlite_core::{
    Database, Error, ExecutionResult, MemoryVfs, OpenOptions, Value,
    Value::{Integer as I, Real as R},
};
use sqlite_vec::{Candidates, VectorBit, VectorF32, VectorI8, register, search_top_k};

#[test]
fn math() -> Result<(), Error> {
    let x = VectorF32::parse_json("[3,4]")?;
    assert_eq!(x.as_bytes(), [0, 0, 64, 64, 0, 0, 128, 64]);
    assert!((x.normalize().norm() - 1.).abs() < 1e-6);
    let zero = VectorF32::from_slice(&[0., 0.])?;
    assert_eq!(zero.normalize(), zero);
    assert!((zero.cosine_distance(&x)? - 1.).abs() < 1e-12);
    for n in 1..=33 {
        let a = VectorF32::from_slice(&vec![2.; n])?;
        let b = VectorF32::from_slice(&vec![-3.; n])?;
        let dim = f64::from(u32::try_from(n).unwrap());
        assert!((a.dot_product(&b)? + 6. * dim).abs() < 1e-10);
        assert!((a.l2_distance(&b)? - 5. * dim.sqrt()).abs() < 1e-10);
        let left = a.quantize_i8();
        let right = b.quantize_i8();
        assert_eq!(left.as_bytes().len(), 16 + n);
        assert_eq!(VectorI8::from_bytes(left.as_bytes())?.dequantize(), a);
        assert!((left.dot_product(&right)? + 6. * dim).abs() < 1e-10);
        assert!((left.l2_distance(&right)? - 5. * dim.sqrt()).abs() < 1e-10);
        assert!((left.cosine_distance(&right)? - 2.).abs() < 1e-10);
    }
    let bits = VectorF32::parse_json("[1,0,-1,1,1,0,0,1]")?.quantize_bit()?;
    assert_eq!(bits.as_bytes(), [153]);
    assert_eq!(
        VectorBit::from_bytes(&[0; 11])?.hamming_distance(&VectorBit::from_bytes(&[255; 11])?)?,
        88
    );
    assert!(
        bits.hamming_distance(&VectorBit::from_bytes(&[1, 2])?)
            .is_err()
    );
    assert!(x.quantize_bit().is_err());
    assert!(x.dot_product(&VectorF32::from_slice(&[1.])?).is_err());
    for bad in [
        "[]", "[NaN]", "[1e999]", "[1,]", "[+2]", "[00]", "[.1]", "[1.e3]",
    ] {
        assert!(VectorF32::parse_json(bad).is_err());
    }
    for num in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert!(VectorF32::from_bytes(&num.to_le_bytes()).is_err());
    }
    assert!(VectorI8::from_bytes(&[0; 18]).is_err());
    assert!(VectorF32::from_bytes(&[0; 3]).is_err());
    Ok(())
}

#[test]
fn scalars() -> Result<(), Error> {
    let mut db = Database::open_in_memory()?;
    register(&mut db)?;
    let row=db.query("SELECT vec_norm(v),vec_dot(v,v),vec_distance_dot(v,v),vec_distance_l2(v,w),vec_distance_l2_sq(v,w),vec_distance_cosine(w,w),vec_dim(vec_quantize_i8(v)),vec_distance_hamming(x'01',x'02'),vec_dot(NULL,v) FROM (SELECT vec_f32('[3,4]') v,vec_f32('[0,0]') w)")?;
    assert_eq!(
        row.rows[0],
        [
            R(5.),
            R(25.),
            R(-25.),
            R(5.),
            R(25.),
            R(1.),
            I(2),
            I(2),
            Value::Null
        ]
    );
    db.execute("CREATE TABLE t(v BLOB CHECK(vec_dim(v)=2), n BLOB GENERATED ALWAYS AS (vec_normalize(v)) STORED);CREATE INDEX ix ON t(vec_norm(v));INSERT INTO t(v) VALUES(vec_f32('[3,4]'))")?;
    assert_eq!(
        db.query("SELECT vec_to_json(n) FROM t WHERE vec_norm(v)=5")?
            .rows[0][0],
        Value::Text("[0.6,0.8]".into())
    );
    for sql in [
        "INSERT INTO t(v) VALUES(vec_f32('[1]'))",
        "SELECT vec_distance_cosine(x'0000807f',x'00000000')",
        "SELECT vec_f32(x'ff')",
        "SELECT vec_dot(vec_f32('[1]'),vec_f32('[1,2]'))",
    ] {
        assert!(db.execute(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn search() -> Result<(), Error> {
    let mut db = OpenOptions::new()
        .vfs(std::sync::Arc::new(MemoryVfs::new()))
        .open("vectors")?;
    register(&mut db)?;
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, v BLOB, category TEXT, bits BLOB GENERATED ALWAYS AS (vec_quantize_bit(v)) STORED, tiny BLOB GENERATED ALWAYS AS (vec_quantize_i8(v)) STORED);
 INSERT INTO docs(id,v,category) VALUES(1,vec_f32('[1,0,0,0,0,0,0,0]'),'a'),(2,vec_f32('[0,1,0,0,0,0,0,0]'),'b'),(3,vec_f32('[1,1,0,0,0,0,0,0]'),'b'),(4,NULL,'b'),(5,vec_f32('[1,1,0,0,0,0,0,0]'),'a')")?;
    let q = VectorF32::parse_json("[1,2,0,0,0,0,0,0]")?;
    let mut brute=db.prepare("SELECT id,vec_distance_cosine(v,?) AS d FROM docs WHERE v IS NOT NULL ORDER BY d,id LIMIT 3")?;
    brute.bind(1, q.as_bytes())?;
    let expected = db.query_prepared(&mut brute)?.rows;
    for candidate in [
        None,
        Some(Candidates::Bit("bits", 4)),
        Some(Candidates::I8("tiny", 4)),
    ] {
        let hits = search_top_k(&mut db, "docs", "v", &q, 3, candidate)?;
        assert_eq!(
            hits.iter()
                .map(|&(id, d)| vec![I(id), R(d)])
                .collect::<Vec<_>>(),
            expected
        );
    }
    let sql = "SELECT s.rowid FROM vec_search('docs','v',vec_f32('[1,2,0,0,0,0,0,0]'),2,'cosine','category = ''b''') AS s";
    assert_eq!(db.query(sql)?.rows, [vec![I(3)], vec![I(2)]]);
    for (metric, id, distance) in [("l2", 3, 1.), ("dot", 3, -3.)] {
        let mut stmt = db.prepare("SELECT rowid,distance FROM vec_search('docs','v',?,1,?)")?;
        stmt.bind(1, q.as_bytes())?.bind(2, metric)?;
        assert_eq!(
            db.query_prepared(&mut stmt)?.rows,
            [vec![I(id), R(distance)]]
        );
    }
    let results=db.execute(&format!("BEGIN;INSERT INTO docs(id,v,category) VALUES(6,vec_f32('[1,2,0,0,0,0,0,0]'),'b');{sql};ROLLBACK"))?;
    assert!(
        results
            .iter()
            .any(|r| matches!(r,ExecutionResult::Query(q) if q.rows==[vec![I(6)],vec![I(3)]]))
    );
    assert_eq!(db.query(sql)?.rows, [vec![I(3)], vec![I(2)]]);
    for bad in [
        sql.replace("docs", "docs; DROP TABLE docs"),
        sql.replace("'v'", "'v;--'"),
        sql.replace("category = ''b''", "id=1 OR 1=1"),
        sql.replace(",2,'cosine'", ",0,'cosine'"),
        sql.replace("1,2,0,0,0,0,0,0", "1,2"),
    ] {
        assert!(db.query(&bad).is_err(), "{bad}");
    }
    assert_eq!(
        db.query("SELECT rowid,distance FROM vec_search('docs','bits',x'01',1,'hamming')")?
            .rows,
        [vec![I(1), R(0.)]]
    );
    Ok(())
}

#[test]
fn portable() -> Result<(), Error> {
    let file = std::env::temp_dir().join(format!(
        "sqlite-vec-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let mut db = OpenOptions::new().open(&file)?;
        register(&mut db)?;
        db.execute(
            "CREATE TABLE docs(embedding BLOB); INSERT INTO docs VALUES(vec_f32('[1,-2,3]'))",
        )?;
    }
    let output = std::process::Command::new(
        std::env::var_os("SQLITE3_BIN").unwrap_or_else(|| "sqlite3".into()),
    )
    .arg(&file)
    .arg("PRAGMA integrity_check; SELECT length(embedding),hex(embedding) FROM docs")
    .output()
    .unwrap();
    std::fs::remove_file(file).unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .replace('\r', ""),
        "ok\n12|0000803F000000C000004040"
    );
    Ok(())
}
