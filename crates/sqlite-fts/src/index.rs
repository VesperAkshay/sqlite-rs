//! Durable shadow tables. Triggers record rowids without any Rust callbacks.
use crate::{
    Database, Error, JournalStore, LockableStore, Tokenizer, Value, WritablePageStore, invalid,
};
use sqlite_core::{
    TransactionSession,
    Value::{Integer as I, Text as T},
};
use std::collections::{BTreeMap, BTreeSet};

/// Index definition. Names are simple ASCII identifiers.
#[derive(Clone, Debug)]
pub struct FtsConfig {
    /// Unique logical index name.
    pub name: String,
    /// Main-schema rowid table.
    pub table: String,
    /// Text fields in token order.
    pub columns: Vec<String>,
    /// Persisted normalization algorithm.
    pub tokenizer: Tokenizer,
}
impl FtsConfig {
    /// Select the standard tokenizer by default.
    #[must_use]
    pub fn new(name: &str, table: &str, columns: &[&str]) -> Self {
        Self {
            name: name.into(),
            table: table.into(),
            columns: columns.iter().map(|s| (*s).into()).collect(),
            tokenizer: Tokenizer::Standard,
        }
    }
    pub(crate) fn validate(&self) -> Result<(), Error> {
        ident(&self.name)?;
        ident(&self.table)?;
        if self.columns.is_empty() {
            return Err(invalid("missing text fields"));
        }
        for col in &self.columns {
            ident(col)?;
        }
        Ok(())
    }
}
pub(crate) fn ident(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.as_bytes()[0].is_ascii_digit()
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(invalid("expected a simple SQL identifier"));
    }
    Ok(())
}
pub(crate) fn prefix(name: &str) -> Result<String, Error> {
    ident(name)?;
    Ok(format!("_fts_{name}"))
}
pub(crate) fn integer(value: &Value) -> Result<i64, Error> {
    if let I(n) = value {
        Ok(*n)
    } else {
        Err(invalid("expected integer in search index"))
    }
}
pub(crate) fn size(n: usize) -> Result<i64, Error> {
    i64::try_from(n).map_err(|_| invalid("size overflow"))
}

#[derive(Default)]
pub(crate) struct Document {
    pub terms: BTreeMap<String, Vec<u8>>,
    pub length: i64,
}
impl Document {
    pub fn new<'a>(fields: impl Iterator<Item = &'a Value>, tok: Tokenizer) -> Result<Self, Error> {
        let mut doc = Self::default();
        let mut pos = 0u32;
        for field in fields {
            if let T(text) = field {
                for term in tok.tokenize(text) {
                    doc.terms.entry(term).or_default().extend(pos.to_le_bytes());
                    doc.length += 1;
                    pos = pos
                        .checked_add(1)
                        .ok_or_else(|| invalid("document too long"))?;
                }
            } else if !matches!(field, Value::Null) {
                return Err(invalid("indexed fields must be TEXT or NULL"));
            }
            pos = pos
                .checked_add(1)
                .ok_or_else(|| invalid("document too long"))?;
        }
        Ok(doc)
    }
}
/// A reusable handle to an index. Reopen by name after reconnecting.
#[derive(Debug, Clone)]
pub struct FtsIndex(String);
impl FtsIndex {
    /// Reference an existing index.
    /// # Errors
    /// Invalid name.
    pub fn open(name: &str) -> Result<Self, Error> {
        Ok(Self(prefix(name)?))
    }
    /// Create triggers and build all postings in one write transaction.
    /// # Errors
    /// Invalid configuration, existing objects or storage failure.
    pub fn create<S: LockableStore + WritablePageStore, J: JournalStore>(
        db: &mut Database<S, J>,
        config: FtsConfig,
    ) -> Result<Self, Error> {
        config.validate()?;
        let index = Self::open(&config.name)?;
        let p = &index.0;
        let table = config.table;
        db.with_transaction(|tx|{
            tx.execute(&format!(r#"CREATE TABLE {p}_meta(source TEXT,fields TEXT,tokenizer TEXT,doc_count INTEGER,total_tokens INTEGER);
            CREATE TABLE {p}_docs(doc_id INTEGER PRIMARY KEY,token_count INTEGER);
            CREATE TABLE {p}_postings(term TEXT,doc_id INTEGER,tf INTEGER,positions BLOB,token_count INTEGER);
            CREATE INDEX {p}_seek ON {p}_postings(term,doc_id,tf,token_count,positions);
            CREATE INDEX {p}_reverse ON {p}_postings(doc_id);
            CREATE TABLE {p}_terms(term TEXT PRIMARY KEY,df INTEGER);
            CREATE TABLE {p}_pending(doc_id INTEGER);
            CREATE TRIGGER {p}_ai AFTER INSERT ON "{table}" BEGIN INSERT INTO {p}_pending VALUES(new.rowid); END;
            CREATE TRIGGER {p}_au AFTER UPDATE ON "{table}" BEGIN INSERT INTO {p}_pending VALUES(old.rowid); INSERT INTO {p}_pending VALUES(new.rowid); END;
            CREATE TRIGGER {p}_ad AFTER DELETE ON "{table}" BEGIN INSERT INTO {p}_pending VALUES(old.rowid); END;"#))?;
            tx.execute_params(&format!("INSERT INTO {p}_meta VALUES(?,?,?,0,0)"),&[T(table),T(config.columns.join(",")),T(format!("{:?}",config.tokenizer))][..])?;
            refresh(tx,p,true)
        })?;
        Ok(index)
    }
    /// Atomically reconcile dirty rowids with their final source values.
    /// # Errors
    /// Missing schema, invalid content or storage failure.
    pub fn sync<S: LockableStore + WritablePageStore, J: JournalStore>(
        &self,
        db: &mut Database<S, J>,
    ) -> Result<(), Error> {
        db.with_transaction(|tx| refresh(tx, &self.0, false))
    }
    /// Replace all index data from the source table.
    /// # Errors
    /// Missing schema, invalid content or storage failure.
    pub fn rebuild<S: LockableStore + WritablePageStore, J: JournalStore>(
        &self,
        db: &mut Database<S, J>,
    ) -> Result<(), Error> {
        db.with_transaction(|tx| refresh(tx, &self.0, true))
    }
    /// Remove this index and its triggers, preserving source rows.
    /// # Errors
    /// Missing schema or storage failure.
    pub fn drop<S: LockableStore + WritablePageStore, J: JournalStore>(
        &self,
        db: &mut Database<S, J>,
    ) -> Result<(), Error> {
        let p = &self.0;
        db.with_transaction(|tx|{
            tx.execute(&format!("DROP TRIGGER {p}_ai;DROP TRIGGER {p}_au;DROP TRIGGER {p}_ad;
            DROP TABLE {p}_postings;DROP TABLE {p}_terms;DROP TABLE {p}_pending;DROP TABLE {p}_docs;DROP TABLE {p}_meta"))?;
            Ok(())
        })
    }
}

pub(crate) fn metadata(row: &[Value]) -> Result<(FtsConfig, i64, i64), Error> {
    let [T(table), T(cols), T(tok), I(n), I(total)] = row else {
        return Err(invalid("bad FTS metadata"));
    };
    let config = FtsConfig {
        name: "index".into(),
        table: table.clone(),
        columns: cols.split(',').map(String::from).collect(),
        tokenizer: Tokenizer::parse(tok)?,
    };
    config.validate()?;
    Ok((config, *n, *total))
}
fn refresh<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut TransactionSession<'_, S, J>,
    p: &str,
    full: bool,
) -> Result<(), Error> {
    let mut meta = tx.prepare(&format!("SELECT * FROM {p}_meta"))?;
    let data = tx.query_prepared(&mut meta)?;
    let (config, mut count, mut tokens) = metadata(
        data.rows
            .first()
            .ok_or_else(|| invalid("missing metadata"))?,
    )?;
    let fields = config
        .columns
        .iter()
        .map(|s| format!("src.\"{s}\""))
        .collect::<Vec<_>>()
        .join(",");
    let select = format!("SELECT src.rowid,{fields} FROM \"{}\" AS src", config.table);
    let mut delta = BTreeMap::<String, i64>::new();
    let mut rows = vec![];
    if full {
        tx.execute(&format!(
            "DELETE FROM {p}_postings;DELETE FROM {p}_docs;DELETE FROM {p}_terms"
        ))?;
        count = 0;
        tokens = 0;
        let mut all = tx.prepare(&select)?;
        rows = tx.query_prepared(&mut all)?.rows;
    } else {
        let mut pending = tx.prepare(&format!("SELECT doc_id FROM {p}_pending"))?;
        let ids = tx
            .query_prepared(&mut pending)?
            .rows
            .iter()
            .map(|r| integer(&r[0]))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if ids.is_empty() {
            return Ok(());
        }
        let mut source = tx.prepare(&format!("{select} WHERE src.rowid=?"))?;
        let mut old = tx.prepare(&format!("SELECT token_count FROM {p}_docs WHERE doc_id=?"))?;
        let mut terms = tx.prepare(&format!("SELECT term FROM {p}_postings WHERE doc_id=?"))?;
        for id in ids {
            if let Some(r) = tx.query_prepared(old.bind(1, id)?)?.rows.first() {
                count -= 1;
                tokens -= integer(&r[0])?;
                for entry in tx.query_prepared(terms.bind(1, id)?)?.rows {
                    if let T(term) = &entry[0] {
                        *delta.entry(term.clone()).or_default() -= 1;
                    }
                }
                tx.execute_params(
                    &format!("DELETE FROM {p}_postings WHERE doc_id=?"),
                    &[I(id)][..],
                )?;
                tx.execute_params(
                    &format!("DELETE FROM {p}_docs WHERE doc_id=?"),
                    &[I(id)][..],
                )?;
            }
            rows.extend(tx.query_prepared(source.bind(1, id)?)?.rows);
        }
    }
    let mut docs = tx.prepare(&format!("INSERT INTO {p}_docs VALUES(?,?)"))?;
    let mut posting = tx.prepare(&format!("INSERT INTO {p}_postings VALUES(?,?,?,?,?)"))?;
    for row in rows {
        let id = integer(&row[0])?;
        let doc = Document::new(row[1..].iter(), config.tokenizer)?;
        count += 1;
        tokens += doc.length;
        tx.execute_prepared_params(&mut docs, &[I(id), I(doc.length)][..])?;
        for (term, positions) in doc.terms {
            *delta.entry(term.clone()).or_default() += 1;
            tx.execute_prepared_params(
                &mut posting,
                &[
                    T(term),
                    I(id),
                    I(size(positions.len() / 4)?),
                    Value::Blob(positions),
                    I(doc.length),
                ][..],
            )?;
        }
    }
    frequencies(tx, p, full, delta)?;
    tx.execute_params(
        &format!("UPDATE {p}_meta SET doc_count=?, total_tokens=?"),
        &[I(count), I(tokens)][..],
    )?;
    tx.execute(&format!("DELETE FROM {p}_pending"))?;
    Ok(())
}

fn frequencies<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut TransactionSession<'_, S, J>,
    p: &str,
    full: bool,
    delta: BTreeMap<String, i64>,
) -> Result<(), Error> {
    let mut lookup = tx.prepare(&format!("SELECT df FROM {p}_terms WHERE term=?"))?;
    let mut insert = tx.prepare(&format!("INSERT INTO {p}_terms VALUES(?,?)"))?;
    for (term, change) in delta {
        if change == 0 {
            continue;
        }
        let mut df = change;
        if !full
            && let Some(r) = tx
                .query_prepared(lookup.bind(1, term.as_str())?)?
                .rows
                .first()
        {
            df += integer(&r[0])?;
            tx.execute_params(
                &format!("DELETE FROM {p}_terms WHERE term=?"),
                &[T(term.clone())][..],
            )?;
        }
        if df > 0 {
            tx.execute_prepared_params(&mut insert, &[T(term), I(df)][..])?;
        }
    }
    Ok(())
}
