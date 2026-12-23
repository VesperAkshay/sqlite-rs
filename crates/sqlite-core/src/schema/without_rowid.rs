//! `WITHOUT ROWID` clustered primary-key table layout, record encoding, and
//! secondary-index PK-suffix helpers (`upstream/sqlite/src/build.c`).

use sqlite_types::{Affinity, Collation, Value};

use crate::execution::scan::populate_generated_columns;
use crate::execution::{ConstraintKind, EngineError};
use crate::schema::table::parse_collation_name;
use crate::schema::{IndexSchema, SchemaError, TableSchema};
use crate::sql::{
    IndexColumnDef, Keyword, SortDirection, Statement, TableConstraint, Token, TokenKind,
    parse_statement, tokenize,
};

/// Precomputed physical-to-logical column mapping for a `WITHOUT ROWID` table.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct WithoutRowidLayout {
    /// Deduplicated primary-key column indices in PK declaration order.
    pub pk_col_indices: Vec<usize>,
    /// Sort direction for each primary-key column.
    pub pk_sort_orders: Vec<SortDirection>,
    /// Collation for each primary-key column.
    pub pk_collations: Vec<Collation>,
    /// Maps each on-disk Index B-tree record slot `[0..N]` to its logical `TableSchema` column index.
    ///
    /// Primary-key columns appear first, followed by remaining non-PK, non-`VIRTUAL` columns
    /// in table declaration order.
    pub record_to_table_col: Vec<usize>,
    /// Maps each logical `TableSchema` column index to its on-disk record slot, or `None` for
    /// `VIRTUAL` generated columns.
    pub table_to_record_slot: Vec<Option<usize>>,
}

struct PkEntry {
    col_idx: usize,
    direction: SortDirection,
    collation: Collation,
}

/// Scans `raw_sql` tokens for `AUTOINCREMENT` on a `PRIMARY KEY` and column-level PK direction.
fn scan_pk_tokens(tokens: &[Token]) -> Result<SortDirection, SchemaError> {
    let mut col_pk_dir = SortDirection::Asc;
    let mut i = 0usize;
    while i < tokens.len() {
        if matches!(tokens[i].kind, TokenKind::Keyword(Keyword::Primary))
            && matches!(
                tokens.get(i + 1).map(|t| &t.kind),
                Some(TokenKind::Keyword(Keyword::Key))
            )
        {
            let mut j = i + 2;
            if !matches!(tokens.get(j).map(|t| &t.kind), Some(TokenKind::LParen)) {
                match tokens.get(j).map(|t| &t.kind) {
                    Some(TokenKind::Keyword(Keyword::Asc)) => {
                        col_pk_dir = SortDirection::Asc;
                        j += 1;
                    }
                    Some(TokenKind::Keyword(Keyword::Desc)) => {
                        col_pk_dir = SortDirection::Desc;
                        j += 1;
                    }
                    _ => {}
                }
                if let Some(TokenKind::Identifier(ident)) = tokens.get(j).map(|t| &t.kind)
                    && ident.eq_ignore_ascii_case("AUTOINCREMENT")
                {
                    return Err(SchemaError::InvalidTableDefinition(
                        "AUTOINCREMENT not allowed on WITHOUT ROWID tables".to_owned(),
                    ));
                }
            }
        }
        i += 1;
    }
    Ok(col_pk_dir)
}

/// Fallback parser for table-level `PRIMARY KEY (...)` when `raw_sql` contains duplicate PK
/// columns (which the general parser rejects, but `WithoutRowidLayout` deduplicates).
fn parse_table_pk_from_tokens(tokens: &[Token]) -> Option<Vec<IndexColumnDef>> {
    let mut i = 0usize;
    while i < tokens.len() {
        if matches!(tokens[i].kind, TokenKind::Keyword(Keyword::Primary))
            && matches!(
                tokens.get(i + 1).map(|t| &t.kind),
                Some(TokenKind::Keyword(Keyword::Key))
            )
            && matches!(tokens.get(i + 2).map(|t| &t.kind), Some(TokenKind::LParen))
        {
            let mut cols = Vec::new();
            let mut j = i + 3;
            while j < tokens.len() {
                if matches!(tokens[j].kind, TokenKind::RParen) {
                    return Some(cols);
                }
                let col_name = match &tokens[j].kind {
                    TokenKind::Identifier(s) => s.clone(),
                    _ => return None,
                };
                j += 1;
                let mut collation = None;
                if matches!(
                    tokens.get(j).map(|t| &t.kind),
                    Some(TokenKind::Keyword(Keyword::Collate))
                ) {
                    j += 1;
                    if let Some(TokenKind::Identifier(c)) = tokens.get(j).map(|t| &t.kind) {
                        collation = Some(c.clone());
                        j += 1;
                    } else {
                        return None;
                    }
                }
                let direction = match tokens.get(j).map(|t| &t.kind) {
                    Some(TokenKind::Keyword(Keyword::Asc)) => {
                        j += 1;
                        SortDirection::Asc
                    }
                    Some(TokenKind::Keyword(Keyword::Desc)) => {
                        j += 1;
                        SortDirection::Desc
                    }
                    _ => SortDirection::Asc,
                };
                cols.push(IndexColumnDef {
                    column: col_name,
                    expr: None,
                    collation,
                    direction,
                });
                if matches!(tokens.get(j).map(|t| &t.kind), Some(TokenKind::Comma)) {
                    j += 1;
                }
            }
        }
        i += 1;
    }
    None
}

fn resolve_table_pk_defs(
    table: &TableSchema,
    pk_defs: &[IndexColumnDef],
) -> Result<Vec<PkEntry>, SchemaError> {
    let mut entries: Vec<PkEntry> = Vec::with_capacity(pk_defs.len());
    for col_def in pk_defs {
        let col_idx = table.column_index(&col_def.column).ok_or_else(|| {
            SchemaError::InvalidTableDefinition(format!(
                "table '{}' has no column named '{}'",
                table.name, col_def.column
            ))
        })?;
        // Deduplicate repeated PK columns (e.g., PRIMARY KEY(a, a) keeps only the first).
        if entries.iter().any(|e| e.col_idx == col_idx) {
            continue;
        }
        let collation = parse_collation_name(
            col_def.collation.as_deref(),
            table.columns[col_idx].collation,
        )?;
        entries.push(PkEntry {
            col_idx,
            direction: col_def.direction,
            collation,
        });
    }
    Ok(entries)
}

fn resolve_pk_entries(table: &TableSchema) -> Result<Vec<PkEntry>, SchemaError> {
    let mut col_pk_dir = SortDirection::Asc;
    if !table.raw_sql.trim().is_empty() {
        let tokens = tokenize(&table.raw_sql)?;
        col_pk_dir = scan_pk_tokens(&tokens)?;

        match parse_statement(&table.raw_sql) {
            Ok(Statement::CreateTable { constraints, .. }) => {
                for constraint in constraints {
                    if let TableConstraint::PrimaryKey { columns, .. } = constraint {
                        return resolve_table_pk_defs(table, &columns);
                    }
                }
            }
            Ok(_) => {}
            Err(_) => {
                if let Some(pk_defs) = parse_table_pk_from_tokens(&tokens) {
                    return resolve_table_pk_defs(table, &pk_defs);
                }
            }
        }
    }

    let mut pk_cols: Vec<(u16, usize)> = table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, col)| col.primary_key || col.pk_ordinal > 0)
        .map(|(idx, col)| {
            let ord = if col.pk_ordinal > 0 {
                col.pk_ordinal
            } else {
                u16::MAX
            };
            (ord, idx)
        })
        .collect();
    pk_cols.sort_by_key(|&(ord, idx)| (ord, idx));

    Ok(pk_cols
        .into_iter()
        .map(|(_, col_idx)| PkEntry {
            col_idx,
            direction: col_pk_dir,
            collation: table.columns[col_idx].collation,
        })
        .collect())
}

impl WithoutRowidLayout {
    /// Returns the `IndexColumnSpec` vector describing this table's clustered PK key prefix.
    #[must_use]
    pub fn index_specs(&self) -> Vec<sqlite_types::IndexColumnSpec> {
        self.pk_sort_orders
            .iter()
            .zip(self.pk_collations.iter())
            .map(|(dir, &collation)| sqlite_types::IndexColumnSpec {
                descending: *dir == SortDirection::Desc,
                collation,
            })
            .collect()
    }

    /// Builds and validates a `WITHOUT ROWID` layout for `table`.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if the table lacks an explicit `PRIMARY KEY`, uses
    /// `AUTOINCREMENT`, or includes a generated column in the `PRIMARY KEY`.
    #[allow(dead_code)]
    pub fn from_table_schema(table: &TableSchema) -> Result<Self, SchemaError> {
        let pk_entries = resolve_pk_entries(table)?;
        if pk_entries.is_empty() {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "PRIMARY KEY missing on table {}",
                table.name
            )));
        }

        let mut pk_col_indices = Vec::with_capacity(pk_entries.len());
        let mut pk_sort_orders = Vec::with_capacity(pk_entries.len());
        let mut pk_collations = Vec::with_capacity(pk_entries.len());
        for entry in pk_entries {
            if table.columns[entry.col_idx].is_generated() {
                return Err(SchemaError::InvalidTableDefinition(format!(
                    "cannot use PRIMARY KEY on generated column '{}'",
                    table.columns[entry.col_idx].name
                )));
            }
            pk_col_indices.push(entry.col_idx);
            pk_sort_orders.push(entry.direction);
            pk_collations.push(entry.collation);
        }

        let mut record_to_table_col = pk_col_indices.clone();
        for (col_idx, col) in table.columns.iter().enumerate() {
            if !pk_col_indices.contains(&col_idx) && !col.is_virtual_generated() {
                record_to_table_col.push(col_idx);
            }
        }

        let mut table_to_record_slot = vec![None; table.columns.len()];
        for (slot, &col_idx) in record_to_table_col.iter().enumerate() {
            table_to_record_slot[col_idx] = Some(slot);
        }

        Ok(Self {
            pk_col_indices,
            pk_sort_orders,
            pk_collations,
            record_to_table_col,
            table_to_record_slot,
        })
    }
}

#[must_use]
fn coerce_on_read_if_strict_real(schema: &TableSchema, col_idx: usize, val: Value) -> Value {
    if schema.strict
        && schema.columns[col_idx].affinity == Affinity::Real
        && let Value::Integer(n) = val
    {
        #[allow(clippy::cast_precision_loss)]
        return Value::Real(n as f64);
    }
    val
}

/// Encodes a logical table row (length `table.columns.len()`) into the physical
/// `WITHOUT ROWID` Index B-tree record value vector.
///
/// # Errors
/// Returns [`EngineError`] if any primary-key column is `NULL` or row length mismatches.
#[allow(dead_code)]
pub fn encode_without_rowid_record(
    schema: &TableSchema,
    logical_row: &[Value],
) -> Result<Vec<Value>, EngineError> {
    if logical_row.len() != schema.columns.len() {
        return Err(EngineError::Execution(format!(
            "WITHOUT ROWID record encoding expected {} columns, got {}",
            schema.columns.len(),
            logical_row.len()
        )));
    }

    let layout = WithoutRowidLayout::from_table_schema(schema)?;
    for &pk_col in &layout.pk_col_indices {
        if matches!(logical_row[pk_col], Value::Null) {
            return Err(EngineError::Constraint {
                kind: ConstraintKind::NotNull,
                message: format!(
                    "NOT NULL constraint failed: {}.{}",
                    schema.name, schema.columns[pk_col].name
                ),
            });
        }
    }

    Ok(layout
        .record_to_table_col
        .iter()
        .map(|&col_idx| logical_row[col_idx].clone())
        .collect())
}

/// Decodes an on-disk `WITHOUT ROWID` Index B-tree record value vector back into a full
/// logical row (including `STRICT` `REAL` coercion and `VIRTUAL` generated columns).
///
/// # Errors
/// Returns [`EngineError`] if record length mismatches or generated evaluation fails.
#[allow(dead_code)]
pub fn decode_without_rowid_record(
    schema: &TableSchema,
    record_values: &[Value],
) -> Result<Vec<Value>, EngineError> {
    let layout = WithoutRowidLayout::from_table_schema(schema)?;
    if record_values.len() < layout.pk_col_indices.len()
        || record_values.len() > layout.record_to_table_col.len()
    {
        return Err(EngineError::Execution(format!(
            "WITHOUT ROWID record has {} values, expected {}..={}",
            record_values.len(),
            layout.pk_col_indices.len(),
            layout.record_to_table_col.len()
        )));
    }

    let mut row = vec![Value::Null; schema.columns.len()];
    for (slot, &col_idx) in layout.record_to_table_col.iter().enumerate() {
        let raw = record_values
            .get(slot)
            .cloned()
            .unwrap_or_else(|| schema.columns[col_idx].default_value.clone());
        row[col_idx] = coerce_on_read_if_strict_real(schema, col_idx, raw);
    }

    populate_generated_columns(schema, &mut row, true)?;
    Ok(row)
}

/// Computes the trailing primary-key column indices to append to a secondary index on a
/// `WITHOUT ROWID` table (omitting PK columns already present as plain index keys).
#[must_use]
#[allow(dead_code)]
pub fn without_rowid_secondary_index_suffix(
    table_schema: &TableSchema,
    index_cols: &[Option<usize>],
) -> Vec<usize> {
    let Ok(layout) = WithoutRowidLayout::from_table_schema(table_schema) else {
        return Vec::new();
    };
    layout
        .pk_col_indices
        .into_iter()
        .filter(|pk_col| !index_cols.contains(&Some(*pk_col)))
        .collect()
}

/// Reconstructs the full primary-key tuple (in `pk_col_indices` order) from a secondary index
/// entry on a `WITHOUT ROWID` table.
///
/// # Errors
/// Returns [`EngineError`] if the index entry is malformed.
#[allow(dead_code)]
pub fn extract_pk_from_secondary_index_entry(
    table_schema: &TableSchema,
    index_schema: &IndexSchema,
    entry_values: &[Value],
) -> Result<Vec<Value>, EngineError> {
    let layout = WithoutRowidLayout::from_table_schema(table_schema)?;
    let index_cols: Vec<Option<usize>> = index_schema
        .columns
        .iter()
        .map(|c| c.column_index)
        .collect();
    let suffix: Vec<usize> = layout
        .pk_col_indices
        .iter()
        .copied()
        .filter(|pk_col| !index_cols.contains(&Some(*pk_col)))
        .collect();

    let n_key = index_cols.len();
    let expected_len = n_key + suffix.len();
    if entry_values.len() != expected_len {
        return Err(EngineError::Execution(format!(
            "WITHOUT ROWID secondary index '{}' entry has {} values, expected {}",
            index_schema.name,
            entry_values.len(),
            expected_len
        )));
    }

    let mut pk = Vec::with_capacity(layout.pk_col_indices.len());
    for &pk_col in &layout.pk_col_indices {
        if let Some(pos) = index_cols.iter().position(|&c| c == Some(pk_col)) {
            pk.push(entry_values[pos].clone());
        } else if let Some(suf_pos) = suffix.iter().position(|&c| c == pk_col) {
            pk.push(entry_values[n_key + suf_pos].clone());
        } else {
            return Err(EngineError::Execution(format!(
                "PK column {pk_col} missing from secondary index '{}'",
                index_schema.name
            )));
        }
    }
    Ok(pk)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::ColumnSchema;
    use crate::sql::{ColumnDef, GeneratedColumnDef, GeneratedKind, parse_statement};
    use sqlite_storage::PageId;

    fn parse_table(sql: &str) -> TableSchema {
        TableSchema::from_sql(PageId::new(2).unwrap(), sql).expect("valid CREATE TABLE")
    }

    fn parse_index(table: &TableSchema, sql: &str) -> IndexSchema {
        let Statement::CreateIndex {
            unique,
            name,
            columns,
            where_clause,
            raw_sql,
            ..
        } = parse_statement(sql).expect("valid CREATE INDEX")
        else {
            panic!("expected CREATE INDEX");
        };
        IndexSchema::from_create_index(
            PageId::new(3).unwrap(),
            table,
            unique,
            name,
            columns,
            where_clause,
            raw_sql,
        )
        .expect("valid IndexSchema")
    }

    #[test]
    fn single_pk_layout_and_round_trip() {
        let table =
            parse_table("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, age INT) WITHOUT ROWID");
        let layout = WithoutRowidLayout::from_table_schema(&table).unwrap();
        assert_eq!(layout.pk_col_indices, vec![0]);
        assert_eq!(layout.pk_sort_orders, vec![SortDirection::Asc]);
        assert_eq!(layout.pk_collations, vec![Collation::Binary]);
        assert_eq!(layout.record_to_table_col, vec![0, 1, 2]);
        assert_eq!(layout.table_to_record_slot, vec![Some(0), Some(1), Some(2)]);

        let row = vec![
            Value::Integer(42),
            Value::Text("alice".into()),
            Value::Integer(30),
        ];
        let encoded = encode_without_rowid_record(&table, &row).unwrap();
        assert_eq!(encoded, row);
        let decoded = decode_without_rowid_record(&table, &encoded).unwrap();
        assert_eq!(decoded, row);
    }

    #[test]
    fn composite_out_of_order_pk_with_desc_and_collation() {
        let table = parse_table(
            "CREATE TABLE t (a TEXT, b INT, c INT, PRIMARY KEY(c DESC, a COLLATE NOCASE)) WITHOUT ROWID",
        );
        let layout = WithoutRowidLayout::from_table_schema(&table).unwrap();
        assert_eq!(layout.pk_col_indices, vec![2, 0]);
        assert_eq!(
            layout.pk_sort_orders,
            vec![SortDirection::Desc, SortDirection::Asc]
        );
        assert_eq!(
            layout.pk_collations,
            vec![Collation::Binary, Collation::NoCase]
        );
        assert_eq!(layout.record_to_table_col, vec![2, 0, 1]);
        assert_eq!(layout.table_to_record_slot, vec![Some(1), Some(2), Some(0)]);

        let logical = vec![
            Value::Text("Key".into()),
            Value::Integer(99),
            Value::Integer(7),
        ];
        let encoded = encode_without_rowid_record(&table, &logical).unwrap();
        assert_eq!(
            encoded,
            vec![
                Value::Integer(7),
                Value::Text("Key".into()),
                Value::Integer(99)
            ]
        );
        let decoded = decode_without_rowid_record(&table, &encoded).unwrap();
        assert_eq!(decoded, logical);
    }

    #[test]
    fn missing_pk_and_autoincrement_rejected() {
        let no_pk = parse_table("CREATE TABLE t (a INT, b TEXT)");
        let err = WithoutRowidLayout::from_table_schema(&no_pk).unwrap_err();
        assert!(
            matches!(err, SchemaError::InvalidTableDefinition(ref m) if m == "PRIMARY KEY missing on table t")
        );

        let err = TableSchema::from_sql(
            PageId::new(2).unwrap(),
            "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT) WITHOUT ROWID",
        )
        .unwrap_err();
        assert!(matches!(
            err,
            SchemaError::InvalidTableDefinition(ref m)
                if m == "AUTOINCREMENT not allowed on WITHOUT ROWID tables"
        ));
    }

    #[test]
    fn generated_column_in_pk_rejected() {
        let mut table = parse_table("CREATE TABLE t (a INT PRIMARY KEY, b INT) WITHOUT ROWID");
        table.columns[0].primary_key = true;
        table.columns[0].pk_ordinal = 1;
        table.columns[0].generated = Some(GeneratedColumnDef {
            expr: crate::sql::Expr::Literal(crate::sql::Literal::Integer(1)),
            kind: GeneratedKind::Stored,
        });
        let err = WithoutRowidLayout::from_table_schema(&table).unwrap_err();
        assert!(matches!(err, SchemaError::InvalidTableDefinition(_)));
    }

    #[test]
    fn duplicate_pk_columns_deduplicated() {
        let table = TableSchema {
            name: "t".to_owned(),
            root_page: PageId::new(2).unwrap(),
            columns: vec![
                ColumnSchema::from_def(ColumnDef {
                    name: "a".to_owned(),
                    data_type: "INT".to_owned(),
                    primary_key: false,
                    pk_desc: false,
                    autoincrement: false,
                    pk_ordinal: 1,
                    not_null: false,
                    unique: false,
                    default_value: None,
                    default_expr: None,
                    default_sql: None,
                    collation: None,
                    checks: Vec::new(),
                    foreign_keys: Vec::new(),
                    generated: None,
                }),
                ColumnSchema::from_def(ColumnDef {
                    name: "b".to_owned(),
                    data_type: "TEXT".to_owned(),
                    primary_key: false,
                    pk_desc: false,
                    autoincrement: false,
                    pk_ordinal: 0,
                    not_null: false,
                    unique: false,
                    default_value: None,
                    default_expr: None,
                    default_sql: None,
                    collation: None,
                    checks: Vec::new(),
                    foreign_keys: Vec::new(),
                    generated: None,
                }),
            ],
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            strict: false,
            without_rowid: true,
            autoincrement: false,
            without_rowid_layout: None,
            gen_eval_order: Vec::new(),
            raw_sql: "CREATE TABLE t (a INT, b TEXT, PRIMARY KEY(a, a)) WITHOUT ROWID".to_owned(),
        };

        let layout = WithoutRowidLayout::from_table_schema(&table).unwrap();
        assert_eq!(layout.pk_col_indices, vec![0]);
        assert_eq!(layout.record_to_table_col, vec![0, 1]);
    }

    #[test]
    fn null_pk_rejected_on_encode() {
        let table = parse_table("CREATE TABLE t (a INT, b INT, PRIMARY KEY(a, b)) WITHOUT ROWID");
        let err =
            encode_without_rowid_record(&table, &[Value::Integer(1), Value::Null]).unwrap_err();
        assert!(matches!(
            err,
            EngineError::Constraint {
                kind: ConstraintKind::NotNull,
                ..
            }
        ));
    }

    #[test]
    fn virtual_and_stored_generated_columns_and_strict_real() {
        let table = parse_table(
            "CREATE TABLE t (
                id INT PRIMARY KEY,
                v INT GENERATED ALWAYS AS (id * 2) VIRTUAL,
                s INT GENERATED ALWAYS AS (id + 10) STORED,
                r REAL
            ) STRICT, WITHOUT ROWID",
        );
        let layout = WithoutRowidLayout::from_table_schema(&table).unwrap();
        // v (idx 1) is VIRTUAL, so excluded from physical record.
        assert_eq!(layout.record_to_table_col, vec![0, 2, 3]);
        assert_eq!(
            layout.table_to_record_slot,
            vec![Some(0), None, Some(1), Some(2)]
        );

        let logical = vec![
            Value::Integer(5),
            Value::Integer(10),
            Value::Integer(15),
            Value::Integer(3),
        ];
        let encoded = encode_without_rowid_record(&table, &logical).unwrap();
        assert_eq!(
            encoded,
            vec![Value::Integer(5), Value::Integer(15), Value::Integer(3)]
        );

        let decoded = decode_without_rowid_record(&table, &encoded).unwrap();
        assert_eq!(
            decoded,
            vec![
                Value::Integer(5),
                Value::Integer(10),
                Value::Integer(15),
                Value::Real(3.0),
            ]
        );
    }

    #[test]
    fn short_record_uses_column_defaults() {
        let table = parse_table(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'hi') WITHOUT ROWID",
        );
        let decoded =
            decode_without_rowid_record(&table, &[Value::Integer(1), Value::Integer(2)]).unwrap();
        assert_eq!(
            decoded,
            vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Text("hi".into())
            ]
        );
    }

    #[test]
    fn secondary_index_suffix_and_pk_extraction() {
        let table = parse_table(
            "CREATE TABLE t (a TEXT, b INT, c INT, PRIMARY KEY(c DESC, a COLLATE NOCASE)) WITHOUT ROWID",
        );

        // Plain index on (b, c): c is already present, so only a (idx 0) is appended.
        let idx_bc = parse_index(&table, "CREATE INDEX idx_bc ON t(b, c)");
        assert_eq!(
            without_rowid_secondary_index_suffix(&table, &[Some(1), Some(2)]),
            vec![0]
        );
        let entry_bc = vec![
            Value::Integer(100),
            Value::Integer(7),
            Value::Text("alpha".into()),
        ];
        let pk = extract_pk_from_secondary_index_entry(&table, &idx_bc, &entry_bc).unwrap();
        assert_eq!(pk, vec![Value::Integer(7), Value::Text("alpha".into())]);

        // Expression index on (LOWER(a), b): None does NOT suppress PK column a.
        let idx_expr = parse_index(&table, "CREATE INDEX idx_expr ON t(LOWER(a), b)");
        assert_eq!(
            without_rowid_secondary_index_suffix(&table, &[None, Some(1)]),
            vec![2, 0]
        );
        let entry_expr = vec![
            Value::Text("alpha".into()),
            Value::Integer(100),
            Value::Integer(7),
            Value::Text("Alpha".into()),
        ];
        let pk2 = extract_pk_from_secondary_index_entry(&table, &idx_expr, &entry_expr).unwrap();
        assert_eq!(pk2, vec![Value::Integer(7), Value::Text("Alpha".into())]);
    }
}
