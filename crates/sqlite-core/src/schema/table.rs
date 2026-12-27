//! Table and column metadata definitions.

use std::collections::HashSet;

use sqlite_storage::PageId;
use sqlite_types::{Affinity, Collation, IndexColumnSpec, Value};

use crate::schema::SchemaError;
use crate::sql::{
    ColumnDef, Expr, ForeignKeyAction, GeneratedColumnDef, GeneratedKind, IndexColumnDef, Keyword,
    Literal, QueryExpr, SortDirection, Statement, TableConstraint, Token, TokenKind, TriggerDef,
    TriggerEvent, parse_statement, tokenize,
};

/// Column definition resolved with SQLite type affinity and rowid-alias status.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::struct_excessive_bools)]
pub struct ColumnSchema {
    /// Declared column name.
    pub name: String,
    /// Declared SQLite type name (empty string if untyped).
    pub data_type: String,
    /// SQLite storage affinity derived from `data_type`.
    pub affinity: Affinity,
    /// Whether `PRIMARY KEY` was specified on the column.
    pub primary_key: bool,
    /// 1-based ordinal within `PRIMARY KEY` (`0` if not in PK).
    pub pk_ordinal: u16,
    /// Whether `NOT NULL` was specified on the column.
    pub not_null: bool,
    /// Whether `UNIQUE` was specified on the column.
    pub unique: bool,
    /// Whether this column aliases the table's B-tree `rowid` (`INTEGER PRIMARY KEY`).
    pub is_rowid_alias: bool,
    /// Constant `DEFAULT` value pre-coerced by column affinity (`Value::Null` if omitted).
    pub default_value: Value,
    /// Uncoerced SQL representation of the `DEFAULT` value for `PRAGMA table_info`.
    pub default_sql: Option<String>,
    /// Non-literal default evaluated for each inserted row.
    pub default_expr: Option<Box<Expr>>,
    /// Declared column collation (`BINARY` default, `NOCASE`, or `RTRIM`).
    pub collation: Collation,
    /// Optional `GENERATED ALWAYS AS (...) [VIRTUAL | STORED]` definition.
    pub generated: Option<GeneratedColumnDef>,
}

/// Parses an optional SQLite collation name (`BINARY`, `NOCASE`, `RTRIM`), returning
/// `default` when `name` is `None`.
pub(crate) fn parse_collation_name(
    name: Option<&str>,
    default: Collation,
) -> Result<Collation, SchemaError> {
    match name {
        None => Ok(default),
        Some(c) if c.eq_ignore_ascii_case("BINARY") => Ok(Collation::Binary),
        Some(c) if c.eq_ignore_ascii_case("NOCASE") => Ok(Collation::NoCase),
        Some(c) if c.eq_ignore_ascii_case("RTRIM") => Ok(Collation::Rtrim),
        Some(other) => crate::udf::collation(other).ok_or_else(|| {
            SchemaError::InvalidIndexDefinition(format!("no such collation sequence: {other}"))
        }),
    }
}

impl ColumnSchema {
    /// Builds a [`ColumnSchema`] from a parsed [`ColumnDef`].
    #[must_use]
    pub fn from_def(def: ColumnDef) -> Self {
        let affinity = Affinity::from_declared_type(&def.data_type);
        let pk_ordinal = if def.pk_ordinal > 0 {
            def.pk_ordinal
        } else {
            u16::from(def.primary_key)
        };
        // SQLite treats column-level `INTEGER PRIMARY KEY DESC` as a non-rowid-alias PK
        // backed by a descending `sqlite_autoindex_*`, while table-level `PRIMARY KEY(id DESC)`
        // leaves `def.pk_desc == false` and remains a rowid alias (upstream build.c / parse.y).
        let is_rowid_alias =
            def.primary_key && !def.pk_desc && def.data_type.eq_ignore_ascii_case("INTEGER");
        let raw_default = match def.default_value {
            None | Some(Literal::Null) => Value::Null,
            Some(Literal::Integer(i)) => Value::Integer(i),
            Some(Literal::Real(f)) => Value::Real(f),
            Some(Literal::Text(s)) => Value::Text(s),
            Some(Literal::Blob(b)) => Value::Blob(b),
        };
        let default_value = apply_value_affinity(affinity, raw_default);
        let collation = parse_collation_name(def.collation.as_deref(), Collation::Binary)
            .unwrap_or(Collation::Binary);
        Self {
            name: def.name,
            data_type: def.data_type,
            affinity,
            primary_key: def.primary_key,
            pk_ordinal,
            not_null: def.not_null,
            unique: def.unique,
            is_rowid_alias,
            default_value,
            default_sql: def.default_sql,
            default_expr: def.default_expr,
            collation,
            generated: def.generated,
        }
    }

    /// Returns `true` if this column is a `GENERATED ALWAYS AS (...)` column (`VIRTUAL` or `STORED`).
    #[must_use]
    pub const fn is_generated(&self) -> bool {
        self.generated.is_some()
    }

    /// Returns `true` if this column is a `VIRTUAL` generated column (omitted from on-disk records).
    #[must_use]
    pub const fn is_virtual_generated(&self) -> bool {
        matches!(
            self.generated,
            Some(GeneratedColumnDef {
                kind: GeneratedKind::Virtual,
                ..
            })
        )
    }

    /// Returns `true` if this column is a `STORED` generated column.
    #[must_use]
    pub const fn is_stored_generated(&self) -> bool {
        matches!(
            self.generated,
            Some(GeneratedColumnDef {
                kind: GeneratedKind::Stored,
                ..
            })
        )
    }

    /// Returns the `PRAGMA table_xinfo` `hidden` code (`0` = normal, `2` = virtual, `3` = stored).
    #[must_use]
    pub const fn hidden_kind(&self) -> i64 {
        match self.generated {
            None => 0,
            Some(GeneratedColumnDef {
                kind: GeneratedKind::Virtual,
                ..
            }) => 2,
            Some(GeneratedColumnDef {
                kind: GeneratedKind::Stored,
                ..
            }) => 3,
        }
    }

    /// Coerces an evaluated [`Value`] according to SQLite's column affinity rules.
    #[must_use]
    pub fn apply_affinity(&self, value: Value) -> Value {
        apply_value_affinity(self.affinity, value)
    }
}

/// Column binding pairing a [`ColumnSchema`] with its active table/alias qualifier.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundColumn {
    /// TVF value whose following type field distinguishes JSON containers from strings.
    pub(crate) json_value: bool,
    /// Active table qualifier (`FROM` / `JOIN` alias, or base table name if unaliased).
    pub qualifier: String,
    /// Underlying table column metadata.
    pub column: ColumnSchema,
}

impl BoundColumn {
    /// Builds [`BoundColumn`] entries for every column of `schema` under `qualifier`.
    #[must_use]
    pub fn from_table(qualifier: &str, schema: &TableSchema) -> Vec<Self> {
        schema
            .columns
            .iter()
            .cloned()
            .map(|column| Self {
                json_value: false,
                qualifier: qualifier.to_owned(),
                column,
            })
            .collect()
    }
}

/// Applies SQLite storage-class affinity conversion to `value`.
#[must_use]
pub fn apply_value_affinity(affinity: Affinity, value: Value) -> Value {
    match (affinity, value) {
        (Affinity::Integer | Affinity::Numeric, Value::Real(num)) => {
            real_to_exact_i64(num).map_or(Value::Real(num), Value::Integer)
        }
        (Affinity::Integer | Affinity::Numeric, Value::Text(text)) => {
            if let Ok(int) = text.trim().parse::<i64>() {
                Value::Integer(int)
            } else if let Ok(real) = text.trim().parse::<f64>() {
                real_to_exact_i64(real).map_or(Value::Real(real), Value::Integer)
            } else {
                Value::Text(text)
            }
        }
        (Affinity::Real, Value::Integer(int)) => Value::Real(int_to_f64(int)),
        (Affinity::Real, Value::Text(text)) => text
            .trim()
            .parse::<f64>()
            .map_or(Value::Text(text), Value::Real),
        (Affinity::Text, Value::Integer(int)) => Value::Text(int.to_string()),
        (Affinity::Text, Value::Real(num)) => Value::Text(sqlite_types::format_sqlite_real(num)),
        (_, other) => other,
    }
}

#[allow(clippy::cast_precision_loss)]
fn int_to_f64(val: i64) -> f64 {
    val as f64
}

#[allow(clippy::float_cmp)]
pub(crate) fn real_to_exact_i64(num: f64) -> Option<i64> {
    if !num.is_finite()
        || num.fract() != 0.0
        || !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&num)
    {
        return None;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
    let candidate = num as i64;
    #[allow(clippy::cast_precision_loss)]
    if (candidate as f64) == num {
        Some(candidate)
    } else {
        None
    }
}

/// Parsed `FOREIGN KEY` constraint metadata attached to a [`TableSchema`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeySchema {
    /// Child table column names in declaration order.
    pub child_columns: Vec<String>,
    /// Referenced parent table name.
    pub parent_table: String,
    /// Referenced parent column names (`None` = parent `PRIMARY KEY`).
    pub parent_columns: Option<Vec<String>>,
    /// Referential action on parent `DELETE`.
    pub on_delete: ForeignKeyAction,
    /// Referential action on parent `UPDATE`.
    pub on_update: ForeignKeyAction,
    /// `MATCH` clause (`"NONE"` by default).
    pub match_clause: String,
    /// Whether `DEFERRABLE`.
    pub deferrable: bool,
    /// Whether `INITIALLY DEFERRED`.
    pub initially_deferred: bool,
}

/// View metadata loaded from `sqlite_schema` (`type = 'view'`).
#[derive(Debug, Clone, PartialEq)]
pub struct ViewSchema {
    /// View name.
    pub name: String,
    /// Optional explicit column name list.
    pub columns: Option<Vec<String>>,
    /// Underlying `SELECT` / compound query definition.
    pub query: QueryExpr,
    /// Original `CREATE VIEW` SQL stored in `sqlite_schema.sql`.
    pub raw_sql: String,
}

impl ViewSchema {
    /// Parses a `CREATE VIEW` SQL statement into a [`ViewSchema`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `sql` does not parse as a `CREATE VIEW` statement.
    pub fn from_sql(sql: &str) -> Result<Self, SchemaError> {
        match parse_statement(sql)? {
            Statement::CreateView {
                name,
                columns,
                query,
                raw_sql,
                ..
            } => Ok(Self {
                name,
                columns,
                query: *query,
                raw_sql,
            }),
            _ => Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE VIEW SQL in sqlite_schema, found: {sql}"
            ))),
        }
    }
}

/// Trigger metadata loaded from `sqlite_schema` (`type = 'trigger'`).
#[derive(Debug, Clone, PartialEq)]
pub struct TriggerSchema {
    /// Parsed `CREATE TRIGGER` definition.
    pub def: TriggerDef,
}

impl TriggerSchema {
    /// Parses a `CREATE TRIGGER` SQL statement into a [`TriggerSchema`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `sql` does not parse as a `CREATE TRIGGER` statement.
    pub fn from_sql(sql: &str) -> Result<Self, SchemaError> {
        match parse_statement(sql)? {
            Statement::CreateTrigger(def) => Ok(Self { def: *def }),
            _ => Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE TRIGGER SQL in sqlite_schema, found: {sql}"
            ))),
        }
    }
}

/// Validates `OLD.*` / `NEW.*` qualifier direction for a trigger on `table`.
///
/// Matches SQLite Format 3: `OLD.*` is rejected on `INSERT` triggers and `NEW.*` is
/// rejected on `DELETE` triggers at DDL time, while individual column names in `OLD.<col>`,
/// `NEW.<col>`, and `UPDATE OF <col>` are validated lazily when the trigger fires.
pub(crate) fn validate_trigger_def(
    def: &TriggerDef,
    _table: &TableSchema,
) -> Result<(), SchemaError> {
    let allow_old = !matches!(def.event, TriggerEvent::Insert);
    let allow_new = !matches!(def.event, TriggerEvent::Delete);
    let check_expr = |expr: &Expr| -> Result<(), SchemaError> {
        crate::sql::try_visit_expr(expr, &mut |e| {
            if let Expr::Column {
                table: Some(qual),
                name,
            } = e
            {
                if qual.eq_ignore_ascii_case("OLD") {
                    if !allow_old {
                        return Err(SchemaError::InvalidTableDefinition(format!(
                            "no such column: OLD.{name}"
                        )));
                    }
                } else if qual.eq_ignore_ascii_case("NEW") && !allow_new {
                    return Err(SchemaError::InvalidTableDefinition(format!(
                        "no such column: NEW.{name}"
                    )));
                }
            }
            Ok(true)
        })
    };

    if let Some(ref when_expr) = def.when {
        check_expr(when_expr)?;
    }
    for stmt in &def.body {
        visit_trigger_stmt_exprs(stmt, &check_expr)?;
    }
    Ok(())
}

fn visit_trigger_stmt_exprs(
    stmt: &Statement,
    check_expr: &impl Fn(&Expr) -> Result<(), SchemaError>,
) -> Result<(), SchemaError> {
    match stmt {
        Statement::Insert {
            source, returning, ..
        } => {
            if let crate::sql::InsertSource::Values(rows) = source {
                for row in rows {
                    for e in row {
                        check_expr(e)?;
                    }
                }
            }
            for item in returning {
                if let crate::sql::SelectItem::Expr { expr, .. } = item {
                    check_expr(expr)?;
                }
            }
        }
        Statement::Update {
            assignments,
            filter,
            returning,
            ..
        } => {
            for (_, e) in assignments {
                check_expr(e)?;
            }
            if let Some(f) = filter {
                check_expr(f)?;
            }
            for item in returning {
                if let crate::sql::SelectItem::Expr { expr, .. } = item {
                    check_expr(expr)?;
                }
            }
        }
        Statement::Delete {
            filter, returning, ..
        } => {
            if let Some(f) = filter {
                check_expr(f)?;
            }
            for item in returning {
                if let crate::sql::SelectItem::Expr { expr, .. } = item {
                    check_expr(expr)?;
                }
            }
        }
        Statement::Select(q) => {
            if let crate::sql::QueryBody::Select(sel) = &q.body {
                for item in &sel.columns {
                    if let crate::sql::SelectItem::Expr { expr, .. } = item {
                        check_expr(expr)?;
                    }
                }
                if let Some(f) = &sel.filter {
                    check_expr(f)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Resolved table metadata stored in `sqlite_schema`.
#[derive(Debug, Clone, PartialEq)]
pub struct TableSchema {
    /// Table name as declared.
    pub name: String,
    /// Root B-tree page of the table (`>= 2`).
    pub root_page: PageId,
    /// Ordered column definitions.
    pub columns: Vec<ColumnSchema>,
    /// `CHECK (<expr>)` constraints declared on columns or table.
    pub checks: Vec<Expr>,
    /// `FOREIGN KEY` constraints declared on columns or table.
    pub foreign_keys: Vec<ForeignKeySchema>,
    /// Whether `STRICT` table mode is enabled.
    pub strict: bool,
    /// Whether `WITHOUT ROWID` clustered primary-key mode is enabled.
    pub without_rowid: bool,
    /// Validated at schema construction, including reloads after DDL.
    pub(crate) autoincrement: bool,
    /// Precomputed `WITHOUT ROWID` physical layout (present iff `without_rowid == true`).
    pub(crate) without_rowid_layout: Option<crate::schema::without_rowid::WithoutRowidLayout>,
    /// Topologically sorted indices of generated columns (`VIRTUAL` and `STORED`).
    pub gen_eval_order: Vec<usize>,
    /// Original `CREATE TABLE` SQL stored in `sqlite_schema.sql`.
    pub raw_sql: String,
}

/// Validates that `data_type` is an allowed `STRICT` table column type (`INT`, `INTEGER`,
/// `REAL`, `TEXT`, `BLOB`, or `ANY`).
pub(crate) fn validate_strict_column_type(
    col_name: &str,
    data_type: &str,
) -> Result<(), SchemaError> {
    let upper = data_type.trim().to_ascii_uppercase();
    if matches!(
        upper.as_str(),
        "INT" | "INTEGER" | "REAL" | "TEXT" | "BLOB" | "ANY"
    ) {
        Ok(())
    } else if upper.is_empty() {
        Err(SchemaError::InvalidTableDefinition(format!(
            "missing datatype for {col_name} in STRICT table"
        )))
    } else {
        Err(SchemaError::InvalidTableDefinition(format!(
            "unknown datatype for {col_name}: \"{data_type}\""
        )))
    }
}

/// Validates all generated column definitions and returns their topological evaluation order.
pub(crate) fn compute_generated_eval_order(
    columns: &[ColumnSchema],
) -> Result<Vec<usize>, SchemaError> {
    fn dfs(
        u: usize,
        columns: &[ColumnSchema],
        deps: &[Vec<usize>],
        state: &mut [u8],
        order: &mut Vec<usize>,
    ) -> Result<(), SchemaError> {
        if state[u] == 2 {
            return Ok(());
        }
        if state[u] == 1 {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "generated column loop on '{}'",
                columns[u].name
            )));
        }
        state[u] = 1;
        for &d in &deps[u] {
            dfs(d, columns, deps, state, order)?;
        }
        state[u] = 2;
        if columns[u].is_generated() {
            order.push(u);
        }
        Ok(())
    }

    let mut deps: Vec<Vec<usize>> = vec![Vec::new(); columns.len()];
    for (idx, col) in columns.iter().enumerate() {
        let Some(ref gen_def) = col.generated else {
            continue;
        };
        if col.default_sql.is_some() {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "cannot use DEFAULT on generated column '{}'",
                col.name
            )));
        }
        if col.primary_key || col.pk_ordinal > 0 {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "cannot use PRIMARY KEY on generated column '{}'",
                col.name
            )));
        }
        deterministic(&gen_def.expr, "generated columns")?;
        crate::sql::try_visit_expr(&gen_def.expr, &mut |e| match e {
            Expr::Parameter { .. } => Err(SchemaError::InvalidTableDefinition(
                "parameters are not allowed in generated column expressions".to_owned(),
            )),
            Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                Err(SchemaError::InvalidTableDefinition(
                    "subqueries are not allowed in generated column expressions".to_owned(),
                ))
            }
            Expr::Window(_) => Err(SchemaError::InvalidTableDefinition(
                "window functions are not allowed in generated column expressions".to_owned(),
            )),
            Expr::Function { name, args, .. }
                if crate::planner::plan::is_aggregate_function_name(name, args.len()) =>
            {
                Err(SchemaError::InvalidTableDefinition(format!(
                    "misuse of aggregate: {name}()"
                )))
            }
            Expr::Column { table: qual, name } => {
                if qual.is_some() {
                    return Err(SchemaError::InvalidTableDefinition(format!(
                        "qualified column '{name}' is not allowed in generated column"
                    )));
                }
                let Some(dep_idx) = columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(name))
                else {
                    return Err(SchemaError::InvalidTableDefinition(format!(
                        "no such column: {name}"
                    )));
                };
                if dep_idx == idx {
                    return Err(SchemaError::InvalidTableDefinition(format!(
                        "generated column loop on '{}'",
                        col.name
                    )));
                }
                if !deps[idx].contains(&dep_idx) {
                    deps[idx].push(dep_idx);
                }
                Ok(true)
            }
            _ => Ok(true),
        })?;
    }

    let mut state = vec![0u8; columns.len()];
    let mut order = Vec::new();
    for idx in 0..columns.len() {
        if columns[idx].is_generated() {
            dfs(idx, columns, &deps, &mut state, &mut order)?;
        }
    }
    Ok(order)
}

impl TableSchema {
    /// Validates and builds a [`TableSchema`] from parsed `CREATE TABLE` components.
    ///
    /// # Errors
    /// Returns [`SchemaError::InvalidTableDefinition`] when the table has no columns,
    /// duplicate column names, or multiple `PRIMARY KEY` columns.
    pub fn from_create_table(
        root_page: PageId,
        name: String,
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
        strict: bool,
        raw_sql: String,
    ) -> Result<Self, SchemaError> {
        Self::from_create_table_with_options(
            root_page,
            name,
            columns,
            constraints,
            strict,
            false,
            raw_sql,
        )
    }

    /// Validates and builds a [`TableSchema`] with explicit `strict` and `without_rowid` options.
    ///
    /// # Errors
    /// Returns [`SchemaError::InvalidTableDefinition`] when the table definition is invalid.
    #[allow(clippy::too_many_lines)]
    pub fn from_create_table_with_options(
        root_page: PageId,
        name: String,
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
        strict: bool,
        without_rowid: bool,
        raw_sql: String,
    ) -> Result<Self, SchemaError> {
        if columns.is_empty() {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "table '{name}' must define at least one column"
            )));
        }

        let mut seen = HashSet::with_capacity(columns.len());
        let mut pk_count = 0usize;
        let mut resolved = Vec::with_capacity(columns.len());
        let mut autoinc_indices = Vec::new();
        let mut checks = Vec::new();
        let mut foreign_keys = Vec::new();

        for mut def in columns {
            let lower = def.name.to_ascii_lowercase();
            if !seen.insert(lower) {
                return Err(SchemaError::InvalidTableDefinition(format!(
                    "duplicate column name '{}' in table '{name}'",
                    def.name
                )));
            }
            if strict {
                validate_strict_column_type(&def.name, &def.data_type)?;
            }
            if def.primary_key {
                pk_count += 1;
            }
            let _ = parse_collation_name(def.collation.as_deref(), Collation::Binary)?;
            checks.append(&mut def.checks);
            for fk in def.foreign_keys.drain(..) {
                foreign_keys.push(ForeignKeySchema {
                    child_columns: vec![def.name.clone()],
                    parent_table: fk.parent_table,
                    parent_columns: fk.parent_columns,
                    on_delete: fk.on_delete,
                    on_update: fk.on_update,
                    match_clause: fk.match_clause,
                    deferrable: fk.deferrable,
                    initially_deferred: fk.initially_deferred,
                });
            }
            if def.autoincrement {
                autoinc_indices.push(resolved.len());
            }
            resolved.push(ColumnSchema::from_def(def));
        }

        let mut table_pk_count = 0_usize;
        for constraint in constraints {
            match constraint {
                TableConstraint::Check { expr, .. } => {
                    checks.push(expr);
                }
                TableConstraint::PrimaryKey { .. } => {
                    table_pk_count += 1;
                }
                TableConstraint::Unique { .. } => {}
                TableConstraint::ForeignKey {
                    columns: fk_cols,
                    fk,
                    ..
                } => {
                    foreign_keys.push(ForeignKeySchema {
                        child_columns: fk_cols,
                        parent_table: fk.parent_table,
                        parent_columns: fk.parent_columns,
                        on_delete: fk.on_delete,
                        on_update: fk.on_update,
                        match_clause: fk.match_clause,
                        deferrable: fk.deferrable,
                        initially_deferred: fk.initially_deferred,
                    });
                }
            }
        }

        for fk in &foreign_keys {
            for col_name in &fk.child_columns {
                if !resolved
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(col_name))
                {
                    return Err(SchemaError::InvalidTableDefinition(format!(
                        "unknown column \"{col_name}\" in foreign key definition"
                    )));
                }
            }
            if let Some(ref pcols) = fk.parent_columns
                && pcols.len() != fk.child_columns.len()
            {
                return Err(SchemaError::InvalidTableDefinition(
                    "number of columns in foreign key does not match the number of columns in the referenced table".to_owned(),
                ));
            }
        }

        if pk_count > 1 || table_pk_count > 1 {
            return Err(SchemaError::InvalidTableDefinition(format!(
                "table '{name}' has multiple PRIMARY KEY declarations"
            )));
        }

        // Composite PRIMARY KEY (a, b) and WITHOUT ROWID tables have no rowid alias.
        let total_pk_cols = resolved.iter().filter(|c| c.pk_ordinal > 0).count();
        if total_pk_cols > 1 || without_rowid {
            for col in &mut resolved {
                col.is_rowid_alias = false;
            }
        }
        // In STRICT tables, non-rowid-alias PRIMARY KEY columns are implicitly NOT NULL.
        if strict {
            for col in &mut resolved {
                if (col.primary_key || col.pk_ordinal > 0) && !col.is_rowid_alias {
                    col.not_null = true;
                }
            }
        }
        let autoincrement = !autoinc_indices.is_empty();
        if autoincrement {
            if without_rowid {
                return Err(SchemaError::InvalidTableDefinition(
                    "AUTOINCREMENT not allowed on WITHOUT ROWID tables".to_owned(),
                ));
            }
            for idx in autoinc_indices {
                if !resolved[idx].is_rowid_alias {
                    return Err(SchemaError::InvalidTableDefinition(
                        "AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY".to_owned(),
                    ));
                }
            }
        }

        let gen_eval_order = compute_generated_eval_order(&resolved)?;

        let mut schema = Self {
            name,
            root_page,
            columns: resolved,
            checks,
            foreign_keys,
            strict,
            without_rowid,
            autoincrement,
            without_rowid_layout: None,
            gen_eval_order,
            raw_sql,
        };
        if without_rowid {
            let layout =
                crate::schema::without_rowid::WithoutRowidLayout::from_table_schema(&schema)?;
            for &pk_idx in &layout.pk_col_indices {
                schema.columns[pk_idx].not_null = true;
            }
            schema.without_rowid_layout = Some(layout);
        }
        Ok(schema)
    }

    /// Returns the precomputed [`WithoutRowidLayout`] if this is a `WITHOUT ROWID` table.
    #[must_use]
    pub(crate) fn without_rowid_layout(
        &self,
    ) -> Option<&crate::schema::without_rowid::WithoutRowidLayout> {
        self.without_rowid_layout.as_ref()
    }

    /// Parses a `CREATE TABLE` SQL statement into a [`TableSchema`] bound to `root_page`.
    ///
    /// # Errors
    /// Returns an error if `sql` does not parse as a valid `CREATE TABLE` statement.
    pub fn from_sql(root_page: PageId, sql: &str) -> Result<Self, SchemaError> {
        match parse_statement(sql)? {
            Statement::CreateTable {
                name,
                columns,
                constraints,
                strict,
                without_rowid,
                raw_sql,
                ..
            } => Self::from_create_table_with_options(
                root_page,
                name,
                columns,
                constraints,
                strict,
                without_rowid,
                raw_sql,
            ),
            _ => Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE TABLE SQL in sqlite_schema, found: {sql}"
            ))),
        }
    }

    /// Derives the ordered, deduplicated list of constraint-backed `sqlite_autoindex_*`
    /// column schemas for this table, matching SQLite `build.c` order.
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `self.raw_sql` cannot be parsed or references an unknown column.
    pub fn autoindex_definitions(&self) -> Result<Vec<Vec<IndexColumnSchema>>, SchemaError> {
        let Statement::CreateTable {
            columns,
            constraints,
            ..
        } = parse_statement(&self.raw_sql)?
        else {
            return Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE TABLE SQL for '{}'",
                self.name
            )));
        };

        let mut defs: Vec<Vec<IndexColumnSchema>> = Vec::new();
        for def in &columns {
            let Some(col_idx) = self.column_index(&def.name) else {
                continue;
            };
            let col = &self.columns[col_idx];
            if !self.without_rowid && def.primary_key && !col.is_rowid_alias {
                push_unique_autoindex(
                    &mut defs,
                    vec![IndexColumnSchema {
                        column_name: col.name.clone(),
                        column_index: Some(col_idx),
                        expr: None,
                        collation: col.collation,
                        descending: def.pk_desc,
                    }],
                );
            }
            if def.unique {
                push_unique_autoindex(
                    &mut defs,
                    vec![IndexColumnSchema {
                        column_name: col.name.clone(),
                        column_index: Some(col_idx),
                        expr: None,
                        collation: col.collation,
                        descending: false,
                    }],
                );
            }
        }

        for constraint in &constraints {
            match constraint {
                TableConstraint::PrimaryKey {
                    columns: pk_cols, ..
                } => {
                    if self.without_rowid
                        || (pk_cols.len() == 1
                            && self
                                .column_index(&pk_cols[0].column)
                                .is_some_and(|idx| self.columns[idx].is_rowid_alias))
                    {
                        continue;
                    }
                    let resolved = self.resolve_index_col_defs(pk_cols)?;
                    push_unique_autoindex(&mut defs, resolved);
                }
                TableConstraint::Unique {
                    columns: uq_cols, ..
                } => {
                    let resolved = self.resolve_index_col_defs(uq_cols)?;
                    push_unique_autoindex(&mut defs, resolved);
                }
                TableConstraint::Check { .. } | TableConstraint::ForeignKey { .. } => {}
            }
        }

        Ok(defs)
    }

    fn resolve_index_col_defs(
        &self,
        cols: &[IndexColumnDef],
    ) -> Result<Vec<IndexColumnSchema>, SchemaError> {
        let mut resolved = Vec::with_capacity(cols.len());
        for col_def in cols {
            let col_idx = self.column_index(&col_def.column).ok_or_else(|| {
                SchemaError::InvalidTableDefinition(format!(
                    "table '{}' has no column named '{}'",
                    self.name, col_def.column
                ))
            })?;
            let col = &self.columns[col_idx];
            let collation = parse_collation_name(col_def.collation.as_deref(), col.collation)?;
            resolved.push(IndexColumnSchema {
                column_name: col.name.clone(),
                column_index: Some(col_idx),
                expr: None,
                collation,
                descending: col_def.direction == SortDirection::Desc,
            });
        }
        Ok(resolved)
    }

    /// Returns column indices declared with column-level `INTEGER PRIMARY KEY DESC`.
    ///
    /// Table-level `PRIMARY KEY(id DESC)` is excluded because SQLite treats it as a
    /// rowid alias (`parse.y` passes `sortOrder = 0`).
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `self.raw_sql` cannot be parsed.
    pub(crate) fn column_level_integer_pk_desc_indices(&self) -> Result<Vec<usize>, SchemaError> {
        let Statement::CreateTable { columns, .. } = parse_statement(&self.raw_sql)? else {
            return Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE TABLE SQL for '{}'",
                self.name
            )));
        };
        let mut out = Vec::new();
        for def in &columns {
            if def.primary_key
                && def.pk_desc
                && def.data_type.eq_ignore_ascii_case("INTEGER")
                && let Some(idx) = self.column_index(&def.name)
            {
                out.push(idx);
            }
        }
        Ok(out)
    }

    /// Returns the index of the `INTEGER PRIMARY KEY` rowid-alias column, if any.
    #[must_use]
    pub fn rowid_alias_index(&self) -> Option<usize> {
        self.columns.iter().position(|col| col.is_rowid_alias)
    }

    /// Returns `true` if this table has an `INTEGER PRIMARY KEY AUTOINCREMENT` column.
    #[must_use]
    pub const fn has_autoincrement(&self) -> bool {
        self.autoincrement
    }

    /// Returns `true` if any column in this table is `VIRTUAL` generated.
    #[must_use]
    pub fn has_virtual_columns(&self) -> bool {
        self.columns.iter().any(ColumnSchema::is_virtual_generated)
    }

    /// Resolves a column name case-insensitively to its ordinal index.
    #[must_use]
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|col| col.name.eq_ignore_ascii_case(name))
    }
}

/// Single key column or expression metadata inside a resolved [`IndexSchema`].
#[derive(Debug, Clone, PartialEq)]
pub struct IndexColumnSchema {
    /// Column name on the indexed table (empty for expression keys).
    pub column_name: String,
    /// Zero-based ordinal index in `TableSchema::columns` (`None` for expression keys).
    pub column_index: Option<usize>,
    /// Optional indexed expression (`None` for plain column keys).
    pub expr: Option<Expr>,
    /// String collation used for comparing key values.
    pub collation: Collation,
    /// Whether this key column sorts descending (`DESC`).
    pub descending: bool,
}

/// Validates an expression-index key expression (no parameters, subqueries, aggregates,
/// window functions, or unknown columns).
fn deterministic(expr: &Expr, context: &str) -> Result<(), SchemaError> {
    crate::sql::try_visit_expr(expr, &mut |node| {
        if let Expr::Function { name, args, .. } = node
            && crate::udf::lookup(name, args.len()).map_or_else(
                || {
                    matches!(
                        name.to_ascii_lowercase().as_str(),
                        "random"
                            | "randomblob"
                            | "changes"
                            | "total_changes"
                            | "last_insert_rowid"
                            | "sqlite_version"
                            | "sqlite_source_id"
                            | "sqlite_compileoption_get"
                            | "sqlite_compileoption_used"
                            | "current_timestamp"
                            | "current_time"
                            | "current_date"
                    )
                },
                |(body, flags)| {
                    flags != crate::FunctionFlags::DETERMINISTIC
                        || matches!(body, crate::udf::Function::Aggregate(_))
                },
            )
        {
            let msg = format!("non-deterministic functions prohibited in {context}");
            return Err(if context == "generated columns" {
                SchemaError::InvalidTableDefinition(msg)
            } else {
                SchemaError::InvalidIndexDefinition(msg)
            });
        }
        Ok(true)
    })
}

fn validate_index_key_expr(expr: &Expr, table: &TableSchema) -> Result<(), SchemaError> {
    crate::sql::try_visit_expr(expr, &mut |e| match e {
        Expr::Parameter { .. } => Err(SchemaError::InvalidIndexDefinition(
            "parameters are not allowed in index expressions".to_owned(),
        )),
        Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            Err(SchemaError::InvalidIndexDefinition(
                "subqueries are not allowed in index expressions".to_owned(),
            ))
        }
        Expr::Window(_) => Err(SchemaError::InvalidIndexDefinition(
            "window functions are not allowed in index expressions".to_owned(),
        )),
        Expr::Function { name, args, .. }
            if crate::planner::plan::is_aggregate_function_name(name, args.len()) =>
        {
            Err(SchemaError::InvalidIndexDefinition(format!(
                "misuse of aggregate: {name}()"
            )))
        }
        Expr::Column { table: qual, name } => {
            if let Some(q) = qual
                && !q.eq_ignore_ascii_case(&table.name)
            {
                return Err(SchemaError::InvalidIndexDefinition(format!(
                    "no such column: {q}.{name}"
                )));
            }
            if table.column_index(name).is_none() {
                return Err(SchemaError::InvalidIndexDefinition(format!(
                    "no such column: {name}"
                )));
            }
            Ok(true)
        }
        _ => Ok(true),
    })
}

/// Validates a partial-index `WHERE` predicate (no parameters, no subqueries, valid columns).
pub(crate) fn validate_partial_index_where(
    expr: &Expr,
    table: &TableSchema,
) -> Result<(), SchemaError> {
    crate::sql::try_visit_expr(expr, &mut |e| match e {
        Expr::Parameter { .. } => Err(SchemaError::InvalidIndexDefinition(
            "parameters are not allowed in partial index WHERE clauses".to_owned(),
        )),
        Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            Err(SchemaError::InvalidIndexDefinition(
                "subqueries are not allowed in partial index WHERE clauses".to_owned(),
            ))
        }
        Expr::Column { table: qual, name } => {
            if let Some(q) = qual
                && !q.eq_ignore_ascii_case(&table.name)
            {
                return Err(SchemaError::InvalidIndexDefinition(format!(
                    "no such column: {q}.{name}"
                )));
            }
            let is_rowid = !table.without_rowid
                && (name.eq_ignore_ascii_case("rowid")
                    || name.eq_ignore_ascii_case("_rowid_")
                    || name.eq_ignore_ascii_case("oid"));
            if table.column_index(name).is_none() && !is_rowid {
                return Err(SchemaError::InvalidIndexDefinition(format!(
                    "no such column: {name}"
                )));
            }
            Ok(true)
        }
        _ => Ok(true),
    })
}

/// Resolved B-tree index metadata stored in `sqlite_schema`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexSchema {
    /// Index name.
    pub name: String,
    /// Name of the indexed table.
    pub table_name: String,
    /// Root B-tree page of the index (`>= 2`).
    pub root_page: PageId,
    /// Whether `UNIQUE` constraint enforcement is enabled.
    pub unique: bool,
    /// Ordered indexed columns.
    pub columns: Vec<IndexColumnSchema>,
    /// Optional partial-index `WHERE` predicate.
    pub where_clause: Option<Expr>,
    /// Original `CREATE [UNIQUE] INDEX` SQL stored in `sqlite_schema.sql` (`""` for autoindexes).
    pub raw_sql: String,
    /// `true` when this index is a constraint-backed `sqlite_autoindex_*` (`sql IS NULL`).
    pub is_autoindex: bool,
}

impl IndexSchema {
    /// Validates and builds an [`IndexSchema`] from parsed `CREATE [UNIQUE] INDEX` components.
    ///
    /// # Errors
    /// Returns [`SchemaError::InvalidIndexDefinition`] if the column list is empty, references
    /// an unknown column, or specifies an unsupported collation or invalid `WHERE` predicate.
    pub fn from_create_index(
        root_page: PageId,
        table: &TableSchema,
        unique: bool,
        name: String,
        columns: Vec<IndexColumnDef>,
        where_clause: Option<Expr>,
        raw_sql: String,
    ) -> Result<Self, SchemaError> {
        if columns.is_empty() {
            return Err(SchemaError::InvalidIndexDefinition(format!(
                "index '{name}' must reference at least one column"
            )));
        }

        let mut resolved = Vec::with_capacity(columns.len());
        for col_def in columns {
            if let Some(expr) = col_def.expr {
                deterministic(&expr, "index expressions")?;
                validate_index_key_expr(&expr, table)?;
                let collation =
                    parse_collation_name(col_def.collation.as_deref(), Collation::Binary)?;
                resolved.push(IndexColumnSchema {
                    column_name: String::new(),
                    column_index: None,
                    expr: Some(expr),
                    collation,
                    descending: col_def.direction == SortDirection::Desc,
                });
            } else {
                let col_idx = table.column_index(&col_def.column).ok_or_else(|| {
                    SchemaError::InvalidIndexDefinition(format!(
                        "table '{}' has no column named '{}'",
                        table.name, col_def.column
                    ))
                })?;
                let collation = parse_collation_name(
                    col_def.collation.as_deref(),
                    table.columns[col_idx].collation,
                )?;
                resolved.push(IndexColumnSchema {
                    column_name: table.columns[col_idx].name.clone(),
                    column_index: Some(col_idx),
                    expr: None,
                    collation,
                    descending: col_def.direction == SortDirection::Desc,
                });
            }
        }

        if let Some(ref pred) = where_clause {
            deterministic(pred, "partial index WHERE clauses")?;
            validate_partial_index_where(pred, table)?;
        }

        Ok(Self {
            name,
            table_name: table.name.clone(),
            root_page,
            unique,
            columns: resolved,
            where_clause,
            raw_sql,
            is_autoindex: false,
        })
    }

    /// Parses a `CREATE [UNIQUE] INDEX` SQL string into an [`IndexSchema`].
    ///
    /// # Errors
    /// Returns [`SchemaError`] if `sql` does not parse as a `CREATE INDEX` statement matching `table`.
    pub fn from_sql(
        root_page: PageId,
        table: &TableSchema,
        sql: &str,
    ) -> Result<Self, SchemaError> {
        match parse_statement(sql)? {
            Statement::CreateIndex {
                name,
                unique,
                columns,
                where_clause,
                raw_sql,
                ..
            } => Self::from_create_index(
                root_page,
                table,
                unique,
                name,
                columns,
                where_clause,
                raw_sql,
            ),
            _ => Err(SchemaError::InvalidCatalogRow(format!(
                "expected CREATE INDEX SQL in sqlite_schema, found: {sql}"
            ))),
        }
    }

    /// Returns the ordering specifications used for B-tree key comparisons.
    #[must_use]
    pub fn specs(&self) -> Vec<IndexColumnSpec> {
        self.columns
            .iter()
            .map(|c| IndexColumnSpec {
                collation: c.collation,
                descending: c.descending,
            })
            .collect()
    }

    /// Builds a complete SQLite index record `[key_col_0, ..., rowid]` from a materialized row.
    #[must_use]
    pub fn build_entry(&self, materialized_row: &[Value], rowid: i64) -> Vec<Value> {
        let mut entry = Vec::with_capacity(self.columns.len() + 1);
        for col in &self.columns {
            entry.push(
                col.column_index
                    .and_then(|idx| materialized_row.get(idx))
                    .cloned()
                    .unwrap_or(Value::Null),
            );
        }
        entry.push(Value::Integer(rowid));
        entry
    }
}

/// Formats `ident` as a safe SQL identifier, double-quoting when it contains special
/// characters, does not start with `[A-Za-z_]`, or collides with an SQL keyword.
pub(crate) fn format_sql_ident(ident: &str) -> String {
    if !ident.is_empty()
        && let Ok(tokens) = tokenize(ident)
        && matches!(
            tokens.as_slice(),
            [Token {
                kind: TokenKind::Identifier(parsed),
                start: 0,
                end,
            }] if end == &ident.len() && parsed == ident
        )
    {
        return ident.to_owned();
    }
    let escaped = ident.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

fn token_ident_name<'a>(sql: &'a str, tok: &'a Token) -> Option<&'a str> {
    match &tok.kind {
        TokenKind::Identifier(name) => Some(name.as_str()),
        TokenKind::Keyword(kw) if kw.is_non_reserved_ident() => Some(&sql[tok.start..tok.end]),
        _ => None,
    }
}

fn apply_span_edits(src: &str, mut edits: Vec<(usize, usize)>, replacement: &str) -> String {
    edits.sort_by_key(|&(start, _)| std::cmp::Reverse(start));
    let mut out = src.to_owned();
    for (start, end) in edits {
        out.replace_range(start..end, replacement);
    }
    out
}

pub(crate) fn rewrite_fk_parent_table_in_table_sql(
    raw_sql: &str,
    old_parent: &str,
    new_parent: &str,
) -> Result<Option<String>, SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let mut edits = Vec::new();
    let mut i = 0;
    while i + 1 < tokens.len() {
        if matches!(tokens[i].kind, TokenKind::Keyword(Keyword::References))
            && let Some(ident) = token_ident_name(raw_sql, &tokens[i + 1])
            && ident.eq_ignore_ascii_case(old_parent)
        {
            edits.push((tokens[i + 1].start, tokens[i + 1].end));
        }
        i += 1;
    }
    if edits.is_empty() {
        return Ok(None);
    }
    let formatted = format_sql_ident(new_parent);
    let rewritten = apply_span_edits(raw_sql, edits, &formatted);
    let _ = parse_statement(&rewritten)?;
    Ok(Some(rewritten))
}

/// Rewrites `CREATE TABLE <old> (...)` DDL to rename the table, validating the rewritten SQL
/// by round-trip parsing before returning.
pub(crate) fn rewrite_rename_table_in_table_sql(
    raw_sql: &str,
    new_table: &str,
) -> Result<String, SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let Some(target) = (match tokens.as_slice() {
        [
            Token {
                kind: TokenKind::Keyword(Keyword::Create),
                ..
            },
            Token {
                kind: TokenKind::Keyword(Keyword::Table),
                ..
            },
            target,
            ..,
        ] => Some(target),
        _ => None,
    }) else {
        return Err(SchemaError::InvalidAlterTable(format!(
            "cannot rewrite table name in malformed CREATE TABLE SQL: {raw_sql}"
        )));
    };
    let old_table = token_ident_name(raw_sql, target).ok_or_else(|| {
        SchemaError::InvalidAlterTable(format!(
            "expected table identifier in CREATE TABLE SQL: {raw_sql}"
        ))
    })?;
    let formatted = format_sql_ident(new_table);
    let mut edits = vec![(target.start, target.end)];

    // Also rewrite `old_table.col` qualified references inside `CHECK (...)` expressions.
    let mut i = 0;
    while i < tokens.len() {
        if matches!(tokens[i].kind, TokenKind::Keyword(Keyword::Check))
            && i + 1 < tokens.len()
            && tokens[i + 1].kind == TokenKind::LParen
        {
            let mut depth = 0_usize;
            let mut j = i + 1;
            while j < tokens.len() {
                match tokens[j].kind {
                    TokenKind::LParen => depth += 1,
                    TokenKind::RParen => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                }
                if j + 2 < tokens.len()
                    && tokens[j + 1].kind == TokenKind::Dot
                    && token_ident_name(raw_sql, &tokens[j])
                        .is_some_and(|q| q.eq_ignore_ascii_case(old_table))
                    && token_ident_name(raw_sql, &tokens[j + 2]).is_some()
                {
                    edits.push((tokens[j].start, tokens[j].end));
                }
                j += 1;
            }
            i = j + 1;
        } else {
            i += 1;
        }
    }
    edits.sort_by_key(|a| std::cmp::Reverse(a.0));
    let rewritten = apply_span_edits(raw_sql, edits, &formatted);
    validate_rewritten_table_ddl(&rewritten)?;
    Ok(rewritten)
}

/// Rewrites `CREATE [UNIQUE] INDEX <idx> ON <old> (...)` DDL to target `new_table`, validating
/// the rewritten SQL by round-trip parsing before returning.
pub(crate) fn rewrite_rename_table_in_index_sql(
    raw_sql: &str,
    new_table: &str,
) -> Result<String, SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let on_pos = tokens
        .iter()
        .position(|t| matches!(t.kind, TokenKind::Keyword(Keyword::On)))
        .ok_or_else(|| {
            SchemaError::InvalidAlterTable(format!(
                "missing ON clause in CREATE INDEX SQL: {raw_sql}"
            ))
        })?;
    let target = tokens.get(on_pos + 1).ok_or_else(|| {
        SchemaError::InvalidAlterTable(format!(
            "missing table identifier after ON in CREATE INDEX SQL: {raw_sql}"
        ))
    })?;
    if token_ident_name(raw_sql, target).is_none() {
        return Err(SchemaError::InvalidAlterTable(format!(
            "expected table identifier in CREATE INDEX SQL: {raw_sql}"
        )));
    }
    let formatted = format_sql_ident(new_table);
    let rewritten = apply_span_edits(raw_sql, vec![(target.start, target.end)], &formatted);
    validate_rewritten_index_ddl(&rewritten)?;
    Ok(rewritten)
}

/// Rewrites `old_table` -> `new_table` references inside a `CREATE VIEW ... AS <select>` body.
pub(crate) fn rewrite_rename_table_in_view_sql(
    raw_sql: &str,
    old_table: &str,
    new_table: &str,
) -> Result<Option<String>, SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let Some(as_pos) = tokens
        .iter()
        .position(|t| matches!(t.kind, TokenKind::Keyword(Keyword::As)))
    else {
        return Ok(None);
    };

    let mut edits = Vec::new();
    for idx in (as_pos + 1)..tokens.len() {
        let tok = &tokens[idx];
        let prev_is_table_kw = idx > as_pos + 1
            && matches!(
                tokens[idx - 1].kind,
                TokenKind::Keyword(Keyword::From | Keyword::Join)
            );
        let next_is_dot = tokens
            .get(idx + 1)
            .is_some_and(|next| matches!(next.kind, TokenKind::Dot));
        if (prev_is_table_kw || next_is_dot)
            && let Some(ident) = token_ident_name(raw_sql, tok)
            && ident.eq_ignore_ascii_case(old_table)
        {
            edits.push((tok.start, tok.end));
        }
    }

    if edits.is_empty() {
        return Ok(None);
    }

    let formatted = format_sql_ident(new_table);
    let rewritten = apply_span_edits(raw_sql, edits, &formatted);
    match parse_statement(&rewritten)? {
        Statement::CreateView { .. } => Ok(Some(rewritten)),
        _ => Err(SchemaError::InvalidAlterTable(format!(
            "rewritten DDL is not a valid CREATE VIEW statement: {rewritten}"
        ))),
    }
}

/// Rewrites `old_col` -> `new_col` in a `CREATE VIEW ... AS <select>` body when `table_name`
/// is referenced by the view.
pub(crate) fn rewrite_rename_column_in_view_sql(
    raw_sql: &str,
    table_name: &str,
    old_col: &str,
    new_col: &str,
) -> Result<Option<String>, SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let Some(as_pos) = tokens
        .iter()
        .position(|t| matches!(t.kind, TokenKind::Keyword(Keyword::As)))
    else {
        return Ok(None);
    };

    let mut references_table = false;
    for idx in (as_pos + 1)..tokens.len() {
        let prev_is_table_kw = idx > as_pos + 1
            && matches!(
                tokens[idx - 1].kind,
                TokenKind::Keyword(Keyword::From | Keyword::Join)
            );
        if prev_is_table_kw
            && let Some(ident) = token_ident_name(raw_sql, &tokens[idx])
            && ident.eq_ignore_ascii_case(table_name)
        {
            references_table = true;
            break;
        }
    }
    if !references_table {
        return Ok(None);
    }

    let mut edits = Vec::new();
    for idx in (as_pos + 1)..tokens.len() {
        let tok = &tokens[idx];
        let prev_is_table_kw = idx > as_pos + 1
            && matches!(
                tokens[idx - 1].kind,
                TokenKind::Keyword(Keyword::From | Keyword::Join | Keyword::As)
            );
        let followed_by_lparen = tokens
            .get(idx + 1)
            .is_some_and(|next| matches!(next.kind, TokenKind::LParen));
        let followed_by_dot = tokens
            .get(idx + 1)
            .is_some_and(|next| matches!(next.kind, TokenKind::Dot));
        if prev_is_table_kw || followed_by_lparen || followed_by_dot {
            continue;
        }
        if let Some(ident) = token_ident_name(raw_sql, tok)
            && ident.eq_ignore_ascii_case(old_col)
        {
            edits.push((tok.start, tok.end));
        }
    }

    if edits.is_empty() {
        return Ok(None);
    }

    let formatted = format_sql_ident(new_col);
    let rewritten = apply_span_edits(raw_sql, edits, &formatted);
    match parse_statement(&rewritten)? {
        Statement::CreateView { .. } => Ok(Some(rewritten)),
        _ => Err(SchemaError::InvalidAlterTable(format!(
            "rewritten DDL is not a valid CREATE VIEW statement: {rewritten}"
        ))),
    }
}

/// Appends `, <raw_col_def>` before the closing `)` of `CREATE TABLE`, validating the rewritten
/// SQL by round-trip parsing before returning.
pub(crate) fn rewrite_add_column_sql(
    raw_sql: &str,
    raw_col_def: &str,
) -> Result<String, SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let lparen_idx = tokens
        .iter()
        .position(|t| matches!(t.kind, TokenKind::LParen))
        .ok_or_else(|| {
            SchemaError::InvalidAlterTable(format!(
                "missing column list in CREATE TABLE SQL: {raw_sql}"
            ))
        })?;
    let mut depth = 0_usize;
    let mut close_pos = None;
    let mut at_item_start = false;
    let mut last_top_comma_pos: Option<usize> = None;
    for tok in &tokens[lparen_idx..] {
        if depth == 1 && at_item_start {
            let is_tbl_constraint = matches!(
                &tok.kind,
                TokenKind::Keyword(
                    Keyword::Primary | Keyword::Unique | Keyword::Check | Keyword::Constraint
                )
            ) || matches!(
                &tok.kind,
                TokenKind::Identifier(s) if s.eq_ignore_ascii_case("FOREIGN")
            );
            if is_tbl_constraint && let Some(comma_pos) = last_top_comma_pos {
                close_pos = Some(comma_pos);
                break;
            }
            at_item_start = false;
        }
        match tok.kind {
            TokenKind::LParen => {
                depth += 1;
                if depth == 1 {
                    at_item_start = true;
                }
            }
            TokenKind::Comma if depth == 1 => {
                last_top_comma_pos = Some(tok.start);
                at_item_start = true;
            }
            TokenKind::RParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    close_pos = Some(tok.start);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(insert_pos) = close_pos else {
        return Err(SchemaError::InvalidAlterTable(format!(
            "unterminated CREATE TABLE SQL: {raw_sql}"
        )));
    };
    let mut rewritten = String::with_capacity(raw_sql.len() + raw_col_def.len() + 2);
    rewritten.push_str(&raw_sql[..insert_pos]);
    rewritten.push_str(", ");
    rewritten.push_str(raw_col_def.trim());
    rewritten.push_str(&raw_sql[insert_pos..]);
    validate_rewritten_table_ddl(&rewritten)?;
    Ok(rewritten)
}

/// Rewrites `old_col` -> `new_col` across column declarations and table-level
/// `PRIMARY KEY(...)` / `UNIQUE(...)` constraint lists inside `CREATE TABLE` DDL,
/// rejecting unsupported table-level constraint expressions and validating round-trip parsing.
#[allow(clippy::too_many_lines)]
pub(crate) fn rewrite_rename_column_in_table_sql(
    raw_sql: &str,
    old_col: &str,
    new_col: &str,
) -> Result<String, SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let lparen_idx = tokens
        .iter()
        .position(|t| matches!(t.kind, TokenKind::LParen))
        .ok_or_else(|| {
            SchemaError::InvalidAlterTable(format!(
                "missing column list in CREATE TABLE SQL: {raw_sql}"
            ))
        })?;

    let mut edits = Vec::new();
    let mut idx = lparen_idx + 1;
    let mut depth = 1_usize;
    let mut at_item_start = true;
    let mut in_table_constraint_list = false;
    let mut in_check_expr = false;

    while idx < tokens.len() && depth > 0 {
        let tok = &tokens[idx];
        match &tok.kind {
            TokenKind::LParen => {
                depth += 1;
                if in_table_constraint_list && depth == 2 {
                    at_item_start = true;
                }
                idx += 1;
                continue;
            }
            TokenKind::RParen => {
                depth -= 1;
                if depth == 1 {
                    in_table_constraint_list = false;
                    in_check_expr = false;
                    at_item_start = false;
                }
                idx += 1;
                continue;
            }
            TokenKind::Comma => {
                if depth == 1 || (in_table_constraint_list && depth == 2) {
                    at_item_start = true;
                }
                idx += 1;
                continue;
            }
            _ => {}
        }

        if depth >= 2 && in_check_expr {
            let followed_by_lparen = tokens
                .get(idx + 1)
                .is_some_and(|next| matches!(next.kind, TokenKind::LParen));
            if !followed_by_lparen
                && let Some(ident) = token_ident_name(raw_sql, tok)
                && ident.eq_ignore_ascii_case(old_col)
            {
                edits.push((tok.start, tok.end));
            }
            idx += 1;
            continue;
        }

        if depth == 1 && matches!(tok.kind, TokenKind::Keyword(Keyword::Check | Keyword::As)) {
            in_check_expr = true;
            at_item_start = false;
            idx += 1;
            continue;
        }

        if depth == 1 && at_item_start {
            at_item_start = false;
            match &tok.kind {
                TokenKind::Keyword(Keyword::Constraint) => {
                    at_item_start = true;
                    idx += 2;
                    continue;
                }
                TokenKind::Keyword(Keyword::Primary | Keyword::Unique) => {
                    in_table_constraint_list = true;
                    idx += 1;
                    continue;
                }
                TokenKind::Identifier(word) if word.eq_ignore_ascii_case("FOREIGN") => {
                    return Err(SchemaError::InvalidAlterTable(format!(
                        "ALTER TABLE RENAME COLUMN does not support table-level {word} constraints"
                    )));
                }
                _ => {
                    if let Some(ident) = token_ident_name(raw_sql, tok)
                        && ident.eq_ignore_ascii_case(old_col)
                    {
                        edits.push((tok.start, tok.end));
                    }
                }
            }
        } else if in_table_constraint_list && depth == 2 && at_item_start {
            at_item_start = false;
            if let Some(ident) = token_ident_name(raw_sql, tok)
                && ident.eq_ignore_ascii_case(old_col)
            {
                edits.push((tok.start, tok.end));
            }
        }

        idx += 1;
    }

    if edits.is_empty() {
        return Err(SchemaError::ColumnNotFound {
            table: String::new(),
            column: old_col.to_owned(),
        });
    }

    let formatted = format_sql_ident(new_col);
    let rewritten = apply_span_edits(raw_sql, edits, &formatted);
    validate_rewritten_table_ddl(&rewritten)?;
    Ok(rewritten)
}

/// Rewrites `old_col` -> `new_col` in a `CREATE [UNIQUE] INDEX` column list without touching
/// index name, `ON <table>` target, collations, or sort directions, validating round-trip parsing.
pub(crate) fn rewrite_rename_column_in_index_sql(
    raw_sql: &str,
    old_col: &str,
    new_col: &str,
) -> Result<(String, bool), SchemaError> {
    let tokens = tokenize(raw_sql)?;
    let on_pos = tokens
        .iter()
        .position(|t| matches!(t.kind, TokenKind::Keyword(Keyword::On)))
        .ok_or_else(|| {
            SchemaError::InvalidAlterTable(format!(
                "missing ON clause in CREATE INDEX SQL: {raw_sql}"
            ))
        })?;
    let lparen_idx = tokens[on_pos + 1..]
        .iter()
        .position(|t| matches!(t.kind, TokenKind::LParen))
        .map(|rel| on_pos + 1 + rel)
        .ok_or_else(|| {
            SchemaError::InvalidAlterTable(format!(
                "missing column list in CREATE INDEX SQL: {raw_sql}"
            ))
        })?;

    let mut edits = Vec::new();
    let mut depth = 1_usize;
    let mut close_idx = None;
    for (rel_idx, tok) in tokens[lparen_idx + 1..].iter().enumerate() {
        match &tok.kind {
            TokenKind::LParen => {
                depth += 1;
            }
            TokenKind::RParen => {
                depth -= 1;
                if depth == 0 {
                    close_idx = Some(lparen_idx + 1 + rel_idx);
                    break;
                }
            }
            TokenKind::Comma if depth == 1 => {}
            _ => {
                let abs_idx = lparen_idx + 1 + rel_idx;
                let followed_by_lparen = tokens
                    .get(abs_idx + 1)
                    .is_some_and(|next| matches!(next.kind, TokenKind::LParen));
                let followed_by_dot = tokens
                    .get(abs_idx + 1)
                    .is_some_and(|next| matches!(next.kind, TokenKind::Dot));
                let preceded_by_collate = abs_idx > 0
                    && matches!(
                        tokens[abs_idx - 1].kind,
                        TokenKind::Keyword(Keyword::Collate)
                    );
                if !followed_by_lparen
                    && !followed_by_dot
                    && !preceded_by_collate
                    && let Some(ident) = token_ident_name(raw_sql, tok)
                    && ident.eq_ignore_ascii_case(old_col)
                {
                    edits.push((tok.start, tok.end));
                }
            }
        }
    }

    if let Some(rparen_idx) = close_idx
        && tokens
            .get(rparen_idx + 1)
            .is_some_and(|t| matches!(t.kind, TokenKind::Keyword(Keyword::Where)))
    {
        for idx in (rparen_idx + 2)..tokens.len() {
            let tok = &tokens[idx];
            if matches!(tok.kind, TokenKind::Semicolon) {
                break;
            }
            let followed_by_lparen = tokens
                .get(idx + 1)
                .is_some_and(|next| matches!(next.kind, TokenKind::LParen));
            let followed_by_dot = tokens
                .get(idx + 1)
                .is_some_and(|next| matches!(next.kind, TokenKind::Dot));
            if !followed_by_lparen
                && !followed_by_dot
                && let Some(ident) = token_ident_name(raw_sql, tok)
                && ident.eq_ignore_ascii_case(old_col)
            {
                edits.push((tok.start, tok.end));
            }
        }
    }

    if edits.is_empty() {
        return Ok((raw_sql.to_owned(), false));
    }

    let formatted = format_sql_ident(new_col);
    let rewritten = apply_span_edits(raw_sql, edits, &formatted);
    validate_rewritten_index_ddl(&rewritten)?;
    Ok((rewritten, true))
}

fn validate_rewritten_table_ddl(sql: &str) -> Result<(), SchemaError> {
    match parse_statement(sql)? {
        Statement::CreateTable { .. } => Ok(()),
        _ => Err(SchemaError::InvalidAlterTable(format!(
            "rewritten DDL is not a valid CREATE TABLE statement: {sql}"
        ))),
    }
}

fn validate_rewritten_index_ddl(sql: &str) -> Result<(), SchemaError> {
    match parse_statement(sql)? {
        Statement::CreateIndex { .. } => Ok(()),
        _ => Err(SchemaError::InvalidAlterTable(format!(
            "rewritten DDL is not a valid CREATE INDEX statement: {sql}"
        ))),
    }
}

fn push_unique_autoindex(
    defs: &mut Vec<Vec<IndexColumnSchema>>,
    candidate: Vec<IndexColumnSchema>,
) {
    let exists = defs.iter().any(|existing| {
        existing.len() == candidate.len()
            && existing.iter().zip(&candidate).all(|(a, b)| {
                a.column_index == b.column_index && a.expr == b.expr && a.collation == b.collation
            })
    });
    if !exists {
        defs.push(candidate);
    }
}

/// Parses the 1-based trailing ordinal from `sqlite_autoindex_<tbl>_<i>`.
pub(crate) fn parse_autoindex_ordinal(name: &str) -> Option<usize> {
    let (_, suffix) = name.rsplit_once('_')?;
    let ord = suffix.parse::<usize>().ok()?;
    (ord >= 1).then_some(ord)
}
