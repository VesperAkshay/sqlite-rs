//! `VACUUM` database compaction and shadow-rebuild orchestration.

use sqlite_journal::MemoryJournalStore;
use sqlite_pager::{BtreeMutation, Pager};
use sqlite_storage::{MemoryPageStore, PageId, PageStore};
use sqlite_types::{BtreeError, Collation, IndexColumnSpec, Value, scan_index_btree};

use crate::execution::EngineError;
use crate::schema::{Catalog, TableSchema};
use crate::sql::{Keyword, Statement, Token, TokenKind, parse_statement, tokenize};
use crate::transaction::{TransactionManager, WriteTransaction};

struct PageBytes(sqlite_pager::Page);

impl AsRef<[u8]> for PageBytes {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

struct AutoIndexSchemaRow {
    name: String,
    table_name: String,
    root_page: PageId,
}

/// Validates schema argument, rebuilds a compacted in-memory shadow database preserving
/// all physical records, metadata, explicit indexes, `sqlite_autoindex_*` constraints, and
/// `sqlite_stat1`, and returns the compacted pages ready for journaled copy-back.
///
/// Returns `Ok(None)` when the target database is uninitialized (0 pages).
pub(crate) fn build_vacuum_shadow_pages<S: PageStore>(
    pager: &Pager<S>,
    target_catalog: &Catalog,
) -> Result<Option<Vec<Vec<u8>>>, EngineError> {
    let old_page_count = pager.page_count();
    if old_page_count == 0 {
        return Ok(None);
    }

    let target_page_one = pager
        .read_page_one_bytes()
        .map_err(crate::transaction::TransactionError::from)?;
    if target_page_one.len() < 100 {
        return Err(EngineError::Execution(
            "corrupt Page 1 database header before VACUUM".to_owned(),
        ));
    }

    let page_size = pager.page_size();
    let shadow_store = MemoryPageStore::new_empty(page_size)?;
    let shadow_journal = MemoryJournalStore::new();
    let mut shadow_tx = TransactionManager::open(shadow_store, shadow_journal, 128)?;
    let mut shadow_catalog = Catalog::default();

    let source_autoindexes = collect_source_autoindexes(pager)?;
    {
        let mut tx = shadow_tx.begin()?;
        rebuild_tables_and_rows(pager, target_catalog, &mut tx, &mut shadow_catalog)?;
        rebuild_explicit_indexes(target_catalog, &mut tx, &mut shadow_catalog)?;
        rebuild_autoindexes(
            pager,
            target_catalog,
            &source_autoindexes,
            &mut tx,
            &mut shadow_catalog,
        )?;
        tx.commit()?;
    }

    let mut compacted = shadow_tx.pager().store().to_bytes();
    let page_len = page_size.as_usize();
    if compacted.is_empty() || compacted.len() % page_len != 0 {
        return Err(EngineError::Execution(
            "compacted shadow database has invalid page alignment".to_owned(),
        ));
    }
    let new_page_count = u32::try_from(compacted.len() / page_len).map_err(|_| {
        EngineError::Execution("compacted database page count overflows u32".to_owned())
    })?;

    patch_compacted_page_one_header(
        &mut compacted[..100],
        &target_page_one[..100],
        new_page_count,
    );
    let compacted_pages = compacted
        .chunks_exact(page_len)
        .map(<[u8]>::to_vec)
        .collect();
    Ok(Some(compacted_pages))
}

fn patch_compacted_page_one_header(shadow_hdr: &mut [u8], target_hdr: &[u8], new_page_count: u32) {
    let old_change = u32::from_be_bytes([
        target_hdr[24],
        target_hdr[25],
        target_hdr[26],
        target_hdr[27],
    ]);
    let old_schema_cookie = u32::from_be_bytes([
        target_hdr[40],
        target_hdr[41],
        target_hdr[42],
        target_hdr[43],
    ]);
    let next_change = old_change.wrapping_add(1);
    let next_schema_cookie = old_schema_cookie.wrapping_add(1);

    // Preserve `[16..24]` format/page-size/reserve bytes and `[44..92]` DB metadata
    // (`schema_format`, `default_cache_size`, `text_encoding`, `user_version`, `application_id`),
    // then clear auto-vacuum fields `[52..56)` and `[64..68)` because the compacted shadow DB
    // contains no pointer-map pages.
    shadow_hdr[16..24].copy_from_slice(&target_hdr[16..24]);
    shadow_hdr[44..92].copy_from_slice(&target_hdr[44..92]);
    shadow_hdr[52..56].copy_from_slice(&0_u32.to_be_bytes());
    shadow_hdr[64..68].copy_from_slice(&0_u32.to_be_bytes());

    shadow_hdr[24..28].copy_from_slice(&next_change.to_be_bytes());
    shadow_hdr[28..32].copy_from_slice(&new_page_count.to_be_bytes());
    shadow_hdr[32..36].copy_from_slice(&0_u32.to_be_bytes());
    shadow_hdr[36..40].copy_from_slice(&0_u32.to_be_bytes());
    shadow_hdr[40..44].copy_from_slice(&next_schema_cookie.to_be_bytes());
    shadow_hdr[92..96].copy_from_slice(&next_change.to_be_bytes());
}

fn collect_source_autoindexes<S: PageStore>(
    pager: &Pager<S>,
) -> Result<Vec<AutoIndexSchemaRow>, EngineError> {
    let schema_cells = pager
        .read_table(PageId::new(1)?)
        .map_err(crate::transaction::TransactionError::from)?;
    let mut autos = Vec::new();
    for cell in schema_cells {
        let Some(Value::Text(obj_type)) = cell.values.first() else {
            continue;
        };
        if !obj_type.eq_ignore_ascii_case("index") {
            continue;
        }
        if !matches!(cell.values.get(4), Some(Value::Null)) {
            continue;
        }
        let Some(Value::Text(name)) = cell.values.get(1) else {
            continue;
        };
        let Some(Value::Text(table_name)) = cell.values.get(2) else {
            continue;
        };
        let Some(Value::Integer(raw_root)) = cell.values.get(3) else {
            continue;
        };
        let root_u32 = u32::try_from(*raw_root).map_err(|_| {
            EngineError::Execution(format!("invalid auto-index rootpage for '{name}'"))
        })?;
        let root_page = PageId::new(root_u32)?;
        autos.push(AutoIndexSchemaRow {
            name: name.clone(),
            table_name: table_name.clone(),
            root_page,
        });
    }
    Ok(autos)
}

fn rebuild_tables_and_rows<S: PageStore>(
    src_pager: &Pager<S>,
    target_catalog: &Catalog,
    tx: &mut WriteTransaction<'_, MemoryPageStore, MemoryJournalStore>,
    shadow_catalog: &mut Catalog,
) -> Result<(), EngineError> {
    for table in target_catalog.tables() {
        let Statement::CreateTable {
            name,
            columns,
            raw_sql,
        } = parse_statement(&table.raw_sql)?
        else {
            return Err(EngineError::Execution(format!(
                "invalid CREATE TABLE DDL for '{}'",
                table.name
            )));
        };

        let created_root = shadow_catalog
            .create_table_for_vacuum(tx, name, columns, raw_sql)?
            .root_page;

        let raw_cells = src_pager
            .read_table(table.root_page)
            .map_err(crate::transaction::TransactionError::from)?;
        if raw_cells.is_empty() {
            continue;
        }
        let mut ops = Vec::with_capacity(raw_cells.len());
        for cell in raw_cells {
            ops.push(BtreeMutation::TableInsert {
                root_page: created_root,
                rowid: cell.rowid,
                values: cell.values,
            });
        }
        tx.execute_mutations(&ops)?;
    }
    Ok(())
}

fn rebuild_explicit_indexes(
    target_catalog: &Catalog,
    tx: &mut WriteTransaction<'_, MemoryPageStore, MemoryJournalStore>,
    shadow_catalog: &mut Catalog,
) -> Result<(), EngineError> {
    for index in target_catalog.indexes() {
        let Statement::CreateIndex {
            name,
            table,
            unique,
            columns,
            raw_sql,
        } = parse_statement(&index.raw_sql)?
        else {
            return Err(EngineError::Execution(format!(
                "invalid CREATE INDEX DDL for '{}'",
                index.name
            )));
        };
        shadow_catalog.create_index(tx, name, &table, unique, columns, raw_sql)?;
    }
    Ok(())
}

fn rebuild_autoindexes<S: PageStore>(
    src_pager: &Pager<S>,
    target_catalog: &Catalog,
    autoindexes: &[AutoIndexSchemaRow],
    tx: &mut WriteTransaction<'_, MemoryPageStore, MemoryJournalStore>,
    shadow_catalog: &mut Catalog,
) -> Result<(), EngineError> {
    for auto in autoindexes {
        let table = target_catalog.get_table(&auto.table_name).ok_or_else(|| {
            EngineError::Execution(format!(
                "auto-index '{}' references missing table '{}'",
                auto.name, auto.table_name
            ))
        })?;
        let derived_specs = derive_table_autoindex_specs(table)?;
        let ordinal = parse_autoindex_ordinal(&auto.name).ok_or_else(|| {
            EngineError::Execution(format!(
                "cannot derive auto-index ordinal for '{}'",
                auto.name
            ))
        })?;
        let specs = derived_specs.get(ordinal - 1).cloned().ok_or_else(|| {
            EngineError::Execution(format!(
                "cannot derive key specification for auto-index '{}' on table '{}'",
                auto.name, table.name
            ))
        })?;

        let usable_size = src_pager.usable_size();
        let entries = scan_index_btree(auto.root_page.get(), usable_size, |pg| {
            let page_id = PageId::new(pg).map_err(|_| BtreeError::InvalidPageReference(pg))?;
            src_pager
                .acquire(page_id)
                .map(PageBytes)
                .map_err(|_| BtreeError::InvalidPageReference(pg))
        })
        .map_err(|err| {
            EngineError::Execution(format!("failed to scan auto-index '{}': {err}", auto.name))
        })?;

        for entry in &entries {
            if entry.len() != specs.len() + 1 || !matches!(entry.last(), Some(Value::Integer(_))) {
                return Err(EngineError::Execution(format!(
                    "auto-index '{}' entry width does not match derived key specification",
                    auto.name
                )));
            }
        }

        shadow_catalog.create_autoindex_for_vacuum(
            tx,
            auto.name.clone(),
            auto.table_name.clone(),
            &specs,
            entries,
        )?;
    }
    Ok(())
}

fn parse_autoindex_ordinal(name: &str) -> Option<usize> {
    let suffix = name.rsplit('_').next()?;
    let n = suffix.parse::<usize>().ok()?;
    (n >= 1).then_some(n)
}

fn derive_table_autoindex_specs(
    table: &TableSchema,
) -> Result<Vec<Vec<IndexColumnSpec>>, EngineError> {
    let tokens = tokenize(&table.raw_sql)?;
    let (body_start, body_end) = find_create_table_body(&tokens, &table.name)?;
    let items = split_top_level_comma_items(&tokens[body_start..body_end]);

    let mut col_collations = vec![Collation::Binary; table.columns.len()];
    let mut specs_list: Vec<Vec<IndexColumnSpec>> = Vec::new();
    let mut deferred_table_constraints: Vec<&[Token]> = Vec::new();

    for item in items {
        let trimmed = strip_constraint_name(item);
        if is_table_constraint_start(trimmed) {
            deferred_table_constraints.push(trimmed);
            continue;
        }
        parse_column_autoindex_constraints(trimmed, table, &mut col_collations, &mut specs_list)?;
    }

    for constraint in deferred_table_constraints {
        parse_table_autoindex_constraint(constraint, table, &col_collations, &mut specs_list)?;
    }

    Ok(specs_list)
}

fn find_create_table_body(
    tokens: &[Token],
    table_name: &str,
) -> Result<(usize, usize), EngineError> {
    let open_idx = tokens
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(|| {
            EngineError::Execution(format!("malformed CREATE TABLE DDL for '{table_name}'"))
        })?;
    let mut depth = 0_usize;
    for (idx, tok) in tokens.iter().enumerate().skip(open_idx) {
        match tok.kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Ok((open_idx + 1, idx));
                }
            }
            _ => {}
        }
    }
    Err(EngineError::Execution(format!(
        "unterminated CREATE TABLE DDL for '{table_name}'"
    )))
}

fn split_top_level_comma_items(tokens: &[Token]) -> Vec<&[Token]> {
    let mut out = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0_usize;
    for (i, tok) in tokens.iter().enumerate() {
        match tok.kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => depth = depth.saturating_sub(1),
            TokenKind::Comma if depth == 0 => {
                out.push(&tokens[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < tokens.len() {
        out.push(&tokens[start..]);
    }
    out
}

fn strip_constraint_name(tokens: &[Token]) -> &[Token] {
    if matches!(
        tokens.first().map(|t| &t.kind),
        Some(TokenKind::Identifier(s)) if s.eq_ignore_ascii_case("CONSTRAINT")
    ) {
        return tokens.get(2..).unwrap_or(&[]);
    }
    tokens
}

fn is_table_constraint_start(tokens: &[Token]) -> bool {
    match tokens.first().map(|t| &t.kind) {
        Some(TokenKind::Keyword(Keyword::Primary | Keyword::Unique)) => true,
        Some(TokenKind::Identifier(s))
            if s.eq_ignore_ascii_case("CHECK") || s.eq_ignore_ascii_case("FOREIGN") =>
        {
            true
        }
        _ => false,
    }
}

fn parse_column_autoindex_constraints(
    tokens: &[Token],
    table: &TableSchema,
    col_collations: &mut [Collation],
    out: &mut Vec<Vec<IndexColumnSpec>>,
) -> Result<(), EngineError> {
    let Some(col_name) = token_ident(tokens.first()) else {
        return Err(EngineError::Execution(format!(
            "cannot derive column name in '{}' for auto-index VACUUM",
            table.name
        )));
    };
    let col_idx = table.column_index(&col_name).ok_or_else(|| {
        EngineError::Execution(format!(
            "unknown column '{col_name}' in '{}' DDL",
            table.name
        ))
    })?;
    let mut pk_desc: Option<bool> = None;
    let mut has_unique = false;
    let mut depth = 0_usize;
    let mut i = 1_usize;

    while i < tokens.len() {
        match &tokens[i].kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => depth = depth.saturating_sub(1),
            TokenKind::Keyword(Keyword::Collate) if depth == 0 => {
                let collation_ident = token_ident(tokens.get(i + 1)).ok_or_else(|| {
                    EngineError::Execution("expected collation name after COLLATE".to_owned())
                })?;
                col_collations[col_idx] = parse_collation_name(&collation_ident)?;
                i += 2;
                continue;
            }
            TokenKind::Keyword(Keyword::Primary) if depth == 0 => {
                if matches!(
                    tokens.get(i + 1).map(|t| &t.kind),
                    Some(TokenKind::Keyword(Keyword::Key))
                ) {
                    let desc = matches!(
                        tokens.get(i + 2).map(|t| &t.kind),
                        Some(TokenKind::Keyword(Keyword::Desc))
                    );
                    pk_desc = Some(desc);
                }
            }
            TokenKind::Keyword(Keyword::Unique) if depth == 0 => {
                has_unique = true;
            }
            _ => {}
        }
        i += 1;
    }

    if let Some(descending) = pk_desc
        && !table.columns[col_idx].is_rowid_alias
    {
        out.push(vec![IndexColumnSpec {
            collation: col_collations[col_idx],
            descending,
        }]);
    }
    if has_unique {
        out.push(vec![IndexColumnSpec {
            collation: col_collations[col_idx],
            descending: false,
        }]);
    }
    Ok(())
}

fn parse_table_autoindex_constraint(
    tokens: &[Token],
    table: &TableSchema,
    col_collations: &[Collation],
    out: &mut Vec<Vec<IndexColumnSpec>>,
) -> Result<(), EngineError> {
    let (is_pk, paren_start) = match tokens.first().map(|t| &t.kind) {
        Some(TokenKind::Keyword(Keyword::Primary))
            if matches!(
                tokens.get(1).map(|t| &t.kind),
                Some(TokenKind::Keyword(Keyword::Key))
            ) =>
        {
            (true, 2_usize)
        }
        Some(TokenKind::Keyword(Keyword::Unique)) => (false, 1_usize),
        _ => return Ok(()),
    };
    if tokens.get(paren_start).map(|t| &t.kind) != Some(&TokenKind::LParen) {
        return Err(EngineError::Execution(format!(
            "unsupported constraint syntax in '{}'",
            table.name
        )));
    }
    let inner_end = tokens
        .iter()
        .rposition(|t| t.kind == TokenKind::RParen)
        .ok_or_else(|| {
            EngineError::Execution(format!("unclosed constraint list in '{}'", table.name))
        })?;
    let col_items = split_top_level_comma_items(&tokens[paren_start + 1..inner_end]);
    let is_single_col = col_items.len() == 1;
    let mut specs = Vec::with_capacity(col_items.len());
    let mut single_col_idx: Option<usize> = None;

    for col_item in col_items {
        let Some(name) = token_ident(col_item.first()) else {
            return Err(EngineError::Execution(format!(
                "unsupported expression inside key constraint on '{}'",
                table.name
            )));
        };
        let col_idx = table.column_index(&name).ok_or_else(|| {
            EngineError::Execution(format!(
                "constraint column '{name}' missing on '{}'",
                table.name
            ))
        })?;
        single_col_idx = is_single_col.then_some(col_idx);
        let mut collation = col_collations[col_idx];
        let mut descending = false;
        let mut pos = 1_usize;
        while pos < col_item.len() {
            match &col_item[pos].kind {
                TokenKind::Keyword(Keyword::Collate) => {
                    let coll_name = token_ident(col_item.get(pos + 1)).ok_or_else(|| {
                        EngineError::Execution("expected collation name".to_owned())
                    })?;
                    collation = parse_collation_name(&coll_name)?;
                    pos += 2;
                }
                TokenKind::Keyword(Keyword::Asc) => {
                    descending = false;
                    pos += 1;
                }
                TokenKind::Keyword(Keyword::Desc) => {
                    descending = true;
                    pos += 1;
                }
                _ => {
                    return Err(EngineError::Execution(format!(
                        "unsupported token in key constraint on '{}'",
                        table.name
                    )));
                }
            }
        }
        specs.push(IndexColumnSpec {
            collation,
            descending,
        });
    }

    if is_pk
        && let Some(idx) = single_col_idx
        && table.columns[idx].is_rowid_alias
    {
        return Ok(());
    }
    out.push(specs);
    Ok(())
}

fn parse_collation_name(name: &str) -> Result<Collation, EngineError> {
    if name.eq_ignore_ascii_case("BINARY") {
        Ok(Collation::Binary)
    } else if name.eq_ignore_ascii_case("NOCASE") {
        Ok(Collation::NoCase)
    } else if name.eq_ignore_ascii_case("RTRIM") {
        Ok(Collation::Rtrim)
    } else {
        Err(EngineError::Execution(format!(
            "unsupported collation sequence '{name}' in auto-index VACUUM"
        )))
    }
}

fn token_ident(tok: Option<&Token>) -> Option<String> {
    match tok?.kind {
        TokenKind::Identifier(ref s) => Some(s.clone()),
        TokenKind::Keyword(kw) if kw.is_non_reserved_ident() => {
            Some(format!("{kw:?}").to_ascii_lowercase())
        }
        _ => None,
    }
}
