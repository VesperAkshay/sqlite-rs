//! Example demonstrating reading and verifying an actual SQLite database file.

use sqlite_types::{
    BtreePageType, Value, decode_btree_page, decode_database_header, read_table_leaf_page,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/record-oracle.db"
    );

    let database = std::fs::read(path)?;

    // Decode the actual SQLite database header.
    let header = decode_database_header(&database)?;

    println!("Database header:");
    println!("  Page size: {}", header.page_size);
    println!("  Page count: {}", header.page_count);
    println!("  File size: {} bytes", database.len());

    // Extract page 2.
    let page_size = usize::try_from(header.page_size)?;
    let page_start = page_size;
    let page_end = page_start + page_size;
    let page = database
        .get(page_start..page_end)
        .ok_or("Root page is missing")?;

    // Decode the actual B-tree page header.
    let btree = decode_btree_page(page, 2)?;

    assert_eq!(btree.page_type, BtreePageType::LeafTable);

    println!("\nRoot page:");
    println!("  Type: {:?}", btree.page_type);
    println!("  Cells: {}", btree.cell_count);
    println!("  Cell pointers: {:?}", btree.cell_pointers);

    // Decode all table-leaf cells.
    let cells = read_table_leaf_page(&database, 2)?;

    println!("\nDecoded rows:");

    for cell in &cells {
        println!("  Rowid: {}", cell.rowid);

        for (index, value) in cell.values.iter().enumerate() {
            println!("    Column {}: {:?}", index + 1, value);
        }
    }

    // Verify the reference record.
    assert_eq!(cells.len(), 1);
    assert_eq!(cells[0].rowid, 1);

    assert_eq!(
        cells[0].values,
        vec![
            Value::Null,
            Value::Integer(0),
            Value::Integer(1),
            Value::Real(1.5),
            Value::Text("SQLite".to_owned()),
        ]
    );

    println!("\nSUCCESS: SQLite reference database decoded correctly.");

    Ok(())
}
