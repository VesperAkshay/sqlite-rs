use super::*;
use sqlite_storage::{DatabaseFile, MemoryPageStore};
use sqlite_types::{Value, read_table as direct_read_table};

fn oracle_path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}

#[test]
fn rejects_zero_cache_capacity() {
    let store = DatabaseFile::open(oracle_path("record-oracle.db")).unwrap();
    assert!(matches!(
        Pager::open(store, 0),
        Err(PagerError::InvalidCacheCapacity)
    ));
}

#[test]
fn tracks_hits_misses_pins_and_lru_evictions() {
    let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
    let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
    let pager = Pager::open(store, 2).unwrap();

    let p1_id = PageId::new(1).unwrap();
    let p2_id = PageId::new(2).unwrap();
    let p3_id = PageId::new(3).unwrap();

    // Misses: load page 1 and page 2, pin both.
    let p1 = pager.acquire(p1_id).unwrap();
    let p2 = pager.acquire(p2_id).unwrap();
    assert_eq!(pager.pin_count(p1_id), 1);
    assert_eq!(pager.pin_count(p2_id), 1);
    assert_eq!(pager.stats().pinned_pages, 2);

    // Cache full and all frames pinned -> acquiring page 3 fails.
    assert!(matches!(
        pager.acquire(p3_id),
        Err(PagerError::NoEvictableFrame)
    ));

    // Release page 2, touch page 1 again (cache hit), then release page 1.
    // Page 2 is now LRU; acquiring page 3 must evict page 2.
    pager.release(p2);
    assert_eq!(pager.pin_count(p2_id), 0);

    let p1_again = pager.acquire(p1_id).unwrap();
    assert_eq!(pager.pin_count(p1_id), 2);
    pager.release(p1);
    pager.release(p1_again);
    assert_eq!(pager.pin_count(p1_id), 0);

    let p3 = pager.acquire(p3_id).unwrap();
    assert_eq!(p3.page_id(), p3_id);
    pager.release(p3);

    let stats = pager.stats();
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 3);
    assert_eq!(stats.evictions, 1);
    assert_eq!(stats.cached_pages, 2);
    assert_eq!(stats.pinned_pages, 0);
}

#[test]
fn reads_all_three_sqlite_oracle_databases_through_bounded_pager() {
    let root_page = PageId::new(2).unwrap();

    // 1. Single-leaf oracle (even with capacity = 1)
    let record_path = oracle_path("record-oracle.db");
    let record_pager = Pager::open(DatabaseFile::open(&record_path).unwrap(), 1).unwrap();
    let record_rows = record_pager.read_table(root_page).unwrap();
    assert_eq!(record_rows.len(), 1);
    assert_eq!(record_rows[0].rowid, 1);
    assert_eq!(
        record_rows[0].values,
        vec![
            Value::Null,
            Value::Integer(0),
            Value::Integer(1),
            Value::Real(1.5),
            Value::Text("SQLite".to_owned()),
        ]
    );
    assert_eq!(record_pager.stats().pinned_pages, 0);

    // 2. Multi-page oracle with tight capacity = 2 (forces evictions across 7 visited pages)
    let multi_path = oracle_path("multi-page-oracle.db");
    let multi_bytes = std::fs::read(&multi_path).unwrap();
    let multi_expected = direct_read_table(&multi_bytes, 2).unwrap();
    let multi_pager = Pager::open(DatabaseFile::open(&multi_path).unwrap(), 2).unwrap();
    let multi_rows = multi_pager.read_table(root_page).unwrap();
    assert_eq!(multi_rows, multi_expected);
    assert_eq!(multi_pager.stats().pinned_pages, 0);
    assert!(multi_pager.stats().evictions > 0);

    // 3. Overflow oracle with capacity = 16, then verify second scan hits cache completely.
    let overflow_path = oracle_path("overflow-oracle.db");
    let overflow_bytes = std::fs::read(&overflow_path).unwrap();
    let overflow_expected = direct_read_table(&overflow_bytes, 2).unwrap();
    let overflow_pager = Pager::open(DatabaseFile::open(&overflow_path).unwrap(), 16).unwrap();

    let first_scan = overflow_pager.read_table(root_page).unwrap();
    assert_eq!(first_scan, overflow_expected);
    let stats_after_first = overflow_pager.stats();
    assert_eq!(stats_after_first.pinned_pages, 0);

    let second_scan = overflow_pager.read_table(root_page).unwrap();
    assert_eq!(second_scan, overflow_expected);
    let stats_after_second = overflow_pager.stats();
    assert_eq!(stats_after_second.misses, stats_after_first.misses);
    assert!(stats_after_second.hits > stats_after_first.hits);
    assert_eq!(stats_after_second.pinned_pages, 0);
}

#[test]
fn raii_early_return_and_nested_scopes_release_pins() {
    fn inspect_with_early_return(pager: &Pager<MemoryPageStore>, id: PageId) -> Result<u8, ()> {
        let page = pager.acquire(id).map_err(|_| ())?;
        if page[0] == 0x53 {
            return Err(());
        }
        Ok(page[0])
    }

    let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
    let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
    let pager = Pager::open(store, 2).unwrap();
    let p1_id = PageId::new(1).unwrap();
    let p2_id = PageId::new(2).unwrap();

    assert!(inspect_with_early_return(&pager, p1_id).is_err());
    assert_eq!(pager.pin_count(p1_id), 0);

    {
        let outer = pager.acquire(p2_id).unwrap();
        assert_eq!(pager.pin_count(p2_id), 1);
        {
            let inner = pager.acquire(p2_id).unwrap();
            assert_eq!(pager.pin_count(p2_id), 2);
            assert_eq!(outer.as_slice(), inner.as_slice());
        }
        assert_eq!(pager.pin_count(p2_id), 1);
    }

    assert_eq!(pager.pin_count(p2_id), 0);
    assert_eq!(pager.stats().pinned_pages, 0);
}

#[test]
fn capacity_one_stress_test_repeated_acquire_and_drop() {
    let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
    let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
    let pager = Pager::open(store, 1).unwrap();

    for step in 0_u32..40 {
        let page_num = (step % 8) + 1;
        let id = PageId::new(page_num).unwrap();
        let page = pager.acquire(id).unwrap();
        assert_eq!(page.len(), 512);
        assert_eq!(pager.pin_count(id), 1);

        let other = PageId::new(((step + 1) % 8) + 1).unwrap();
        assert!(matches!(
            pager.acquire(other),
            Err(PagerError::NoEvictableFrame)
        ));
    }

    let stats = pager.stats();
    assert_eq!(stats.cached_pages, 1);
    assert_eq!(stats.pinned_pages, 0);
    assert_eq!(stats.misses, 40);
    assert_eq!(stats.evictions, 39);
}

#[test]
fn failed_storage_read_does_not_corrupt_cache_or_stats() {
    struct FailingStore {
        header: DatabaseHeader,
        page_size: PageSize,
    }

    impl PageStore for FailingStore {
        fn header(&self) -> &DatabaseHeader {
            &self.header
        }

        fn page_size(&self) -> PageSize {
            self.page_size
        }

        fn usable_size(&self) -> usize {
            512
        }

        fn read_page(
            &self,
            _page_id: PageId,
            _buf: &mut [u8],
        ) -> Result<(), sqlite_storage::StorageError> {
            Err(sqlite_storage::StorageError::Io(std::io::Error::other(
                "simulated disk read error",
            )))
        }
    }

    let store = FailingStore {
        header: DatabaseHeader {
            page_size: 512,
            page_count: 2,
            write_version: 1,
            read_version: 1,
            largest_root_btree_page: 0,
            incremental_vacuum: 0,
        },
        page_size: PageSize::new(512).unwrap(),
    };
    let pager = Pager::open(store, 2).unwrap();
    let p1 = PageId::new(1).unwrap();

    assert!(matches!(pager.acquire(p1), Err(PagerError::Storage(_))));
    let stats = pager.stats();
    assert_eq!(stats.hits, 0);
    assert_eq!(stats.misses, 0);
    assert_eq!(stats.evictions, 0);
    assert_eq!(stats.cached_pages, 0);
    assert_eq!(stats.pinned_pages, 0);
}

#[test]
fn dirty_pages_are_not_evicted_until_flushed() {
    let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
    let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
    let mut pager = Pager::open(store, 1).unwrap();

    let p2 = PageId::new(2).unwrap();
    let p3 = PageId::new(3).unwrap();

    {
        let mut mutable_frame = pager.acquire_mut(p2).unwrap();
        mutable_frame[500] ^= 0x01;
        // Dropping PageMut commits & marks page 2 dirty.
    }

    assert_eq!(pager.dirty_pages(), vec![p2]);
    assert_eq!(pager.stats().dirty_pages, 1);

    // Capacity is 1 and page 2 is dirty -> cannot evict to load page 3.
    assert!(matches!(
        pager.acquire(p3),
        Err(PagerError::NoEvictableFrame)
    ));

    assert_eq!(pager.flush().unwrap(), 1);
    assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
    assert_eq!(pager.stats().dirty_pages, 0);

    // Now page 2 is clean and unpinned, so page 3 can evict it.
    let clean_frame = pager.acquire(p3).unwrap();
    assert_eq!(clean_frame.page_id(), p3);
}

#[test]
fn inserts_rows_into_copied_record_oracle_file_and_reopens() {
    let temp_path = std::env::temp_dir().join("sqlite_rs_pager_mutation_test.db");
    std::fs::copy(oracle_path("record-oracle.db"), &temp_path).unwrap();

    let root_page = PageId::new(2).unwrap();

    {
        let store = DatabaseFile::open_read_write(&temp_path).unwrap();
        let mut pager = Pager::open(store, 4).unwrap();

        // Insert out-of-order rowids into the existing table-leaf page.
        pager
            .insert_table_leaf_row(
                root_page,
                5,
                &[
                    Value::Null,
                    Value::Integer(50),
                    Value::Integer(51),
                    Value::Real(5.5),
                    Value::Text("five".to_owned()),
                ],
            )
            .unwrap();

        pager
            .insert_table_leaf_row(
                root_page,
                2,
                &[
                    Value::Null,
                    Value::Integer(20),
                    Value::Integer(21),
                    Value::Real(2.5),
                    Value::Text("two".to_owned()),
                ],
            )
            .unwrap();

        // Duplicate rowid fails atomically without breaking prior dirty state.
        assert!(matches!(
            pager.insert_table_leaf_row(root_page, 1, &[Value::Null]),
            Err(PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(
                1
            )))
        ));

        assert_eq!(pager.dirty_pages(), vec![root_page]);
        assert_eq!(pager.flush().unwrap(), 1);
        assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
    }

    // Reopen with a fresh DatabaseFile and Pager to confirm persistence.
    let reopened_store = DatabaseFile::open(&temp_path).unwrap();
    let reopened_pager = Pager::open(reopened_store, 2).unwrap();
    let rows = reopened_pager.read_table(root_page).unwrap();
    drop(reopened_pager);
    let _ = std::fs::remove_file(&temp_path);

    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].rowid, 1);
    assert_eq!(rows[1].rowid, 2);
    assert_eq!(rows[2].rowid, 5);
    assert_eq!(rows[1].values[4], Value::Text("two".to_owned()));
    assert_eq!(rows[2].values[4], Value::Text("five".to_owned()));
}

#[test]
fn flush_retains_dirty_state_when_write_or_sync_fails() {
    struct FaultyWritableStore {
        inner: MemoryPageStore,
        fail_write_on_call: Option<usize>,
        write_calls: usize,
        fail_sync: bool,
    }

    impl PageStore for FaultyWritableStore {
        fn header(&self) -> &DatabaseHeader {
            self.inner.header()
        }
        fn page_size(&self) -> PageSize {
            self.inner.page_size()
        }
        fn usable_size(&self) -> usize {
            self.inner.usable_size()
        }
        fn read_page(
            &self,
            page_id: PageId,
            buf: &mut [u8],
        ) -> Result<(), sqlite_storage::StorageError> {
            self.inner.read_page(page_id, buf)
        }
    }

    impl WritablePageStore for FaultyWritableStore {
        fn is_writable(&self) -> bool {
            true
        }
        fn write_page(
            &mut self,
            page_id: PageId,
            data: &[u8],
        ) -> Result<(), sqlite_storage::StorageError> {
            self.write_calls += 1;
            if self.fail_write_on_call == Some(self.write_calls) {
                return Err(sqlite_storage::StorageError::Io(std::io::Error::other(
                    "injected write failure",
                )));
            }
            self.inner.write_page(page_id, data)
        }
        fn allocate_pages(
            &mut self,
            count: u32,
        ) -> Result<Vec<PageId>, sqlite_storage::StorageError> {
            self.inner.allocate_pages(count)
        }
        fn truncate_pages(
            &mut self,
            page_count: u32,
            restored_page_one: Option<&[u8]>,
        ) -> Result<(), sqlite_storage::StorageError> {
            self.inner.truncate_pages(page_count, restored_page_one)
        }
        fn sync(&mut self) -> Result<(), sqlite_storage::StorageError> {
            if self.fail_sync {
                return Err(sqlite_storage::StorageError::Io(std::io::Error::other(
                    "injected sync failure",
                )));
            }
            self.inner.sync()
        }
    }

    let db_bytes = std::fs::read(oracle_path("multi-page-oracle.db")).unwrap();
    let store = FaultyWritableStore {
        inner: MemoryPageStore::from_bytes(db_bytes).unwrap(),
        fail_write_on_call: Some(2),
        write_calls: 0,
        fail_sync: true,
    };
    let mut pager = Pager::open(store, 4).unwrap();
    let p2 = PageId::new(2).unwrap();
    let p3 = PageId::new(3).unwrap();

    {
        let mut m2 = pager.acquire_mut(p2).unwrap();
        m2[500] ^= 0x01;
    }
    {
        let mut m3 = pager.acquire_mut(p3).unwrap();
        m3[500] ^= 0x01;
    }

    // Write fails on 2nd dirty page -> both pages remain dirty.
    assert!(matches!(pager.flush(), Err(PagerError::Storage(_))));
    assert_eq!(pager.dirty_pages(), vec![p2, p3]);
    assert_eq!(pager.stats().dirty_pages, 2);

    // Allow writes to succeed, but fail sync() -> dirty flags must remain!
    pager.store.fail_write_on_call = None;
    assert!(matches!(pager.flush(), Err(PagerError::Storage(_))));
    assert_eq!(pager.dirty_pages(), vec![p2, p3]);
    assert_eq!(pager.stats().dirty_pages, 2);

    // Now allow sync() to succeed -> dirty flags clear.
    pager.store.fail_sync = false;
    assert_eq!(pager.flush().unwrap(), 2);
    assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
}

#[test]
fn concurrent_guard_exclusion_and_discard_atomicity() {
    let db_bytes = std::fs::read(oracle_path("record-oracle.db")).unwrap();
    let store = MemoryPageStore::from_bytes(db_bytes).unwrap();
    let mut pager = Pager::open(store, 4).unwrap();
    let p2 = PageId::new(2).unwrap();

    let read_guard = pager.acquire(p2).unwrap();
    assert!(matches!(
        pager.acquire_mut(p2),
        Err(PagerError::PageBusy(_))
    ));
    pager.release(read_guard);

    let mut write_guard = pager.acquire_mut(p2).unwrap();
    let original = write_guard.as_slice().to_vec();
    write_guard[10] ^= 0xFF;

    assert!(matches!(pager.acquire(p2), Err(PagerError::PageBusy(_))));
    assert!(matches!(
        pager.acquire_mut(p2),
        Err(PagerError::PageBusy(_))
    ));

    pager.discard(write_guard);
    assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());

    let after_discard = pager.acquire(p2).unwrap();
    assert_eq!(after_discard.as_slice(), original.as_slice());
}

#[test]
fn splits_leaf_grows_root_writes_overflow_and_reopens() {
    let temp_path = std::env::temp_dir().join("sqlite_rs_split_and_overflow_test.db");
    std::fs::copy(oracle_path("record-oracle.db"), &temp_path).unwrap();
    let root_page = PageId::new(2).unwrap();

    let overflow_text = "overflow-segment-".repeat(60);

    {
        let store = DatabaseFile::open_read_write(&temp_path).unwrap();
        let mut pager = Pager::open(store, 32).unwrap();

        // Insert 30 rows to force root leaf split and subsequent leaf splits.
        for idx in 2_i64..=31 {
            let rowid = idx * 10;
            pager
                .insert_table_row(
                    root_page,
                    rowid,
                    &[
                        Value::Null,
                        Value::Integer(rowid),
                        Value::Integer(rowid + 1),
                        Value::Real(1.5),
                        Value::Text(format!("row-{rowid:03}-{}", "z".repeat(20))),
                    ],
                )
                .unwrap();
        }

        // Insert an overflow-spanning row.
        pager
            .insert_table_row(
                root_page,
                999,
                &[
                    Value::Null,
                    Value::Integer(999),
                    Value::Integer(1000),
                    Value::Real(2.5),
                    Value::Text(overflow_text.clone()),
                ],
            )
            .unwrap();

        // Duplicate rowid must fail atomically without increasing page_count.
        let pages_before = pager.page_count();
        assert!(matches!(
            pager.insert_table_row(root_page, 1, &[Value::Null]),
            Err(PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(
                1
            )))
        ));
        assert_eq!(pager.page_count(), pages_before);

        assert!(pager.flush().unwrap() > 1);
        assert!(pager.page_count() > 4);
    }

    // Reopen and verify all 32 rows (1 original + 30 normal + 1 overflow).
    let reopened_store = DatabaseFile::open(&temp_path).unwrap();
    let reopened_pager = Pager::open(reopened_store, 4).unwrap();
    let rows = reopened_pager.read_table(root_page).unwrap();
    drop(reopened_pager);
    let _ = std::fs::remove_file(&temp_path);

    assert_eq!(rows.len(), 32);
    assert_eq!(rows[0].rowid, 1);
    assert_eq!(rows[31].rowid, 999);
    assert_eq!(rows[31].values[4], Value::Text(overflow_text));
    for pair in rows.windows(2) {
        assert!(pair[0].rowid < pair[1].rowid);
    }
}

#[test]
fn execute_mutations_rolls_back_all_pages_and_allocations_on_mid_batch_error() {
    let temp_path = std::env::temp_dir().join(format!(
        "sqlite_rs_m2_1_batch_undo_{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&temp_path);
    std::fs::copy(oracle_path("record-oracle.db"), &temp_path).unwrap();

    let root_page = PageId::new(2).unwrap();
    let store = DatabaseFile::open_read_write(&temp_path).unwrap();
    let mut pager = Pager::open(store, 32).unwrap();

    let baseline_rows = pager.read_table(root_page).unwrap();
    let baseline_pages = pager.page_count();
    let overflow_payload = "overflow-undo-".repeat(120);

    // Failing 2-op batch on clean frames must undo modified root and newly allocated overflow pages.
    let err = pager
        .execute_mutations(&[
            BtreeMutation::TableInsert {
                root_page,
                rowid: 500,
                values: vec![
                    Value::Null,
                    Value::Integer(500),
                    Value::Integer(501),
                    Value::Real(1.25),
                    Value::Text(overflow_payload.clone()),
                ],
            },
            BtreeMutation::TableInsert {
                root_page,
                rowid: 1,
                values: vec![Value::Null],
            },
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(1))
    ));
    assert_eq!(pager.page_count(), baseline_pages);
    assert_eq!(pager.read_table(root_page).unwrap(), baseline_rows);

    // Now dirty a page via a valid mutation, then run a failing 2-op batch.
    // Undo must revert only the failed batch while preserving row 400 (`was_dirty == true`).
    pager
        .insert_table_row(
            root_page,
            400,
            &[
                Value::Null,
                Value::Integer(400),
                Value::Integer(401),
                Value::Real(2.5),
                Value::Text("kept-in-tx".to_owned()),
            ],
        )
        .unwrap();
    let mid_rows = pager.read_table(root_page).unwrap();
    let mid_pages = pager.page_count();

    let err2 = pager
        .execute_mutations(&[
            BtreeMutation::TableInsert {
                root_page,
                rowid: 600,
                values: vec![
                    Value::Null,
                    Value::Integer(600),
                    Value::Integer(601),
                    Value::Real(3.75),
                    Value::Text(overflow_payload),
                ],
            },
            BtreeMutation::TableInsert {
                root_page,
                rowid: 400,
                values: vec![Value::Null],
            },
        ])
        .unwrap_err();
    assert!(matches!(
        err2,
        PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(400))
    ));
    assert_eq!(pager.page_count(), mid_pages);
    assert_eq!(pager.read_table(root_page).unwrap(), mid_rows);

    drop(pager);
    let _ = std::fs::remove_file(&temp_path);
}

fn init_empty_4k_btree_db(leaf_type_p2: u8, leaf_type_p3: u8) -> Vec<u8> {
    let mut bytes = vec![0_u8; 4096 * 3];
    // Valid SQLite3 header on page 1 (with 100-byte header + empty table leaf).
    bytes[..16].copy_from_slice(b"SQLite format 3\0");
    bytes[16..18].copy_from_slice(&4096_u16.to_be_bytes());
    bytes[18] = 1;
    bytes[19] = 1;
    bytes[20] = 0; // reserved = 0
    bytes[21] = 64;
    bytes[22] = 32;
    bytes[23] = 32;
    bytes[28..32].copy_from_slice(&3_u32.to_be_bytes()); // page_count = 3
    bytes[44..48].copy_from_slice(&4_u32.to_be_bytes()); // schema format
    bytes[56..60].copy_from_slice(&1_u32.to_be_bytes()); // UTF-8
    bytes[100] = 0x0D;
    bytes[105..107].copy_from_slice(&4096_u16.to_be_bytes());

    // Page 2 & Page 3: empty 4096-byte leaf B-tree pages.
    bytes[4096] = leaf_type_p2;
    bytes[4096 + 5..4096 + 7].copy_from_slice(&4096_u16.to_be_bytes());
    bytes[8192] = leaf_type_p3;
    bytes[8192 + 5..8192 + 7].copy_from_slice(&4096_u16.to_be_bytes());
    bytes
}

fn idx_entry(key: &str, rowid: i64) -> Vec<Value> {
    vec![Value::Text(key.to_owned()), Value::Integer(rowid)]
}

fn idx_specs() -> Vec<IndexColumnSpec> {
    vec![IndexColumnSpec {
        collation: sqlite_types::Collation::Binary,
        descending: false,
    }]
}

fn read_u16(bytes: &[u8], off: usize) -> u16 {
    u16::from_be_bytes([bytes[off], bytes[off + 1]])
}

fn read_page_vec<S: PageStore>(pager: &Pager<S>, page_id: PageId) -> Vec<u8> {
    let p = pager.acquire(page_id).unwrap();
    let bytes = p.as_slice().to_vec();
    pager.release(p);
    bytes
}

#[test]
#[allow(clippy::too_many_lines)]
fn patch_undo_bit_for_bit_rollback_insert_and_all_seven_delete_geometries() {
    let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
    let mut pager = Pager::open(store, 64).unwrap();
    let tbl_root = PageId::new(2).unwrap();
    let idx_root = PageId::new(3).unwrap();
    let specs = idx_specs();

    // Populate table page 2 and index page 3 so both frames are already dirty.
    for i in 1_i64..=12 {
        let key = format!("k_{i:02}_abcdef");
        pager
            .execute_mutations(&[
                BtreeMutation::TableInsert {
                    root_page: tbl_root,
                    rowid: i * 10,
                    values: vec![Value::Integer(i), Value::Text(key.clone())],
                },
                BtreeMutation::IndexInsert {
                    root_page: idx_root,
                    specs: specs.clone(),
                    unique: true,
                    entry: idx_entry(&key, i * 10),
                },
            ])
            .unwrap();
    }

    // Snapshot helper: runs `ops` (which MUST end with a failing op), verifies rollback
    // restores exact 4,096-byte equality for both page 2 and page 3 and preserves dirty=true.
    let assert_aborted_batch_restores_exact_bytes =
        |pager: &mut Pager<MemoryPageStore>, ops: Vec<BtreeMutation>, label: &str| {
            let (tbl_before, tbl_dirty) = pager
                .cache
                .lock()
                .unwrap()
                .test_frame_bytes_and_dirty(tbl_root)
                .unwrap();
            let (idx_before, idx_dirty) = pager
                .cache
                .lock()
                .unwrap()
                .test_frame_bytes_and_dirty(idx_root)
                .unwrap();
            assert!(
                tbl_dirty && idx_dirty,
                "{label}: expected already-dirty pages"
            );

            let err = pager.execute_mutations(&ops).unwrap_err();
            assert!(
                matches!(
                    err,
                    PagerError::Btree(
                        sqlite_types::BtreeError::UniqueConstraintFailed
                            | sqlite_types::BtreeError::DuplicateRowid(_)
                    )
                ),
                "{label}: unexpected error {err:?}"
            );

            let (tbl_after, tbl_dirty_after) = pager
                .cache
                .lock()
                .unwrap()
                .test_frame_bytes_and_dirty(tbl_root)
                .unwrap();
            let (idx_after, idx_dirty_after) = pager
                .cache
                .lock()
                .unwrap()
                .test_frame_bytes_and_dirty(idx_root)
                .unwrap();
            assert_eq!(tbl_after, tbl_before, "{label}: table page mismatch");
            assert_eq!(idx_after, idx_before, "{label}: index page mismatch");
            assert!(
                tbl_dirty_after && idx_dirty_after,
                "{label}: dirty flag lost"
            );
        };

    // 0. InPlaceLeafInsert (both LeafTable append/middle and LeafIndex middle pointer shift).
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 55,
                values: vec![Value::Integer(55), Value::Text("k_05_middle".to_owned())],
            },
            BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("k_05_middle", 55),
            },
            BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 130,
                values: vec![Value::Integer(130), Value::Text("dup_fail".to_owned())],
            },
            BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("k_01_abcdef", 130),
            },
        ],
        "InPlaceLeafInsert(table+index)",
    );

    let fail_op = || BtreeMutation::TableInsert {
        root_page: tbl_root,
        rowid: 10,
        values: vec![Value::Integer(10)],
    };

    // Commit initial freeblock FB_4 at k_04 so subsequent deletes hit head/middle/tail/coalesce.
    pager
        .execute_mutations(&[BtreeMutation::IndexDelete {
            root_page: idx_root,
            specs: specs.clone(),
            entry: idx_entry("k_04_abcdef", 40),
        }])
        .unwrap();
    let p3 = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(idx_root)
        .unwrap()
        .0;
    let fb4 = read_u16(&p3, 1);
    assert!(fb4 > 0);

    // 1. Head freeblock: delete k_08 (offset < fb4).
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_08_abcdef", 80),
            },
            fail_op(),
        ],
        "delete head freeblock",
    );

    // Commit k_08 delete so freeblock chain is now FB_8 -> FB_4.
    pager
        .execute_mutations(&[BtreeMutation::IndexDelete {
            root_page: idx_root,
            specs: specs.clone(),
            entry: idx_entry("k_08_abcdef", 80),
        }])
        .unwrap();

    // 2. Middle freeblock: delete k_06 (strictly between FB_8 and FB_4).
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_06_abcdef", 60),
            },
            fail_op(),
        ],
        "delete middle freeblock",
    );

    // 3. Tail freeblock: delete k_02 (offset > FB_4).
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_02_abcdef", 20),
            },
            fail_op(),
        ],
        "delete tail freeblock",
    );

    // 4. Left-coalesce: k_08 is immediately before k_07 in byte offset; deleting k_07
    // left-coalesces into FB_8 and mutates FB_8's 2-byte size at offset+2..offset+4.
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_07_abcdef", 70),
            },
            fail_op(),
        ],
        "delete left-coalesce",
    );

    // 5. Right-coalesce: k_09 ends immediately at FB_8 start; deleting k_09 right-coalesces.
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_09_abcdef", 90),
            },
            fail_op(),
        ],
        "delete right-coalesce",
    );

    // 6. Dual left+right coalesce: commit k_02 delete so FB_4 and FB_2 bracket k_03,
    // then delete k_03 and abort.
    pager
        .execute_mutations(&[BtreeMutation::IndexDelete {
            root_page: idx_root,
            specs: specs.clone(),
            entry: idx_entry("k_02_abcdef", 20),
        }])
        .unwrap();
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_03_abcdef", 30),
            },
            fail_op(),
        ],
        "delete dual left+right coalesce",
    );

    // 7a. cell_content_start advance: k_12 sits directly at content_start.
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_12_abcdef", 120),
            },
            fail_op(),
        ],
        "delete cell_content_start advance",
    );

    // 7b. Right-coalesce at content_start: commit k_11 delete (FB_11 above k_12), then delete k_12.
    pager
        .execute_mutations(&[BtreeMutation::IndexDelete {
            root_page: idx_root,
            specs: specs.clone(),
            entry: idx_entry("k_11_abcdef", 110),
        }])
        .unwrap();
    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs: specs.clone(),
                entry: idx_entry("k_12_abcdef", 120),
            },
            fail_op(),
        ],
        "delete content_start right-coalesce trim",
    );

    // 7c. Cascading leading-freeblock trim: inject two adjacent leading freeblocks at
    // content_start on dirty page 3 (FB1 -> FB2, where FB1 + FB1.size == FB2) before
    // deleting k_05 and aborting.
    let mut cascaded_page = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(idx_root)
        .unwrap()
        .0;
    let orig_cs = usize::from(read_u16(&cascaded_page, 5));
    let orig_first_fb = read_u16(&cascaded_page, 1);
    let fb1_off = orig_cs - 16;
    let fb2_off = orig_cs - 8;
    let fb1_u16 = u16::try_from(fb1_off).unwrap();
    let fb2_u16 = u16::try_from(fb2_off).unwrap();
    cascaded_page[fb1_off..fb1_off + 2].copy_from_slice(&fb2_u16.to_be_bytes());
    cascaded_page[fb1_off + 2..fb1_off + 4].copy_from_slice(&8_u16.to_be_bytes());
    cascaded_page[fb2_off..fb2_off + 2].copy_from_slice(&orig_first_fb.to_be_bytes());
    cascaded_page[fb2_off + 2..fb2_off + 4].copy_from_slice(&8_u16.to_be_bytes());
    cascaded_page[1..3].copy_from_slice(&fb1_u16.to_be_bytes());
    cascaded_page[5..7].copy_from_slice(&fb1_u16.to_be_bytes());
    pager
        .cache
        .lock()
        .unwrap()
        .test_overwrite_dirty_frame(idx_root, cascaded_page);

    assert_aborted_batch_restores_exact_bytes(
        &mut pager,
        vec![
            BtreeMutation::IndexDelete {
                root_page: idx_root,
                specs,
                entry: idx_entry("k_05_abcdef", 50),
            },
            fail_op(),
        ],
        "delete cascading leading-freeblock trim",
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn patch_undo_guards_arc_shared_pin_has_full_undo_and_lifo_escalation() {
    let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
    let mut pager = Pager::open(store, 64).unwrap();
    let tbl_root = PageId::new(2).unwrap();
    let idx_root = PageId::new(3).unwrap();
    let specs = idx_specs();

    // 1. Clean page -> FullPage capture on op #1, reuses has_full_undo on op #2, fails on op #3.
    let clean_tbl = read_page_vec(&pager, tbl_root);
    let clean_idx = read_page_vec(&pager, idx_root);
    let err = pager
        .execute_mutations(&[
            BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("clean_1", 1),
            },
            BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("clean_2", 2),
            },
            BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("clean_1", 3),
            },
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        PagerError::Btree(sqlite_types::BtreeError::UniqueConstraintFailed)
    ));
    let (after_idx, dirty_idx) = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(idx_root)
        .unwrap();
    assert_eq!(after_idx, clean_idx);
    assert!(!dirty_idx, "clean frame must stay clean after batch abort");
    assert_eq!(read_page_vec(&pager, tbl_root), clean_tbl);

    // 2. Make page 2 and page 3 dirty via initial batch.
    pager
        .execute_mutations(&[
            BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 1,
                values: vec![Value::Integer(1), Value::Text("seed".to_owned())],
            },
            BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("seed", 1),
            },
        ])
        .unwrap();

    // 3. Shared Arc (strong_count > 1): hold an Arc clone of dirty idx_root frame ->
    // must cleanly fall back to FullPage without panic and restore exact bytes on error.
    let shared_arc = pager
        .cache
        .lock()
        .unwrap()
        .test_clone_frame_arc(idx_root)
        .unwrap();
    let dirty_idx_before = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(idx_root)
        .unwrap()
        .0;
    let err_shared = pager
        .execute_mutations(&[
            BtreeMutation::IndexInsert {
                root_page: idx_root,
                specs: specs.clone(),
                unique: true,
                entry: idx_entry("shared_insert", 2),
            },
            BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 1,
                values: vec![Value::Integer(1)],
            },
        ])
        .unwrap_err();
    assert!(matches!(
        err_shared,
        PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(1))
    ));
    assert_eq!(
        pager
            .cache
            .lock()
            .unwrap()
            .test_frame_bytes_and_dirty(idx_root)
            .unwrap()
            .0,
        dirty_idx_before
    );
    drop(shared_arc);

    // 4. Pinned frame (`pin_count > 0`): must return PageBusy cleanly without panic.
    let pinned = pager.acquire(idx_root).unwrap();
    let err_pinned = pager
        .execute_mutations(&[BtreeMutation::IndexInsert {
            root_page: idx_root,
            specs: specs.clone(),
            unique: true,
            entry: idx_entry("pinned_insert", 2),
        }])
        .unwrap_err();
    assert!(matches!(err_pinned, PagerError::PageBusy(p) if p == idx_root));
    pager.release(pinned);

    // 5. LIFO escalation (`PatchRanges` -> `FullPage` split + allocation on SAME dirty page):
    // op #1 does small in-place insert (`PatchRanges`), op #2 inserts multiple entries
    // forcing a split on `idx_root` (`FullPage` + allocated pages), op #3 fails ->
    // LIFO rollback must unwind `FullPage` + `PatchRanges` back to exact pre-statement bytes.
    let idx_pre_escalate = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(idx_root)
        .unwrap()
        .0;
    let pages_pre_escalate = pager.page_count();
    let mut escalate_ops = vec![BtreeMutation::IndexInsert {
        root_page: idx_root,
        specs: specs.clone(),
        unique: false,
        entry: idx_entry("esc_inplace", 2),
    }];
    for k in 3_i64..=25 {
        escalate_ops.push(BtreeMutation::IndexInsert {
            root_page: idx_root,
            specs: specs.clone(),
            unique: false,
            entry: vec![
                Value::Text(format!("esc_big_{k:02}_{}", "x".repeat(220))),
                Value::Integer(k),
            ],
        });
    }
    escalate_ops.push(BtreeMutation::TableInsert {
        root_page: tbl_root,
        rowid: 1,
        values: vec![Value::Integer(1)],
    });
    let err_esc = pager.execute_mutations(&escalate_ops).unwrap_err();
    assert!(matches!(
        err_esc,
        PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(1))
    ));
    let (idx_post_escalate, still_dirty) = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(idx_root)
        .unwrap();
    assert_eq!(idx_post_escalate, idx_pre_escalate);
    assert!(still_dirty);
    assert_eq!(pager.page_count(), pages_pre_escalate);
}

#[test]
#[allow(clippy::too_many_lines)]
fn rightmost_hint_hits_and_invalidations() {
    let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
    let mut pager = Pager::open(store, 64).unwrap();
    let tbl_root = PageId::new(2).unwrap();
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

    // Ascending inserts populate and advance hint (`rowid = 100..=3000`).
    for rowid in 1_i64..=30 {
        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: rowid * 100,
                values: vec![Value::Integer(rowid), Value::Text("a".repeat(200))],
            }])
            .unwrap();
    }
    let hint_after_split = pager
        .test_rightmost_hint(tbl_root.get())
        .expect("hint populated after ascending inserts and split");
    assert_eq!(hint_after_split.max_rowid, 3000);
    assert_ne!(
        hint_after_split.leaf_page,
        tbl_root.get(),
        "30 * 200B rows on 4KB page split root onto new rightmost leaf"
    );

    // Non-rightmost insert into an earlier leaf preserves the rightmost-leaf hint.
    pager
        .execute_mutations(&[BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 150,
            values: vec![Value::Integer(150), Value::Text("mid".to_owned())],
        }])
        .unwrap();
    assert_eq!(
        pager.test_rightmost_hint(tbl_root.get()),
        Some(hint_after_split)
    );

    // Filling the rightmost leaf non-monotonically (`2951..=2970` < `max_rowid`) until it
    // performs a 50/50 split invalidates the rightmost hint.
    for mid in 1_i64..=25 {
        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 2950 + mid,
                values: vec![Value::Integer(2950 + mid), Value::Text("s".repeat(200))],
            }])
            .unwrap();
    }
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

    // Next ascending insert repopulates hint cleanly.
    pager
        .execute_mutations(&[BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 3100,
            values: vec![Value::Integer(3100), Value::Text("top".to_owned())],
        }])
        .unwrap();
    let saved_hint = pager.test_rightmost_hint(tbl_root.get()).unwrap();
    assert_eq!(saved_hint.max_rowid, 3100);

    // Failed batch that changes hint -> rollback restores `saved_hint`.
    let err = pager
        .execute_mutations(&[
            BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 3200,
                values: vec![Value::Integer(3200), Value::Text("ok".to_owned())],
            },
            BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 150,
                values: vec![Value::Integer(150), Value::Text("dup".to_owned())],
            },
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(150))
    ));
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), Some(saved_hint));

    // TableUpdate, TableDelete, FreeTree, invalidate_clean_pages, discard_dirty_pages,
    // and clear_cache_for_committed_count all clear the hint.
    pager
        .execute_mutations(&[BtreeMutation::TableUpdate {
            root_page: tbl_root,
            old_rowid: 3100,
            new_rowid: 3100,
            values: vec![Value::Integer(3100), Value::Text("upd".to_owned())],
        }])
        .unwrap();
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

    pager
        .execute_mutations(&[BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 3200,
            values: vec![Value::Integer(3200), Value::Text("re".to_owned())],
        }])
        .unwrap();
    assert!(pager.test_rightmost_hint(tbl_root.get()).is_some());
    pager
        .execute_mutations(&[BtreeMutation::TableDelete {
            root_page: tbl_root,
            rowid: 3200,
        }])
        .unwrap();
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

    pager
        .execute_mutations(&[BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 3300,
            values: vec![Value::Integer(3300), Value::Text("x".to_owned())],
        }])
        .unwrap();
    assert!(pager.test_rightmost_hint(tbl_root.get()).is_some());
    pager.discard_dirty_pages();
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

    pager
        .execute_mutations(&[BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 3400,
            values: vec![Value::Integer(3400), Value::Text("y".to_owned())],
        }])
        .unwrap();
    pager.flush().unwrap();
    assert!(pager.test_rightmost_hint(tbl_root.get()).is_some());
    pager.invalidate_clean_pages();
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);

    pager
        .execute_mutations(&[BtreeMutation::TableInsert {
            root_page: tbl_root,
            rowid: 3500,
            values: vec![Value::Integer(3500), Value::Text("z".to_owned())],
        }])
        .unwrap();
    pager.flush().unwrap();
    pager
        .clear_cache_for_committed_count(pager.page_count())
        .unwrap();
    assert_eq!(pager.test_rightmost_hint(tbl_root.get()), None);
}

#[test]
fn patch_undo_bit_for_bit_rollback_table_inplace_update_and_delete() {
    let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
    let mut pager = Pager::open(store, 64).unwrap();
    let tbl_root = PageId::new(2).unwrap();

    for i in 1_i64..=10 {
        pager
            .execute_mutations(&[BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: i * 10,
                values: vec![Value::Integer(i), Value::Text(format!("row_{i:02}_fixed"))],
            }])
            .unwrap();
    }
    // Leave an initial freeblock at rowid=30, so a subsequent delete coalesces/links.
    pager
        .execute_mutations(&[BtreeMutation::TableDelete {
            root_page: tbl_root,
            rowid: 30,
        }])
        .unwrap();

    let (tbl_before, is_dirty) = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(tbl_root)
        .unwrap();
    assert!(is_dirty);

    // Execute in-place equal-length TableUpdate + in-place TableDelete, then fail on duplicate rowid.
    let err = pager
        .execute_mutations(&[
            BtreeMutation::TableUpdate {
                root_page: tbl_root,
                old_rowid: 50,
                new_rowid: 50,
                values: vec![Value::Integer(99), Value::Text("upd_05_fixed".to_owned())],
            },
            BtreeMutation::TableDelete {
                root_page: tbl_root,
                rowid: 40,
            },
            BtreeMutation::TableInsert {
                root_page: tbl_root,
                rowid: 10,
                values: vec![Value::Integer(1), Value::Text("dup".to_owned())],
            },
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        PagerError::Btree(sqlite_types::BtreeError::DuplicateRowid(10))
    ));

    let (tbl_after, still_dirty) = pager
        .cache
        .lock()
        .unwrap()
        .test_frame_bytes_and_dirty(tbl_root)
        .unwrap();
    assert_eq!(tbl_after, tbl_before);
    assert!(still_dirty);
}

#[test]
fn contiguous_flush_coalesces_extra_p1_and_non_contiguous_runs() {
    let store = MemoryPageStore::from_bytes(init_empty_4k_btree_db(0x0D, 0x0A)).unwrap();
    let mut pager = Pager::open(store, 64).unwrap();
    let p2 = PageId::new(2).unwrap();
    let p3 = PageId::new(3).unwrap();

    // 1. Growth commit with non-dirty Page 1 (`extra_p1`): dirty `[2, 3]` + newly allocated `[4, 5]`
    // coalesces with prepended Page 1 into 1 contiguous run `[1..=5]`.
    let mut g2 = pager.acquire_mut(p2).unwrap();
    g2.as_mut_slice()[120] = 0xAA;
    pager.commit(g2);
    let mut g3 = pager.acquire_mut(p3).unwrap();
    g3.as_mut_slice()[120] = 0xBB;
    pager.commit(g3);

    let p4 = pager.allocate_table_leaf_page().unwrap();
    let p5 = pager.allocate_table_leaf_page().unwrap();
    let mut g5 = pager.acquire_mut(p5).unwrap();
    g5.as_mut_slice()[120] = 0x55;
    pager.commit(g5);
    assert_eq!(p4.get(), 4);

    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::reset_write_profile();

    let flushed_growth = pager.flush_for_commit(false).unwrap();
    assert_eq!(flushed_growth, 5);

    #[cfg(feature = "write-profile")]
    {
        let prof = sqlite_types::write_profile::snapshot_write_profile();
        assert_eq!(prof.dirty_pages_total, 5);
        assert_eq!(prof.commit_contiguous_runs, 1);
        assert_eq!(prof.commit_write_calls, 1);
    }

    // 2. Non-contiguous dirty commit with `extra_p1` (`[2, 4, 5]` -> runs `[1, 2]` and `[4, 5]`).
    let mut g2b = pager.acquire_mut(p2).unwrap();
    g2b.as_mut_slice()[121] = 0x11;
    pager.commit(g2b);
    let mut g4b = pager.acquire_mut(p4).unwrap();
    g4b.as_mut_slice()[121] = 0x22;
    pager.commit(g4b);
    let mut g5b = pager.acquire_mut(p5).unwrap();
    g5b.as_mut_slice()[121] = 0x33;
    pager.commit(g5b);

    #[cfg(feature = "write-profile")]
    sqlite_types::write_profile::reset_write_profile();

    let flushed_noncontig = pager.flush_for_commit(false).unwrap();
    assert_eq!(flushed_noncontig, 4);

    #[cfg(feature = "write-profile")]
    {
        let prof = sqlite_types::write_profile::snapshot_write_profile();
        assert_eq!(prof.dirty_pages_total, 3);
        assert_eq!(prof.commit_contiguous_runs, 2);
        assert_eq!(prof.commit_write_calls, 2);
    }

    // Verify store page count and written payloads.
    assert_eq!(pager.page_count(), 5);
    assert_eq!(read_page_vec(&pager, p2)[120], 0xAA);
    assert_eq!(read_page_vec(&pager, p2)[121], 0x11);
    assert_eq!(read_page_vec(&pager, p3)[120], 0xBB);
    assert_eq!(read_page_vec(&pager, p4)[121], 0x22);
    assert_eq!(read_page_vec(&pager, p5)[120], 0x55);
    assert_eq!(read_page_vec(&pager, p5)[121], 0x33);
}

#[test]
fn wal_commit_chains_from_zero_mxframe_header_and_isolates_dirty_buffers() {
    let page_size = PageSize::new(512).unwrap();
    let mut p1 = vec![0_u8; 512];
    sqlite_storage::init_empty_database_page_one(&mut p1, page_size);
    p1[18] = 2;
    p1[19] = 2;
    let base_store = MemoryPageStore::from_bytes(p1).unwrap();
    let mut pager = Pager::open(base_store, 8).unwrap();

    // Pre-seed WAL with a valid header and 0 committed frames (mxFrame == 0).
    let init_hdr = WalHeader::new(
        ChecksumEndian::Little,
        page_size,
        7,
        0x1111_2222,
        0x3333_4444,
    );
    let init_bytes = init_hdr.encode();
    let wal_store: Box<dyn WalStore + Send> = Box::new(sqlite_journal::MemoryWalStore::from_bytes(
        init_bytes.to_vec(),
    ));
    let wal_arc = Arc::new(Mutex::new(wal_store));
    let mut idx = WalIndex::new(page_size);
    idx.reset_generation(WalGeneration::from(init_hdr), init_hdr.checksum);
    let idx_arc = Arc::new(RwLock::new(idx));
    pager.set_wal_overlay(1, 0, Arc::clone(&idx_arc), Arc::clone(&wal_arc));

    // Mutate and discard: clean base cache must remain intact and WAL untouched.
    let p1_id = PageId::new(1).unwrap();
    {
        let mut m = pager.acquire_mut(p1_id).unwrap();
        m.as_mut_slice()[60..64].copy_from_slice(&999_i32.to_be_bytes());
        pager.commit(m);
    }
    assert_eq!(pager.dirty_pages(), vec![p1_id]);
    pager.discard_dirty_pages();
    assert_eq!(pager.dirty_pages(), Vec::<PageId>::new());
    assert_eq!(
        i32::from_be_bytes(
            pager.acquire(p1_id).unwrap().as_slice()[60..64]
                .try_into()
                .unwrap()
        ),
        0
    );

    // Allocate page 2 in WAL mode and commit: chains frame 1 from init_hdr.checksum
    // without rewriting the header or growing the base store.
    let new_p2 = pager.allocate_table_leaf_page().unwrap();
    assert_eq!(new_p2.get(), 2);
    pager.update_page_one_i32(60, 42).unwrap();

    let outcome = {
        let mut ws = wal_arc.lock().unwrap();
        let mut index_guard = idx_arc.write().unwrap();
        pager
            .flush_wal_commit(
                1,
                WalSyncMode::Full,
                true,
                false,
                &mut **ws,
                &mut index_guard,
                None,
            )
            .unwrap()
    };
    assert!(!outcome.wrote_header);
    assert_eq!(outcome.start_frame, 1);
    assert_eq!(outcome.end_frame, 2);
    assert_eq!(outcome.committed_db_pages, 2);
    assert_eq!(pager.store().page_count(), 1); // Base store NEVER grew!

    // Recovering raw WAL bytes must succeed and preserve both committed frames.
    let recovered = sqlite_journal::recover_wal(&**wal_arc.lock().unwrap(), Some(page_size))
        .unwrap()
        .index
        .unwrap();
    assert_eq!(recovered.max_committed_frame(), 2);
    assert_eq!(recovered.committed_db_pages(), 2);

    // Next commit with fresh empty index generates distinct non-zero salts.
    let mut fresh_idx = WalIndex::new(page_size);
    let mut fresh_wal = sqlite_journal::MemoryWalStore::new();
    pager.update_page_one_i32(60, 77).unwrap();
    let outcome2 = pager
        .flush_wal_commit(
            2,
            WalSyncMode::Normal,
            true,
            false,
            &mut fresh_wal,
            &mut fresh_idx,
            Some(WalGeneration::from(init_hdr)),
        )
        .unwrap();
    assert!(outcome2.wrote_header);
    let h2 = outcome2.wal_header.unwrap();
    assert_ne!(h2.salt1, 0);
    assert_ne!(h2.salt2, 0);
    assert_ne!(h2.salt1, h2.salt2);
    assert_eq!(h2.checkpoint_seq, 8);
}

#[test]
fn statement_undo_rejects_nesting_and_restores_hints_and_change_counter() {
    let page_size = PageSize::new(4096).unwrap();
    let store = MemoryPageStore::new_empty(page_size).unwrap();
    let mut pager = Pager::open(store, 16).unwrap();

    assert!(!pager.change_counter_updated);
    pager.begin_statement_undo().unwrap();
    assert!(matches!(
        pager.begin_statement_undo(),
        Err(PagerError::StatementUndoAlreadyActive)
    ));

    pager.change_counter_updated = true;
    pager.rightmost_table_hints.push((
        2,
        RightmostLeafHint {
            leaf_page: 2,
            max_rowid: 10,
        },
    ));

    pager.rollback_statement_undo();
    assert!(!pager.change_counter_updated);
    assert_eq!(pager.rightmost_table_hints.len(), 0);

    // Can start a new statement undo after rollback.
    pager.begin_statement_undo().unwrap();
    pager.commit_statement_undo();
}

#[test]
fn delete_mode_spill_keeps_page1_and_pinned_resident_and_commits_cleanly() {
    let temp_path = std::env::temp_dir().join("sqlite_rs_n82_delete_spill_test.db");
    let _ = std::fs::remove_file(&temp_path);

    let page_size = PageSize::new(512).unwrap();
    {
        let mut p1 = vec![0_u8; 512];
        sqlite_storage::init_empty_database_page_one(&mut p1, page_size);
        let mut root_leaf = vec![0_u8; 512];
        root_leaf[0] = 0x0D;
        root_leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
        p1[28..32].copy_from_slice(&2_u32.to_be_bytes());
        let mut db_bytes = Vec::with_capacity(1024);
        db_bytes.extend_from_slice(&p1);
        db_bytes.extend_from_slice(&root_leaf);
        std::fs::write(&temp_path, &db_bytes).unwrap();
    }

    let store = DatabaseFile::open_read_write(&temp_path).unwrap();
    let mut pager = Pager::open(store, 4).unwrap();
    pager.set_max_dirty_pages(4);
    assert!(!pager.is_in_memory());
    assert!(!pager.needs_dirty_spill(1));

    // Allocate and dirty pages 3..=7, keeping Page 1 dirty and Page 3 pinned.
    let p1 = PageId::new(1).unwrap();
    pager.update_page_one_i32(60, 123).unwrap();
    let mut allocated = Vec::new();
    for i in 0..3 {
        let pid = pager.allocate_table_leaf_page().unwrap();
        let mut m = pager.acquire_mut(pid).unwrap();
        m.as_mut_slice()[100] = u8::try_from(0x40 + i).unwrap();
        pager.commit(m);
        allocated.push(pid);
    }
    assert!(pager.needs_dirty_spill(1));

    // Pin page 3 so it must stay resident during spill.
    let pinned_p3 = pager.acquire(allocated[0]).unwrap();
    let dirty_before = pager.dirty_page_ids();
    let evicted = pager.spill_dirty_pages_delete(&dirty_before).unwrap();
    // Page 1 and pinned page 3 stay resident; pages 4 and 5 are evicted.
    assert_eq!(evicted, 2);
    assert!(pager.dirty_page_ids().contains(&p1));
    assert!(pager.dirty_page_ids().contains(&allocated[0]));
    assert!(!pager.dirty_page_ids().contains(&allocated[1]));
    assert_eq!(pager.spill_stats().dirty_pages_spilled, 2);
    assert_eq!(pager.spill_stats().spill_batches, 1);
    drop(pinned_p3);

    // Allocate 2 more pages now that dirty slots were freed.
    for i in 3..5 {
        let pid = pager.allocate_table_leaf_page().unwrap();
        let mut m = pager.acquire_mut(pid).unwrap();
        m.as_mut_slice()[100] = u8::try_from(0x40 + i).unwrap();
        pager.commit(m);
        allocated.push(pid);
    }
    let dirty_before_2 = pager.dirty_page_ids();
    let evicted_2 = pager.spill_dirty_pages_delete(&dirty_before_2).unwrap();
    assert!(evicted_2 >= 2);

    // Reads of evicted pages must return the spilled bytes from .db.
    for (i, &pid) in allocated.iter().enumerate() {
        let expected = u8::try_from(0x40 + i).unwrap();
        assert_eq!(read_page_vec(&pager, pid)[100], expected);
    }

    pager.flush_for_commit(false).unwrap();
    assert_eq!(pager.dirty_page_ids(), Vec::<PageId>::new());
    pager.reset_spill_stats();
    assert_eq!(pager.spill_stats().dirty_pages_spilled, 0);

    drop(pager);
    let _ = std::fs::remove_file(&temp_path);
}

#[test]
fn in_memory_pager_grows_dirty_pages_dynamically_without_spill() {
    let page_size = PageSize::new(512).unwrap();
    let mut p1 = vec![0_u8; 512];
    sqlite_storage::init_empty_database_page_one(&mut p1, page_size);
    let store = MemoryPageStore::from_bytes(p1).unwrap();

    let mut pager = Pager::open(store, 2).unwrap();
    pager.set_max_dirty_pages(2);
    assert!(pager.is_in_memory());
    assert!(!pager.needs_dirty_spill(100));

    // Allocate 10 pages far exceeding capacity=2 without NoEvictableFrame.
    for _ in 0..10 {
        let pid = pager.allocate_table_leaf_page().unwrap();
        let mut m = pager.acquire_mut(pid).unwrap();
        m.as_mut_slice()[200] = 0x77;
        pager.commit(m);
    }
    assert!(pager.dirty_page_ids().len() >= 10);
    assert_eq!(
        pager
            .spill_dirty_pages_delete(&pager.dirty_page_ids())
            .unwrap(),
        0
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn wal_mode_spill_isolates_readers_recovers_safely_and_commits_atomically() {
    let temp_path = std::env::temp_dir().join("sqlite_rs_n82_wal_spill_test.db");
    let _ = std::fs::remove_file(&temp_path);

    let page_size = PageSize::new(512).unwrap();
    {
        let mut p1 = vec![0_u8; 512];
        sqlite_storage::init_empty_database_page_one(&mut p1, page_size);
        p1[18] = 2;
        p1[19] = 2;
        std::fs::write(&temp_path, &p1).unwrap();
    }

    let store = DatabaseFile::open_read_write(&temp_path).unwrap();
    let mut pager = Pager::open(store, 4).unwrap();
    pager.set_max_dirty_pages(4);

    let wal_store: Box<dyn WalStore + Send> = Box::new(sqlite_journal::MemoryWalStore::new());
    let wal_arc = Arc::new(Mutex::new(wal_store));
    let idx_arc = Arc::new(RwLock::new(WalIndex::new(page_size)));
    pager.set_wal_overlay(1, 0, Arc::clone(&idx_arc), Arc::clone(&wal_arc));

    // Allocate and dirty pages 2..=6 in two waves, spilling as uncommitted WAL frames.
    let mut allocated = Vec::new();
    for i in 0..5 {
        if pager.needs_dirty_spill(2) {
            let mut ws = wal_arc.lock().unwrap();
            let mut idx = idx_arc.write().unwrap();
            pager
                .spill_dirty_pages_wal(1, &mut **ws, &mut idx, None)
                .unwrap();
        }
        let pid = pager.allocate_table_leaf_page().unwrap();
        let mut m = pager.acquire_mut(pid).unwrap();
        m.as_mut_slice()[150] = u8::try_from(0x80 + i).unwrap();
        pager.commit(m);
        allocated.push(pid);
    }

    let spilled = {
        let mut ws = wal_arc.lock().unwrap();
        let mut idx = idx_arc.write().unwrap();
        pager
            .spill_dirty_pages_wal(1, &mut **ws, &mut idx, None)
            .unwrap()
    };
    assert!(spilled >= 1);
    assert_eq!(pager.spill_stats().dirty_pages_spilled, 5);

    // Concurrent reader still sees max_committed_frame == 0 (100% isolated).
    assert_eq!(idx_arc.read().unwrap().max_committed_frame(), 0);
    // WAL recovery on raw WAL bytes before commit discards uncommitted db_size==0 frames.
    let pre_commit_rec = sqlite_journal::recover_wal(&**wal_arc.lock().unwrap(), Some(page_size))
        .unwrap()
        .index
        .unwrap();
    assert_eq!(pre_commit_rec.max_committed_frame(), 0);

    // Writer itself can still read spilled uncommitted pages!
    for (i, &pid) in allocated.iter().enumerate() {
        let expected = u8::try_from(0x80 + i).unwrap();
        assert_eq!(read_page_vec(&pager, pid)[150], expected);
    }

    // Mutate page 3 again and commit: both spilled frames and final frames commit atomically.
    {
        let mut m = pager.acquire_mut(allocated[1]).unwrap();
        m.as_mut_slice()[151] = 0xEF;
        pager.commit(m);
    }
    let outcome = {
        let mut ws = wal_arc.lock().unwrap();
        let mut idx = idx_arc.write().unwrap();
        pager
            .flush_wal_commit(1, WalSyncMode::Full, true, false, &mut **ws, &mut idx, None)
            .unwrap()
    };
    assert!(outcome.wrote_header);
    assert_eq!(outcome.start_frame, 1);
    assert_eq!(outcome.committed_db_pages, 6);
    assert_eq!(
        idx_arc.read().unwrap().max_committed_frame(),
        outcome.end_frame
    );

    // Recovery after commit sees all 6 pages and latest page 3 contents.
    let post_commit_rec = sqlite_journal::recover_wal(&**wal_arc.lock().unwrap(), Some(page_size))
        .unwrap()
        .index
        .unwrap();
    assert_eq!(post_commit_rec.max_committed_frame(), outcome.end_frame);
    let p3_frame = post_commit_rec
        .lookup_page(allocated[1], post_commit_rec.max_committed_frame())
        .unwrap();
    let mut buf = vec![0_u8; 512];
    wal_arc
        .lock()
        .unwrap()
        .read_frame_payload_into(p3_frame, page_size, &mut buf)
        .unwrap();
    assert_eq!(buf[150], 0x81);
    assert_eq!(buf[151], 0xEF);

    // Advance reader snapshot to the committed transaction before starting the second transaction.
    pager.set_wal_overlay(
        1,
        outcome.end_frame,
        Arc::clone(&idx_arc),
        Arc::clone(&wal_arc),
    );

    // Start a second transaction, spill, then discard_dirty_pages -> rollback cleans WAL state.
    {
        let mut m = pager.acquire_mut(allocated[0]).unwrap();
        m.as_mut_slice()[150] = 0xFF;
        pager.commit(m);
    }
    {
        let mut ws = wal_arc.lock().unwrap();
        let mut idx = idx_arc.write().unwrap();
        pager
            .spill_dirty_pages_wal(1, &mut **ws, &mut idx, None)
            .unwrap();
    }
    pager.discard_dirty_pages();
    pager.set_wal_overlay(
        1,
        outcome.end_frame,
        Arc::clone(&idx_arc),
        Arc::clone(&wal_arc),
    );
    assert_eq!(read_page_vec(&pager, allocated[0])[150], 0x80);

    drop(pager);
    let _ = std::fs::remove_file(&temp_path);
}

#[test]
fn evicted_page_rollback_batch_and_subjournal_spill_restore_exact_bytes() {
    let temp_path = std::env::temp_dir().join("sqlite_rs_n82_subjournal_test.db");
    let _ = std::fs::remove_file(&temp_path);

    let page_size = PageSize::new(512).unwrap();
    {
        let mut p1 = vec![0_u8; 512];
        sqlite_storage::init_empty_database_page_one(&mut p1, page_size);
        p1[28..32].copy_from_slice(&7_u32.to_be_bytes());
        let mut db_bytes = Vec::with_capacity(7 * 512);
        db_bytes.extend_from_slice(&p1);
        for pg in 2..=7 {
            let mut leaf = vec![0_u8; 512];
            leaf[0] = 0x0D;
            leaf[5..7].copy_from_slice(&512_u16.to_be_bytes());
            leaf[100] = u8::try_from(pg).unwrap();
            db_bytes.extend_from_slice(&leaf);
        }
        std::fs::write(&temp_path, &db_bytes).unwrap();
    }

    let store = DatabaseFile::open_read_write(&temp_path).unwrap();
    let mut pager = Pager::open(store, 4).unwrap();
    pager.set_max_dirty_pages(4); // 4 * 512 = 2048 byte subjournal threshold

    let sp = pager.begin_savepoint_undo();
    // Insert a large blob (400 bytes) into each leaf so it triggers a leaf split / FullPage
    // undo (> 1024 bytes total), spilling FullPage undo records to disk subjournal!
    let big_blob = Value::Blob(vec![0xAB; 400]);
    for pg in 2..=7 {
        let pid = PageId::new(pg).unwrap();
        pager
            .execute_mutations(&[
                BtreeMutation::TableInsert {
                    root_page: pid,
                    rowid: 1,
                    values: vec![big_blob.clone()],
                },
                BtreeMutation::TableInsert {
                    root_page: pid,
                    rowid: 2,
                    values: vec![big_blob.clone()],
                },
            ])
            .unwrap();
        // Spill dirty pages mid-savepoint so pages are evicted from cache.dirty!
        let dirty = pager.dirty_page_ids();
        pager.spill_dirty_pages_delete(&dirty).unwrap();
    }

    assert!(pager.spill_stats().subjournal_pages_spilled > 0);
    assert!(pager.spill_stats().dirty_pages_spilled > 0);

    // Roll back to savepoint `sp` even though pages 2..=7 were evicted from cache.dirty!
    pager.rollback_to_savepoint_undo(sp);
    for pg in 2..=7 {
        let pid = PageId::new(pg).unwrap();
        let bytes = read_page_vec(&pager, pid);
        assert_eq!(bytes[100], u8::try_from(pg).unwrap());
        // Cell count (bytes 3..5) must be restored to 0!
        assert_eq!(u16::from_be_bytes([bytes[3], bytes[4]]), 0);
    }

    pager.release_savepoint_undo(sp);
    drop(pager);
    let _ = std::fs::remove_file(&temp_path);
}
