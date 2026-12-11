use super::*;
use sqlite_journal::{FileJournalStore, FileWalStore};
use sqlite_storage::{DatabaseFile, PageSize, PageStore};

#[test]
fn upgrade_to_write_delete_to_wal_transition_releases_l1_lock() {
    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_tx_l1_test_{}_{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("test.db");

    let page_size = PageSize::new(4096).unwrap();
    {
        let store = DatabaseFile::create(&db_path, page_size).unwrap();
        let journal = FileJournalStore::for_database(&db_path);
        let wal = FileWalStore::for_database(&db_path);
        let mut mgr = TransactionManager::open_with_wal(store, journal, Box::new(wal), 16).unwrap();
        // Simulate DELETE -> WAL transition while ReadTransaction holds Shared
        // with `pinned_snapshot == None`.
        let mut rx = mgr.begin_read().unwrap();
        assert!(rx.manager.as_deref().unwrap().pinned_snapshot.is_none());
        {
            let mgr_mut = rx.manager.as_deref_mut().unwrap();
            mgr_mut
                .pager
                .store_mut()
                .acquire_lock(LockLevel::Exclusive)
                .unwrap();
            let p1 = PageId::new(1).unwrap();
            let mut buf = vec![0_u8; page_size.as_usize()];
            mgr_mut.pager.store().read_page(p1, &mut buf).unwrap();
            buf[18] = 2;
            buf[19] = 2;
            mgr_mut.pager.store_mut().write_page(p1, &buf).unwrap();
            mgr_mut
                .pager
                .store_mut()
                .acquire_lock(LockLevel::Shared)
                .unwrap();
        }
        let err = rx.upgrade_to_write().unwrap_err();
        assert!(matches!(err, TransactionError::BusySnapshot), "got {err:?}");

        // A second handle on the same database must be able to acquire L1 immediately.
        let mut peer = DatabaseFile::open(&db_path).unwrap();
        peer.acquire_wal_writer_lock()
            .expect("L1 WAL writer lock must not be leaked on BusySnapshot");
        peer.release_wal_writer_lock().unwrap();
    }

    let _ = std::fs::remove_dir_all(&dir);
}
