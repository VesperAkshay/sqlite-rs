/*
 * Apples-to-apples SQLite 3.55.0 C API scorecard benchmark for v0.3.0 (Milestone N3.6).
 *
 * Uses prepared statements via sqlite3_prepare_v2 / sqlite3_bind_* / sqlite3_step /
 * sqlite3_reset and sqlite3_exec for ad-hoc/DDL statements with identical schema,
 * PRAGMA page_size=4096, PRAGMA journal_mode=DELETE, PRAGMA synchronous=FULL,
 * transaction boundaries, and post-benchmark state verification matching
 * crates/sqlite-core/examples/scorecard_v030.rs.
 */

#include "sqlite3.h"

#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <direct.h>
static double now_ns(void) {
    static LARGE_INTEGER freq = {0};
    LARGE_INTEGER counter;
    if (freq.QuadPart == 0) {
        QueryPerformanceFrequency(&freq);
    }
    QueryPerformanceCounter(&counter);
    return ((double)counter.QuadPart * 1e9) / (double)freq.QuadPart;
}
static uint64_t get_file_size_bytes(const char *path) {
    WIN32_FILE_ATTRIBUTE_DATA fad;
    if (!GetFileAttributesExA(path, GetFileExInfoStandard, &fad)) {
        return 0;
    }
    return ((uint64_t)fad.nFileSizeHigh << 32) | (uint64_t)fad.nFileSizeLow;
}
#else
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
static double now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1e9 + (double)ts.tv_nsec;
}
static uint64_t get_file_size_bytes(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) {
        return 0;
    }
    return (uint64_t)st.st_size;
}
#endif

#define ROW_COUNT 2000
#define MUTATE_CUTOFF 500
#define VACUUM_DELETE_CUTOFF 1000
#define WARMUP_RUNS 3
#define MEASURED_RUNS 11

typedef enum {
    WK_ADHOC_2IDX = 0,
    WK_PREPARED_BATCH_2IDX,
    WK_PREPARED_0IDX,
    WK_PREPARED_1IDX,
    WK_PREPARED_2IDX,
    WK_UPDATE_500_2IDX,
    WK_DELETE_500_2IDX,
    WK_POINT_X200_AUTOCOMMIT,
    WK_POINT_X1000_IN_TX,
    WK_TABLE_SCAN_COUNT,
    WK_INDEXED_RANGE_BETWEEN,
    WK_INNER_JOIN_INDEXED,
    WK_AGGREGATE_GROUP_BY,
    WK_CREATE_INDEX_2000,
    WK_VACUUM_AFTER_50PCT_DELETE,
    WK_WAL_CHECKPOINT_TRUNCATE,
    WK_COUNT
} WorkloadKind;

static int g_is_wal = 0;
static int g_sync_normal = 0;

static const char *workload_name(WorkloadKind kind) {
    switch (kind) {
        case WK_ADHOC_2IDX: return "batch_insert_2000";
        case WK_PREPARED_BATCH_2IDX: return "prepared_batch_insert_2000";
        case WK_PREPARED_0IDX: return "prepared_insert_2000_0idx";
        case WK_PREPARED_1IDX: return "prepared_insert_2000_1idx";
        case WK_PREPARED_2IDX: return "prepared_insert_2000_2idx";
        case WK_UPDATE_500_2IDX: return "prepared_update_500_indexed";
        case WK_DELETE_500_2IDX: return "prepared_delete_500_indexed";
        case WK_POINT_X200_AUTOCOMMIT: return "prepared_indexed_point_x200";
        case WK_POINT_X1000_IN_TX: return "prepared_point_x1000_in_tx";
        case WK_TABLE_SCAN_COUNT: return "table_scan_count";
        case WK_INDEXED_RANGE_BETWEEN: return "indexed_range_between";
        case WK_INNER_JOIN_INDEXED: return "inner_join_indexed";
        case WK_AGGREGATE_GROUP_BY: return "aggregate_group_by";
        case WK_CREATE_INDEX_2000: return "create_index_2000";
        case WK_VACUUM_AFTER_50PCT_DELETE: return "vacuum_after_50pct_delete";
        case WK_WAL_CHECKPOINT_TRUNCATE: return "wal_checkpoint_truncate";
        default: return "unknown";
    }
}

static int workload_indexes(WorkloadKind kind) {
    switch (kind) {
        case WK_PREPARED_0IDX:
        case WK_CREATE_INDEX_2000:
            return 0;
        case WK_PREPARED_1IDX:
            return 1;
        default:
            return 2;
    }
}

static void die_sql(sqlite3 *db, const char *ctx, int rc) {
    fprintf(stderr, "SQLite error (%s): rc=%d msg=%s\n",
            ctx, rc, db ? sqlite3_errmsg(db) : "no db");
    exit(1);
}

static void die_assert(const char *ctx, const char *detail) {
    fprintf(stderr, "Verification failed (%s): %s\n", ctx, detail);
    exit(1);
}

static void exec_sql(sqlite3 *db, const char *sql) {
    char *errmsg = NULL;
    int rc = sqlite3_exec(db, sql, NULL, NULL, &errmsg);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "sqlite3_exec failed: %s\n", errmsg ? errmsg : "unknown");
        sqlite3_free(errmsg);
        exit(1);
    }
}

static int64_t query_single_i64(sqlite3 *db, const char *sql) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(db, sql, -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, sql, rc);
    rc = sqlite3_step(stmt);
    if (rc != SQLITE_ROW) die_sql(db, "step single i64", rc);
    int64_t v = sqlite3_column_int64(stmt, 0);
    sqlite3_finalize(stmt);
    return v;
}

static void verify_journal_mode(sqlite3 *db, const char *ctx);

static void verify_integrity_ok(sqlite3 *db, const char *ctx) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(db, "PRAGMA integrity_check;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, "prepare integrity_check", rc);
    rc = sqlite3_step(stmt);
    if (rc != SQLITE_ROW) die_sql(db, "step integrity_check", rc);
    const unsigned char *txt = sqlite3_column_text(stmt, 0);
    if (!txt || strcmp((const char *)txt, "ok") != 0) {
        die_assert(ctx, txt ? (const char *)txt : "null");
    }
    if (sqlite3_step(stmt) != SQLITE_DONE) {
        die_assert(ctx, "multiple rows returned by PRAGMA integrity_check");
    }
    sqlite3_finalize(stmt);
    verify_journal_mode(db, ctx);
}

static char *build_adhoc_sql(void) {
    size_t cap = 256 * 1024;
    char *buf = (char *)malloc(cap);
    if (!buf) {
        fprintf(stderr, "OOM building SQL script\n");
        exit(1);
    }
    size_t off = 0;
    off += (size_t)snprintf(buf + off, cap - off, "BEGIN;\n");
    for (int i = 1; i <= ROW_COUNT; i++) {
        int cat = (i % 20) + 1;
        int score = (i * 37) % 1000;
        off += (size_t)snprintf(
            buf + off,
            cap - off,
            "INSERT INTO items (id, category_id, score, name) VALUES (%d, %d, %d, 'item_%04d');\n",
            i, cat, score, i);
    }
    off += (size_t)snprintf(buf + off, cap - off, "COMMIT;\n");
    return buf;
}

static void apply_pragmas(sqlite3 *db) {
    exec_sql(db, "PRAGMA page_size = 4096;");
    exec_sql(db, g_is_wal ? "PRAGMA journal_mode = WAL;" : "PRAGMA journal_mode = DELETE;");
    exec_sql(db, g_sync_normal ? "PRAGMA synchronous = NORMAL;" : "PRAGMA synchronous = FULL;");
    if (g_is_wal) {
        exec_sql(db, "PRAGMA wal_autocheckpoint = 1000;");
    }
}

static void verify_journal_mode(sqlite3 *db, const char *ctx) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(db, "PRAGMA journal_mode;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, "prepare journal_mode", rc);
    rc = sqlite3_step(stmt);
    if (rc != SQLITE_ROW) die_sql(db, "step journal_mode", rc);
    const unsigned char *txt = sqlite3_column_text(stmt, 0);
    const char *expected = g_is_wal ? "wal" : "delete";
    if (!txt || strcmp((const char *)txt, expected) != 0) {
        die_assert(ctx, txt ? (const char *)txt : "null");
    }
    sqlite3_finalize(stmt);
}

static void setup_schema_a(sqlite3 *db, int index_count) {
    apply_pragmas(db);
    exec_sql(db,
             "CREATE TABLE items ("
             "  id INTEGER PRIMARY KEY,"
             "  category_id INTEGER NOT NULL,"
             "  score INTEGER NOT NULL,"
             "  name TEXT NOT NULL"
             ");");
    if (index_count >= 1) {
        exec_sql(db, "CREATE INDEX idx_items_cat_score ON items (category_id, score);");
    }
    if (index_count >= 2) {
        exec_sql(db, "CREATE INDEX idx_items_name ON items (name);");
    }
}

static void run_prepared_inserts_a(sqlite3 *db) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(
        db,
        "INSERT INTO items (id, category_id, score, name) VALUES (?1, ?2, ?3, ?4);",
        -1,
        &stmt,
        NULL);
    if (rc != SQLITE_OK) die_sql(db, "prepare insert", rc);

    exec_sql(db, "BEGIN;");
    char name[16];
    for (int i = 1; i <= ROW_COUNT; i++) {
        int cat = (i % 20) + 1;
        int score = (i * 37) % 1000;
        int len = snprintf(name, sizeof(name), "item_%04d", i);
        sqlite3_bind_int64(stmt, 1, (sqlite3_int64)i);
        sqlite3_bind_int64(stmt, 2, (sqlite3_int64)cat);
        sqlite3_bind_int64(stmt, 3, (sqlite3_int64)score);
        sqlite3_bind_text(stmt, 4, name, len, SQLITE_STATIC);
        rc = sqlite3_step(stmt);
        if (rc != SQLITE_DONE) die_sql(db, "step insert", rc);
        rc = sqlite3_reset(stmt);
        if (rc != SQLITE_OK) die_sql(db, "reset insert", rc);
    }
    exec_sql(db, "COMMIT;");
    sqlite3_finalize(stmt);
}

static void seed_schema_a(sqlite3 *db, int run_analyze) {
    run_prepared_inserts_a(db);
    if (run_analyze) {
        exec_sql(db, "ANALYZE;");
    }
}

static void setup_and_seed_schema_b(sqlite3 *db) {
    apply_pragmas(db);
    exec_sql(db,
             "CREATE TABLE categories (id INTEGER PRIMARY KEY, code TEXT, weight INTEGER);"
             "CREATE TABLE items (id INTEGER PRIMARY KEY, cat_id INTEGER, k INTEGER, val REAL, label TEXT);"
             "CREATE INDEX idx_cat_code ON categories(code);"
             "CREATE INDEX idx_items_k ON items(k);"
             "CREATE INDEX idx_items_cat ON items(cat_id);");

    sqlite3_stmt *cat_stmt = NULL;
    int rc = sqlite3_prepare_v2(
        db, "INSERT INTO categories VALUES (?1, ?2, ?3);", -1, &cat_stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, "prepare cat insert", rc);

    exec_sql(db, "BEGIN;");
    char code[16];
    for (int i = 1; i <= 25; i++) {
        int len = snprintf(code, sizeof(code), "C%02d", i);
        sqlite3_bind_int64(cat_stmt, 1, (sqlite3_int64)i);
        sqlite3_bind_text(cat_stmt, 2, code, len, SQLITE_STATIC);
        sqlite3_bind_int64(cat_stmt, 3, (sqlite3_int64)(i * 10));
        if (sqlite3_step(cat_stmt) != SQLITE_DONE) die_sql(db, "step cat", rc);
        sqlite3_reset(cat_stmt);
    }
    exec_sql(db, "COMMIT;");
    sqlite3_finalize(cat_stmt);

    sqlite3_stmt *item_stmt = NULL;
    rc = sqlite3_prepare_v2(
        db, "INSERT INTO items VALUES (?1, ?2, ?3, ?4, ?5);", -1, &item_stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, "prepare schema_b item insert", rc);

    exec_sql(db, "BEGIN;");
    char label[24];
    for (int i = 1; i <= ROW_COUNT; i++) {
        int cat = (i % 25) + 1;
        int k = (i * 37) % 1000;
        double val = (double)(i % 500) * 1.5;
        int len = snprintf(label, sizeof(label), "item_%d", i);
        sqlite3_bind_int64(item_stmt, 1, (sqlite3_int64)i);
        sqlite3_bind_int64(item_stmt, 2, (sqlite3_int64)cat);
        sqlite3_bind_int64(item_stmt, 3, (sqlite3_int64)k);
        sqlite3_bind_double(item_stmt, 4, val);
        sqlite3_bind_text(item_stmt, 5, label, len, SQLITE_STATIC);
        if (sqlite3_step(item_stmt) != SQLITE_DONE) die_sql(db, "step schema_b item", rc);
        sqlite3_reset(item_stmt);
    }
    exec_sql(db, "COMMIT;");
    sqlite3_finalize(item_stmt);
    exec_sql(db, "ANALYZE;");
}

static void make_temp_db_path(char *out, size_t cap, int id) {
#ifdef _WIN32
    char tmp_dir[MAX_PATH];
    DWORD len = GetTempPathA((DWORD)sizeof(tmp_dir), tmp_dir);
    if (len == 0 || len >= sizeof(tmp_dir)) {
        snprintf(tmp_dir, sizeof(tmp_dir), ".");
    }
    snprintf(out, cap, "%ssqlite_c_v030_%lu_%d.db",
             tmp_dir, (unsigned long)GetCurrentProcessId(), id);
#else
    snprintf(out, cap, "/tmp/sqlite_c_v030_%d_%d.db", (int)getpid(), id);
#endif
}

static void remove_db_files(const char *path) {
    char sidecar[560];
    snprintf(sidecar, sizeof(sidecar), "%s-journal", path);
    remove(sidecar);
    snprintf(sidecar, sizeof(sidecar), "%s-wal", path);
    remove(sidecar);
    snprintf(sidecar, sizeof(sidecar), "%s-shm", path);
    remove(sidecar);
    remove(path);
}

static int cmp_double(const void *a, const void *b) {
    double da = *(const double *)a;
    double db = *(const double *)b;
    return (da > db) - (da < db);
}

typedef struct {
    double min_ms;
    double q1_ms;
    double median_ms;
    double q3_ms;
    double max_ms;
    double iqr_ms;
} StatsSummary;

static StatsSummary summarize_sorted_11(double times[MEASURED_RUNS]) {
    qsort(times, MEASURED_RUNS, sizeof(double), cmp_double);
    StatsSummary s;
    s.min_ms = times[0];
    s.q1_ms = times[2];
    s.median_ms = times[5];
    s.q3_ms = times[8];
    s.max_ms = times[10];
    s.iqr_ms = s.q3_ms - s.q1_ms;
    return s;
}

static void verify_insert_2000_state(sqlite3 *db, const char *ctx) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(
        db, "SELECT COUNT(*), SUM(id), SUM(category_id), SUM(score) FROM items;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    if (sqlite3_step(stmt) != SQLITE_ROW) die_sql(db, ctx, SQLITE_ERROR);
    int64_t cnt = sqlite3_column_int64(stmt, 0);
    int64_t sum_id = sqlite3_column_int64(stmt, 1);
    int64_t sum_cat = sqlite3_column_int64(stmt, 2);
    int64_t sum_score = sqlite3_column_int64(stmt, 3);
    sqlite3_finalize(stmt);
    if (cnt != 2000 || sum_id != 2001000 || sum_cat != 21000 || sum_score != 999000) {
        char buf[160];
        snprintf(buf, sizeof(buf), "got (%lld, %lld, %lld, %lld)",
                 (long long)cnt, (long long)sum_id, (long long)sum_cat, (long long)sum_score);
        die_assert(ctx, buf);
    }
    verify_integrity_ok(db, ctx);
}

static void verify_update_500_state(sqlite3 *db, const char *ctx) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(
        db, "SELECT COUNT(*), SUM(score) FROM items WHERE id <= 500;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    if (sqlite3_step(stmt) != SQLITE_ROW) die_sql(db, ctx, SQLITE_ERROR);
    int64_t cnt500 = sqlite3_column_int64(stmt, 0);
    int64_t sum500 = sqlite3_column_int64(stmt, 1);
    sqlite3_finalize(stmt);

    rc = sqlite3_prepare_v2(db, "SELECT COUNT(*), SUM(score) FROM items;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    if (sqlite3_step(stmt) != SQLITE_ROW) die_sql(db, ctx, SQLITE_ERROR);
    int64_t total_cnt = sqlite3_column_int64(stmt, 0);
    int64_t total_score = sqlite3_column_int64(stmt, 1);
    sqlite3_finalize(stmt);

    if (cnt500 != 500 || sum500 != 751250 || total_cnt != 2000 || total_score != 1499000) {
        char buf[160];
        snprintf(buf, sizeof(buf), "got 500=(%lld,%lld) all=(%lld,%lld)",
                 (long long)cnt500, (long long)sum500, (long long)total_cnt, (long long)total_score);
        die_assert(ctx, buf);
    }
    verify_integrity_ok(db, ctx);
}

static void verify_delete_500_state(sqlite3 *db, const char *ctx) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(
        db, "SELECT COUNT(*), MIN(id), MAX(id), SUM(score) FROM items;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    if (sqlite3_step(stmt) != SQLITE_ROW) die_sql(db, ctx, SQLITE_ERROR);
    int64_t cnt = sqlite3_column_int64(stmt, 0);
    int64_t min_id = sqlite3_column_int64(stmt, 1);
    int64_t max_id = sqlite3_column_int64(stmt, 2);
    int64_t sum_score = sqlite3_column_int64(stmt, 3);
    sqlite3_finalize(stmt);

    if (cnt != 1500 || min_id != 501 || max_id != 2000 || sum_score != 747750) {
        char buf[160];
        snprintf(buf, sizeof(buf), "got (%lld, %lld, %lld, %lld)",
                 (long long)cnt, (long long)min_id, (long long)max_id, (long long)sum_score);
        die_assert(ctx, buf);
    }
    verify_integrity_ok(db, ctx);
}

static void verify_create_index_state(sqlite3 *db, const char *ctx) {
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(
        db,
        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND name = 'idx_items_cat_score';",
        -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    if (sqlite3_step(stmt) != SQLITE_ROW) die_sql(db, ctx, SQLITE_ERROR);
    int64_t schema_cnt = sqlite3_column_int64(stmt, 0);
    sqlite3_finalize(stmt);
    if (schema_cnt != 1) die_assert(ctx, "idx_items_cat_score missing from sqlite_schema");

    int found_in_list = 0;
    rc = sqlite3_prepare_v2(db, "PRAGMA index_list(items);", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const unsigned char *nm = sqlite3_column_text(stmt, 1);
        if (nm && strcmp((const char *)nm, "idx_items_cat_score") == 0) {
            found_in_list = 1;
        }
    }
    sqlite3_finalize(stmt);
    if (!found_in_list) die_assert(ctx, "idx_items_cat_score missing from PRAGMA index_list");

    rc = sqlite3_prepare_v2(
        db,
        "SELECT COUNT(*), SUM(id), SUM(score) FROM items WHERE category_id = 5 AND score >= 500;",
        -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    if (sqlite3_step(stmt) != SQLITE_ROW) die_sql(db, ctx, SQLITE_ERROR);
    int64_t cnt = sqlite3_column_int64(stmt, 0);
    int64_t sum_id = sqlite3_column_int64(stmt, 1);
    int64_t sum_score = sqlite3_column_int64(stmt, 2);
    sqlite3_finalize(stmt);
    if (cnt != 50 || sum_id != 49200 || sum_score != 37400) {
        char buf[160];
        snprintf(buf, sizeof(buf), "indexed lookup got (%lld, %lld, %lld)",
                 (long long)cnt, (long long)sum_id, (long long)sum_score);
        die_assert(ctx, buf);
    }
    verify_integrity_ok(db, ctx);
}

static void verify_vacuum_state(sqlite3 *db, const char *db_path, uint64_t pre_size, int64_t pre_pages, const char *ctx) {
    int64_t post_freelist = query_single_i64(db, "PRAGMA freelist_count;");
    if (post_freelist != 0) die_assert(ctx, "PRAGMA freelist_count != 0 after VACUUM");

    int64_t post_pages = query_single_i64(db, "PRAGMA page_count;");
    if (post_pages <= 0 || post_pages >= pre_pages) {
        char buf[160];
        snprintf(buf, sizeof(buf), "page_count did not shrink: pre=%lld post=%lld",
                 (long long)pre_pages, (long long)post_pages);
        die_assert(ctx, buf);
    }

    if (!g_is_wal) {
        uint64_t post_size = get_file_size_bytes(db_path);
        if (post_size == 0 || post_size >= pre_size) {
            char buf[160];
            snprintf(buf, sizeof(buf), "file did not shrink: pre=%llu post=%llu",
                     (unsigned long long)pre_size, (unsigned long long)post_size);
            die_assert(ctx, buf);
        }
    }

    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(
        db, "SELECT COUNT(*), MIN(id), MAX(id), SUM(id), SUM(score) FROM items;", -1, &stmt, NULL);
    if (rc != SQLITE_OK) die_sql(db, ctx, rc);
    if (sqlite3_step(stmt) != SQLITE_ROW) die_sql(db, ctx, SQLITE_ERROR);
    int64_t cnt = sqlite3_column_int64(stmt, 0);
    int64_t min_id = sqlite3_column_int64(stmt, 1);
    int64_t max_id = sqlite3_column_int64(stmt, 2);
    int64_t sum_id = sqlite3_column_int64(stmt, 3);
    int64_t sum_score = sqlite3_column_int64(stmt, 4);
    sqlite3_finalize(stmt);

    if (cnt != 1000 || min_id != 1001 || max_id != 2000 || sum_id != 1500500 || sum_score != 499500) {
        char buf[160];
        snprintf(buf, sizeof(buf), "rows after VACUUM got (%lld, %lld, %lld, %lld, %lld)",
                 (long long)cnt, (long long)min_id, (long long)max_id,
                 (long long)sum_id, (long long)sum_score);
        die_assert(ctx, buf);
    }
    verify_integrity_ok(db, ctx);
}

static double run_fresh_db_workload(WorkloadKind kind, int seq, const char *adhoc_sql, char *check_summary, size_t check_cap) {
    char db_path[512];
    make_temp_db_path(db_path, sizeof(db_path), seq);
    remove_db_files(db_path);

    sqlite3 *db = NULL;
    int rc = sqlite3_open(db_path, &db);
    if (rc != SQLITE_OK) die_sql(db, "open", rc);

    setup_schema_a(db, workload_indexes(kind));
    if (kind == WK_UPDATE_500_2IDX || kind == WK_DELETE_500_2IDX) {
        seed_schema_a(db, 1);
    } else if (kind == WK_CREATE_INDEX_2000 || kind == WK_WAL_CHECKPOINT_TRUNCATE) {
        seed_schema_a(db, 0);
    } else if (kind == WK_VACUUM_AFTER_50PCT_DELETE) {
        seed_schema_a(db, 1);
        sqlite3_stmt *del = NULL;
        rc = sqlite3_prepare_v2(db, "DELETE FROM items WHERE id <= ?1;", -1, &del, NULL);
        if (rc != SQLITE_OK) die_sql(db, "prepare 50pct delete", rc);
        sqlite3_bind_int64(del, 1, VACUUM_DELETE_CUTOFF);
        exec_sql(db, "BEGIN;");
        if (sqlite3_step(del) != SQLITE_DONE) die_sql(db, "step 50pct delete", rc);
        sqlite3_reset(del);
        exec_sql(db, "COMMIT;");
        sqlite3_finalize(del);
    }

    uint64_t pre_vacuum_bytes = 0;
    int64_t pre_vacuum_pages = 0;
    int64_t pre_vacuum_freelist = 0;
    if (kind == WK_VACUUM_AFTER_50PCT_DELETE) {
        pre_vacuum_bytes = get_file_size_bytes(db_path);
        pre_vacuum_pages = query_single_i64(db, "PRAGMA page_count;");
        pre_vacuum_freelist = query_single_i64(db, "PRAGMA freelist_count;");
        if (pre_vacuum_freelist <= 0) {
            die_assert("vacuum_pre", "expected freelist_count > 0 after 50% delete");
        }
    }

    double t0 = 0.0, t1 = 0.0;
    if (kind == WK_ADHOC_2IDX) {
        t0 = now_ns();
        exec_sql(db, adhoc_sql);
        t1 = now_ns();
        verify_insert_2000_state(db, workload_name(kind));
        snprintf(check_summary, check_cap, "rows=2000 integrity=ok");
    } else if (kind == WK_PREPARED_BATCH_2IDX || kind == WK_PREPARED_0IDX ||
               kind == WK_PREPARED_1IDX || kind == WK_PREPARED_2IDX) {
        t0 = now_ns();
        run_prepared_inserts_a(db);
        t1 = now_ns();
        verify_insert_2000_state(db, workload_name(kind));
        snprintf(check_summary, check_cap, "rows=2000 integrity=ok");
    } else if (kind == WK_UPDATE_500_2IDX) {
        sqlite3_stmt *stmt = NULL;
        t0 = now_ns();
        rc = sqlite3_prepare_v2(
            db, "UPDATE items SET score = score + ?1 WHERE id <= ?2;", -1, &stmt, NULL);
        if (rc != SQLITE_OK) die_sql(db, "prepare update", rc);
        sqlite3_bind_int64(stmt, 1, 1000);
        sqlite3_bind_int64(stmt, 2, MUTATE_CUTOFF);
        exec_sql(db, "BEGIN;");
        rc = sqlite3_step(stmt);
        if (rc != SQLITE_DONE) die_sql(db, "step update", rc);
        sqlite3_reset(stmt);
        exec_sql(db, "COMMIT;");
        sqlite3_finalize(stmt);
        t1 = now_ns();
        verify_update_500_state(db, workload_name(kind));
        snprintf(check_summary, check_cap, "rows=2000 sum_score=1499000 integrity=ok");
    } else if (kind == WK_DELETE_500_2IDX) {
        sqlite3_stmt *stmt = NULL;
        t0 = now_ns();
        rc = sqlite3_prepare_v2(
            db, "DELETE FROM items WHERE id <= ?1;", -1, &stmt, NULL);
        if (rc != SQLITE_OK) die_sql(db, "prepare delete", rc);
        sqlite3_bind_int64(stmt, 1, MUTATE_CUTOFF);
        exec_sql(db, "BEGIN;");
        rc = sqlite3_step(stmt);
        if (rc != SQLITE_DONE) die_sql(db, "step delete", rc);
        sqlite3_reset(stmt);
        exec_sql(db, "COMMIT;");
        sqlite3_finalize(stmt);
        t1 = now_ns();
        verify_delete_500_state(db, workload_name(kind));
        snprintf(check_summary, check_cap, "rows=1500 sum_score=747750 integrity=ok");
    } else if (kind == WK_CREATE_INDEX_2000) {
        t0 = now_ns();
        exec_sql(db, "CREATE INDEX idx_items_cat_score ON items (category_id, score);");
        t1 = now_ns();
        verify_create_index_state(db, workload_name(kind));
        snprintf(check_summary, check_cap, "idx=ok lookup=(50,49200,37400) integrity=ok");
    } else if (kind == WK_VACUUM_AFTER_50PCT_DELETE) {
        t0 = now_ns();
        exec_sql(db, "VACUUM;");
        t1 = now_ns();
        verify_vacuum_state(db, db_path, pre_vacuum_bytes, pre_vacuum_pages, workload_name(kind));
        verify_journal_mode(db, workload_name(kind));
        int64_t post_pages = query_single_i64(db, "PRAGMA page_count;");
        snprintf(check_summary, check_cap, "freelist=%lld->0 pages=%lld->%lld rows=1000 integrity=ok",
                 (long long)pre_vacuum_freelist,
                 (long long)pre_vacuum_pages,
                 (long long)post_pages);
    } else if (kind == WK_WAL_CHECKPOINT_TRUNCATE) {
        sqlite3_stmt *ckpt = NULL;
        rc = sqlite3_prepare_v2(db, "PRAGMA wal_checkpoint(TRUNCATE);", -1, &ckpt, NULL);
        if (rc != SQLITE_OK) die_sql(db, "prepare wal_checkpoint", rc);
        t0 = now_ns();
        rc = sqlite3_step(ckpt);
        t1 = now_ns();
        if (rc != SQLITE_ROW) die_sql(db, "step wal_checkpoint", rc);
        int64_t busy = sqlite3_column_int64(ckpt, 0);
        int64_t log_f = sqlite3_column_int64(ckpt, 1);
        int64_t ckpt_f = sqlite3_column_int64(ckpt, 2);
        sqlite3_finalize(ckpt);
        if (busy != 0 || log_f != 0 || ckpt_f != 0) {
            char buf[160];
            snprintf(buf, sizeof(buf), "expected (0,0,0), got (%lld,%lld,%lld)",
                     (long long)busy, (long long)log_f, (long long)ckpt_f);
            die_assert(workload_name(kind), buf);
        }
        char wal_path[560];
        snprintf(wal_path, sizeof(wal_path), "%s-wal", db_path);
        uint64_t wal_len = get_file_size_bytes(wal_path);
        if (wal_len != 0) {
            die_assert(workload_name(kind), "expected wal_len == 0 after TRUNCATE");
        }
        verify_insert_2000_state(db, workload_name(kind));
        verify_journal_mode(db, workload_name(kind));
        snprintf(check_summary, check_cap, "ckpt=(0,0,0) wal_len=0 rows=2000 integrity=ok");
    }

    sqlite3_close(db);
    remove_db_files(db_path);
    return (t1 - t0) / 1e6;
}

static StatsSummary run_read_workload(
    sqlite3 *db,
    WorkloadKind kind,
    char *check_summary,
    size_t check_cap
) {
    sqlite3_stmt *stmt = NULL;
    int rc = SQLITE_OK;
    if (kind == WK_POINT_X200_AUTOCOMMIT || kind == WK_POINT_X1000_IN_TX) {
        rc = sqlite3_prepare_v2(db, "SELECT id, k FROM items WHERE k = ?1;", -1, &stmt, NULL);
    } else if (kind == WK_TABLE_SCAN_COUNT) {
        rc = sqlite3_prepare_v2(
            db, "SELECT COUNT(*), SUM(val) FROM items WHERE val >= 250.0;", -1, &stmt, NULL);
    } else if (kind == WK_INDEXED_RANGE_BETWEEN) {
        rc = sqlite3_prepare_v2(
            db, "SELECT id, k FROM items WHERE k BETWEEN 400 AND 700;", -1, &stmt, NULL);
    } else if (kind == WK_INNER_JOIN_INDEXED) {
        rc = sqlite3_prepare_v2(
            db,
            "SELECT COUNT(*) FROM items i INNER JOIN categories c ON c.id = i.cat_id WHERE c.code = 'C05';",
            -1, &stmt, NULL);
    } else if (kind == WK_AGGREGATE_GROUP_BY) {
        rc = sqlite3_prepare_v2(
            db,
            "SELECT cat_id, COUNT(*), SUM(val), AVG(val) FROM items GROUP BY cat_id ORDER BY cat_id;",
            -1, &stmt, NULL);
    }
    if (rc != SQLITE_OK) die_sql(db, workload_name(kind), rc);

    double times[MEASURED_RUNS];
    for (int iter = 0; iter < WARMUP_RUNS + MEASURED_RUNS; iter++) {
        int64_t row_cnt = 0;
        int64_t chk_a = 0;
        int64_t chk_b = 0;
        double dbl_a = 0.0;
        double dbl_b = 0.0;

        double t0 = now_ns();
        if (kind == WK_POINT_X200_AUTOCOMMIT) {
            for (int i = 0; i < 200; i++) {
                int64_t k = (int64_t)((i * 17) % 1000);
                sqlite3_bind_int64(stmt, 1, k);
                while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                    row_cnt++;
                    chk_a += sqlite3_column_int64(stmt, 0);
                    chk_b += sqlite3_column_int64(stmt, 1);
                }
                if (rc != SQLITE_DONE) die_sql(db, "step point_x200", rc);
                sqlite3_reset(stmt);
            }
        } else if (kind == WK_POINT_X1000_IN_TX) {
            exec_sql(db, "BEGIN;");
            for (int i = 0; i < 1000; i++) {
                int64_t k = (int64_t)((i * 17) % 1000);
                sqlite3_bind_int64(stmt, 1, k);
                while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                    row_cnt++;
                    chk_a += sqlite3_column_int64(stmt, 0);
                    chk_b += sqlite3_column_int64(stmt, 1);
                }
                if (rc != SQLITE_DONE) die_sql(db, "step point_x1000", rc);
                sqlite3_reset(stmt);
            }
            exec_sql(db, "COMMIT;");
        } else if (kind == WK_TABLE_SCAN_COUNT) {
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                row_cnt++;
                chk_a = sqlite3_column_int64(stmt, 0);
                dbl_a = sqlite3_column_double(stmt, 1);
            }
            if (rc != SQLITE_DONE) die_sql(db, "step scan", rc);
            sqlite3_reset(stmt);
        } else if (kind == WK_INDEXED_RANGE_BETWEEN) {
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                row_cnt++;
                chk_a += sqlite3_column_int64(stmt, 0);
                chk_b += sqlite3_column_int64(stmt, 1);
            }
            if (rc != SQLITE_DONE) die_sql(db, "step range", rc);
            sqlite3_reset(stmt);
        } else if (kind == WK_INNER_JOIN_INDEXED) {
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                row_cnt++;
                chk_a = sqlite3_column_int64(stmt, 0);
            }
            if (rc != SQLITE_DONE) die_sql(db, "step join", rc);
            sqlite3_reset(stmt);
        } else if (kind == WK_AGGREGATE_GROUP_BY) {
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                row_cnt++;
                chk_a += sqlite3_column_int64(stmt, 0);
                chk_b += sqlite3_column_int64(stmt, 1);
                dbl_a += sqlite3_column_double(stmt, 2);
                dbl_b += sqlite3_column_double(stmt, 3);
            }
            if (rc != SQLITE_DONE) die_sql(db, "step agg", rc);
            sqlite3_reset(stmt);
        }
        double t1 = now_ns();

        if (kind == WK_POINT_X200_AUTOCOMMIT) {
            if (row_cnt != 400 || chk_a != 397800 || chk_b != 184600) {
                die_assert("prepared_indexed_point_x200", "checksum mismatch");
            }
            snprintf(check_summary, check_cap, "rows=%lld sum_id=%lld sum_k=%lld",
                     (long long)row_cnt, (long long)chk_a, (long long)chk_b);
        } else if (kind == WK_POINT_X1000_IN_TX) {
            if (row_cnt != 2000 || chk_a != 2001000 || chk_b != 999000) {
                die_assert("prepared_point_x1000_in_tx", "checksum mismatch");
            }
            snprintf(check_summary, check_cap, "rows=%lld sum_id=%lld sum_k=%lld",
                     (long long)row_cnt, (long long)chk_a, (long long)chk_b);
        } else if (kind == WK_TABLE_SCAN_COUNT) {
            if (row_cnt != 1 || chk_a != 1332 || fabs(dbl_a - 665334.0) > 1e-6) {
                die_assert("table_scan_count", "checksum mismatch");
            }
            snprintf(check_summary, check_cap, "cnt=%lld sum_val=%.1f",
                     (long long)chk_a, dbl_a);
        } else if (kind == WK_INDEXED_RANGE_BETWEEN) {
            if (row_cnt != 602 || chk_a != 599300 || chk_b != 331100) {
                die_assert("indexed_range_between", "checksum mismatch");
            }
            snprintf(check_summary, check_cap, "rows=%lld sum_id=%lld sum_k=%lld",
                     (long long)row_cnt, (long long)chk_a, (long long)chk_b);
        } else if (kind == WK_INNER_JOIN_INDEXED) {
            if (row_cnt != 1 || chk_a != 80) {
                die_assert("inner_join_indexed", "checksum mismatch");
            }
            snprintf(check_summary, check_cap, "cnt=%lld", (long long)chk_a);
        } else if (kind == WK_AGGREGATE_GROUP_BY) {
            if (row_cnt != 25 || chk_a != 325 || chk_b != 2000 || fabs(dbl_a - 748500.0) > 1e-6 || fabs(dbl_b - 9356.25) > 1e-6) {
                die_assert("aggregate_group_by", "checksum mismatch");
            }
            snprintf(check_summary, check_cap, "groups=%lld sum_cnt=%lld sum_val=%.1f sum_avg=%.3f",
                     (long long)row_cnt, (long long)chk_b, dbl_a, dbl_b);
        }

        if (iter >= WARMUP_RUNS) {
            times[iter - WARMUP_RUNS] = (t1 - t0) / 1e6;
        }
    }

    sqlite3_finalize(stmt);
    return summarize_sorted_11(times);
}

int main(int argc, char **argv) {
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--journal-mode") == 0 && i + 1 < argc) {
            i++;
            if (strcmp(argv[i], "wal") == 0 || strcmp(argv[i], "WAL") == 0) {
                g_is_wal = 1;
            } else if (strcmp(argv[i], "delete") == 0 || strcmp(argv[i], "DELETE") == 0) {
                g_is_wal = 0;
            } else {
                fprintf(stderr, "Unknown --journal-mode: %s\n", argv[i]);
                return 1;
            }
        } else if (strcmp(argv[i], "--synchronous") == 0 && i + 1 < argc) {
            i++;
            if (strcmp(argv[i], "normal") == 0 || strcmp(argv[i], "NORMAL") == 0) {
                g_sync_normal = 1;
            } else if (strcmp(argv[i], "full") == 0 || strcmp(argv[i], "FULL") == 0) {
                g_sync_normal = 0;
            } else {
                fprintf(stderr, "Unknown --synchronous: %s\n", argv[i]);
                return 1;
            }
        } else {
            fprintf(stderr, "Unknown argument: %s\n", argv[i]);
            return 1;
        }
    }

    char *adhoc_sql = build_adhoc_sql();
    printf("SQLite %s C API v0.4.0 Scorecard (page_size=4096, journal_mode=%s, synchronous=%s%s)\n",
           sqlite3_libversion(),
           g_is_wal ? "WAL" : "DELETE",
           g_sync_normal ? "NORMAL" : "FULL",
           g_is_wal ? ", wal_autocheckpoint=1000" : "");
    printf("warmup=%d, measured=%d (sorted[0]=min, sorted[2]=Q1, sorted[5]=median, sorted[8]=Q3, sorted[10]=max, IQR=Q3-Q1)\n\n",
           WARMUP_RUNS, MEASURED_RUNS);
    printf("%-28s %9s %9s %9s %9s %9s %9s  %s\n",
           "Workload", "Median ms", "Min ms", "Max ms", "IQR ms", "Q1 ms", "Q3 ms", "Verification");
    printf("-------------------------------------------------------------------------------------------------------------\n");

    char read_db_path[512];
    make_temp_db_path(read_db_path, sizeof(read_db_path), 999999);
    remove_db_files(read_db_path);
    sqlite3 *read_db = NULL;
    if (sqlite3_open(read_db_path, &read_db) != SQLITE_OK) die_sql(read_db, "open read_db", SQLITE_ERROR);
    setup_and_seed_schema_b(read_db);
    verify_integrity_ok(read_db, "schema_b_seed");

    int seq = 0;
    int wk_limit = g_is_wal ? WK_COUNT : WK_WAL_CHECKPOINT_TRUNCATE;
    for (int k = 0; k < wk_limit; k++) {
        WorkloadKind kind = (WorkloadKind)k;
        char verify_buf[160] = {0};
        StatsSummary s;
        if (kind >= WK_POINT_X200_AUTOCOMMIT && kind <= WK_AGGREGATE_GROUP_BY) {
            s = run_read_workload(read_db, kind, verify_buf, sizeof(verify_buf));
        } else {
            double times[MEASURED_RUNS];
            for (int w = 0; w < WARMUP_RUNS; w++) {
                (void)run_fresh_db_workload(kind, seq++, adhoc_sql, verify_buf, sizeof(verify_buf));
            }
            for (int r = 0; r < MEASURED_RUNS; r++) {
                times[r] = run_fresh_db_workload(kind, seq++, adhoc_sql, verify_buf, sizeof(verify_buf));
            }
            s = summarize_sorted_11(times);
        }
        printf("%-28s %9.3f %9.3f %9.3f %9.3f %9.3f %9.3f  %s\n",
               workload_name(kind),
               s.median_ms, s.min_ms, s.max_ms, s.iqr_ms, s.q1_ms, s.q3_ms, verify_buf);
    }

    sqlite3_close(read_db);
    remove_db_files(read_db_path);
    free(adhoc_sql);
    return 0;
}
