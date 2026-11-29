/*
 * Apples-to-apples SQLite 3.55.0 C API write-path benchmark for Milestone N3.3.
 *
 * Uses prepared statements via sqlite3_prepare_v2 / sqlite3_bind_* / sqlite3_step /
 * sqlite3_reset with identical schema, PRAGMA page_size=4096,
 * PRAGMA journal_mode=DELETE, PRAGMA synchronous=FULL, and explicit BEGIN..COMMIT
 * transaction boundaries matching crates/sqlite-core/examples/profile_insert.rs.
 */

#include "sqlite3.h"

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
#else
#include <time.h>
#include <unistd.h>
static double now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1e9 + (double)ts.tv_nsec;
}
#endif

#define ROW_COUNT 2000
#define MUTATE_CUTOFF 500
#define WARMUP_RUNS 2
#define MEASURED_RUNS 7

typedef enum {
    WK_ADHOC_2IDX = 0,
    WK_PREPARED_BATCH_2IDX,
    WK_PREPARED_0IDX,
    WK_PREPARED_1IDX,
    WK_PREPARED_2IDX,
    WK_UPDATE_500_2IDX,
    WK_DELETE_500_2IDX,
    WK_COUNT
} WorkloadKind;

static const char *workload_name(WorkloadKind kind) {
    switch (kind) {
        case WK_ADHOC_2IDX: return "batch_insert_2000";
        case WK_PREPARED_BATCH_2IDX: return "prepared_batch_insert_2000";
        case WK_PREPARED_0IDX: return "prepared_insert_2000_0idx";
        case WK_PREPARED_1IDX: return "prepared_insert_2000_1idx";
        case WK_PREPARED_2IDX: return "prepared_insert_2000_2idx";
        case WK_UPDATE_500_2IDX: return "prepared_update_500_indexed";
        case WK_DELETE_500_2IDX: return "prepared_delete_500_indexed";
        default: return "unknown";
    }
}

static int workload_indexes(WorkloadKind kind) {
    switch (kind) {
        case WK_PREPARED_0IDX: return 0;
        case WK_PREPARED_1IDX: return 1;
        default: return 2;
    }
}

static void die_sql(sqlite3 *db, const char *ctx, int rc) {
    fprintf(stderr, "SQLite error (%s): rc=%d msg=%s\n",
            ctx, rc, db ? sqlite3_errmsg(db) : "no db");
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

static void setup_schema(sqlite3 *db, int index_count) {
    exec_sql(db,
             "PRAGMA page_size = 4096;"
             "PRAGMA journal_mode = DELETE;"
             "PRAGMA synchronous = FULL;");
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

static void run_prepared_inserts(sqlite3 *db) {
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

static void seed_rows(sqlite3 *db) {
    run_prepared_inserts(db);
    exec_sql(db, "ANALYZE;");
}

static void make_temp_db_path(char *out, size_t cap, int id) {
#ifdef _WIN32
    char tmp_dir[MAX_PATH];
    DWORD len = GetTempPathA((DWORD)sizeof(tmp_dir), tmp_dir);
    if (len == 0 || len >= sizeof(tmp_dir)) {
        snprintf(tmp_dir, sizeof(tmp_dir), ".");
    }
    snprintf(out, cap, "%ssqlite_c_n33_%lu_%d.db",
             tmp_dir, (unsigned long)GetCurrentProcessId(), id);
#else
    snprintf(out, cap, "/tmp/sqlite_c_n33_%d_%d.db", (int)getpid(), id);
#endif
}

static void remove_db_files(const char *path) {
    char journal[560];
    snprintf(journal, sizeof(journal), "%s-journal", path);
    remove(journal);
    remove(path);
}

static int cmp_double(const void *a, const void *b) {
    double da = *(const double *)a;
    double db = *(const double *)b;
    return (da > db) - (da < db);
}

static double run_one(WorkloadKind kind, int seq, const char *adhoc_sql) {
    char db_path[512];
    make_temp_db_path(db_path, sizeof(db_path), seq);
    remove_db_files(db_path);

    sqlite3 *db = NULL;
    int rc = sqlite3_open(db_path, &db);
    if (rc != SQLITE_OK) die_sql(db, "open", rc);

    setup_schema(db, workload_indexes(kind));
    if (kind == WK_UPDATE_500_2IDX || kind == WK_DELETE_500_2IDX) {
        seed_rows(db);
    }

    double t0 = 0.0, t1 = 0.0;
    if (kind == WK_ADHOC_2IDX) {
        t0 = now_ns();
        exec_sql(db, adhoc_sql);
        t1 = now_ns();
    } else if (kind == WK_PREPARED_BATCH_2IDX || kind == WK_PREPARED_0IDX ||
               kind == WK_PREPARED_1IDX || kind == WK_PREPARED_2IDX) {
        t0 = now_ns();
        run_prepared_inserts(db);
        t1 = now_ns();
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
    }

    sqlite3_close(db);
    remove_db_files(db_path);
    return (t1 - t0) / 1e6;
}

int main(void) {
    char *adhoc_sql = build_adhoc_sql();
    printf("SQLite %s C API Benchmark (page_size=4096, journal_mode=DELETE, synchronous=FULL)\n",
           sqlite3_libversion());
    printf("warmup=%d, measured=%d, fresh_db_per_run=true\n\n", WARMUP_RUNS, MEASURED_RUNS);
    printf("%-28s %9s %9s %9s\n", "Workload", "Median ms", "Min ms", "P95 ms");
    printf("-----------------------------------------------------------\n");

    int seq = 0;
    for (int k = 0; k < WK_COUNT; k++) {
        WorkloadKind kind = (WorkloadKind)k;
        double times[MEASURED_RUNS];
        for (int w = 0; w < WARMUP_RUNS; w++) {
            (void)run_one(kind, seq++, adhoc_sql);
        }
        for (int r = 0; r < MEASURED_RUNS; r++) {
            times[r] = run_one(kind, seq++, adhoc_sql);
        }
        qsort(times, MEASURED_RUNS, sizeof(double), cmp_double);
        double med = times[MEASURED_RUNS / 2];
        double min = times[0];
        double p95 = times[MEASURED_RUNS - 1];
        printf("%-28s %9.3f %9.3f %9.3f\n", workload_name(kind), med, min, p95);
    }

    free(adhoc_sql);
    return 0;
}
