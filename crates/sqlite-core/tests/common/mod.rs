//! Cross-platform helper for locating the SQLite 3.x reference oracle CLI in tests.

use std::path::{Path, PathBuf};

/// Resolves the `sqlite3` reference executable path across Windows, Linux, and macOS.
///
/// Search order:
/// 1. `SQLITE3_BIN` environment variable (if set and non-empty).
/// 2. Bundled `upstream/sqlite-build/sqlite3` or `sqlite3.exe`.
/// 3. `sqlite3` / `sqlite3.exe` discovered on `PATH`.
#[must_use]
pub fn resolve_sqlite3_bin() -> PathBuf {
    if let Ok(explicit) = std::env::var("SQLITE3_BIN")
        && !explicit.trim().is_empty()
    {
        return PathBuf::from(explicit);
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root should resolve");

    let build_dir = root.join("upstream/sqlite-build");
    let candidates = if cfg!(windows) {
        ["sqlite3.exe", "sqlite3"]
    } else {
        ["sqlite3", "sqlite3.exe"]
    };

    for name in candidates {
        let candidate = build_dir.join(name);
        if candidate.is_file() {
            return candidate;
        }
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            for name in candidates {
                let candidate = dir.join(name);
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
    }

    build_dir.join(candidates[0])
}
