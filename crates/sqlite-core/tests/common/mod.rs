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
                    return unwrap_chocolatey_shim(candidate);
                }
            }
        }
    }

    build_dir.join(candidates[0])
}

fn unwrap_chocolatey_shim(candidate: PathBuf) -> PathBuf {
    #[cfg(windows)]
    {
        let normalized = candidate.to_string_lossy().to_ascii_lowercase();
        if normalized.ends_with(r"\chocolatey\bin\sqlite3.exe")
            && let Some(choco_root) = candidate.parent().and_then(Path::parent)
        {
            let lib_dir = choco_root.join("lib");
            if let Some(real_exe) = find_file_recursive(&lib_dir, "sqlite3.exe", 4) {
                return real_exe;
            }
        }
    }
    candidate
}

#[cfg(windows)]
fn find_file_recursive(dir: &Path, target_name: &str, max_depth: usize) -> Option<PathBuf> {
    if max_depth == 0 {
        return None;
    }
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file()
            && path
                .file_name()
                .is_some_and(|n| n.eq_ignore_ascii_case(target_name))
        {
            return Some(path);
        }
        if path.is_dir()
            && let Some(found) = find_file_recursive(&path, target_name, max_depth - 1)
        {
            return Some(found);
        }
    }
    None
}
