use std::{env, fs, path::PathBuf, process::Command};
pub struct Scratch(pub PathBuf);
impl Scratch {
    pub fn new(n: usize) -> Self {
        let path = env::temp_dir().join(format!(
            "slt-{}-{n}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
pub fn pinned() -> Option<PathBuf> {
    let bin = PathBuf::from(env::var_os("SQLITE3_BIN").unwrap_or_else(|| "sqlite3".into()));
    if Command::new(&bin)
        .arg("-version")
        .output()
        .is_ok_and(|o| o.status.success() && o.stdout.starts_with(b"3.54.1 "))
    {
        return Some(bin);
    }
    assert!(
        env::var("SQLITE_RS_REQUIRE_ORACLE").as_deref() != Ok("1")
            && env::var("CI").as_deref() != Ok("true"),
        "SQLite 3.54.1 required"
    );
    eprintln!("SQLite 3.54.1 unavailable, omitting reference run");
    None
}
