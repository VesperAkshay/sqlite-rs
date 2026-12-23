//! Command-line binary entry point for `sqlite-rs-cli`.
#![forbid(unsafe_code)]

fn main() {
    let code = sqlite_cli::run_from_env();
    if code != 0 {
        std::process::exit(code);
    }
}
