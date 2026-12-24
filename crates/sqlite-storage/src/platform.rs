/// Host services for SQL time functions, random values and WAL generation.
pub trait PlatformHooks: std::fmt::Debug + Send + Sync {
    /// UTC milliseconds since the Unix epoch.
    fn now_unix_millis(&self) -> i64;
    /// Fill the destination with random bytes.
    fn fill_random_bytes(&self, out: &mut [u8]);
}
/// Native wall clock and standard-library seeded non-cryptographic randomness.
/// On bare WebAssembly supply host hooks for a real clock and entropy.
#[derive(Debug)]
pub struct StdPlatformHooks;
impl PlatformHooks for StdPlatformHooks {
    fn now_unix_millis(&self) -> i64 {
        #[cfg(not(target_arch = "wasm32"))]
        {
            use std::time::{SystemTime, UNIX_EPOCH};
            SystemTime::now().duration_since(UNIX_EPOCH).map_or_else(
                |e| -i64::try_from(e.duration().as_millis()).unwrap_or(i64::MAX),
                |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
            )
        }
        #[cfg(target_arch = "wasm32")]
        {
            0
        }
    }
    fn fill_random_bytes(&self, out: &mut [u8]) {
        use std::hash::{BuildHasher, RandomState};
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let state = RandomState::new();
        for buf in out.chunks_mut(8) {
            let bytes = state
                .hash_one(SEQ.fetch_add(1, Ordering::Relaxed))
                .to_le_bytes();
            buf.copy_from_slice(&bytes[..buf.len()]);
        }
    }
}
