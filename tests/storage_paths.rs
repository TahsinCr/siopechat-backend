//! AppPaths safety, atomic_write_private, BoundedLruCache, and TtlCache invariants.

use std::time::Duration;

use siopechat_backend::paths::{atomic_write_private, safe_join, AppPaths};
use siopechat_backend::storage::{BoundedLruCache, TtlCache};

#[test]
fn paths_safe_join_atomic_write_and_caches() {
    let dir = tempfile::tempdir().unwrap();
    let paths = AppPaths::resolve(Some(dir.path()));
    paths.ensure().unwrap();
    assert!(paths.db_path.starts_with(dir.path()));
    assert!(paths.downloads_dir.is_dir());

    // safe_join neutralizes directory traversal and keeps outputs inside base dir.
    let escaped = safe_join(&paths.downloads_dir, "../escape.txt").unwrap();
    assert_eq!(escaped.parent(), Some(paths.downloads_dir.as_path()));
    assert!(!escaped
        .file_name()
        .unwrap()
        .to_string_lossy()
        .contains(".."));
    assert!(safe_join(&paths.downloads_dir, "ok.txt").is_ok());

    let target = paths.config_dir.join("secret.bin");
    atomic_write_private(&target, b"abc").unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"abc");

    // Bounded LRU evicts least recently used entry.
    let mut lru = BoundedLruCache::new(2);
    lru.put("a", 1);
    lru.put("b", 2);
    assert_eq!(lru.get(&"a"), Some(&1));
    lru.put("c", 3);
    assert!(lru.get(&"b").is_none());
    assert_eq!(lru.get(&"a"), Some(&1));
    assert_eq!(lru.get(&"c"), Some(&3));

    // TTL cache expires cleanly.
    let mut ttl = TtlCache::new(Duration::from_millis(20));
    ttl.put("k", 42);
    assert_eq!(ttl.get(&"k"), Some(42));
    std::thread::sleep(Duration::from_millis(35));
    assert!(ttl.get(&"k").is_none());
}
