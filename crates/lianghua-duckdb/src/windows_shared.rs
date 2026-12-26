use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, Weak},
    time::{Duration, Instant},
};

use crate::{Config, Connection};

const RO_TO_RW_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// 剥离 Windows `fs::canonicalize` 产生的 `\\?\` / `\\?\UNC\` 扩展路径前缀。
/// DuckDB 打开文件、拼接 `.wal` 路径及 SQL `ATTACH` 语句均需要标准路径。
pub fn strip_windows_verbatim_prefix(path: PathBuf) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path;
    };
    if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{unc}"));
    }
    if let Some(rest) = raw.strip_prefix(r"\\?\") {
        // 仅剥离常规盘符路径（如 `C:\...`），保留特殊设备路径。
        let bytes = rest.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return PathBuf::from(rest);
        }
    }
    path
}

fn is_memory_path(path: &Path) -> bool {
    let raw = path.as_os_str();
    raw.is_empty() || raw == ":memory:"
}

fn normalize_db_path(path: &Path) -> (PathBuf, String) {
    let open_path = strip_windows_verbatim_prefix(path.to_path_buf());
    let canonical = if let Ok(p) = std::fs::canonicalize(&open_path) {
        strip_windows_verbatim_prefix(p)
    } else if let (Some(parent), Some(name)) = (open_path.parent(), open_path.file_name()) {
        if !parent.as_os_str().is_empty() {
            if let Ok(canon_parent) = std::fs::canonicalize(parent) {
                strip_windows_verbatim_prefix(canon_parent).join(name)
            } else {
                absolutize(&open_path)
            }
        } else {
            absolutize(&open_path)
        }
    } else {
        absolutize(&open_path)
    };

    let key = normalize_registry_key(&canonical);
    (open_path, key)
}

fn absolutize(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| strip_windows_verbatim_prefix(cwd).join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    }
}

fn normalize_registry_key(path: &Path) -> String {
    let raw = path.to_string_lossy();
    #[cfg(target_os = "windows")]
    {
        raw.replace('/', "\\").to_lowercase()
    }
    #[cfg(not(target_os = "windows"))]
    {
        raw.into_owned()
    }
}

enum Entry {
    Opening,
    Active(Weak<SharedHandle>),
}

pub(crate) struct SharedHandle {
    primary: Mutex<Option<duckdb::Connection>>,
    read_only: bool,
    key: String,
    registry: Arc<SharedRegistry>,
}

impl std::fmt::Debug for SharedHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedHandle")
            .field("key", &self.key)
            .field("read_only", &self.read_only)
            .finish()
    }
}

impl SharedHandle {
    fn clone_conn(&self) -> duckdb::Result<duckdb::Connection> {
        let guard = self.primary.lock().unwrap_or_else(|e| e.into_inner());
        let conn = guard.as_ref().ok_or_else(|| {
            duckdb::Error::InvalidPath(PathBuf::from(format!(
                "shared duckdb handle already closed: {}",
                self.key
            )))
        })?;
        conn.try_clone()
    }
}

impl Drop for SharedHandle {
    fn drop(&mut self) {
        // 先彻底释放底层 DuckDB 主连接与操作系统文件句柄，再通知等待中的写请求。
        let primary = self
            .primary
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        drop(primary);

        let mut map = self
            .registry
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(Entry::Active(weak)) = map.get(&self.key) {
            if weak.strong_count() == 0 {
                map.remove(&self.key);
            }
        }
        self.registry.cv.notify_all();
    }
}

struct OpeningGuard<'a> {
    registry: &'a SharedRegistry,
    key: String,
    armed: bool,
}

impl Drop for OpeningGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut map = self
                .registry
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if matches!(map.get(&self.key), Some(Entry::Opening)) {
                map.remove(&self.key);
            }
            self.registry.cv.notify_all();
        }
    }
}

pub(crate) struct SharedRegistry {
    state: Mutex<HashMap<String, Entry>>,
    cv: Condvar,
}

impl SharedRegistry {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(HashMap::new()),
            cv: Condvar::new(),
        })
    }

    #[cfg(target_os = "windows")]
    pub(crate) fn global() -> &'static Arc<Self> {
        static GLOBAL: std::sync::OnceLock<Arc<SharedRegistry>> = std::sync::OnceLock::new();
        GLOBAL.get_or_init(Self::new)
    }

    pub(crate) fn open_with_flags(
        self: &Arc<Self>,
        path: &Path,
        config: Config,
    ) -> duckdb::Result<Connection> {
        if is_memory_path(path) {
            let inner = duckdb::Connection::open_with_flags(path, config.into_inner())?;
            return Ok(Connection::from_parts(inner, None));
        }

        let want_read_only = config.is_read_only();
        let (open_path, key) = normalize_db_path(path);
        let deadline = Instant::now() + RO_TO_RW_WAIT_TIMEOUT;

        let mut map = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            match map.get(&key) {
                Some(Entry::Opening) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        drop(map);
                        let inner =
                            duckdb::Connection::open_with_flags(&open_path, config.into_inner())?;
                        return Ok(Connection::from_parts(inner, None));
                    }
                    let (next_map, _) = self
                        .cv
                        .wait_timeout(map, remaining)
                        .unwrap_or_else(|e| e.into_inner());
                    map = next_map;
                }
                Some(Entry::Active(weak)) => {
                    if let Some(handle) = weak.upgrade() {
                        if !handle.read_only || want_read_only {
                            // 释放注册表锁后再克隆连接，避免持全局锁进入 C++ 引擎。
                            drop(map);
                            let inner = handle.clone_conn()?;
                            return Ok(Connection::from_parts(inner, Some(handle)));
                        }
                        // 当前仅有只读实例，而本次需要读写：释放本地 Arc 引用并等待只读连接关闭。
                        drop(handle);
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            drop(map);
                            let inner = duckdb::Connection::open_with_flags(
                                &open_path,
                                config.into_inner(),
                            )?;
                            return Ok(Connection::from_parts(inner, None));
                        }
                        let (next_map, _) = self
                            .cv
                            .wait_timeout(map, remaining)
                            .unwrap_or_else(|e| e.into_inner());
                        map = next_map;
                    } else {
                        // 最后一个 Arc 已归零，SharedHandle::drop 正在关闭句柄；等待其清理表项。
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            map.remove(&key);
                            continue;
                        }
                        let (next_map, _) = self
                            .cv
                            .wait_timeout(map, remaining)
                            .unwrap_or_else(|e| e.into_inner());
                        map = next_map;
                    }
                }
                None => {
                    map.insert(key.clone(), Entry::Opening);
                    drop(map);

                    let mut guard = OpeningGuard {
                        registry: self,
                        key: key.clone(),
                        armed: true,
                    };

                    let primary =
                        duckdb::Connection::open_with_flags(&open_path, config.into_inner())?;
                    let handle = Arc::new(SharedHandle {
                        primary: Mutex::new(Some(primary)),
                        read_only: want_read_only,
                        key: key.clone(),
                        registry: Arc::clone(self),
                    });
                    let cloned = handle.clone_conn()?;

                    {
                        let mut map = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        map.insert(key, Entry::Active(Arc::downgrade(&handle)));
                        guard.armed = false;
                        self.cv.notify_all();
                    }

                    return Ok(Connection::from_parts(cloned, Some(handle)));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use duckdb::AccessMode;

    fn unique_temp_db(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lianghua-duckdb-shared-{}-{}-{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("test.db")
    }

    #[test]
    fn strip_windows_verbatim_prefix_handles_drive_and_unc() {
        assert_eq!(
            strip_windows_verbatim_prefix(PathBuf::from(r"\\?\C:\data\stock_data.db")),
            PathBuf::from(r"C:\data\stock_data.db")
        );
        assert_eq!(
            strip_windows_verbatim_prefix(PathBuf::from(r"\\?\UNC\server\share\stock_data.db")),
            PathBuf::from(r"\\server\share\stock_data.db")
        );
        assert_eq!(
            strip_windows_verbatim_prefix(PathBuf::from("/tmp/stock_data.db")),
            PathBuf::from("/tmp/stock_data.db")
        );
    }

    #[test]
    fn reuses_rw_instance_for_concurrent_ro_and_rw_and_releases_on_drop() {
        let db_path = unique_temp_db("rw_reuse");
        let registry = SharedRegistry::new();

        {
            let rw1 = registry
                .open_with_flags(&db_path, Config::default())
                .unwrap();
            rw1.execute_batch("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (42);")
                .unwrap();

            let ro_cfg = Config::default().access_mode(AccessMode::ReadOnly).unwrap();
            let ro = registry.open_with_flags(&db_path, ro_cfg).unwrap();
            let rw2 = registry
                .open_with_flags(&db_path, Config::default())
                .unwrap();

            assert!(Arc::ptr_eq(
                rw1.shared_handle().unwrap(),
                ro.shared_handle().unwrap()
            ));
            assert!(Arc::ptr_eq(
                rw1.shared_handle().unwrap(),
                rw2.shared_handle().unwrap()
            ));

            let cloned = rw2.try_clone().unwrap();
            assert!(Arc::ptr_eq(
                rw1.shared_handle().unwrap(),
                cloned.shared_handle().unwrap()
            ));

            assert_eq!(
                ro.query_row("SELECT v FROM t", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                42
            );
        }

        // 所有连接释放后，注册表应立即清空，无残留句柄。
        assert!(registry.state.lock().unwrap().is_empty());

        let _ = std::fs::remove_dir_all(db_path.parent().unwrap());
    }

    #[test]
    fn rw_waits_for_ro_release_and_opens_cleanly() {
        let db_path = unique_temp_db("ro_to_rw");
        let registry = SharedRegistry::new();

        {
            let init = registry
                .open_with_flags(&db_path, Config::default())
                .unwrap();
            init.execute_batch("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (1);")
                .unwrap();
        }

        let ro_cfg = Config::default().access_mode(AccessMode::ReadOnly).unwrap();
        let ro = registry.open_with_flags(&db_path, ro_cfg).unwrap();
        assert_eq!(
            ro.query_row("SELECT v FROM t", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );

        let reg_clone = Arc::clone(&registry);
        let path_clone = db_path.clone();
        let writer = std::thread::spawn(move || {
            let rw = reg_clone
                .open_with_flags(&path_clone, Config::default())
                .unwrap();
            rw.execute("INSERT INTO t VALUES (2)", []).unwrap();
            rw.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))
                .unwrap()
        });

        std::thread::sleep(Duration::from_millis(80));
        drop(ro);

        assert_eq!(writer.join().unwrap(), 2);
        assert!(registry.state.lock().unwrap().is_empty());

        let _ = std::fs::remove_dir_all(db_path.parent().unwrap());
    }

    #[test]
    fn concurrent_threads_open_same_file_without_race() {
        let db_path = unique_temp_db("concurrent");
        let registry = SharedRegistry::new();

        {
            let init = registry
                .open_with_flags(&db_path, Config::default())
                .unwrap();
            init.execute_batch("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (7);")
                .unwrap();
        }

        let handles: Vec<_> = (0..8)
            .map(|i| {
                let reg = Arc::clone(&registry);
                let path = db_path.clone();
                std::thread::spawn(move || {
                    let cfg = if i % 2 == 0 {
                        Config::default()
                    } else {
                        Config::default().access_mode(AccessMode::ReadOnly).unwrap()
                    };
                    let conn = reg.open_with_flags(&path, cfg).unwrap();
                    conn.query_row("SELECT v FROM t", [], |r| r.get::<_, i64>(0))
                        .unwrap()
                })
            })
            .collect();

        for h in handles {
            assert_eq!(h.join().unwrap(), 7);
        }
        assert!(registry.state.lock().unwrap().is_empty());

        let _ = std::fs::remove_dir_all(db_path.parent().unwrap());
    }

    #[test]
    fn in_memory_connections_stay_isolated() {
        let registry = SharedRegistry::new();
        let c1 = registry
            .open_with_flags(Path::new(":memory:"), Config::default())
            .unwrap();
        let c2 = registry
            .open_with_flags(Path::new(":memory:"), Config::default())
            .unwrap();
        c1.execute_batch("CREATE TABLE only_in_c1(x INTEGER)")
            .unwrap();
        assert!(c2.prepare("SELECT * FROM only_in_c1").is_err());
        assert!(c1.shared_handle().is_none());
        assert!(c2.shared_handle().is_none());
    }
}
