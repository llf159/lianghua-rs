//! DuckDB API preserving native defaults without reserving or clamping memory.
pub use duckdb::*;
#[cfg(any(target_os = "windows", test))]
mod windows_shared;
#[cfg(any(target_os = "windows", test))]
pub use windows_shared::strip_windows_verbatim_prefix;

#[cfg(any(target_os = "windows", test))]
use std::sync::Arc;
use std::{
    ops::{Deref, DerefMut},
    path::Path,
};

#[cfg(not(any(target_os = "windows", test)))]
pub fn strip_windows_verbatim_prefix(path: std::path::PathBuf) -> std::path::PathBuf {
    path
}

#[derive(Default)]
pub struct Config {
    inner: duckdb::Config,
    read_only: bool,
}

impl Config {
    pub fn access_mode(mut self, mode: AccessMode) -> Result<Self> {
        self.read_only = matches!(mode, AccessMode::ReadOnly);
        self.inner = self.inner.access_mode(mode)?;
        Ok(self)
    }

    pub fn threads(mut self, thread_num: i64) -> Result<Self> {
        self.inner = self.inner.threads(thread_num)?;
        Ok(self)
    }

    pub fn max_memory(mut self, memory: &str) -> Result<Self> {
        self.inner = self.inner.max_memory(memory)?;
        Ok(self)
    }

    pub fn with(mut self, key: impl AsRef<str>, value: impl AsRef<str>) -> Result<Self> {
        if key.as_ref().eq_ignore_ascii_case("access_mode") {
            self.read_only = value.as_ref().eq_ignore_ascii_case("read_only");
        }
        self.inner = self.inner.with(key, value)?;
        Ok(self)
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    pub(crate) fn into_inner(self) -> duckdb::Config {
        self.inner
    }
}

#[derive(Debug)]
pub struct Connection {
    inner: duckdb::Connection,
    #[cfg(any(target_os = "windows", test))]
    _shared: Option<Arc<windows_shared::SharedHandle>>,
}

impl Connection {
    #[cfg(any(target_os = "windows", test))]
    pub(crate) fn from_parts(
        inner: duckdb::Connection,
        shared: Option<Arc<windows_shared::SharedHandle>>,
    ) -> Self {
        Self {
            inner,
            _shared: shared,
        }
    }

    #[cfg(test)]
    pub(crate) fn shared_handle(&self) -> Option<&Arc<windows_shared::SharedHandle>> {
        self._shared.as_ref()
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_flags(path, Config::default())
    }
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with_flags(Config::default())
    }
    pub fn open_in_memory_with_flags(config: Config) -> Result<Self> {
        Self::open_with_flags(":memory:", config)
    }
    pub fn open_with_flags(path: impl AsRef<Path>, config: Config) -> Result<Self> {
        // 完整透传 DuckDB 原生配置，避免人为压低内存上限。
        #[cfg(target_os = "windows")]
        let conn =
            windows_shared::SharedRegistry::global().open_with_flags(path.as_ref(), config)?;
        #[cfg(not(target_os = "windows"))]
        let conn = Self {
            inner: duckdb::Connection::open_with_flags(&path, config.into_inner())?,
            #[cfg(test)]
            _shared: None,
        };
        if std::env::var("LIANGHUA_RESOURCE_PROFILE").as_deref() == Ok("1") {
            if let Ok((budget, threads)) = conn.inner.query_row(
                "SELECT parse_formatted_bytes(current_setting('memory_limit'))::UBIGINT, current_setting('threads')::BIGINT",
                [],
                |row| Ok((row.get::<_, u64>(0)?, row.get::<_, i64>(1)?)),
            ) {
                eprintln!(
                    "数据库资源：path={} 缓存={}MiB 线程={}",
                    path.as_ref().display(),
                    budget >> 20,
                    threads
                );
            }
        }
        Ok(conn)
    }
    pub fn try_clone(&self) -> Result<Self> {
        Ok(Self {
            inner: self.inner.try_clone()?,
            #[cfg(any(target_os = "windows", test))]
            _shared: self._shared.clone(),
        })
    }
    pub fn transaction(&mut self) -> Result<Transaction<'_>> {
        Transaction::new(self)
    }
    pub fn unchecked_transaction(&self) -> Result<Transaction<'_>> {
        Transaction::new_unchecked(self)
    }
}
impl Deref for Connection {
    type Target = duckdb::Connection;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

#[derive(Debug)]
pub struct Transaction<'a> {
    inner: duckdb::Transaction<'a>,
    connection: &'a Connection,
}
impl<'a> Transaction<'a> {
    pub fn new(connection: &'a mut Connection) -> Result<Self> {
        Self::new_unchecked(connection)
    }
    pub fn new_unchecked(connection: &'a Connection) -> Result<Self> {
        Ok(Self {
            inner: duckdb::Transaction::new_unchecked(&connection.inner)?,
            connection,
        })
    }
    pub fn commit(self) -> Result<()> {
        self.inner.commit()
    }
    pub fn rollback(self) -> Result<()> {
        self.inner.rollback()
    }
    pub fn finish(self) -> Result<()> {
        self.inner.finish()
    }
    pub fn drop_behavior(&self) -> DropBehavior {
        self.inner.drop_behavior()
    }
    pub fn set_drop_behavior(&mut self, behavior: DropBehavior) {
        self.inner.set_drop_behavior(behavior);
    }
}
impl Deref for Transaction<'_> {
    type Target = Connection;
    fn deref(&self) -> &Self::Target {
        self.connection
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preserves_native_settings_and_does_not_reclamp_explicit_budgets() {
        for configured in [false, true] {
            let native = duckdb::Connection::open_in_memory_with_flags(if configured {
                duckdb::Config::default()
                    .max_memory("64MB")
                    .unwrap()
                    .threads(1)
                    .unwrap()
            } else {
                duckdb::Config::default()
            })
            .unwrap();
            let wrapped = Connection::open_in_memory_with_flags(if configured {
                Config::default()
                    .max_memory("64MB")
                    .unwrap()
                    .threads(1)
                    .unwrap()
            } else {
                Config::default()
            })
            .unwrap();
            assert_eq!(
                native
                    .query_row(
                        "SELECT current_setting('memory_limit'), current_setting('threads')",
                        [],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                    )
                    .unwrap(),
                wrapped
                    .query_row(
                        "SELECT current_setting('memory_limit'), current_setting('threads')",
                        [],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                    )
                    .unwrap(),
            );
        }
    }
    #[test]
    fn clone_shares_instance_and_transactions_keep_atomicity() {
        let mut connection = Connection::open_in_memory().unwrap();
        let cloned = connection.try_clone().unwrap();
        connection
            .execute_batch("CREATE TABLE t(i INTEGER)")
            .unwrap();
        {
            let transaction = connection.transaction().unwrap();
            transaction.execute("INSERT INTO t VALUES (1)", []).unwrap();
        }
        assert_eq!(
            cloned
                .query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        let transaction = connection.transaction().unwrap();
        transaction.execute("INSERT INTO t VALUES (2)", []).unwrap();
        transaction.commit().unwrap();
        drop(connection);
        assert_eq!(
            cloned
                .query_row("SELECT i FROM t", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
    }
}
