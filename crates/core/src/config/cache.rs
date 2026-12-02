//! The `cache` configuration section, which holds the named cache stores and their key prefix.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use jiff::ZonedDateTimeArithmetic;

use super::app::App;
use super::{DriverSettings, Env};
use crate::time::ExactDuration;

/// The named cache stores, each using a built-in or registered driver.
///
/// | Field | Variable | Default |
/// | --- | --- | --- |
/// | `default` | `CACHE_STORE` | `memory` |
/// | `prefix` | `CACHE_PREFIX` | The application's name as a slug, such as `my_app_cache_` |
/// | `stores` | | `memory`, `database`, `redis`, `discard`, and a `failover` store that tries `database`, then `memory` |
///
/// The `database` store reads `DB_CACHE_CONNECTION`, `DB_CACHE_TABLE`, `DB_CACHE_LOCK_CONNECTION`,
/// and `DB_CACHE_LOCK_TABLE`. The `redis` store reads `REDIS_CACHE_CONNECTION` and
/// `REDIS_CACHE_LOCK_CONNECTION`. Reading the configuration doesn't open any store.
///
/// When `default` doesn't name a configured store, the application doesn't start. A store's name
/// isn't part of its keys, so two stores that use the same table share their values.
///
/// ```
/// use laravel::config::cache::{Cache, DatabaseStore};
/// use laravel::config::{self, Env};
///
/// #[config::section]
/// fn cache(env: &Env) -> Cache {
///     let mut cache = Cache::from_env(env);
///
///     cache.add_store(
///         "reports",
///         DatabaseStore::new().connection("reporting").table("report_cache"),
///     );
///
///     cache
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cache {
    /// The name of the store that the `laravel::cache` helpers use when you don't name one.
    pub default: String,
    /// The prefix added to every key, so applications that share a store don't overwrite each
    /// other's values.
    pub prefix: String,
    /// The stores, by name.
    pub stores: BTreeMap<String, StoreConfig>,
}

impl Default for Cache {
    fn default() -> Self {
        let mut cache = Self {
            default: "memory".into(),
            prefix: prefix(&App::default().name),
            stores: BTreeMap::new(),
        };
        cache
            .add_store("memory", StoreConfig::Memory)
            .add_store("database", DatabaseStore::new())
            .add_store("redis", RedisStore::new())
            .add_store("discard", StoreConfig::Discard)
            .add_store("failover", StoreConfig::failover(["database", "memory"]));

        cache
    }
}

impl Cache {
    /// Reads the section from the environment, starting from its defaults.
    pub fn from_env(env: &Env) -> Self {
        let mut cache = Self::default();
        cache.default = env.get("CACHE_STORE").unwrap_or(cache.default);
        cache.prefix = env
            .get("CACHE_PREFIX")
            .or_else(|| env.get::<String>("APP_NAME").map(|name| prefix(&name)))
            .unwrap_or(cache.prefix);
        cache.add_store("database", DatabaseStore::from_env(env));
        cache.add_store("redis", RedisStore::from_env(env));

        cache
    }

    /// Adds a named store, replacing any store with the same name.
    ///
    /// ```
    /// use laravel::config::cache::{Cache, DatabaseStore, StoreConfig};
    ///
    /// let mut cache = Cache::default();
    /// cache.add_store("local", StoreConfig::Memory);
    /// cache.add_store("reports", DatabaseStore::new().table("report_cache"));
    /// ```
    pub fn add_store(&mut self, name: impl Into<String>, store: impl Into<StoreConfig>) -> &mut Self {
        self.stores.insert(name.into(), store.into());

        self
    }
}

/// Where a named store keeps its values.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StoreConfig {
    /// Keeps values in the application's memory for as long as the application runs. Each
    /// application has its own memory store, so tests never share cached values.
    Memory,
    /// Keeps values in a database table. The application creates the table with the cache table
    /// schema.
    Database(DatabaseStore),
    /// Keeps values in Redis, through a named Redis connection. Needs the `redis` feature. Without
    /// the feature, every operation on the store fails, so a failover store moves on to its next
    /// store.
    Redis(RedisStore),
    /// Keeps nothing, so every read misses. Use it to turn caching off.
    Discard,
    /// Keeps values in the first of several other stores that works. To learn more, read
    /// [`StoreConfig::failover`].
    Failover(FailoverStore),
    /// Keeps values with a driver that the application or a package registers by name. To learn
    /// more, read [`StoreConfig::custom`].
    Custom(CustomStore),
}

impl StoreConfig {
    /// Returns a store that uses a driver registered with
    /// [`Drivers::extend`](crate::cache::Drivers::extend).
    ///
    /// ```
    /// use laravel::config::cache::{Cache, StoreConfig};
    ///
    /// let mut cache = Cache::default();
    /// cache.add_store("dynamodb", StoreConfig::custom("dynamodb"));
    /// ```
    ///
    /// When several stores use the same driver with different options, give each store its own
    /// [settings](CustomStore::settings).
    pub fn custom(driver: impl Into<String>) -> CustomStore {
        CustomStore {
            driver: driver.into(),
            settings: None,
        }
    }

    /// Returns a store that uses the named stores in order. Each operation uses the first store
    /// that doesn't fail, so the cache keeps working while one store is down.
    ///
    /// When a store fails, operations skip it for the next 10 seconds, then try it again. The last
    /// store is never skipped, and when every store fails, the operation returns the last store's
    /// error. An error about the value itself, such as incrementing a value that isn't an integer,
    /// doesn't fail over. The store that holds the value returns it.
    ///
    /// The failover store doesn't copy values between stores. A value written to a later store
    /// during an outage is hidden while the first store works. It can reappear during a later
    /// outage, even after it's forgotten or flushed.
    ///
    /// Locks always use the first store, so while that store is down, lock operations return its
    /// error. The application doesn't start unless each name is a configured store and none of
    /// the stores leads back to this one.
    ///
    /// ```
    /// use laravel::config::cache::{Cache, StoreConfig};
    ///
    /// let mut cache = Cache::default();
    /// cache.add_store("resilient", StoreConfig::failover(["database", "memory"]));
    /// ```
    pub fn failover(stores: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self::Failover(FailoverStore {
            stores: stores.into_iter().map(Into::into).collect(),
        })
    }

    /// Returns the name of the driver that keeps the store's values.
    #[must_use]
    pub fn driver(&self) -> &str {
        match self {
            Self::Memory => "memory",
            Self::Database(_) => "database",
            Self::Redis(_) => "redis",
            Self::Discard => "discard",
            Self::Failover(_) => "failover",
            Self::Custom(store) => &store.driver,
        }
    }
}

/// A store that uses other stores in order, with the `failover` driver.
///
/// [`StoreConfig::failover`] describes how the store chooses between them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverStore {
    /// The names of the stores to use, first to last.
    pub stores: Vec<String>,
}

/// A store that uses a driver the application or a package registers by name.
///
/// [`StoreConfig::custom`] returns one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomStore {
    /// The driver's name, matched case-insensitively.
    pub driver: String,
    /// The store's own settings, which the driver's factory reads with
    /// [`StoreDefinition::settings`](crate::cache::StoreDefinition::settings).
    pub settings: Option<DriverSettings>,
}

impl CustomStore {
    /// Gives the store settings of a type that the driver defines, for a driver that several
    /// stores use with different options.
    ///
    /// ```
    /// use laravel::config::cache::{Cache, StoreConfig};
    ///
    /// #[derive(Debug)]
    /// struct DynamoDbSettings {
    ///     table: String,
    /// }
    ///
    /// let mut cache = Cache::default();
    /// cache.add_store(
    ///     "reports",
    ///     StoreConfig::custom("dynamodb").settings(DynamoDbSettings {
    ///         table: "reports".into(),
    ///     }),
    /// );
    /// ```
    #[must_use]
    pub fn settings<T: fmt::Debug + Send + Sync + 'static>(mut self, settings: T) -> Self {
        self.settings = Some(DriverSettings::new(settings));
        self
    }
}

impl From<CustomStore> for StoreConfig {
    fn from(store: CustomStore) -> Self {
        Self::Custom(store)
    }
}

/// A store that keeps values in one database table and locks in another, with the `database`
/// driver.
///
/// Keys include the cache prefix and must fit the table's `key` column. Table names may contain
/// only letters, digits, and underscores, and may be qualified by a schema. A store without a
/// `connection` uses whichever connection is the default when each operation runs, including a
/// scoped default from [`db::using_connection`](crate::db::using_connection).
///
/// Inside a transaction on the store's connection, cache operations join the transaction. A
/// rollback discards their writes, and other processes see the writes only after the commit. A
/// [memo](crate::cache::Repository::memo) doesn't roll back, so it can return a discarded value
/// until its scope ends.
///
/// All reads and writes use the writer connection, so cached values, rate limits, and pruning
/// stay consistent when read replicas lag. Reads don't mark the connection modified for sticky
/// reads. On PostgreSQL and MySQL, locks stay outside any transaction, so other processes see
/// them at once and a rollback doesn't release them. SQLite allows only one writer, so on SQLite
/// a lock joins the transaction.
///
/// After a write, the store deletes expired values and locks in the background, at most once per
/// [`prune_every`](Self::prune_every) interval. Requests never wait for this pruning. If pruning
/// fails, the store logs a warning and tries again later.
///
/// ```
/// use laravel::config::cache::DatabaseStore;
///
/// let store = DatabaseStore::new().connection("reporting").table("report_cache");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseStore {
    /// The name of the database connection, or `None` for the default connection.
    pub connection: Option<String>,
    /// The table for values, optionally qualified by its schema, such as `cache.entries`.
    pub table: String,
    /// The database connection for locks, or `None` to use the store's connection.
    pub lock_connection: Option<String>,
    /// The table for locks, optionally qualified by its schema.
    pub lock_table: String,
    /// How often the store deletes expired values and locks in the background, or `None` to never
    /// delete them automatically. The default is one hour.
    pub prune_every: Option<ExactDuration>,
}

impl DatabaseStore {
    /// Returns a store that uses the default database connection, the `cache` table, and the
    /// `cache_locks` table.
    #[must_use]
    pub fn new() -> Self {
        Self {
            connection: None,
            table: "cache".into(),
            lock_connection: None,
            lock_table: "cache_locks".into(),
            prune_every: Some(Duration::from_hours(1).into()),
        }
    }

    /// Returns a store that reads `DB_CACHE_CONNECTION`, `DB_CACHE_TABLE`,
    /// `DB_CACHE_LOCK_CONNECTION`, and `DB_CACHE_LOCK_TABLE`. A variable that isn't set keeps the
    /// default from [`DatabaseStore::new`].
    pub fn from_env(env: &Env) -> Self {
        let store = Self::new();

        Self {
            connection: env.get("DB_CACHE_CONNECTION").or(store.connection),
            table: env.get("DB_CACHE_TABLE").unwrap_or(store.table),
            lock_connection: env.get("DB_CACHE_LOCK_CONNECTION").or(store.lock_connection),
            lock_table: env.get("DB_CACHE_LOCK_TABLE").unwrap_or(store.lock_table),
            ..store
        }
    }

    /// Sets the named database connection to use instead of the default connection.
    #[must_use]
    pub fn connection(mut self, name: impl Into<String>) -> Self {
        self.connection = Some(name.into());
        self
    }

    /// Sets the table for values, optionally qualified by its schema.
    #[must_use]
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    /// Sets the named database connection for locks, instead of the store's connection.
    #[must_use]
    pub fn lock_connection(mut self, name: impl Into<String>) -> Self {
        self.lock_connection = Some(name.into());
        self
    }

    /// Sets the table for locks, optionally qualified by its schema.
    #[must_use]
    pub fn lock_table(mut self, table: impl Into<String>) -> Self {
        self.lock_table = table.into();
        self
    }

    /// Sets how often, at most, the store deletes expired values and locks in the background,
    /// such as `30.minutes()` with [`ToSpan`](crate::time::ToSpan) in scope. All the processes
    /// that share the tables prune once per interval between them. After one process prunes, the
    /// others skip pruning until the interval passes. A zero interval turns pruning off.
    ///
    /// ```
    /// use laravel::config::cache::DatabaseStore;
    /// use laravel::time::ToSpan;
    ///
    /// let store = DatabaseStore::new().prune_every(30.minutes());
    /// ```
    #[must_use]
    pub fn prune_every(mut self, interval: impl Into<ZonedDateTimeArithmetic>) -> Self {
        self.prune_every =
            Some(ExactDuration::from(crate::clock::exact_duration(interval))).filter(|interval| !interval.is_zero());
        self
    }

    /// Turns off deleting expired values and locks in the background. To delete them, run the
    /// `cache:prune` command yourself, such as from the scheduler.
    #[must_use]
    pub const fn without_pruning(mut self) -> Self {
        self.prune_every = None;
        self
    }
}

impl Default for DatabaseStore {
    fn default() -> Self {
        Self::new()
    }
}

impl From<DatabaseStore> for StoreConfig {
    fn from(store: DatabaseStore) -> Self {
        Self::Database(store)
    }
}

/// A store that keeps values and locks in Redis, with the `redis` driver.
///
/// Flushing the store runs `FLUSHDB` on its connection's database, which removes every key in
/// that database. Keep locks on a connection that uses another database, as the default does, so
/// flushing the store keeps them. When both connections use the same database, a value and a
/// lock with the same name share one key.
///
/// ```
/// use laravel::config::cache::RedisStore;
///
/// let store = RedisStore::new().connection("reports");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisStore {
    /// The name of the Redis connection for values. The default is `cache`.
    pub connection: String,
    /// The name of the Redis connection for locks. The default is `default`.
    pub lock_connection: String,
}

impl RedisStore {
    /// Returns a store that uses the `cache` Redis connection, with locks on the `default`
    /// connection.
    #[must_use]
    pub fn new() -> Self {
        Self {
            connection: "cache".into(),
            lock_connection: "default".into(),
        }
    }

    /// Returns a store that reads `REDIS_CACHE_CONNECTION` and `REDIS_CACHE_LOCK_CONNECTION`. A
    /// variable that isn't set keeps the default from [`RedisStore::new`].
    pub fn from_env(env: &Env) -> Self {
        let store = Self::new();

        Self {
            connection: env.get("REDIS_CACHE_CONNECTION").unwrap_or(store.connection),
            lock_connection: env.get("REDIS_CACHE_LOCK_CONNECTION").unwrap_or(store.lock_connection),
        }
    }

    /// Sets the Redis connection for values.
    #[must_use]
    pub fn connection(mut self, name: impl Into<String>) -> Self {
        self.connection = name.into();
        self
    }

    /// Sets the Redis connection for locks.
    #[must_use]
    pub fn lock_connection(mut self, name: impl Into<String>) -> Self {
        self.lock_connection = name.into();
        self
    }
}

impl Default for RedisStore {
    fn default() -> Self {
        Self::new()
    }
}

impl From<RedisStore> for StoreConfig {
    fn from(store: RedisStore) -> Self {
        Self::Redis(store)
    }
}

fn prefix(app_name: &str) -> String {
    format!("{}_cache_", super::app::slug(app_name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_define_every_built_in_store() {
        let cache = Cache::default();

        assert_eq!(cache.default, "memory");
        assert_eq!(cache.prefix, "laravel_cache_");
        assert_eq!(
            cache.stores.keys().collect::<Vec<_>>(),
            ["database", "discard", "failover", "memory", "redis"]
        );
        assert_eq!(cache.stores["failover"], StoreConfig::failover(["database", "memory"]));
        assert_eq!(cache.stores["database"], DatabaseStore::new().into());
        assert_eq!(
            cache.stores["redis"],
            RedisStore::new().connection("cache").lock_connection("default").into()
        );
    }

    #[test]
    fn the_environment_selects_the_store_and_its_table() {
        let env = Env::from_iter([
            ("CACHE_STORE", "database"),
            ("DB_CACHE_CONNECTION", "cache"),
            ("DB_CACHE_TABLE", "cache_entries"),
            ("DB_CACHE_LOCK_CONNECTION", "locks"),
            ("DB_CACHE_LOCK_TABLE", "cache_entry_locks"),
            ("REDIS_CACHE_CONNECTION", "values"),
            ("REDIS_CACHE_LOCK_CONNECTION", "locks"),
        ]);
        let cache = Cache::from_env(&env);

        assert_eq!(cache.default, "database");
        assert_eq!(
            cache.stores["database"],
            DatabaseStore::new()
                .connection("cache")
                .table("cache_entries")
                .lock_connection("locks")
                .lock_table("cache_entry_locks")
                .into()
        );
        assert_eq!(
            cache.stores["redis"],
            RedisStore::new().connection("values").lock_connection("locks").into()
        );
    }

    #[test]
    fn database_stores_prune_hourly_unless_told_otherwise() {
        use crate::time::ToSpan;

        assert_eq!(DatabaseStore::new().prune_every, Some(1.hours().into()));
        assert_eq!(
            DatabaseStore::new().prune_every(30.minutes()).prune_every,
            Some(30.minutes().into())
        );
        assert_eq!(DatabaseStore::new().prune_every(Duration::ZERO).prune_every, None);
        assert_eq!(DatabaseStore::new().without_pruning().prune_every, None);
    }

    #[test]
    fn the_prefix_follows_the_app_name_unless_set() {
        let named = Cache::from_env(&Env::from_iter([("APP_NAME", "My App")]));
        let prefixed = Cache::from_env(&Env::from_iter([("APP_NAME", "My App"), ("CACHE_PREFIX", "shared:")]));

        assert_eq!(named.prefix, "my_app_cache_");
        assert_eq!(prefixed.prefix, "shared:");
    }
}
