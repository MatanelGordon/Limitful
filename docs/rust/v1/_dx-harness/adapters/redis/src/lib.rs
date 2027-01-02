#![allow(unused_variables)]
use limitful::{
    BoxFuture, Clock, ConfigError, Subscription, SynchronizationProvider, SynchronizationScope,
    sync::*,
};
use std::{sync::Arc, time::Duration};

/// The adapter's own failure; Limitful treats any error or a call slower than
/// `backend_timeout` as "Redis is down".
pub type AdapterError = Box<dyn std::error::Error + Send + Sync>;

/// One of Limitful's fixed Lua scripts.
pub struct LimitfulScript(());
impl LimitfulScript {
    pub fn name(&self) -> &'static str {
        todo!()
    }
    pub fn sha1(&self) -> &str {
        todo!()
    }
    pub fn source(&self) -> &'static str {
        todo!()
    }
}
/// One round trip Limitful needs. The adapter moves bytes; it never interprets them.
#[non_exhaustive]
pub enum RedisOperation<'a> {
    /// EVALSHA `script.sha1()` (or EVAL `script.source()`), with these keys and arguments.
    Script {
        script: &'a LimitfulScript,
        keys: &'a [String],
        args: &'a [Vec<u8>],
    },
    /// TIME: Redis server time, the authoritative coordination clock.
    Time,
}
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum RedisReply {
    Nil,
    Integer(i64),
    Data(Vec<u8>),
    Status(String),
    Array(Vec<RedisReply>),
}
/// Object-safe: Limitful stores it as `Arc<dyn RedisAdapter>`. Dropping the
/// returned future (at `backend_timeout`) must be safe.
pub trait RedisAdapter: Send + Sync + 'static {
    fn execute<'a>(
        &'a self,
        operation: RedisOperation<'a>,
    ) -> BoxFuture<'a, Result<RedisReply, AdapterError>>;
}
impl<A: RedisAdapter> RedisAdapter for Arc<A> {
    fn execute<'a>(
        &'a self,
        operation: RedisOperation<'a>,
    ) -> BoxFuture<'a, Result<RedisReply, AdapterError>> {
        todo!()
    }
}
#[cfg(feature = "redis-rs")]
impl RedisAdapter for redis::aio::ConnectionManager {
    fn execute<'a>(
        &'a self,
        operation: RedisOperation<'a>,
    ) -> BoxFuture<'a, Result<RedisReply, AdapterError>> {
        todo!()
    }
}
#[cfg(feature = "fred")]
impl RedisAdapter for fred::clients::Client {
    fn execute<'a>(
        &'a self,
        operation: RedisOperation<'a>,
    ) -> BoxFuture<'a, Result<RedisReply, AdapterError>> {
        todo!()
    }
}
pub mod testing {
    use super::*;
    /// In-memory Redis that runs Limitful's scripts, driven by tokio time.
    #[derive(Clone)]
    pub struct FakeRedis(());
    impl FakeRedis {
        pub fn new() -> Self {
            todo!()
        }
        /// Every call fails (an outage) until set back to `true`.
        pub fn set_available(&self, available: bool) {
            todo!()
        }
        /// Silently discards everything `instance` sends from now on: no heartbeat,
        /// no release, no graceful leave — a crashed process, as its peers see it.
        pub fn simulate_crash(&self, instance: &str) {
            todo!()
        }
    }
    impl RedisAdapter for FakeRedis {
        fn execute<'a>(
            &'a self,
            operation: RedisOperation<'a>,
        ) -> BoxFuture<'a, Result<RedisReply, AdapterError>> {
            todo!()
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum OutageMembership {
    /// Keep the last known member count while blind (D-084): shares never grow.
    #[default]
    Frozen,
}
pub struct HealthSnapshot {
    pub instance_id: String,
    pub members: usize,
    pub health: ProviderHealth,
    pub listener_panics: u64,
}
macro_rules! common {
    () => {
        pub fn subscribe(
            &self,
            f: impl Fn(&SynchronizationEvent) + Send + Sync + 'static,
        ) -> Subscription {
            todo!()
        }
        pub fn close(&self) {
            todo!()
        }
        pub async fn closed(&self) {
            todo!()
        }
    };
}
#[derive(Clone)]
pub struct RedisHealthcheck(());
impl RedisHealthcheck {
    /// `key_prefix`, `heartbeat_every`, and `stale_after` are required named options:
    /// `spawn()` returns `ConfigError::Missing { option }` without them.
    pub fn builder(adapter: impl RedisAdapter) -> HealthBuilder {
        todo!()
    }
    pub fn snapshot(&self) -> HealthSnapshot {
        todo!()
    }
    common!();
}
pub struct HealthBuilder(());
impl HealthBuilder {
    pub fn key_prefix(self, prefix: impl Into<String>) -> Self {
        todo!()
    }
    pub fn heartbeat_every(self, interval: Duration) -> Self {
        todo!()
    }
    pub fn stale_after(self, after: Duration) -> Self {
        todo!()
    }
    pub fn instance_id(self, id: impl Into<String>) -> Self {
        todo!()
    }
    pub fn clock(self, clock: impl Clock) -> Self {
        todo!()
    }
    pub fn backend_timeout(self, d: Duration) -> Self {
        todo!()
    }
    pub fn spawn(self) -> Result<RedisHealthcheck, ConfigError> {
        todo!()
    }
}
macro_rules! provider {
    ($name:ident, $builder:ident) => {
        #[derive(Clone)]
        pub struct $name(());
        impl $name {
            /// Shorthand for `SynchronizationScope::new(Arc::new(self.clone()), name)`.
            pub fn scope(&self, name: impl Into<String>) -> SynchronizationScope {
                todo!()
            }
            common!();
        }
        impl SynchronizationProvider for $name {
            fn mode(&self) -> SynchronizationMode {
                todo!()
            }
            fn capabilities(&self, scope: &str) -> Capabilities {
                todo!()
            }
            fn claim<'a>(
                &'a self,
                scope: &'a str,
                request: ClaimRequest,
            ) -> BoxFuture<'a, Result<ClaimDecision, SyncError>> {
                todo!()
            }
            fn release<'a>(
                &'a self,
                scope: &'a str,
                claim: Claim,
            ) -> BoxFuture<'a, Result<(), SyncError>> {
                todo!()
            }
            fn health(&self) -> ProviderHealth {
                todo!()
            }
        }
        pub struct $builder(());
        impl $builder {
            pub fn backend_timeout(self, d: Duration) -> Self {
                todo!()
            }
            pub fn outage_membership(self, policy: OutageMembership) -> Self {
                todo!()
            }
            pub fn startup_local_share(self, share: usize) -> Self {
                todo!()
            }
            pub fn clock(self, clock: impl Clock) -> Self {
                todo!()
            }
            pub fn build(self) -> Result<$name, ConfigError> {
                todo!()
            }
        }
    };
}
provider!(RedisSynchronization, AccurateBuilder);
provider!(LooseRedisSynchronization, LooseBuilder);
impl RedisSynchronization {
    pub fn builder(adapter: impl RedisAdapter, health: &RedisHealthcheck) -> AccurateBuilder {
        todo!()
    }
}
impl LooseRedisSynchronization {
    pub fn builder(health: &RedisHealthcheck) -> LooseBuilder {
        todo!()
    }
}
impl LooseBuilder {
    pub fn resample_every(self, interval: Duration) -> Self {
        todo!()
    }
}
