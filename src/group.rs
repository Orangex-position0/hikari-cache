use crate::cache::Cache;
use crate::cache::singleflight::SingleFlight;
use crate::error::CacheError;
use crate::getter::Getter;
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::RwLock;

/// 缓存组配置
#[derive(Clone)]
pub struct CacheGroupConfig {
    /// 空值缓存的 TTL
    pub null_cache_ttl: Duration,
    /// 正常值的 TTL
    pub cache_ttl: Duration,
    /// 异步提前刷新窗口
    pub refresh_ahead_window: Duration,
}

impl Default for CacheGroupConfig {
    fn default() -> Self {
        Self {
            null_cache_ttl: Duration::from_secs(30),
            cache_ttl: Duration::from_secs(60),
            refresh_ahead_window: Duration::from_secs(10),
        }
    }
}

/// 缓存组 -- 核心编排组件
pub struct CacheGroup<C: Cache> {
    name: String,
    cache: Arc<RwLock<C>>,
    getter: Arc<dyn Getter>,
    singleflight: SingleFlight<Option<Bytes>, CacheError>,
    config: CacheGroupConfig,
}

impl<C: Cache + 'static> Clone for CacheGroup<C> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            cache: Arc::clone(&self.cache),
            getter: Arc::clone(&self.getter),
            singleflight: self.singleflight.clone(),
            config: self.config.clone(),
        }
    }
}

impl<C: Cache + 'static> CacheGroup<C> {
    pub fn new(
        name: impl Into<String>,
        cache: C,
        getter: Arc<dyn Getter>,
        config: CacheGroupConfig,
    ) -> Self {
        Self {
            name: name.into(),
            cache: Arc::new(RwLock::new(cache)),
            getter,
            singleflight: SingleFlight::new(),
            config,
        }
    }

    /// get cache by key
    pub async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
        // 1. read lock and get cache
        {
            let cache = self.cache.read().await;
            if let Some(entry) = cache.get(key) {
                let now = Instant::now();
                let ttl_remaining = entry.expire_at.saturating_duration_since(now);

                if ttl_remaining > Duration::ZERO {
                    let refresh_threshold = self
                        .config
                        .cache_ttl
                        .saturating_sub(self.config.refresh_ahead_window);
                    let elapsed = self.config.cache_ttl.saturating_sub(ttl_remaining);

                    if elapsed >= refresh_threshold && entry.value.is_some() {
                        // 在 refreshAhead 窗口内，触发异步刷新
                        self.spawn_refresh(key.to_string());
                    }

                    return Ok(entry.value);
                }
            }
        }

        // 2. if cache not hit, use singleflight to load from getter
        let result = self
            .singleflight
            .do_call(key, || {
                let getter = Arc::clone(&self.getter);
                async move { getter.get(key).await }
            })
            .await;

        match result {
            Ok(value) => {
                // 3. write cache
                let ttl = match &value {
                    Some(_) => self.config.cache_ttl,
                    None => self.config.null_cache_ttl,
                };
                let cache = self.cache.write().await;
                cache.set(key, value.clone(), ttl);
                Ok(value)
            }
            Err(e) => {
                // 回源失败，不缓存错误
                Err(e)
            }
        }
    }

    /// Spawns a background task to refresh the cached value by key
    fn spawn_refresh(&self, key: String) {
        let cache = Arc::clone(&self.cache);
        let getter = Arc::clone(&self.getter);
        let sf = self.singleflight.clone();
        let cache_ttl = self.config.cache_ttl;
        let null_cache_ttl = self.config.null_cache_ttl;

        tokio::spawn(async move {
            let result = sf
                .do_call(&format!("refresh:{}", key), || {
                    let getter = Arc::clone(&getter);
                    let key = key.clone();
                    async move { getter.get(&key).await }
                })
                .await;

            if let Ok(value) = result {
                let ttl = match &value {
                    Some(_) => cache_ttl,
                    None => null_cache_ttl,
                };
                let cache = cache.write().await;
                cache.set(&key, value, ttl);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{Cache, CacheEntry};
    use crate::getter::Getter;
    use async_trait::async_trait;
    use bytes::Bytes;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    /// 测试用 Mock Cache（基于 HashMap）
    struct MockCache {
        data: std::sync::RwLock<HashMap<String, (Option<Bytes>, Instant)>>,
    }

    impl MockCache {
        fn new() -> Self {
            Self {
                data: std::sync::RwLock::new(HashMap::new()),
            }
        }
    }

    impl Cache for MockCache {
        fn get(&self, key: &str) -> Option<CacheEntry> {
            let data = self.data.read().unwrap();
            data.get(key).and_then(|(value, expire_at)| {
                if Instant::now() < *expire_at {
                    Some(CacheEntry {
                        value: value.clone(),
                        expire_at: *expire_at,
                    })
                } else {
                    None
                }
            })
        }

        fn set(&self, key: &str, value: Option<Bytes>, ttl: Duration) {
            let mut data = self.data.write().unwrap();
            data.insert(key.to_string(), (value, Instant::now() + ttl));
        }
    }

    /// 测试用 Mock Getter
    struct MockGetter {
        data: HashMap<String, Bytes>,
        call_count: AtomicUsize,
    }

    impl MockGetter {
        fn new(data: HashMap<String, Bytes>) -> Self {
            Self {
                data,
                call_count: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl Getter for MockGetter {
        async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
            self.call_count.fetch_add(1, Ordering::SeqCst);
            Ok(self.data.get(key).cloned())
        }
    }

    /// 创建测试用 CacheGroup，返回 (group, getter) 以便验证 call_count
    fn create_test_group(
        cache_data: HashMap<String, Bytes>,
    ) -> (CacheGroup<MockCache>, Arc<MockGetter>) {
        create_test_group_with_config(cache_data, CacheGroupConfig::default())
    }

    /// 创建测试用 CacheGroup，允许自定义配置
    fn create_test_group_with_config(
        cache_data: HashMap<String, Bytes>,
        config: CacheGroupConfig,
    ) -> (CacheGroup<MockCache>, Arc<MockGetter>) {
        let cache = MockCache::new();
        let getter = Arc::new(MockGetter::new(cache_data));
        let group = CacheGroup::new("test", cache, getter.clone(), config);
        (group, getter)
    }

    #[tokio::test]
    async fn should_return_value_on_cache_miss_then_hit() {
        let mut data = HashMap::new();
        data.insert("k1".to_string(), Bytes::from("v1"));
        let (group, _getter) = create_test_group(data);

        let result = group.get("k1").await.unwrap();
        assert_eq!(result, Some(Bytes::from("v1")));

        let result = group.get("k1").await.unwrap();
        assert_eq!(result, Some(Bytes::from("v1")));
    }

    #[tokio::test]
    async fn should_not_call_getter_on_cache_hit() {
        let mut data = HashMap::new();
        data.insert("k2".to_string(), Bytes::from("v2"));
        let (group, getter) = create_test_group(data);

        let _ = group.get("k2").await.unwrap();
        let _ = group.get("k2").await.unwrap();

        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_cache_null_value_to_prevent_penetration() {
        let (group, getter) = create_test_group(HashMap::new());

        let result = group.get("nonexistent").await.unwrap();
        assert_eq!(result, None);

        let result = group.get("nonexistent").await.unwrap();
        assert_eq!(result, None);

        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_coalesce_concurrent_requests() {
        let mut data = HashMap::new();
        data.insert("k3".to_string(), Bytes::from("v3"));
        let (group, getter) = create_test_group(data);

        let mut handles = Vec::new();
        for _ in 0..10 {
            let group = group.clone();
            handles.push(tokio::spawn(async move { group.get("k3").await }));
        }

        for handle in handles {
            let result = handle.await.unwrap().unwrap();
            assert_eq!(result, Some(Bytes::from("v3")));
        }

        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_return_error_when_getter_fails() {
        struct FailGetter;

        #[async_trait]
        impl Getter for FailGetter {
            async fn get(&self, _key: &str) -> Result<Option<Bytes>, CacheError> {
                Err(CacheError::GetterError("db down".to_string()))
            }
        }

        let cache = MockCache::new();
        let getter = Arc::new(FailGetter);
        let config = CacheGroupConfig::default();
        let group = CacheGroup::new("fail_test", cache, getter, config);

        let result = group.get("any_key").await;
        assert!(result.is_err());
    }

    // --- 验证清单 #3: Getter 返回错误时，所有等待者收到相同错误 ---

    #[tokio::test]
    async fn should_propagate_error_to_all_waiters() {
        struct SlowFailGetter {
            call_count: AtomicUsize,
        }

        #[async_trait]
        impl Getter for SlowFailGetter {
            async fn get(&self, _key: &str) -> Result<Option<Bytes>, CacheError> {
                self.call_count.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                Err(CacheError::GetterError("db down".to_string()))
            }
        }

        let cache = MockCache::new();
        let getter = Arc::new(SlowFailGetter {
            call_count: AtomicUsize::new(0),
        });
        let config = CacheGroupConfig::default();
        let group = CacheGroup::new("error_test", cache, getter.clone(), config);

        let mut handles = Vec::new();
        for _ in 0..10 {
            let group = group.clone();
            handles.push(tokio::spawn(async move { group.get("key").await }));
        }

        for handle in handles {
            let result = handle.await.unwrap();
            assert!(result.is_err());
        }

        // 10 个并发请求只触发 1 次 getter 调用
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    // --- 验证清单 #3: 错误不缓存，重试时重新回源 ---

    #[tokio::test]
    async fn should_not_cache_error_value() {
        struct CountingFailGetter {
            call_count: AtomicUsize,
        }

        #[async_trait]
        impl Getter for CountingFailGetter {
            async fn get(&self, _key: &str) -> Result<Option<Bytes>, CacheError> {
                self.call_count.fetch_add(1, Ordering::SeqCst);
                Err(CacheError::GetterError("db down".to_string()))
            }
        }

        let cache = MockCache::new();
        let getter = Arc::new(CountingFailGetter {
            call_count: AtomicUsize::new(0),
        });
        let config = CacheGroupConfig::default();
        let group = CacheGroup::new("no_cache_err", cache, getter.clone(), config);

        // 第一次请求失败
        assert!(group.get("key").await.is_err());
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // 错误不缓存，第二次请求再次回源
        assert!(group.get("key").await.is_err());
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }

    // --- 验证清单 #5: 空值缓存在 null_cache_ttl 后过期 ---

    #[tokio::test]
    async fn should_re_fetch_after_null_cache_ttl_expires() {
        let config = CacheGroupConfig {
            null_cache_ttl: Duration::from_millis(50),
            ..Default::default()
        };
        let (group, getter) = create_test_group_with_config(HashMap::new(), config);

        // 第一次：getter 返回 Ok(None)，空值以 50ms TTL 缓存
        assert_eq!(group.get("missing").await.unwrap(), None);
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // TTL 内：命中缓存，不回源
        assert_eq!(group.get("missing").await.unwrap(), None);
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // 等待空值缓存过期
        tokio::time::sleep(Duration::from_millis(60)).await;

        // 过期后：重新回源
        assert_eq!(group.get("missing").await.unwrap(), None);
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }

    // --- 验证清单 #6: refreshAhead 窗口内触发异步刷新 ---

    #[tokio::test]
    async fn should_trigger_async_refresh_when_in_refresh_window() {
        let mut data = HashMap::new();
        data.insert("k".to_string(), Bytes::from("v"));

        let config = CacheGroupConfig {
            cache_ttl: Duration::from_millis(100),
            null_cache_ttl: Duration::from_millis(30),
            refresh_ahead_window: Duration::from_millis(60),
        };
        let (group, getter) = create_test_group_with_config(data, config);

        // 初始加载
        assert_eq!(group.get("k").await.unwrap(), Some(Bytes::from("v")));
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // 睡眠 50ms，进入 refreshAhead 窗口
        // ttl_remaining = 50ms, elapsed = 50ms, threshold = 100 - 60 = 40ms
        // elapsed(50) >= threshold(40) → 触发刷新
        tokio::time::sleep(Duration::from_millis(50)).await;

        // 请求返回旧值（不等待刷新完成）
        assert_eq!(group.get("k").await.unwrap(), Some(Bytes::from("v")));

        // 等待后台异步刷新完成
        tokio::time::sleep(Duration::from_millis(100)).await;

        // getter 被再次调用（刷新）
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }

    // --- 验证清单 #7: 异步刷新期间请求不被阻塞 ---

    #[tokio::test]
    async fn should_not_block_requests_during_async_refresh() {
        let mut data = HashMap::new();
        data.insert("k".to_string(), Bytes::from("v"));

        let config = CacheGroupConfig {
            cache_ttl: Duration::from_millis(100),
            null_cache_ttl: Duration::from_millis(30),
            refresh_ahead_window: Duration::from_millis(60),
        };
        let (group, _getter) = create_test_group_with_config(data, config);

        // 初始加载
        group.get("k").await.unwrap();

        // 进入 refreshAhead 窗口
        tokio::time::sleep(Duration::from_millis(50)).await;

        // 并发 burst：所有请求应立即返回旧值，不被刷新阻塞
        let mut handles = Vec::new();
        for _ in 0..10 {
            let group = group.clone();
            handles.push(tokio::spawn(async move {
                let start = Instant::now();
                let result = group.get("k").await;
                (result, start.elapsed())
            }));
        }

        for handle in handles {
            let (result, elapsed) = handle.await.unwrap();
            assert_eq!(result.unwrap(), Some(Bytes::from("v")));
            assert!(
                elapsed < Duration::from_millis(50),
                "request blocked for {:?}, expected < 50ms",
                elapsed
            );
        }
    }

    // --- 验证清单 #8: 不同 key 在 group 层独立执行 ---

    #[tokio::test]
    async fn should_execute_different_keys_independently() {
        let mut data = HashMap::new();
        data.insert("a".to_string(), Bytes::from("va"));
        data.insert("b".to_string(), Bytes::from("vb"));

        let (group, getter) = create_test_group(data);

        let g1 = group.clone();
        let g2 = group.clone();

        let h1 = tokio::spawn(async move { g1.get("a").await });
        let h2 = tokio::spawn(async move { g2.get("b").await });

        assert_eq!(h1.await.unwrap().unwrap(), Some(Bytes::from("va")));
        assert_eq!(h2.await.unwrap().unwrap(), Some(Bytes::from("vb")));

        // 两个 key 各自回源一次，互不影响
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }
}
