use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

/// Represents a single call to a function that may be in progress
///
/// - V: the value type
/// - E: the error type
struct Call<V, E> {
    /// The sender used to send the result of the call
    tx: watch::Sender<Option<Result<V, E>>>,
}

/// 确保 fn_once panic 时清理 calls 中的条目，防止等待者永久挂起
///
/// 当 do_call 正常完成时，调用方将 completed 设为 true，Drop 不执行清理。
/// 当 fn_once panic 时，Drop 自动移除 HashMap 中的条目，使 Call 被释放，
/// 进而释放 Call 中的 sender，关闭 channel，唤醒等待者。
#[allow(clippy::type_complexity)]
struct CleanupGuard<V, E> {
    calls: Arc<Mutex<HashMap<String, Arc<Call<V, E>>>>>,
    key: String,
    completed: bool,
}

impl<V, E> Drop for CleanupGuard<V, E> {
    fn drop(&mut self) {
        if !self.completed {
            // fn_once panic —— 从 HashMap 移除条目
            // Arc<Call> 被释放 → Call.tx 被释放 → channel 关闭
            // 等待者的 rx.changed() 返回 RecvError，不再永久挂起
            if let Ok(mut calls) = self.calls.lock() {
                calls.remove(&self.key);
            }
        }
    }
}

/// Request Mergers
///
/// Merges multiple requests for the same key into a single call to the underlying function.
pub struct SingleFlight<V, E> {
    /// A map of in-progress calls, keyed by the request identifier
    #[allow(clippy::type_complexity)]
    calls: Arc<Mutex<HashMap<String, Arc<Call<V, E>>>>>,
}

impl<V, E> Clone for SingleFlight<V, E> {
    fn clone(&self) -> Self {
        Self {
            calls: Arc::clone(&self.calls),
        }
    }
}

impl<V: Clone + Send + 'static, E: Clone + Send + 'static> Default for SingleFlight<V, E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: Clone + Send + 'static, E: Clone + Send + 'static> SingleFlight<V, E> {
    pub fn new() -> Self {
        Self {
            calls: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// 对指定 key 执行 fn，确保并发调用只执行一次
    ///
    /// 注意：`std::sync::MutexGuard` 是 `!Send`，不能跨 `.await` 持有。
    /// 因此每个 lock 都被限定在独立的 `{}` 块内，确保 MutexGuard
    /// 在任何 `.await` 点之前释放。
    pub async fn do_call<F, Fut>(&self, key: &str, fn_once: F) -> Result<V, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<V, E>>,
    {
        // 检查是否有进行中的调用（MutexGuard 在 block 结束时释放）
        let subscriber = {
            let calls = self.calls.lock().unwrap();
            calls.get(key).map(|existing| existing.tx.subscribe())
        };

        if let Some(mut rx) = subscriber {
            rx.changed().await.expect("sender dropped unexpectedly");

            let result = rx.borrow().clone().expect("changed value should be 'Some'");
            return result;
        }

        let (tx, _rx) = watch::channel(None);

        // 创建新 Call 并插入 HashMap（MutexGuard 在 block 结束时释放）
        {
            let mut calls = self.calls.lock().unwrap();
            let call = Arc::new(Call { tx: tx.clone() });
            calls.insert(key.to_string(), call);
        }

        // CleanupGuard 确保 panic 时清理
        let mut guard = CleanupGuard {
            calls: Arc::clone(&self.calls),
            key: key.to_string(),
            completed: false,
        };

        let result = fn_once().await;

        // 标记为正常完成，guard 的 Drop 不会执行清理
        guard.completed = true;
        drop(guard);

        let _ = tx.send(Some(result.clone()));

        // 清理 HashMap（MutexGuard 在 block 结束时释放）
        {
            let mut calls = self.calls.lock().unwrap();
            calls.remove(key);
        }

        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn should_return_value_from_fn() {
        let sf: SingleFlight<String, String> = SingleFlight::new();

        let result = sf
            .do_call("key1", || async { Ok("value1".to_string()) })
            .await;

        assert_eq!(result.unwrap(), "value1");
    }

    #[tokio::test]
    async fn should_propagate_error_from_fn() {
        let sf: SingleFlight<String, String> = SingleFlight::new();

        let result = sf
            .do_call("key2", || async { Err("source error".to_string()) })
            .await;

        assert_eq!(result.unwrap_err(), "source error");
    }

    #[tokio::test]
    async fn should_coalesce_concurrent_requests_for_same_key() {
        let sf: SingleFlight<String, String> = SingleFlight::new();
        let call_count = Arc::new(AtomicUsize::new(0));

        // 发起 10 个并发请求，key 相同
        let mut handles = Vec::new();
        for _ in 0..10 {
            let sf = sf.clone();
            let call_count = call_count.clone();
            handles.push(tokio::spawn(async move {
                sf.do_call("same_key", || {
                    let call_count = call_count.clone();
                    async move {
                        // 模拟回源耗时
                        call_count.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Ok("shared_value".to_string())
                    }
                })
                .await
            }));
        }

        // 等待所有请求完成
        let mut results = Vec::new();
        for handle in handles {
            results.push(handle.await.unwrap());
        }

        // fn 只被调用了 1 次
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // 所有请求都收到了相同结果
        for result in &results {
            assert_eq!(result.as_ref().unwrap(), "shared_value");
        }
    }

    /// 验证 panic 安全：fn_once panic 后，calls map 应被清理
    /// 没有 CleanupGuard 时，stale entry 会导致第二次请求永久挂起
    #[tokio::test]
    async fn should_cleanup_calls_map_when_fn_panics() {
        let sf: SingleFlight<String, String> = SingleFlight::new();

        // 在独立任务中触发 panic
        let sf_clone = sf.clone();
        let handle = tokio::spawn(async move {
            sf_clone
                .do_call("panic_key", || async {
                    panic!("intentional panic for testing")
                })
                .await
        });

        // 任务应该因 panic 而失败
        let result = handle.await;
        assert!(result.is_err());
        assert!(result.unwrap_err().is_panic());

        // 新请求应该能正常工作
        // 如果 CleanupGuard 缺失，stale entry 会导致此请求永久挂起
        let recovered = tokio::time::timeout(
            Duration::from_secs(2),
            sf.do_call("panic_key", || async { Ok("recovered".to_string()) }),
        )
        .await
        .expect("request should not hang — calls map not cleaned up after panic");
        assert_eq!(recovered.unwrap(), "recovered");
    }

    #[tokio::test]
    async fn should_allow_different_keys_to_execute_independently() {
        let sf: SingleFlight<String, String> = SingleFlight::new();
        let call_count = Arc::new(AtomicUsize::new(0));

        let sf_clone = sf.clone();
        let count_clone = call_count.clone();

        // 两个不同 key 应该各自执行一次
        let h1 = tokio::spawn(async move {
            sf_clone
                .do_call("key_a", || {
                    let c = count_clone.clone();
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Ok("a".to_string())
                    }
                })
                .await
                .unwrap()
        });

        let sf_clone2 = sf.clone();
        let count_clone2 = call_count.clone();

        let h2 = tokio::spawn(async move {
            sf_clone2
                .do_call("key_b", || {
                    let c = count_clone2.clone();
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Ok("b".to_string())
                    }
                })
                .await
                .unwrap()
        });

        let r1 = h1.await.unwrap();
        let r2 = h2.await.unwrap();

        assert_eq!(r1, "a");
        assert_eq!(r2, "b");
        // 两个不同 key 各调一次
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }
}
