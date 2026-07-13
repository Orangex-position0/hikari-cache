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

/// Ensures the entry in `calls` is removed when `fn_once` panics, so waiters never hang forever.
///
/// When `do_call` completes normally, the caller sets `completed` to true and `Drop` does nothing.
/// When `fn_once` panics, `Drop` removes the entry from the HashMap, which drops the `Call`,
/// which in turn drops the sender inside `Call`, closing the channel and waking the waiters.
#[allow(clippy::type_complexity)]
struct CleanupGuard<V, E> {
    calls: Arc<Mutex<HashMap<String, Arc<Call<V, E>>>>>,
    key: String,
    completed: bool,
}

impl<V, E> Drop for CleanupGuard<V, E> {
    fn drop(&mut self) {
        if !self.completed {
            // fn_once panicked — remove the entry from the HashMap.
            // Arc<Call> is dropped -> Call.tx is dropped -> channel is closed.
            // The waiter's rx.changed() then returns RecvError instead of hanging forever.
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

    /// Runs `fn` for the given key, ensuring concurrent calls only execute it once.
    ///
    /// Note: `std::sync::MutexGuard` is `!Send` and must not be held across `.await`.
    /// Each lock is therefore confined to its own `{}` block so the MutexGuard is
    /// released before any `.await` point.
    pub async fn do_call<F, Fut>(&self, key: &str, fn_once: F) -> Result<V, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<V, E>>,
    {
        // Check for an in-progress call (MutexGuard released at end of block).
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

        // Create a new Call and insert it into the HashMap (MutexGuard released at end of block).
        {
            let mut calls = self.calls.lock().unwrap();
            let call = Arc::new(Call { tx: tx.clone() });
            calls.insert(key.to_string(), call);
        }

        // CleanupGuard ensures cleanup on panic.
        let mut guard = CleanupGuard {
            calls: Arc::clone(&self.calls),
            key: key.to_string(),
            completed: false,
        };

        let result = fn_once().await;

        // Mark as completed; the guard's Drop will not clean up.
        guard.completed = true;
        drop(guard);

        let _ = tx.send(Some(result.clone()));

        // Clean up the HashMap (MutexGuard released at end of block).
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

        // Spawn 10 concurrent requests for the same key.
        let mut handles = Vec::new();
        for _ in 0..10 {
            let sf = sf.clone();
            let call_count = call_count.clone();
            handles.push(tokio::spawn(async move {
                sf.do_call("same_key", || {
                    let call_count = call_count.clone();
                    async move {
                        // Simulate the latency of loading from the backing source.
                        call_count.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Ok("shared_value".to_string())
                    }
                })
                .await
            }));
        }

        // Wait for all requests to finish.
        let mut results = Vec::new();
        for handle in handles {
            results.push(handle.await.unwrap());
        }

        // fn is called only once.
        assert_eq!(call_count.load(Ordering::SeqCst), 1);

        // All requests receive the same result.
        for result in &results {
            assert_eq!(result.as_ref().unwrap(), "shared_value");
        }
    }

    /// Verifies panic safety: after fn_once panics, the calls map should be cleaned up.
    /// Without CleanupGuard, a stale entry would make the second request hang forever.
    #[tokio::test]
    async fn should_cleanup_calls_map_when_fn_panics() {
        let sf: SingleFlight<String, String> = SingleFlight::new();

        // Trigger a panic in a separate task.
        let sf_clone = sf.clone();
        let handle = tokio::spawn(async move {
            sf_clone
                .do_call("panic_key", || async {
                    panic!("intentional panic for testing")
                })
                .await
        });

        // The task should fail due to the panic.
        let result = handle.await;
        assert!(result.is_err());
        assert!(result.unwrap_err().is_panic());

        // A new request should work normally.
        // Without CleanupGuard, a stale entry would make this request hang forever.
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

        // Two different keys should each execute once.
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
        // Each of the two different keys is called once.
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }
}
