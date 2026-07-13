use crate::error::CacheError;
use async_trait::async_trait;
use bytes::Bytes;

/// Abstraction for a data source.
///
/// Implement this trait to integrate your own data source (e.g. database, API).
///
/// Return value semantics:
///   - `Ok(Some(value))` — data found in the source
///   - `Ok(None)`        — data does not exist (triggers null-value caching)
///   - `Err`             — source lookup failed (error is not cached)
#[async_trait]
pub trait Getter: Send + Sync {
    /// Fetches the value associated with `key` from the underlying data source.
    async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    /// Mock getter for testing.
    struct MockGetter {
        data: std::collections::HashMap<String, Bytes>,
    }

    #[async_trait]
    impl Getter for MockGetter {
        async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
            Ok(self.data.get(key).cloned())
        }
    }

    #[tokio::test]
    async fn should_return_some_when_key_exists() {
        let mut data = std::collections::HashMap::new();
        data.insert("hello".to_string(), Bytes::from("world"));
        let getter = MockGetter { data };

        let result = getter.get("hello").await.unwrap();
        assert_eq!(result, Some(Bytes::from("world")));
    }

    #[tokio::test]
    async fn should_return_none_when_key_not_exists() {
        let data = std::collections::HashMap::new();
        let getter = MockGetter { data };

        let result = getter.get("missing").await.unwrap();
        assert_eq!(result, None);
    }
}
