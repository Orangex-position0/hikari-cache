use thiserror::Error;

#[derive(Error, Debug, Clone)]
pub enum CacheError {
    /// Failed to load from the backing source (getter).
    #[error("getter error: {0}")]
    GetterError(String),

    /// Internal cache error.
    #[error("cache internal error: {0}")]
    InternalError(String),

    /// Request timeout.
    #[error("request timeout: {0}")]
    Timeout(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_display_getter_error_message() {
        let err = CacheError::GetterError("db connection failed".to_string());
        let msg = err.to_string();
        assert!(msg.contains("db connection failed"));
    }

    #[test]
    fn should_display_internal_error_message() {
        let err = CacheError::InternalError("lock poisoned".to_string());
        let msg = err.to_string();
        assert!(msg.contains("lock poisoned"));
    }

    #[test]
    fn should_display_timeout_error_message() {
        let err = CacheError::Timeout("deadline exceeded".to_string());
        let msg = err.to_string();
        assert!(msg.contains("deadline exceeded"));
    }
}
