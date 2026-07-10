use thiserror::Error;

#[derive(Error, Debug, Clone)]
pub enum CacheError {
    /// 回源加载失败
    #[error("getter error: {0}")]
    GetterError(String),

    /// 缓存内部错误
    #[error("cache internal error: {0}")]
    InternalError(String),

    /// 请求超时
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
