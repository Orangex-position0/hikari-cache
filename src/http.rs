use serde::{Deserialize, Serialize};

pub mod client;
pub mod server;

// Shared response type: serialized by the server, deserialized by the client.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct CacheResponse {
    pub value: Option<String>,
    pub status: String,
}

impl CacheResponse {
    pub const STATUS_HIT: &'static str = "hit";
    pub const STATUS_MISS: &'static str = "miss";

    pub fn hit(value: String) -> Self {
        Self {
            value: Some(value),
            status: Self::STATUS_HIT.to_string(),
        }
    }

    pub fn miss() -> Self {
        Self {
            value: None,
            status: Self::STATUS_MISS.to_string(),
        }
    }
}
