use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct Message {
    pub id: String,
    pub author: String,
    pub author_id: String,
    pub text: String,
    #[allow(dead_code)]
    pub timestamp: DateTime<Utc>,
    pub platform: String,
    pub stream_id: String,
}

impl Message {
    pub fn system(text: String) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            author: "system".into(),
            author_id: String::new(),
            text,
            timestamp: Utc::now(),
            platform: "system".into(),
            stream_id: String::new(),
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct User {
    pub id: i64,
    pub twitch_id: String,
    pub login: String,
    pub display_name: String,
    #[allow(dead_code)]
    pub profile_image_url: String,
}

#[derive(Debug, Clone)]
pub struct TokenResponse {
    pub access_token: String,
    pub expires_in: i64,
    pub token_type: String,
    pub refresh_token: String,
    pub last_updated: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MessageCreate {
    pub body: String,
    pub source: i32,
    pub message_id: String,
    pub author_id: String,
    pub author: String,
    pub stream_id: String,
    pub channel_id: String,
}

pub fn value_to_string(value: Option<&serde_json::Value>) -> String {
    match value {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(serde_json::Value::Number(n)) => n.to_string(),
        Some(serde_json::Value::Bool(b)) => b.to_string(),
        Some(serde_json::Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}
