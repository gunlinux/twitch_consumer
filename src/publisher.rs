use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::HeaderMap;
use async_nats::jetstream::stream::{
    Config as StreamConfig, DiscardPolicy, RetentionPolicy, StorageType,
};
use tracing::info;

use crate::entities::{Message, MessageCreate};

pub const STREAM_SUBJECTS: &[&str] = &["chat.messages.>"];
pub const STREAM_MAX_BYTES: i64 = 1_073_741_824;
pub const STREAM_MAX_AGE_SECS: u64 = 7 * 24 * 3600;
pub const STREAM_DUPLICATE_WINDOW_SECS: u64 = 120;

#[derive(Clone, Debug)]
pub struct PublisherConfig {
    pub nats_subject: String,
}

pub fn to_message_create(message: &Message, channel_id: &str) -> MessageCreate {
    MessageCreate {
        body: message.text.clone(),
        source: 0,
        message_id: message.id.clone(),
        author_id: if message.author_id.is_empty() {
            message.author.clone()
        } else {
            message.author_id.clone()
        },
        author: message.author.clone(),
        stream_id: if message.stream_id.is_empty() {
            channel_id.to_string()
        } else {
            message.stream_id.clone()
        },
        channel_id: channel_id.to_string(),
    }
}

pub fn nats_connect_options(
    dsn: &str,
) -> Result<(async_nats::ConnectOptions, async_nats::ServerAddr)> {
    let addr: async_nats::ServerAddr = dsn
        .parse()
        .map_err(|e| anyhow::anyhow!("parse nats url: {e}"))?;
    let options = match (addr.username(), addr.password()) {
        (Some(user), Some(pass)) => {
            async_nats::ConnectOptions::with_user_and_password(user.to_string(), pass.to_string())
        }
        (Some(user), None) => {
            async_nats::ConnectOptions::with_user_and_password(user.to_string(), String::new())
        }
        _ => async_nats::ConnectOptions::default(),
    };
    Ok((options, addr))
}

pub async fn ensure_topology(
    jetstream: &async_nats::jetstream::Context,
    stream_name: &str,
) -> Result<()> {
    if jetstream.get_stream(stream_name).await.is_ok() {
        return Ok(());
    }
    let config = StreamConfig {
        name: stream_name.to_string(),
        subjects: STREAM_SUBJECTS.iter().map(|s| s.to_string()).collect(),
        max_bytes: STREAM_MAX_BYTES,
        max_age: Duration::from_secs(STREAM_MAX_AGE_SECS),
        duplicate_window: Duration::from_secs(STREAM_DUPLICATE_WINDOW_SECS),
        retention: RetentionPolicy::Limits,
        discard: DiscardPolicy::Old,
        storage: StorageType::File,
        ..Default::default()
    };
    jetstream
        .create_stream(config)
        .await
        .with_context(|| format!("create {stream_name} stream"))?;
    Ok(())
}

pub async fn publish_message(
    client: &async_nats::Client,
    message: &Message,
    config: &PublisherConfig,
) -> Result<()> {
    let payload = to_message_create(message, &message.stream_id);
    let bytes = serde_json::to_vec(&payload).context("serialize message")?;
    let mut headers = HeaderMap::new();
    headers.insert("Nats-Msg-Id", format!("TWITCH:{}", payload.message_id));
    client
        .publish_with_headers(config.nats_subject.clone(), headers, bytes.into())
        .await
        .context("publish to nats")?;
    client.flush().await.context("flush nats")?;
    info!(
        message_id = %payload.message_id,
        author_id = %payload.author_id,
        "Published message"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn make_message() -> Message {
        Message {
            id: "tw-1".into(),
            author: "Viewer".into(),
            author_id: "12345".into(),
            text: "hello".into(),
            timestamp: Utc::now(),
            platform: "twitch".into(),
            stream_id: "98765".into(),
        }
    }

    #[test]
    fn maps_fields() {
        let create = to_message_create(&make_message(), "98765");
        assert_eq!(create.body, "hello");
        assert_eq!(create.source, 0);
        assert_eq!(create.message_id, "tw-1");
        assert_eq!(create.author_id, "12345");
        assert_eq!(create.author, "Viewer");
        assert_eq!(create.stream_id, "98765");
        assert_eq!(create.channel_id, "98765");
    }

    #[test]
    fn author_id_falls_back_to_author() {
        let mut message = make_message();
        message.author_id.clear();
        assert_eq!(to_message_create(&message, "98765").author_id, "Viewer");
    }

    #[test]
    fn stream_id_falls_back_to_channel() {
        let mut message = make_message();
        message.stream_id.clear();
        let create = to_message_create(&message, "11111");
        assert_eq!(create.stream_id, "11111");
        assert_eq!(create.channel_id, "11111");
    }

    #[test]
    fn extracts_nats_credentials() {
        let (_, addr) = nats_connect_options("nats://app:secret@localhost:4222").unwrap();
        assert_eq!(addr.username(), Some("app"));
        assert_eq!(addr.password(), Some("secret"));
    }
}
