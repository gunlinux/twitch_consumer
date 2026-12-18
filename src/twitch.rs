use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tracing::{debug, info, warn};

use crate::entities::{Message, value_to_string};
use crate::eventsub::EventSubClient;
use crate::token::TokenManager;

pub const WS_URL: &str = "wss://eventsub.wss.twitch.tv/ws";
const CHAT_MESSAGE_TYPE: &str = "channel.chat.message";
const DEDUP_MAX_SIZE: usize = 500;
const RECONNECT_MAX_S: f64 = 60.0;

pub fn parse_timestamp(value: Option<&str>) -> DateTime<Utc> {
    let Some(value) = value.filter(|v| !v.is_empty()) else {
        return Utc::now();
    };
    DateTime::parse_from_rfc3339(value)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

pub fn parse_chat_message(data: &Value) -> Option<Message> {
    let metadata = data.get("metadata");
    let subscription_type = metadata
        .and_then(|m| m.get("subscription_type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if subscription_type != CHAT_MESSAGE_TYPE {
        return None;
    }
    let event = data
        .get("payload")
        .and_then(|p| p.get("event"))
        .unwrap_or(&Value::Null);
    let text = value_to_string(event.get("message").and_then(|m| m.get("text")));
    if text.is_empty() {
        return None;
    }
    let author = {
        let name = value_to_string(event.get("chatter_user_name"));
        if !name.is_empty() {
            name
        } else {
            let login = value_to_string(event.get("chatter_user_login"));
            if login.is_empty() {
                "unknown".to_string()
            } else {
                login
            }
        }
    };
    let id = {
        let id = metadata
            .and_then(|m| m.get("message_id"))
            .map(|v| value_to_string(Some(v)))
            .unwrap_or_default();
        if id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            id
        }
    };
    let timestamp = metadata
        .and_then(|m| m.get("message_timestamp"))
        .and_then(Value::as_str);
    Some(Message {
        id,
        author,
        author_id: value_to_string(event.get("chatter_user_id")),
        text,
        timestamp: parse_timestamp(timestamp),
        platform: "twitch".into(),
        stream_id: value_to_string(event.get("broadcaster_user_id")),
    })
}

#[derive(Default)]
struct EventOutcome {
    message: Option<Message>,
    close: bool,
}

pub struct TwitchProvider {
    eventsub: EventSubClient,
    broadcaster_user_id: String,
    user_id: String,
    keep_alive_timeout: u64,
    heartbeat: Duration,
    session_id: Option<String>,
    reconnect_url: Option<String>,
    last_seen: Option<Instant>,
    seen_ids: VecDeque<String>,
    seen_set: HashSet<String>,
}

impl TwitchProvider {
    pub fn new(
        client_id: &str,
        token_manager: Arc<TokenManager>,
        broadcaster_user_id: &str,
        user_id: &str,
    ) -> Self {
        let keep_alive_timeout = 30_u64;
        Self {
            eventsub: EventSubClient::new(client_id, token_manager),
            broadcaster_user_id: broadcaster_user_id.to_string(),
            user_id: user_id.to_string(),
            keep_alive_timeout,
            heartbeat: Duration::from_secs(keep_alive_timeout.min(25)),
            session_id: None,
            reconnect_url: None,
            last_seen: None,
            seen_ids: VecDeque::new(),
            seen_set: HashSet::new(),
        }
    }

    async fn send_system(tx: &mpsc::Sender<Message>, text: String) -> bool {
        tx.send(Message::system(text)).await.is_ok()
    }

    pub async fn run(mut self, tx: mpsc::Sender<Message>) {
        let mut connect_url = WS_URL.to_string();
        let mut is_reconnect = false;
        let mut backoff = 1.0_f64;
        loop {
            let mut saw_message = false;
            let result = self
                .read_session(&connect_url, is_reconnect, &tx, &mut saw_message)
                .await;
            if saw_message {
                backoff = 1.0;
            }
            let reason = match result {
                Ok(()) => "connection closed by server".to_string(),
                Err(err) => format!("connection error: {err}"),
            };
            if let Some(url) = self.reconnect_url.take() {
                connect_url = url;
                is_reconnect = true;
                if !Self::send_system(
                    &tx,
                    format!("[twitch] {reason}, switching to reconnect URL"),
                )
                .await
                {
                    return;
                }
                continue;
            }
            connect_url = WS_URL.to_string();
            is_reconnect = false;
            let jitter = if backoff > 0.0 {
                rand::thread_rng().gen_range(0.0..(backoff * 0.1).max(f64::EPSILON))
            } else {
                0.0
            };
            let delay = (backoff + jitter).min(RECONNECT_MAX_S);
            if !Self::send_system(
                &tx,
                format!("[twitch] {reason}, reconnecting in {delay:.1}s"),
            )
            .await
            {
                return;
            }
            tokio::time::sleep(Duration::from_secs_f64(delay)).await;
            backoff = (backoff * 2.0).min(RECONNECT_MAX_S);
        }
    }

    async fn read_session(
        &mut self,
        connect_url: &str,
        is_reconnect: bool,
        tx: &mpsc::Sender<Message>,
        saw_message: &mut bool,
    ) -> Result<()> {
        let mut url = url::Url::parse(connect_url).map_err(|e| anyhow!("invalid ws url: {e}"))?;
        if !is_reconnect {
            url.query_pairs_mut().append_pair(
                "keepalive_timeout_seconds",
                &self.keep_alive_timeout.to_string(),
            );
        }
        let (mut ws, _) = connect_async(url.as_str())
            .await
            .map_err(|e| anyhow!("{e}"))?;

        let welcome = loop {
            match ws.next().await {
                Some(Ok(WsMessage::Text(text))) => break text.to_string(),
                Some(Ok(WsMessage::Ping(payload))) => {
                    self.last_seen = Some(Instant::now());
                    let _ = ws.send(WsMessage::Pong(payload)).await;
                    let _ = ws.flush().await;
                }
                Some(Ok(WsMessage::Pong(_))) => {
                    self.last_seen = Some(Instant::now());
                }
                Some(Ok(other)) => bail!("unexpected welcome frame: {other:?}"),
                Some(Err(err)) => return Err(anyhow!("{err}")),
                None => bail!("connection closed before welcome"),
            }
        };
        let event: Value = serde_json::from_str(&welcome).context("parse welcome json")?;
        let _ = self.process_event(&event);
        if self.session_id.is_none() {
            warn!("no session_id after welcome, reconnecting");
            return Ok(());
        }
        if !is_reconnect {
            self.subscribe().await?;
        }

        let mut heartbeat = tokio::time::interval(self.heartbeat);
        heartbeat.tick().await;
        loop {
            tokio::select! {
                _ = heartbeat.tick() => {
                    if let Some(last_seen) = self.last_seen {
                        let idle = last_seen.elapsed().as_secs_f64();
                        if idle > (self.keep_alive_timeout * 2) as f64 {
                            warn!("connection stale ({idle:.0}s no traffic), closing");
                            let _ = ws.close(None).await;
                            return Ok(());
                        }
                    }
                    if ws.send(WsMessage::Ping(Default::default())).await.is_err() {
                        return Ok(());
                    }
                    let _ = ws.flush().await;
                }
                frame = ws.next() => {
                    match frame {
                        None => return Ok(()),
                        Some(Err(err)) => return Err(anyhow!("{err}")),
                        Some(Ok(WsMessage::Text(text))) => {
                            self.last_seen = Some(Instant::now());
                            let event: Value = serde_json::from_str(text.as_str())
                                .context("parse eventsub message json")?;
                            let outcome = self.process_event(&event);
                            if let Some(message) = outcome.message {
                                *saw_message = true;
                                if tx.send(message).await.is_err() {
                                    return Ok(());
                                }
                            }
                            if outcome.close {
                                let _ = ws.close(None).await;
                                return Ok(());
                            }
                        }
                        Some(Ok(WsMessage::Ping(payload))) => {
                            self.last_seen = Some(Instant::now());
                            let _ = ws.send(WsMessage::Pong(payload)).await;
                            let _ = ws.flush().await;
                        }
                        Some(Ok(WsMessage::Pong(_))) => {
                            self.last_seen = Some(Instant::now());
                        }
                        Some(Ok(WsMessage::Close(_))) => return Ok(()),
                        Some(Ok(_)) => {
                            self.last_seen = Some(Instant::now());
                        }
                    }
                }
            }
        }
    }

    fn process_event(&mut self, event: &Value) -> EventOutcome {
        self.last_seen = Some(Instant::now());
        let message_type = event
            .get("metadata")
            .and_then(|m| m.get("message_type"))
            .and_then(Value::as_str)
            .unwrap_or("");
        match message_type {
            "session_welcome" => {
                info!("got welcome message");
                self.session_id = event
                    .get("payload")
                    .and_then(|p| p.get("session"))
                    .and_then(|s| s.get("id"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                EventOutcome::default()
            }
            "session_keepalive" => {
                debug!("updated last seen");
                EventOutcome::default()
            }
            "session_reconnect" => {
                let reconnect_url = event
                    .get("payload")
                    .and_then(|p| p.get("session"))
                    .and_then(|s| s.get("reconnect_url"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                info!("session reconnect requested, url={:?}", reconnect_url);
                self.reconnect_url = reconnect_url;
                EventOutcome {
                    message: None,
                    close: true,
                }
            }
            "revocation" => EventOutcome {
                message: None,
                close: true,
            },
            "notification" => EventOutcome {
                message: self.handle_notification(event),
                close: false,
            },
            _ => EventOutcome::default(),
        }
    }

    fn handle_notification(&mut self, event: &Value) -> Option<Message> {
        let message_id = event
            .get("metadata")
            .and_then(|m| m.get("message_id"))
            .map(|v| value_to_string(Some(v)))
            .unwrap_or_default();
        if !message_id.is_empty() {
            if self.seen_set.contains(&message_id) {
                debug!("duplicate message_id {message_id}, skipping");
                return None;
            }
            self.seen_set.insert(message_id.clone());
            self.seen_ids.push_back(message_id);
            if self.seen_ids.len() > DEDUP_MAX_SIZE
                && let Some(old) = self.seen_ids.pop_front()
            {
                self.seen_set.remove(&old);
            }
        }
        parse_chat_message(event)
    }

    async fn subscribe(&mut self) -> Result<()> {
        let session_id = self.session_id.clone().unwrap_or_default();
        self.eventsub
            .create_sub_chat_message(&session_id, &self.broadcaster_user_id, &self.user_id)
            .await?;
        let subs = self.eventsub.get_subs().await?;
        for sub in subs {
            let sub_session = sub
                .get("transport")
                .and_then(|t| t.get("session_id"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if !sub_session.is_empty() && sub_session != session_id {
                let sub_id = value_to_string(sub.get("id"));
                info!("deleting stale sub {sub_id} (session {sub_session})");
                self.eventsub.delete_event_sub(&sub_id).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn notification(message_id: &str, text: &str, subscription_type: &str) -> Value {
        json!({
            "metadata": {
                "message_id": message_id,
                "message_type": "notification",
                "message_timestamp": "2024-01-01T00:00:00Z",
                "subscription_type": subscription_type,
                "subscription_version": "1"
            },
            "payload": {"event": {
                "broadcaster_user_id": "987",
                "broadcaster_user_login": "chan",
                "chatter_user_id": "123",
                "chatter_user_login": "viewer",
                "chatter_user_name": "Viewer",
                "message": {"text": text},
                "message_type": "chat"
            }}
        })
    }

    #[test]
    fn parses_chat_message() {
        let msg = parse_chat_message(&notification("m1", "hello", "channel.chat.message")).unwrap();
        assert_eq!(msg.id, "m1");
        assert_eq!(msg.author, "Viewer");
        assert_eq!(msg.author_id, "123");
        assert_eq!(msg.text, "hello");
        assert_eq!(msg.platform, "twitch");
        assert_eq!(msg.stream_id, "987");
        assert_eq!(
            msg.timestamp,
            DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        );

        assert!(parse_chat_message(&notification("m1", "hi", "channel.follow")).is_none());
        assert!(parse_chat_message(&notification("m1", "", "channel.chat.message")).is_none());

        let mut no_id = notification("", "hi", "channel.chat.message");
        let msg = parse_chat_message(&no_id).unwrap();
        assert!(!msg.id.is_empty());
        no_id["metadata"]["message_id"] = json!("generated");
        assert!(parse_timestamp(Some("not-a-date")).timestamp() > 0);
    }

    #[tokio::test]
    async fn provider_event_processing() {
        let auth = crate::token::TwitchAuth::new("cid", "secret", "http://localhost");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://postgres:postgres@localhost:1/none")
            .unwrap();
        let manager = Arc::new(TokenManager::new(pool, auth, 1));
        let mut provider = TwitchProvider::new("cid", manager, "987", "456");

        let welcome = json!({
            "metadata": {"message_type": "session_welcome", "message_id": "w1"},
            "payload": {"session": {"id": "sess-1"}}
        });
        let outcome = provider.process_event(&welcome);
        assert!(outcome.message.is_none());
        assert_eq!(provider.session_id.as_deref(), Some("sess-1"));

        let event = notification("dup-1", "hello", "channel.chat.message");
        assert!(provider.process_event(&event).message.is_some());
        let duplicate = provider.process_event(&event);
        assert!(duplicate.message.is_none());

        let reconnect = json!({
            "metadata": {"message_type": "session_reconnect", "message_id": "r1"},
            "payload": {"session": {"reconnect_url": "wss://new.example/ws"}}
        });
        let outcome = provider.process_event(&reconnect);
        assert!(outcome.close);
        assert_eq!(
            provider.reconnect_url.as_deref(),
            Some("wss://new.example/ws")
        );
    }
}
