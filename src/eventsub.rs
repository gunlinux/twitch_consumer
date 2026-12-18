use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tracing::info;

use crate::token::TokenManager;

pub const EVENT_SUB_URL: &str = "https://api.twitch.tv/helix/eventsub/subscriptions";

#[derive(Clone)]
pub struct EventSubClient {
    client_id: String,
    token_manager: Arc<TokenManager>,
    http: reqwest::Client,
}

impl EventSubClient {
    pub fn new(client_id: &str, token_manager: Arc<TokenManager>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client_id: client_id.to_string(),
            token_manager,
            http,
        }
    }

    async fn access_token(&self) -> Result<String> {
        self.token_manager.get_access_token().await
    }

    pub async fn create_sub_chat_message(
        &self,
        session_id: &str,
        broadcaster_user_id: &str,
        user_id: &str,
    ) -> Result<()> {
        let body = json!({
            "type": "channel.chat.message",
            "version": "1",
            "condition": {
                "broadcaster_user_id": broadcaster_user_id,
                "user_id": user_id,
            },
            "transport": {"method": "websocket", "session_id": session_id},
        });
        let response = self
            .http
            .post(EVENT_SUB_URL)
            .bearer_auth(self.access_token().await?)
            .header("Client-Id", &self.client_id)
            .header("Content-Type", "application/json")
            .json(&body)
            .send()
            .await
            .context("eventsub subscribe request failed")?;
        let status = response.status();
        info!(
            "eventsub subscribe channel.chat.message: {}",
            status.as_u16()
        );
        if status != StatusCode::ACCEPTED {
            bail!("subscribe failed: HTTP {}", status.as_u16());
        }
        Ok(())
    }

    pub async fn get_subs(&self) -> Result<Vec<Value>> {
        let token = self.access_token().await?;
        let mut results = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut request = self
                .http
                .get(EVENT_SUB_URL)
                .bearer_auth(&token)
                .header("Client-Id", &self.client_id);
            if let Some(after) = &cursor {
                request = request.query(&[("after", after)]);
            }
            let response = request
                .send()
                .await
                .context("eventsub list subs request failed")?;
            let status = response.status().as_u16();
            if status != 200 {
                bail!("list subs failed: HTTP {status}");
            }
            let data: Value = response
                .json()
                .await
                .context("parse eventsub subscriptions")?;
            if let Some(items) = data.get("data").and_then(Value::as_array) {
                results.extend(items.iter().cloned());
            }
            cursor = data
                .get("pagination")
                .and_then(|p| p.get("cursor"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if cursor.is_none() {
                break;
            }
        }
        Ok(results)
    }

    pub async fn delete_event_sub(&self, eventsub_id: &str) -> Result<()> {
        let response = self
            .http
            .delete(EVENT_SUB_URL)
            .bearer_auth(self.access_token().await?)
            .header("Client-Id", &self.client_id)
            .query(&[("id", eventsub_id)])
            .send()
            .await
            .context("eventsub delete sub request failed")?;
        let status = response.status().as_u16();
        if status != 204 {
            bail!("delete sub failed: HTTP {status}");
        }
        Ok(())
    }
}
