use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use reqwest::header::CONTENT_TYPE;
use serde_json::Value;
use sqlx::PgPool;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::db;
use crate::entities::{TokenResponse, value_to_string};

pub const TOKEN_URL: &str = "https://id.twitch.tv/oauth2/token";
pub const TWITCH_AUTH: &str = "https://id.twitch.tv/oauth2/authorize";
pub const USERS_URL: &str = "https://api.twitch.tv/helix/users";
pub const SCOPES: &[&str] = &["user:read:chat"];
pub const REFRESH_TOKEN_DELTA: f64 = 6000.0;

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn parse_token_response(data: &Value) -> Result<TokenResponse> {
    let access_token = data
        .get("access_token")
        .map(|v| value_to_string(Some(v)))
        .unwrap_or_default();
    if access_token.is_empty() {
        bail!("token response missing access_token");
    }
    let expires_in = match data.get("expires_in") {
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .unwrap_or(0),
        Some(Value::String(s)) => s.trim().parse::<i64>().unwrap_or(0),
        _ => 0,
    };
    let token_type = data
        .get("token_type")
        .map(|v| value_to_string(Some(v)))
        .unwrap_or_default();
    let refresh_token = data
        .get("refresh_token")
        .filter(|v| !v.is_null())
        .map(|v| value_to_string(Some(v)))
        .unwrap_or_default();
    Ok(TokenResponse {
        access_token,
        expires_in,
        token_type,
        refresh_token,
        last_updated: now_secs(),
    })
}

#[derive(Clone)]
pub struct TwitchAuth {
    client_id: String,
    client_secret: String,
    redirect_uri: String,
    http: reqwest::Client,
}

impl TwitchAuth {
    pub fn new(client_id: &str, client_secret: &str, redirect_uri: &str) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client_id: client_id.to_string(),
            client_secret: client_secret.to_string(),
            redirect_uri: redirect_uri.to_string(),
            http,
        }
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    async fn req_token(&self, params: &[(&str, String)]) -> Result<TokenResponse> {
        let mut backoff = 1.0_f64;
        for attempt in 0..4 {
            let response = self
                .http
                .post(TOKEN_URL)
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .query(params)
                .send()
                .await
                .context("token request failed")?;
            let status = response.status().as_u16();
            if status == 200 {
                let data: Value = response.json().await.context("parse token response")?;
                return parse_token_response(&data);
            }
            if status == 429 {
                let retry_after = response
                    .headers()
                    .get("Retry-After")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(backoff);
                warn!("token rate limited, retrying after {retry_after:.1} s");
                tokio::time::sleep(Duration::from_secs_f64(retry_after.max(0.0))).await;
            } else if status >= 500 && attempt < 3 {
                warn!(
                    "token server error {status}, retrying (attempt {})",
                    attempt + 1
                );
                tokio::time::sleep(Duration::from_secs_f64(backoff)).await;
                backoff = (backoff * 2.0).min(30.0);
            } else {
                bail!("Wrong response_status: {status}");
            }
        }
        bail!("Token request failed after retries");
    }

    pub async fn refresh_token(&self, token: &TokenResponse) -> Result<TokenResponse> {
        info!("refreshing token");
        let params = vec![
            ("grant_type", "refresh_token".to_string()),
            ("client_id", self.client_id.clone()),
            ("client_secret", self.client_secret.clone()),
            ("refresh_token", token.refresh_token.clone()),
        ];
        self.req_token(&params).await
    }

    pub async fn get_token_from_code(&self, code: &str) -> Result<TokenResponse> {
        let params = vec![
            ("client_id", self.client_id.clone()),
            ("code", code.to_string()),
            ("client_secret", self.client_secret.clone()),
            ("grant_type", "authorization_code".to_string()),
            ("scope", SCOPES.join(" ")),
            ("redirect_uri", self.redirect_uri.clone()),
        ];
        self.req_token(&params).await
    }

    pub async fn get_user_profile(&self, access_token: &str) -> Result<Value> {
        let response = self
            .http
            .get(USERS_URL)
            .bearer_auth(access_token)
            .header("Client-Id", &self.client_id)
            .send()
            .await
            .context("users call failed")?;
        let status = response.status().as_u16();
        if status != 200 {
            bail!("users call failed: HTTP {status}");
        }
        let data: Value = response.json().await.context("parse users response")?;
        let user = data
            .get("data")
            .and_then(Value::as_array)
            .and_then(|users| users.first())
            .filter(|u| u.is_object())
            .cloned();
        match user {
            Some(user) => Ok(user),
            None if data
                .get("data")
                .and_then(Value::as_array)
                .map(|a| a.is_empty())
                .unwrap_or(true) =>
            {
                bail!("users call returned no data")
            }
            None => bail!("unexpected users payload"),
        }
    }

    pub fn generate_code_url(&self, state: &str) -> String {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query.append_pair("response_type", "code");
        query.append_pair("client_id", &self.client_id);
        query.append_pair("redirect_uri", &self.redirect_uri);
        query.append_pair("scope", &SCOPES.join(" "));
        query.append_pair("state", state);
        format!("{TWITCH_AUTH}?{}", query.finish())
    }
}

pub struct TokenManager {
    pool: PgPool,
    auth: TwitchAuth,
    user_id: i64,
    token: Mutex<Option<TokenResponse>>,
}

impl TokenManager {
    pub fn new(pool: PgPool, auth: TwitchAuth, user_id: i64) -> Self {
        Self {
            pool,
            auth,
            user_id,
            token: Mutex::new(None),
        }
    }

    pub async fn has_token(&self) -> bool {
        self.token.lock().await.is_some()
    }

    pub async fn load_token(&self) -> Result<()> {
        let token = db::load_token(&self.pool, self.user_id).await?;
        *self.token.lock().await = token;
        Ok(())
    }

    #[allow(dead_code)]
    pub async fn save_token(&self) -> Result<()> {
        let token = self.token.lock().await.clone();
        let token = token.ok_or_else(|| anyhow::anyhow!("No token loaded"))?;
        db::save_token(&self.pool, self.user_id, &token).await?;
        Ok(())
    }

    pub async fn get_access_token(&self) -> Result<String> {
        {
            if self.token.lock().await.is_none() {
                bail!("No token loaded");
            }
        }
        let mut guard = self.token.lock().await;
        let token = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("No token loaded"))?;
        if (token.last_updated + token.expires_in as f64 - now_secs()) < REFRESH_TOKEN_DELTA {
            info!("token close to expiry, refreshing");
            let refreshed = self.auth.refresh_token(token).await?;
            db::save_token(&self.pool, self.user_id, &refreshed).await?;
            let access = refreshed.access_token.clone();
            *guard = Some(refreshed);
            return Ok(access);
        }
        Ok(token.access_token.clone())
    }

    #[allow(dead_code)]
    pub async fn refresh_token(&self) -> Result<()> {
        let mut guard = self.token.lock().await;
        let token = guard
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("No token loaded"))?;
        let refreshed = self.auth.refresh_token(token).await?;
        *guard = Some(refreshed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_authorize_url() {
        let auth = TwitchAuth::new("cid", "secret", "https://example.com/callback");
        let url = auth.generate_code_url("abc123");
        assert!(url.starts_with(TWITCH_AUTH));
        assert!(url.contains("client_id=cid"));
        assert!(url.contains("response_type=code"));
        assert!(url.contains("redirect_uri=https%3A%2F%2Fexample.com%2Fcallback"));
        assert!(url.contains("scope=user%3Aread%3Achat"));
        assert!(url.contains("state=abc123"));
    }

    #[test]
    fn parses_token_response() {
        let token = parse_token_response(&serde_json::json!({
            "access_token": "at",
            "expires_in": "3600",
            "token_type": "bearer",
            "refresh_token": "rt"
        }))
        .unwrap();
        assert_eq!(token.access_token, "at");
        assert_eq!(token.expires_in, 3600);
        assert_eq!(token.token_type, "bearer");
        assert_eq!(token.refresh_token, "rt");
        assert!(token.last_updated > 0.0);
    }
}
