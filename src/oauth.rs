use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::{Query, State};
use axum::http::header::LOCATION;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use base64::Engine;
use rand::RngCore;
use sqlx::PgPool;
use tracing::{error, info};

use crate::db;
use crate::entities::{User, value_to_string};
use crate::token::TwitchAuth;

const STATE_TTL_SECS: f64 = 900.0;

const PAGE: &str = r#"<!doctype html>
<html><head><meta charset="utf-8"><title>Twitch auth</title></head>
<body style="font-family: sans-serif; margin: 3rem">
<h1>{title}</h1><p>{body}</p>
</body></html>"#;

pub fn html_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            _ => out.push(ch),
        }
    }
    out
}

fn page(title: &str, body: &str, status: StatusCode) -> Response {
    let html = PAGE
        .replace("{title}", &html_escape(title))
        .replace("{body}", &html_escape(body));
    (status, Html(html)).into_response()
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

pub enum OAuthError {
    Flow(String),
    Internal(anyhow::Error),
}

pub struct OAuthService {
    auth: TwitchAuth,
    pool: PgPool,
    states: Mutex<HashMap<String, f64>>,
}

impl OAuthService {
    pub fn new(auth: TwitchAuth, pool: PgPool) -> Self {
        Self {
            auth,
            pool,
            states: Mutex::new(HashMap::new()),
        }
    }

    pub fn authorize_url(&self) -> String {
        self.prune_states();
        let mut bytes = [0u8; 16];
        rand::thread_rng().fill_bytes(&mut bytes);
        let state = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
        self.states
            .lock()
            .unwrap()
            .insert(state.clone(), now_secs());
        self.auth.generate_code_url(&state)
    }

    fn prune_states(&self) {
        let now = now_secs();
        let mut states = self.states.lock().unwrap();
        states.retain(|_, issued| now - *issued <= STATE_TTL_SECS);
    }

    pub async fn complete_authorization(
        &self,
        code: &str,
        state: &str,
    ) -> Result<User, OAuthError> {
        let issued = self.states.lock().unwrap().remove(state);
        let Some(issued) = issued else {
            return Err(OAuthError::Flow("State mismatch — start over.".into()));
        };
        if now_secs() - issued > STATE_TTL_SECS {
            return Err(OAuthError::Flow("State mismatch — start over.".into()));
        }

        let token = self
            .auth
            .get_token_from_code(code)
            .await
            .map_err(OAuthError::Internal)?;
        let profile = self
            .auth
            .get_user_profile(&token.access_token)
            .await
            .map_err(OAuthError::Internal)?;
        let twitch_id = value_to_string(profile.get("id"));
        if twitch_id.is_empty() {
            return Err(OAuthError::Flow("Profile missing twitch user id".into()));
        }
        let login = value_to_string(profile.get("login"));
        let display_name = {
            let name = value_to_string(profile.get("display_name"));
            if name.is_empty() { login.clone() } else { name }
        };
        let profile_image_url = value_to_string(profile.get("profile_image_url"));
        let user = db::upsert_twitch_user(
            &self.pool,
            &twitch_id,
            &login,
            &display_name,
            &profile_image_url,
        )
        .await
        .map_err(|e| OAuthError::Internal(anyhow::anyhow!(e)))?;
        db::save_token(&self.pool, user.id, &token)
            .await
            .map_err(|e| OAuthError::Internal(anyhow::anyhow!(e)))?;
        info!("[{}] authorized via Twitch", user.login);
        Ok(user)
    }
}

pub fn make_router(service: Arc<OAuthService>, redirect_uri: &str) -> Router {
    let path = url::Url::parse(redirect_uri)
        .ok()
        .map(|u| {
            let path = u.path().to_string();
            if path.is_empty() {
                "/".to_string()
            } else {
                path
            }
        })
        .unwrap_or_else(|| "/".to_string());
    Router::new()
        .route("/health", get(health))
        .route(&path, get(oauth_endpoint))
        .with_state(service)
}

async fn health() -> impl IntoResponse {
    axum::Json(serde_json::json!({ "status": "ok" }))
}

async fn oauth_endpoint(
    State(service): State<Arc<OAuthService>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if !params.contains_key("code") && !params.contains_key("error") {
        let url = service.authorize_url();
        let mut response = StatusCode::FOUND.into_response();
        if let Ok(value) = HeaderValue::from_str(&url) {
            response.headers_mut().insert(LOCATION, value);
        }
        return response;
    }
    if let Some(err) = params.get("error") {
        return page(
            "Authorization failed",
            &format!("Twitch returned: {err}"),
            StatusCode::BAD_REQUEST,
        );
    }
    let code = params.get("code").cloned().unwrap_or_default();
    let state = params.get("state").cloned().unwrap_or_default();
    match service.complete_authorization(&code, &state).await {
        Ok(user) => page(
            "Authorized",
            &format!(
                "{} connected — token stored. The consumer will pick up the channel within the resync interval.",
                user.display_name
            ),
            StatusCode::OK,
        ),
        Err(OAuthError::Flow(msg)) => page("Authorization failed", &msg, StatusCode::BAD_REQUEST),
        Err(OAuthError::Internal(err)) => {
            error!(
                error = %format!("{err:#}"),
                "oauth callback failed"
            );
            sentry::integrations::anyhow::capture_anyhow(&err);
            page(
                "Authorization failed",
                "Something went wrong — check the server log.",
                StatusCode::BAD_REQUEST,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn lazy_service() -> Arc<OAuthService> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://postgres:postgres@localhost:1/none")
            .unwrap();
        Arc::new(OAuthService::new(
            TwitchAuth::new("cid", "secret", "http://localhost:17563"),
            pool,
        ))
    }

    async fn get(uri: &str, redirect_uri: &str) -> (StatusCode, Option<String>, String) {
        let app = make_router(lazy_service(), redirect_uri);
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let location = response
            .headers()
            .get(LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            location,
            String::from_utf8_lossy(&bytes).to_string(),
        )
    }

    #[tokio::test]
    async fn root_redirects_to_authorize() {
        let (status, location, _) = get("/", "http://localhost:17563").await;
        assert_eq!(status, StatusCode::FOUND);
        let location = location.unwrap();
        assert!(location.starts_with("https://id.twitch.tv/oauth2/authorize?"));
        assert!(location.contains("state="));
        assert!(location.contains("client_id=cid"));
    }

    #[tokio::test]
    async fn redirect_uri_path_is_served() {
        let (status, location, _) = get("/callback", "https://x.example.com/callback").await;
        assert_eq!(status, StatusCode::FOUND);
        assert!(location.unwrap().contains("state="));
    }

    #[tokio::test]
    async fn callback_rejects_state_mismatch_and_escapes_errors() {
        let (status, _, body) = get("/?code=c1&state=wrong", "http://localhost:17563").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("State mismatch"));
        assert!(!body.contains("code=c1"));

        let (status, _, body) = get(
            "/?error=%3Cscript%3Ealert(1)%3C/script%3E",
            "http://localhost:17563",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("&lt;script&gt;"));
        assert!(!body.contains("<script>"));
    }

    #[tokio::test]
    async fn multiple_pending_states_are_unique_single_use() {
        let service = lazy_service();
        let first = service.authorize_url();
        let second = service.authorize_url();
        assert_ne!(first, second);
        assert_eq!(service.states.lock().unwrap().len(), 2);
    }

    #[test]
    fn html_escape_escapes_specials() {
        assert_eq!(
            html_escape("<img src=x onerror=alert(1)>"),
            "&lt;img src=x onerror=alert(1)&gt;"
        );
        assert_eq!(html_escape("'\"&"), "&#x27;&quot;&amp;");
    }
}
