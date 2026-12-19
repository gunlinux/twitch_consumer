use std::env;

#[derive(Clone, Debug)]
pub struct Config {
    pub twitch_client_id: String,
    pub twitch_client_secret: String,
    pub twitch_redirect_uri: String,
    pub oauth_bind_host: String,
    pub oauth_bind_port: u16,
    pub database_url: String,
    pub users_resync_interval: f64,
    pub nats_url: String,
    pub nats_stream: String,
    pub nats_subject: String,
    pub sentry_dsn: String,
}

fn env_get(name: &str) -> Option<String> {
    if let Ok(value) = env::var(name) {
        return Some(value);
    }
    env::vars()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value)
}

fn env_or(name: &str, default: &str) -> String {
    env_get(name)
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            twitch_client_id: env_get("TWITCH_CLIENT_ID").unwrap_or_default(),
            twitch_client_secret: env_get("TWITCH_CLIENT_SECRET").unwrap_or_default(),
            twitch_redirect_uri: env_or("TWITCH_REDIRECT_URI", "http://localhost:17563"),
            oauth_bind_host: env_or("OAUTH_BIND_HOST", "127.0.0.1"),
            oauth_bind_port: env_or("OAUTH_BIND_PORT", "17563").parse().unwrap_or(17563),
            database_url: env_or(
                "DATABASE_URL",
                "postgresql://postgres:example@localhost:5432/twitch_consumer",
            ),
            users_resync_interval: env_or("USERS_RESYNC_INTERVAL", "60.0")
                .parse()
                .unwrap_or(60.0),
            nats_url: env_or("NATS_URL", "nats://app:password@localhost:4222"),
            nats_stream: env_or("NATS_STREAM", "CHAT_MESSAGES"),
            nats_subject: env_or("NATS_SUBJECT", "chat.messages.twitch"),
            sentry_dsn: env_get("SENTRY_DSN").unwrap_or_default(),
        }
    }
}
