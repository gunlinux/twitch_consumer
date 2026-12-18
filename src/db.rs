use std::time::Duration;

use anyhow::{Result, anyhow};
use chrono::{DateTime, TimeZone, Utc};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tracing::info;

use crate::entities::{TokenResponse, User};

pub async fn connect_with_retry(database_url: &str) -> Result<PgPool> {
    const MAX_RETRIES: u32 = 30;
    const DELAY: Duration = Duration::from_secs(2);
    for attempt in 1..=MAX_RETRIES {
        let result = async {
            let pool = PgPoolOptions::new()
                .max_connections(10)
                .connect(database_url)
                .await?;
            sqlx::query("SELECT 1").execute(&pool).await?;
            Ok::<PgPool, sqlx::Error>(pool)
        }
        .await;
        match result {
            Ok(pool) => {
                info!("database ready");
                return Ok(pool);
            }
            Err(err) => {
                tracing::warn!("database not ready (attempt {attempt}/{MAX_RETRIES}): {err}");
                if attempt < MAX_RETRIES {
                    tokio::time::sleep(DELAY).await;
                }
            }
        }
    }
    Err(anyhow!("database connection failed after maximum retries"))
}

pub async fn init_schema(pool: &PgPool) -> Result<()> {
    sqlx::raw_sql(
        r#"
        CREATE TABLE IF NOT EXISTS users (
            id BIGSERIAL PRIMARY KEY,
            twitch_id VARCHAR(32) NOT NULL UNIQUE,
            login VARCHAR(255) NOT NULL,
            display_name VARCHAR(255) NOT NULL,
            profile_image_url TEXT NOT NULL DEFAULT '',
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS twitch_tokens (
            user_id BIGINT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
            access_token TEXT NOT NULL,
            refresh_token TEXT NOT NULL DEFAULT '',
            expires_in INTEGER NOT NULL DEFAULT 0,
            token_type VARCHAR(32) NOT NULL DEFAULT 'bearer',
            last_updated TIMESTAMPTZ NOT NULL
        );
        "#,
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn list_users(pool: &PgPool) -> Result<Vec<User>, sqlx::Error> {
    sqlx::query_as::<_, User>(
        "SELECT id, twitch_id, login, display_name, profile_image_url \
         FROM users ORDER BY id",
    )
    .fetch_all(pool)
    .await
}

pub async fn upsert_twitch_user(
    pool: &PgPool,
    twitch_id: &str,
    login: &str,
    display_name: &str,
    profile_image_url: &str,
) -> Result<User, sqlx::Error> {
    sqlx::query_as::<_, User>(
        r#"
        INSERT INTO users (twitch_id, login, display_name, profile_image_url)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (twitch_id) DO UPDATE SET
            login = EXCLUDED.login,
            display_name = EXCLUDED.display_name,
            profile_image_url = EXCLUDED.profile_image_url
        RETURNING id, twitch_id, login, display_name, profile_image_url
        "#,
    )
    .bind(twitch_id)
    .bind(login)
    .bind(display_name)
    .bind(profile_image_url)
    .fetch_one(pool)
    .await
}

#[derive(sqlx::FromRow)]
struct TokenRow {
    access_token: String,
    refresh_token: String,
    expires_in: i32,
    token_type: String,
    last_updated: DateTime<Utc>,
}

pub async fn save_token(
    pool: &PgPool,
    user_id: i64,
    token: &TokenResponse,
) -> Result<(), sqlx::Error> {
    let seconds = token.last_updated as i64;
    let nanos = ((token.last_updated - seconds as f64) * 1_000_000_000.0).max(0.0) as u32;
    let last_updated = Utc
        .timestamp_opt(seconds, nanos)
        .single()
        .unwrap_or_else(Utc::now);
    sqlx::query(
        r#"
        INSERT INTO twitch_tokens
            (user_id, access_token, refresh_token, expires_in,
             token_type, last_updated)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (user_id) DO UPDATE SET
            access_token = EXCLUDED.access_token,
            refresh_token = EXCLUDED.refresh_token,
            expires_in = EXCLUDED.expires_in,
            token_type = EXCLUDED.token_type,
            last_updated = EXCLUDED.last_updated
        "#,
    )
    .bind(user_id)
    .bind(&token.access_token)
    .bind(&token.refresh_token)
    .bind(token.expires_in as i32)
    .bind(&token.token_type)
    .bind(last_updated)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn load_token(pool: &PgPool, user_id: i64) -> Result<Option<TokenResponse>, sqlx::Error> {
    let row = sqlx::query_as::<_, TokenRow>(
        "SELECT access_token, refresh_token, expires_in, token_type, last_updated \
         FROM twitch_tokens WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| TokenResponse {
        access_token: row.access_token,
        expires_in: row.expires_in as i64,
        token_type: row.token_type,
        refresh_token: row.refresh_token,
        last_updated: row.last_updated.timestamp() as f64
            + row.last_updated.timestamp_subsec_nanos() as f64 / 1_000_000_000.0,
    }))
}
