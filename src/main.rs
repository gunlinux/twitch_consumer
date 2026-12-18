mod config;
mod db;
mod entities;
mod eventsub;
mod oauth;
mod pool;
mod publisher;
mod token;
mod twitch;

use std::env;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use async_nats::jetstream;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::config::Config;
use crate::oauth::{OAuthService, make_router};
use crate::pool::ProviderPool;
use crate::publisher::{PublisherConfig, ensure_topology, nats_connect_options, publish_message};
use crate::token::TwitchAuth;

fn init_sentry(config: &Config) -> Option<sentry::ClientInitGuard> {
    if config.sentry_dsn.trim().is_empty() {
        return None;
    }
    let options = sentry::ClientOptions {
        release: sentry::release_name!(),
        environment: Some("production".into()),
        ..Default::default()
    };
    Some(sentry::init((config.sentry_dsn.clone(), options)))
}

async fn run(config: Config) -> Result<()> {
    info!("waiting for database...");
    let pool = db::connect_with_retry(&config.database_url).await?;
    info!("applying database schema...");
    db::init_schema(&pool).await?;

    let (options, addr) = nats_connect_options(&config.nats_url)?;
    let client = options.connect(addr).await.context("connect to nats")?;
    let jetstream = jetstream::new(client.clone());
    ensure_topology(&jetstream, &config.nats_stream).await?;

    let auth = TwitchAuth::new(
        &config.twitch_client_id,
        &config.twitch_client_secret,
        &config.twitch_redirect_uri,
    );
    let oauth_service = Arc::new(OAuthService::new(auth.clone(), pool.clone()));
    let oauth_router = make_router(oauth_service, &config.twitch_redirect_uri);
    let bind_addr = format!("{}:{}", config.oauth_bind_host, config.oauth_bind_port);
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("bind oauth server on {bind_addr}"))?;
    let oauth_handle = tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, oauth_router).await {
            error!("oauth server failed: {err}");
        }
    });
    info!("oauth server ready at {}", config.twitch_redirect_uri);

    let (tx, mut rx) = mpsc::channel(1000);
    let provider_pool = ProviderPool::new(config.clone(), pool.clone(), auth.clone(), tx);
    let pool_handle = tokio::spawn(provider_pool.run());

    let publisher_config = PublisherConfig {
        nats_subject: config.nats_subject.clone(),
    };

    loop {
        tokio::select! {
            _ = shutdown_signal() => {
                info!("shutting down");
                oauth_handle.abort();
                pool_handle.abort();
                let _ = client.flush().await;
                return Ok(());
            }
            message = rx.recv() => {
                let Some(message) = message else {
                    oauth_handle.abort();
                    pool_handle.abort();
                    bail!("provider pool stopped unexpectedly");
                };
                if message.platform == "system" {
                    info!("{}", message.text);
                    continue;
                }
                publish_message(&client, &message, &publisher_config).await?;
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let filter = env::var("RUST_LOG")
        .or_else(|_| env::var("LOG_LEVEL"))
        .unwrap_or_else(|_| "info".to_string());
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_new(&filter)
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init()
        .ok();

    let config = Config::from_env();
    let mut missing = Vec::new();
    if config.twitch_client_id.is_empty() {
        missing.push("TWITCH_CLIENT_ID");
    }
    if config.twitch_client_secret.is_empty() {
        missing.push("TWITCH_CLIENT_SECRET");
    }
    if !missing.is_empty() {
        bail!(
            "missing required env vars: {} (see .env.example)",
            missing.join(", ")
        );
    }
    let _sentry = init_sentry(&config);
    info!(
        stream = %config.nats_stream,
        subject = %config.nats_subject,
        redirect_uri = %config.twitch_redirect_uri,
        "starting twitch_consumer"
    );

    let result = run(config).await;
    if let Err(err) = &result {
        error!("twitch_consumer failed: {err:#}");
        sentry::integrations::anyhow::capture_anyhow(err);
    }
    result
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(err) => {
                warn!(error = %err, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
