use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::config::Config;
use crate::db;
use crate::entities::{Message, User};
use crate::token::{TokenManager, TwitchAuth};
use crate::twitch::TwitchProvider;

pub struct ProviderPool {
    config: Config,
    pool: PgPool,
    auth: TwitchAuth,
    tx: mpsc::Sender<Message>,
    providers: HashMap<i64, JoinHandle<()>>,
}

impl ProviderPool {
    pub fn new(config: Config, pool: PgPool, auth: TwitchAuth, tx: mpsc::Sender<Message>) -> Self {
        Self {
            config,
            pool,
            auth,
            tx,
            providers: HashMap::new(),
        }
    }

    pub async fn run(mut self) {
        if let Err(err) = self.resync().await {
            warn!("resync failed: {err}");
        }
        info!("watching chat for {} user(s)", self.providers.len());
        let interval_secs = self.config.users_resync_interval.max(0.1);
        let mut interval = tokio::time::interval(Duration::from_secs_f64(interval_secs));
        interval.tick().await;
        loop {
            interval.tick().await;
            if let Err(err) = self.resync().await {
                warn!("resync failed: {err}");
            }
        }
    }

    async fn resync(&mut self) -> anyhow::Result<()> {
        let users = db::list_users(&self.pool).await?;
        let wanted: HashMap<i64, User> = users.into_iter().map(|u| (u.id, u)).collect();
        let existing: Vec<i64> = self.providers.keys().copied().collect();
        for user_id in existing {
            if !wanted.contains_key(&user_id) {
                info!("user {user_id} removed from db, stopping");
                self.stop_provider(user_id);
            }
        }
        for (user_id, user) in wanted {
            if !self.providers.contains_key(&user_id) {
                self.start_provider(user).await;
            }
        }
        Ok(())
    }

    fn stop_provider(&mut self, user_id: i64) {
        if let Some(handle) = self.providers.remove(&user_id) {
            handle.abort();
        }
    }

    async fn start_provider(&mut self, user: User) {
        let token_manager = Arc::new(TokenManager::new(
            self.pool.clone(),
            self.auth.clone(),
            user.id,
        ));
        if let Err(err) = token_manager.load_token().await {
            warn!("[{}] failed to load token: {err}", user.login);
            return;
        }
        if !token_manager.has_token().await {
            warn!("[{}] no token stored, skipping", user.login);
            return;
        }
        let provider = TwitchProvider::new(
            self.auth.client_id(),
            token_manager,
            &user.twitch_id,
            &user.twitch_id,
        );
        let tx = self.tx.clone();
        let handle = tokio::spawn(async move {
            provider.run(tx).await;
        });
        self.providers.insert(user.id, handle);
        info!("[{}] watching chat for {}", user.login, user.twitch_id);
    }
}

impl Drop for ProviderPool {
    fn drop(&mut self) {
        for (_, handle) in self.providers.drain() {
            handle.abort();
        }
    }
}
