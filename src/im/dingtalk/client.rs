use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::Deserialize;
use tokio::sync::RwLock;

const DINGTALK_API_BASE: &str = "https://api.dingtalk.com";
const TOKEN_REFRESH_SKEW: Duration = Duration::from_secs(120);
const DEFAULT_TOKEN_TTL: Duration = Duration::from_secs(7200);

#[derive(Debug, Clone)]
struct CachedToken {
    token: String,
    expires_at: Instant,
}

#[derive(Clone)]
pub struct DingtalkClient {
    app_key: String,
    app_secret: String,
    http: reqwest::Client,
    token: Arc<RwLock<Option<CachedToken>>>,
}

impl DingtalkClient {
    pub fn new(app_key: &str, app_secret: &str) -> Self {
        Self {
            app_key: app_key.to_string(),
            app_secret: app_secret.to_string(),
            http: reqwest::Client::new(),
            token: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn get_access_token(&self) -> anyhow::Result<String> {
        // Check cache
        {
            let guard = self.token.read().await;
            if let Some(ref cached) = *guard {
                if Instant::now() < cached.expires_at {
                    return Ok(cached.token.clone());
                }
            }
        }
        // Fetch new token
        #[derive(Deserialize)]
        struct Resp {
            #[serde(rename = "accessToken")]
            access_token: Option<String>,
            #[serde(rename = "expireIn")]
            expire_in: Option<u64>,
        }

        let resp: Resp = self
            .http
            .post(format!("{DINGTALK_API_BASE}/v1.0/oauth2/accessToken"))
            .json(&serde_json::json!({
                "appKey": self.app_key,
                "appSecret": self.app_secret,
            }))
            .send()
            .await?
            .json()
            .await?;

        let token = resp.access_token.context("missing accessToken in response")?;
        let ttl = resp.expire_in.map(Duration::from_secs).unwrap_or(DEFAULT_TOKEN_TTL);
        let expires_at = Instant::now() + ttl - TOKEN_REFRESH_SKEW;

        let mut guard = self.token.write().await;
        *guard = Some(CachedToken { token: token.clone(), expires_at });
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cached_token_not_expired() {
        let token = CachedToken {
            token: "tk".to_string(),
            expires_at: Instant::now() + Duration::from_secs(3600),
        };
        assert!(Instant::now() < token.expires_at);
    }

    #[test]
    fn test_cached_token_expired() {
        let token = CachedToken {
            token: "tk".to_string(),
            expires_at: Instant::now() - Duration::from_secs(1),
        };
        assert!(Instant::now() >= token.expires_at);
    }

    #[test]
    fn test_client_new_has_no_cached_token() {
        let client = DingtalkClient::new("key", "secret");
        let guard = client.token.blocking_read();
        assert!(guard.is_none());
    }
}
