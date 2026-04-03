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

/// 钉钉原始消息
#[derive(Debug, Clone)]
pub struct DingtalkMessage {
    pub msg_id: String,
    pub conversation_id: String,
    pub conversation_type: String,
    pub sender_id: String,
    pub content: DingtalkMessageContent,
    pub timestamp: u64,
    pub topic_id: Option<String>,
}

/// 钉钉消息内容
#[derive(Debug, Clone)]
pub enum DingtalkMessageContent {
    Text(String),
    Image { download_code: String },
    File { download_code: String, file_name: String, file_size: u64 },
    Audio { download_code: String, duration_ms: u32 },
    Video { download_code: String, file_name: String, duration_ms: u32, width: u32, height: u32 },
    Unsupported { message_type: String, raw_content: String },
}

fn parse_message_content(msg_type: &str, raw: &str) -> DingtalkMessageContent {
    let v: serde_json::Value = serde_json::from_str(raw).unwrap_or_default();
    match msg_type {
        "text" => {
            DingtalkMessageContent::Text(v.get("content").and_then(|v| v.as_str()).unwrap_or("").to_string())
        }
        "picture" => {
            let download_code = v.get("downloadCode")
                .or_else(|| v.get("photoURL"))
                .and_then(|v| v.as_str()).unwrap_or("").to_string();
            DingtalkMessageContent::Image { download_code }
        }
        "file" => DingtalkMessageContent::File {
            download_code: v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            file_name: v.get("fileName").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            file_size: v.get("fileSize").and_then(|v| v.as_u64()).unwrap_or(0),
        },
        "audio" => DingtalkMessageContent::Audio {
            download_code: v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            duration_ms: v.get("duration").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
        },
        "video" => DingtalkMessageContent::Video {
            download_code: v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            file_name: v.get("fileName").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            duration_ms: v.get("duration").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
            width: v.get("videoMediaWidth").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
            height: v.get("videoMediaHeight").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
        },
        _ => DingtalkMessageContent::Unsupported {
            message_type: msg_type.to_string(),
            raw_content: raw.to_string(),
        },
    }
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

    #[test]
    fn test_parse_text_content() {
        let content = parse_message_content("text", r#"{"content":"hello world"}"#);
        match content {
            DingtalkMessageContent::Text(s) => assert_eq!(s, "hello world"),
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn test_parse_text_content_empty() {
        let content = parse_message_content("text", r#"{"content":""}"#);
        match content {
            DingtalkMessageContent::Text(s) => assert!(s.is_empty()),
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn test_parse_image_content() {
        let content = parse_message_content("picture", r#"{"photoURL":"https://example.com/img.png"}"#);
        match content {
            DingtalkMessageContent::Image { download_code } => assert!(!download_code.is_empty()),
            _ => panic!("expected Image"),
        }
    }

    #[test]
    fn test_parse_file_content() {
        let content = parse_message_content("file", r#"{"downloadCode":"abc","fileName":"doc.pdf","fileSize":1024}"#);
        match content {
            DingtalkMessageContent::File { download_code, file_name, file_size } => {
                assert_eq!(download_code, "abc");
                assert_eq!(file_name, "doc.pdf");
                assert_eq!(file_size, 1024);
            }
            _ => panic!("expected File"),
        }
    }

    #[test]
    fn test_parse_unsupported_content() {
        let content = parse_message_content("richText", r#"{"rich":"data"}"#);
        match content {
            DingtalkMessageContent::Unsupported { message_type, .. } => {
                assert_eq!(message_type, "richText");
            }
            _ => panic!("expected Unsupported"),
        }
    }
}
