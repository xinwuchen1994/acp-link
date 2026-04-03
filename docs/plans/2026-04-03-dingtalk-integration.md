# DingTalk Integration Implementation Plan

> **For agent:** REQUIRED SUB-SKILL: Use executing-plans to implement this plan task-by-task.

**Goal:** Add DingTalk as a second IM platform, mirroring the Feishu module structure.

**Architecture:** New `src/im/dingtalk/` module implementing `IMChannel` trait. Config adds `[im.dingtalk]` with mutual exclusion. Upper layers unchanged.

**Tech Stack:** Rust, tokio, tokio-tungstenite, reqwest, serde, axum (existing deps)

---

### Task 1: Config — Add DingtalkConfig and mutual exclusion

**Files:**
- Modify: `src/config.rs`

**Step 1: Write failing tests for dingtalk config**

Add to the existing `#[cfg(test)] mod tests` in `src/config.rs`:

```rust
#[test]
fn test_load_dingtalk_config() {
    let tmp = make_temp_dir();
    let content = r#"
[im.dingtalk]
app_key = "dk_test"
app_secret = "dk_secret"

[backend]
cmd = "kiro"
args = ["acp"]
"#;
    let config_path = tmp.join("config.toml");
    std::fs::write(&config_path, content).unwrap();

    let config = AppConfig::load(&config_path).expect("should load dingtalk config");
    let dt = config.im.dingtalk.as_ref().expect("dingtalk config should exist");
    assert_eq!(dt.app_key, "dk_test");
    assert_eq!(dt.app_secret, "dk_secret");
    assert!(config.im.feishu.is_none());

    std::fs::remove_dir_all(&tmp).ok();
}

#[test]
fn test_mutual_exclusion_both_platforms_fails() {
    let tmp = make_temp_dir();
    let content = r#"
[im.feishu]
app_id = "x"
app_secret = "y"

[im.dingtalk]
app_key = "a"
app_secret = "b"

[backend]
cmd = "kiro"
"#;
    let config_path = tmp.join("config.toml");
    std::fs::write(&config_path, content).unwrap();

    let result = AppConfig::load(&config_path);
    assert!(result.is_err());

    std::fs::remove_dir_all(&tmp).ok();
}

#[test]
fn test_no_platform_configured_fails() {
    let tmp = make_temp_dir();
    let content = r#"
[backend]
cmd = "kiro"
"#;
    let config_path = tmp.join("config.toml");
    std::fs::write(&config_path, content).unwrap();

    let result = AppConfig::load(&config_path);
    assert!(result.is_err());

    std::fs::remove_dir_all(&tmp).ok();
}
```

**Step 2: Run tests to verify they fail**

Run: `cargo test --lib config::tests -- --nocapture`
Expected: compilation errors — `DingtalkConfig` and `dingtalk` field don't exist yet.

**Step 3: Implement DingtalkConfig and update ImConfig**

In `src/config.rs`, add the struct and update `ImConfig`:

```rust
/// 钉钉应用配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DingtalkConfig {
    pub app_key: String,
    pub app_secret: String,
}
```

Add field to `ImConfig`:
```rust
pub struct ImConfig {
    pub feishu: Option<FeishuConfig>,
    pub dingtalk: Option<DingtalkConfig>,
}
```

Update `ImConfig::platform()`:
```rust
pub fn platform(&self) -> Option<&'static str> {
    if self.feishu.is_some() {
        Some("feishu")
    } else if self.dingtalk.is_some() {
        Some("dingtalk")
    } else {
        None
    }
}
```

Update `ImConfig::validate()` to check mutual exclusion:
```rust
pub fn validate(&self) -> Result<()> {
    let count = [self.feishu.is_some(), self.dingtalk.is_some()]
        .iter()
        .filter(|&&v| v)
        .count();
    match count {
        0 => anyhow::bail!("未配置 IM 平台，请在 [im.feishu] 或 [im.dingtalk] 中填写配置"),
        1 => Ok(()),
        _ => anyhow::bail!("只能配置一个 IM 平台，请移除多余的配置"),
    }
}
```

**Step 4: Run tests to verify they pass**

Run: `cargo test --lib config::tests -- --nocapture`
Expected: all 3 new tests PASS, existing tests still PASS.

**Step 5: Commit**

```bash
git add src/config.rs
git commit -m "feat(config): add DingtalkConfig with mutual exclusion"
```

---

### Task 2: Module scaffold — dingtalk mod.rs, empty client, channel, mcp_tools

**Files:**
- Create: `src/im/dingtalk.rs`
- Create: `src/im/dingtalk/client.rs`
- Create: `src/im/dingtalk/channel.rs`
- Create: `src/im/dingtalk/mcp_tools.rs`
- Modify: `src/im.rs`

**Step 1: Create `src/im/dingtalk.rs`** (module entry, mirrors `feishu.rs`)

```rust
//! 钉钉平台模块
mod channel;
mod client;
pub(crate) mod mcp_tools;

pub use self::channel::DingtalkChannel;
```

**Step 2: Create `src/im/dingtalk/client.rs`** (minimal stub)

```rust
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
}
```

**Step 3: Create `src/im/dingtalk/channel.rs`** (minimal stub)

```rust
use async_trait::async_trait;
use tokio::sync::mpsc;

use super::client::DingtalkClient;
use crate::im::{FileItem, IMChannel, ImMessage, ImMessageContent, ImageItem, TopicSubmission};

#[derive(Clone)]
pub struct DingtalkChannel {
    client: DingtalkClient,
}

impl DingtalkChannel {
    pub fn new(app_key: &str, app_secret: &str) -> Self {
        Self {
            client: DingtalkClient::new(app_key, app_secret),
        }
    }
}

#[async_trait]
impl IMChannel for DingtalkChannel {
    fn platform_name(&self) -> &str { "dingtalk" }
    async fn listen(&self, _tx: mpsc::Sender<ImMessage>) -> anyhow::Result<()> { todo!() }
    async fn reply_message(&self, _message_id: &str, _markdown: &str) -> anyhow::Result<(String, String)> { todo!() }
    async fn update_message(&self, _message_id: &str, _markdown: &str) -> anyhow::Result<()> { todo!() }
    async fn download_resource(&self, _message_id: &str, _file_key: &str, _resource_type: &str) -> anyhow::Result<Vec<u8>> { todo!() }
    async fn aggregate_topic(&self, _topic_id: &str, _chat_id: &str) -> anyhow::Result<TopicSubmission> { todo!() }
    async fn upload_image(&self, _file_name: &str, _image_data: &[u8]) -> anyhow::Result<String> { todo!() }
    async fn upload_file(&self, _file_name: &str, _file_data: &[u8]) -> anyhow::Result<String> { todo!() }
    async fn send_image_reply(&self, _message_id: &str, _image_key: &str) -> anyhow::Result<()> { todo!() }
    async fn send_file_reply(&self, _message_id: &str, _file_key: &str) -> anyhow::Result<()> { todo!() }
    async fn send_card(&self, _chat_id: &str, _chat_type: &str, _markdown: &str) -> anyhow::Result<String> { todo!() }
    fn mcp_tool_list(&self) -> Vec<serde_json::Value> { vec![] }
    async fn mcp_tool_call(&self, tool_name: &str, _args: &serde_json::Value) -> Result<serde_json::Value, String> {
        Err(format!("unknown tool: {tool_name}"))
    }
}
```

**Step 4: Create `src/im/dingtalk/mcp_tools.rs`** (empty stub)

```rust
use serde_json::Value;
use super::client::DingtalkClient;

pub fn list() -> Vec<Value> { vec![] }

pub async fn call(tool_name: &str, _args: &Value, _client: &DingtalkClient) -> Result<Value, String> {
    Err(format!("unknown tool: {tool_name}"))
}
```

**Step 5: Update `src/im.rs`** — add dingtalk module

Add after the feishu lines:
```rust
mod dingtalk;
pub use self::dingtalk::DingtalkChannel;
```

**Step 6: Update `src/main.rs`** — add dingtalk branch

Replace the channel creation block with:
```rust
let channel: Arc<dyn acp_link::im::IMChannel> = if let Some(ref feishu) = config.im.feishu {
    Arc::new(acp_link::im::FeishuChannel::new(
        &feishu.app_id,
        &feishu.app_secret,
    ))
} else if let Some(ref dingtalk) = config.im.dingtalk {
    Arc::new(acp_link::im::DingtalkChannel::new(
        &dingtalk.app_key,
        &dingtalk.app_secret,
    ))
} else {
    anyhow::bail!("未配置 IM 平台")
};
```

**Step 7: Verify compilation**

Run: `cargo check`
Expected: compiles with no errors (todo!() stubs are fine for now).

**Step 8: Commit**

```bash
git add src/im/dingtalk.rs src/im/dingtalk/ src/im.rs src/main.rs
git commit -m "feat(dingtalk): add module scaffold with IMChannel stub"
```

---

### Task 3: Client — access_token management

**Files:**
- Modify: `src/im/dingtalk/client.rs`

**Step 1: Write failing test for token fetch and caching**

Add to `client.rs`:

```rust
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
```

**Step 2: Run tests to verify they pass** (these test the data structure, not the HTTP call)

Run: `cargo test --lib im::dingtalk::client::tests -- --nocapture`
Expected: PASS

**Step 3: Implement `get_access_token()`**

Add to `DingtalkClient` impl block:

```rust
#[derive(Deserialize)]
struct TokenResp {
    #[serde(rename = "accessToken")]
    access_token: Option<String>,
    #[serde(rename = "expireIn")]
    expire_in: Option<u64>,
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
    let resp: TokenResp = self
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
```

**Step 4: Verify compilation**

Run: `cargo check`
Expected: compiles.

**Step 5: Commit**

```bash
git add src/im/dingtalk/client.rs
git commit -m "feat(dingtalk): implement access_token with cache"
```

---

### Task 4: Client — message types and content parsing

**Files:**
- Modify: `src/im/dingtalk/client.rs`

**Step 1: Write failing tests for message content parsing**

```rust
#[test]
fn test_parse_text_content() {
    let json = r#"{"content":"hello world"}"#;
    let content = parse_message_content("text", json);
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
    let json = r#"{"photoURL":"https://example.com/img.png"}"#;
    let content = parse_message_content("picture", json);
    match content {
        DingtalkMessageContent::Image { download_code } => assert!(!download_code.is_empty()),
        _ => panic!("expected Image"),
    }
}

#[test]
fn test_parse_file_content() {
    let json = r#"{"downloadCode":"abc","fileName":"doc.pdf","fileSize":1024}"#;
    let content = parse_message_content("file", json);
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
```

**Step 2: Run tests to verify they fail**

Run: `cargo test --lib im::dingtalk::client::tests -- --nocapture`
Expected: FAIL — types and function don't exist.

**Step 3: Implement message types and parsing**

```rust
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
            let text = v.get("content").and_then(|v| v.as_str()).unwrap_or("").to_string();
            DingtalkMessageContent::Text(text)
        }
        "picture" => {
            let download_code = v.get("downloadCode")
                .or_else(|| v.get("photoURL"))
                .and_then(|v| v.as_str()).unwrap_or("").to_string();
            DingtalkMessageContent::Image { download_code }
        }
        "file" => {
            let download_code = v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let file_name = v.get("fileName").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let file_size = v.get("fileSize").and_then(|v| v.as_u64()).unwrap_or(0);
            DingtalkMessageContent::File { download_code, file_name, file_size }
        }
        "audio" => {
            let download_code = v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let duration_ms = v.get("duration").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            DingtalkMessageContent::Audio { download_code, duration_ms }
        }
        "video" => {
            let download_code = v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let file_name = v.get("fileName").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let duration_ms = v.get("duration").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            let width = v.get("videoMediaWidth").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            let height = v.get("videoMediaHeight").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            DingtalkMessageContent::Video { download_code, file_name, duration_ms, width, height }
        }
        _ => DingtalkMessageContent::Unsupported {
            message_type: msg_type.to_string(),
            raw_content: raw.to_string(),
        },
    }
}
```

**Step 4: Run tests to verify they pass**

Run: `cargo test --lib im::dingtalk::client::tests -- --nocapture`
Expected: PASS

**Step 5: Commit**

```bash
git add src/im/dingtalk/client.rs
git commit -m "feat(dingtalk): add message types and content parsing"
```

---

### Task 5: Client — Stream connection (listen)

**Files:**
- Modify: `src/im/dingtalk/client.rs`

**Step 1: Implement Stream connection types and listen()**

Add deserialization types:

```rust
#[derive(Debug, Deserialize)]
struct StreamEndpointResp {
    endpoint: Option<String>,
    ticket: Option<String>,
}

/// 钉钉 Stream 事件推送
#[derive(Debug, Deserialize)]
struct StreamEvent {
    #[serde(rename = "specVersion")]
    spec_version: Option<String>,
    #[serde(rename = "type")]
    event_type: Option<String>,
    headers: Option<StreamEventHeaders>,
    data: Option<String>,
}

#[derive(Debug, Deserialize)]
struct StreamEventHeaders {
    #[serde(rename = "contentType")]
    content_type: Option<String>,
    #[serde(rename = "messageId")]
    message_id: Option<String>,
    #[serde(rename = "topic")]
    topic: Option<String>,
}

/// 钉钉机器人消息回调 payload
#[derive(Debug, Deserialize)]
struct BotMessagePayload {
    #[serde(rename = "msgId")]
    msg_id: Option<String>,
    #[serde(rename = "conversationId")]
    conversation_id: Option<String>,
    #[serde(rename = "conversationType")]
    conversation_type: Option<String>,
    #[serde(rename = "senderId")]
    sender_id: Option<String>,
    #[serde(rename = "msgtype")]
    msg_type: Option<String>,
    text: Option<serde_json::Value>,
    content: Option<serde_json::Value>,
    #[serde(rename = "createAt")]
    create_at: Option<u64>,
    #[serde(rename = "conversationTitle")]
    conversation_title: Option<String>,
}
```

Implement `listen()` and `get_stream_endpoint()`:

```rust
async fn get_stream_endpoint(&self) -> anyhow::Result<(String, String)> {
    let token = self.get_access_token().await?;
    let resp: StreamEndpointResp = self
        .http
        .post(format!("{DINGTALK_API_BASE}/v1.0/gateway/connections/open"))
        .header("x-acs-dingtalk-access-token", &token)
        .json(&serde_json::json!({
            "clientId": self.app_key,
            "clientSecret": self.app_secret,
        }))
        .send()
        .await?
        .json()
        .await?;

    let endpoint = resp.endpoint.context("missing endpoint")?;
    let ticket = resp.ticket.context("missing ticket")?;
    Ok((endpoint, ticket))
}

pub async fn listen(&self, tx: tokio::sync::mpsc::Sender<DingtalkMessage>) -> anyhow::Result<()> {
    let (endpoint, ticket) = self.get_stream_endpoint().await?;
    let url = format!("{endpoint}?ticket={ticket}");

    let (ws_stream, _) = tokio_tungstenite::connect_async(&url).await?;
    let (mut write, mut read) = ws_stream.split();

    tracing::info!("dingtalk stream connected");

    while let Some(msg) = read.next().await {
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("dingtalk ws error: {e}");
                break;
            }
        };

        match msg {
            tokio_tungstenite::tungstenite::Message::Text(text) => {
                let event: StreamEvent = match serde_json::from_str(&text) {
                    Ok(e) => e,
                    Err(_) => continue,
                };

                // Ack the event
                if let Some(ref headers) = event.headers {
                    if let Some(ref mid) = headers.message_id {
                        let ack = serde_json::json!({
                            "code": 200,
                            "headers": { "contentType": "application/json", "messageId": mid },
                            "message": "OK",
                            "data": ""
                        });
                        let _ = write.send(tokio_tungstenite::tungstenite::Message::Text(ack.to_string().into())).await;
                    }
                }

                // Only process bot callback events
                let topic = event.headers.as_ref()
                    .and_then(|h| h.topic.as_deref())
                    .unwrap_or("");
                if topic != "/v1.0/im/bot/messages/get" {
                    continue;
                }

                let data = match event.data {
                    Some(d) => d,
                    None => continue,
                };

                let payload: BotMessagePayload = match serde_json::from_str(&data) {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::warn!("dingtalk parse payload error: {e}");
                        continue;
                    }
                };

                let msg_type = payload.msg_type.as_deref().unwrap_or("text");
                let raw_content = payload.text
                    .or(payload.content)
                    .map(|v| v.to_string())
                    .unwrap_or_default();

                let dingtalk_msg = DingtalkMessage {
                    msg_id: payload.msg_id.unwrap_or_default(),
                    conversation_id: payload.conversation_id.unwrap_or_default(),
                    conversation_type: payload.conversation_type.unwrap_or_default(),
                    sender_id: payload.sender_id.unwrap_or_default(),
                    content: parse_message_content(msg_type, &raw_content),
                    timestamp: payload.create_at.unwrap_or(0) / 1000,
                    topic_id: None, // topic extraction handled separately
                };

                if tx.send(dingtalk_msg).await.is_err() {
                    break;
                }
            }
            tokio_tungstenite::tungstenite::Message::Ping(data) => {
                let _ = write.send(tokio_tungstenite::tungstenite::Message::Pong(data)).await;
            }
            tokio_tungstenite::tungstenite::Message::Close(_) => break,
            _ => {}
        }
    }

    tracing::info!("dingtalk stream disconnected");
    Ok(())
}
```

**Step 2: Verify compilation**

Run: `cargo check`
Expected: compiles. Add `use futures_util::{SinkExt, StreamExt};` at top if needed.

**Step 3: Commit**

```bash
git add src/im/dingtalk/client.rs
git commit -m "feat(dingtalk): implement Stream connection and listen()"
```

---

### Task 6: Client — REST API methods (reply, update, upload, download)

**Files:**
- Modify: `src/im/dingtalk/client.rs`

**Step 1: Implement all REST API methods**

```rust
pub async fn reply_message(&self, msg_id: &str, markdown: &str) -> anyhow::Result<(String, String)> {
    let token = self.get_access_token().await?;
    #[derive(Deserialize)]
    struct Resp { #[serde(rename = "processQueryKey")] process_query_key: Option<String> }

    let resp: Resp = self.http
        .post(format!("{DINGTALK_API_BASE}/v1.0/robot/oToMessages/batchSend"))
        .header("x-acs-dingtalk-access-token", &token)
        .json(&serde_json::json!({
            "msgKey": "sampleMarkdown",
            "msgParam": serde_json::json!({ "title": "Reply", "text": markdown }).to_string(),
            "robotCode": self.app_key,
        }))
        .send().await?
        .json().await?;

    let key = resp.process_query_key.unwrap_or_default();
    Ok((key.clone(), key))
}

pub async fn update_message(&self, msg_id: &str, markdown: &str) -> anyhow::Result<()> {
    // 钉钉互动卡片更新 — 如果不支持则 noop
    tracing::debug!("dingtalk update_message: msg_id={msg_id} (noop for now)");
    Ok(())
}

pub async fn download_resource(&self, _msg_id: &str, download_code: &str) -> anyhow::Result<Vec<u8>> {
    let token = self.get_access_token().await?;
    let resp = self.http
        .post(format!("{DINGTALK_API_BASE}/v1.0/robot/messageFiles/download"))
        .header("x-acs-dingtalk-access-token", &token)
        .json(&serde_json::json!({
            "downloadCode": download_code,
            "robotCode": self.app_key,
        }))
        .send().await?;

    let bytes = resp.bytes().await?;
    Ok(bytes.to_vec())
}

pub async fn upload_image(&self, file_name: &str, data: &[u8]) -> anyhow::Result<String> {
    let token = self.get_access_token().await?;
    let part = reqwest::multipart::Part::bytes(data.to_vec())
        .file_name(file_name.to_string())
        .mime_str("image/png")?;
    let form = reqwest::multipart::Form::new()
        .text("type", "image")
        .text("robotCode", self.app_key.clone())
        .part("file", part);

    #[derive(Deserialize)]
    struct Resp { #[serde(rename = "mediaId")] media_id: Option<String> }

    let resp: Resp = self.http
        .post(format!("{DINGTALK_API_BASE}/v1.0/robot/messageFiles/upload"))
        .header("x-acs-dingtalk-access-token", &token)
        .multipart(form)
        .send().await?
        .json().await?;

    resp.media_id.context("missing mediaId")
}

pub async fn upload_file(&self, file_name: &str, data: &[u8]) -> anyhow::Result<String> {
    let token = self.get_access_token().await?;
    let part = reqwest::multipart::Part::bytes(data.to_vec())
        .file_name(file_name.to_string())
        .mime_str("application/octet-stream")?;
    let form = reqwest::multipart::Form::new()
        .text("type", "file")
        .text("robotCode", self.app_key.clone())
        .part("file", part);

    #[derive(Deserialize)]
    struct Resp { #[serde(rename = "mediaId")] media_id: Option<String> }

    let resp: Resp = self.http
        .post(format!("{DINGTALK_API_BASE}/v1.0/robot/messageFiles/upload"))
        .header("x-acs-dingtalk-access-token", &token)
        .multipart(form)
        .send().await?
        .json().await?;

    resp.media_id.context("missing mediaId")
}

pub async fn send_image_reply(&self, msg_id: &str, media_id: &str) -> anyhow::Result<()> {
    let token = self.get_access_token().await?;
    self.http
        .post(format!("{DINGTALK_API_BASE}/v1.0/robot/oToMessages/batchSend"))
        .header("x-acs-dingtalk-access-token", &token)
        .json(&serde_json::json!({
            "msgKey": "sampleImageMsg",
            "msgParam": serde_json::json!({ "photoURL": media_id }).to_string(),
            "robotCode": self.app_key,
        }))
        .send().await?;
    Ok(())
}

pub async fn send_file_reply(&self, msg_id: &str, media_id: &str) -> anyhow::Result<()> {
    let token = self.get_access_token().await?;
    self.http
        .post(format!("{DINGTALK_API_BASE}/v1.0/robot/oToMessages/batchSend"))
        .header("x-acs-dingtalk-access-token", &token)
        .json(&serde_json::json!({
            "msgKey": "sampleFile",
            "msgParam": serde_json::json!({ "mediaId": media_id }).to_string(),
            "robotCode": self.app_key,
        }))
        .send().await?;
    Ok(())
}

pub async fn send_card(&self, chat_id: &str, _chat_type: &str, markdown: &str) -> anyhow::Result<String> {
    let token = self.get_access_token().await?;
    #[derive(Deserialize)]
    struct Resp { #[serde(rename = "processQueryKey")] key: Option<String> }

    let resp: Resp = self.http
        .post(format!("{DINGTALK_API_BASE}/v1.0/robot/groupMessages/send"))
        .header("x-acs-dingtalk-access-token", &token)
        .json(&serde_json::json!({
            "msgKey": "sampleMarkdown",
            "msgParam": serde_json::json!({ "title": "Message", "text": markdown }).to_string(),
            "robotCode": self.app_key,
            "openConversationId": chat_id,
        }))
        .send().await?
        .json().await?;

    Ok(resp.key.unwrap_or_default())
}
```

**Step 2: Verify compilation**

Run: `cargo check`
Expected: compiles.

**Step 3: Commit**

```bash
git add src/im/dingtalk/client.rs
git commit -m "feat(dingtalk): implement REST API methods"
```

---

### Task 7: Channel — IMChannel implementation with type conversion

**Files:**
- Modify: `src/im/dingtalk/channel.rs`

**Step 1: Write failing tests for type conversion**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::im::dingtalk::client::{DingtalkMessage, DingtalkMessageContent};

    #[test]
    fn test_convert_text_message() {
        let msg = DingtalkMessage {
            msg_id: "m1".into(),
            conversation_id: "c1".into(),
            conversation_type: "2".into(),
            sender_id: "u1".into(),
            content: DingtalkMessageContent::Text("hello".into()),
            timestamp: 1000,
            topic_id: Some("t1".into()),
        };
        let im = convert_message(msg);
        assert_eq!(im.message_id, "m1");
        assert_eq!(im.chat_id, "c1");
        assert_eq!(im.sender_id, "u1");
        assert_eq!(im.topic_id, Some("t1".into()));
        match im.content {
            ImMessageContent::Text(s) => assert_eq!(s, "hello"),
            _ => panic!("expected Text"),
        }
    }

    #[test]
    fn test_convert_image_content() {
        let content = convert_content(DingtalkMessageContent::Image {
            download_code: "dc1".into(),
        });
        match content {
            ImMessageContent::Image { image_key } => assert_eq!(image_key, "dc1"),
            _ => panic!("expected Image"),
        }
    }

    #[test]
    fn test_convert_file_content() {
        let content = convert_content(DingtalkMessageContent::File {
            download_code: "dc2".into(),
            file_name: "test.pdf".into(),
            file_size: 2048,
        });
        match content {
            ImMessageContent::File { file_key, file_name, file_size } => {
                assert_eq!(file_key, "dc2");
                assert_eq!(file_name, "test.pdf");
                assert_eq!(file_size, 2048);
            }
            _ => panic!("expected File"),
        }
    }

    #[test]
    fn test_convert_unsupported_content() {
        let content = convert_content(DingtalkMessageContent::Unsupported {
            message_type: "richText".into(),
            raw_content: "{}".into(),
        });
        match content {
            ImMessageContent::Unsupported { message_type, .. } => {
                assert_eq!(message_type, "richText");
            }
            _ => panic!("expected Unsupported"),
        }
    }
}
```

**Step 2: Run tests to verify they fail**

Run: `cargo test --lib im::dingtalk::channel::tests -- --nocapture`
Expected: FAIL — `convert_message` and `convert_content` don't exist.

**Step 3: Replace the stub channel.rs with full implementation**

```rust
use async_trait::async_trait;
use tokio::sync::mpsc;

use super::client::{DingtalkClient, DingtalkMessage, DingtalkMessageContent};
use crate::im::{FileItem, IMChannel, ImMessage, ImMessageContent, ImageItem, TopicSubmission};

#[derive(Clone)]
pub struct DingtalkChannel {
    client: DingtalkClient,
}

impl DingtalkChannel {
    pub fn new(app_key: &str, app_secret: &str) -> Self {
        Self { client: DingtalkClient::new(app_key, app_secret) }
    }
}

#[async_trait]
impl IMChannel for DingtalkChannel {
    fn platform_name(&self) -> &str { "dingtalk" }

    async fn listen(&self, tx: mpsc::Sender<ImMessage>) -> anyhow::Result<()> {
        let (inner_tx, mut inner_rx) = mpsc::channel::<DingtalkMessage>(256);
        let forward_handle = tokio::spawn(async move {
            while let Some(msg) = inner_rx.recv().await {
                if tx.send(convert_message(msg)).await.is_err() { break; }
            }
        });
        let result = self.client.listen(inner_tx).await;
        forward_handle.abort();
        result
    }

    async fn reply_message(&self, message_id: &str, markdown: &str) -> anyhow::Result<(String, String)> {
        self.client.reply_message(message_id, markdown).await
    }
    async fn update_message(&self, message_id: &str, markdown: &str) -> anyhow::Result<()> {
        self.client.update_message(message_id, markdown).await
    }
    async fn download_resource(&self, message_id: &str, file_key: &str, _resource_type: &str) -> anyhow::Result<Vec<u8>> {
        self.client.download_resource(message_id, file_key).await
    }
    async fn aggregate_topic(&self, _topic_id: &str, _chat_id: &str) -> anyhow::Result<TopicSubmission> {
        // TODO: implement when dingtalk topic API is available
        Ok(TopicSubmission {
            topic_id: _topic_id.to_string(),
            chat_id: _chat_id.to_string(),
            texts: vec![],
            images: vec![],
            files: vec![],
            links: vec![],
        })
    }
    async fn upload_image(&self, file_name: &str, image_data: &[u8]) -> anyhow::Result<String> {
        self.client.upload_image(file_name, image_data).await
    }
    async fn upload_file(&self, file_name: &str, file_data: &[u8]) -> anyhow::Result<String> {
        self.client.upload_file(file_name, file_data).await
    }
    async fn send_image_reply(&self, message_id: &str, image_key: &str) -> anyhow::Result<()> {
        self.client.send_image_reply(message_id, image_key).await
    }
    async fn send_file_reply(&self, message_id: &str, file_key: &str) -> anyhow::Result<()> {
        self.client.send_file_reply(message_id, file_key).await
    }
    async fn send_card(&self, chat_id: &str, chat_type: &str, markdown: &str) -> anyhow::Result<String> {
        self.client.send_card(chat_id, chat_type, markdown).await
    }
    fn mcp_tool_list(&self) -> Vec<serde_json::Value> {
        super::mcp_tools::list()
    }
    async fn mcp_tool_call(&self, tool_name: &str, args: &serde_json::Value) -> Result<serde_json::Value, String> {
        super::mcp_tools::call(tool_name, args, &self.client).await
    }
}

fn convert_message(msg: DingtalkMessage) -> ImMessage {
    ImMessage {
        message_id: msg.msg_id,
        chat_id: msg.conversation_id,
        chat_type: msg.conversation_type,
        sender_id: msg.sender_id,
        content: convert_content(msg.content),
        timestamp: msg.timestamp,
        topic_id: msg.topic_id,
    }
}

fn convert_content(content: DingtalkMessageContent) -> ImMessageContent {
    match content {
        DingtalkMessageContent::Text(s) => ImMessageContent::Text(s),
        DingtalkMessageContent::Image { download_code } => ImMessageContent::Image { image_key: download_code },
        DingtalkMessageContent::File { download_code, file_name, file_size } => ImMessageContent::File { file_key: download_code, file_name, file_size },
        DingtalkMessageContent::Audio { download_code, duration_ms } => ImMessageContent::Audio { file_key: download_code, duration_ms },
        DingtalkMessageContent::Video { download_code, file_name, duration_ms, width, height } => ImMessageContent::Media { file_key: download_code, file_name, duration_ms, width, height },
        DingtalkMessageContent::Unsupported { message_type, raw_content } => ImMessageContent::Unsupported { message_type, raw_content },
    }
}
```

**Step 4: Run tests to verify they pass**

Run: `cargo test --lib im::dingtalk::channel::tests -- --nocapture`
Expected: PASS

**Step 5: Commit**

```bash
git add src/im/dingtalk/channel.rs
git commit -m "feat(dingtalk): implement IMChannel with type conversion"
```

---

### Task 8: MCP Tools — dingtalk_send_file

**Files:**
- Modify: `src/im/dingtalk/mcp_tools.rs`

**Step 1: Write failing tests**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_list_returns_one_tool() {
        let tools = list();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["name"], "dingtalk_send_file");
        let required = tools[0]["inputSchema"]["required"].as_array().unwrap();
        assert!(required.contains(&json!("file_path")));
        assert!(required.contains(&json!("message_id")));
    }

    #[tokio::test]
    async fn test_call_unknown_tool_returns_error() {
        let client = DingtalkClient::new("k", "s");
        let result = call("nonexistent", &json!({}), &client).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("unknown tool"));
    }
}
```

**Step 2: Run tests to verify they fail**

Run: `cargo test --lib im::dingtalk::mcp_tools::tests -- --nocapture`
Expected: FAIL — `list()` returns empty vec.

**Step 3: Implement mcp_tools.rs**

```rust
use serde_json::{Value, json};
use super::client::DingtalkClient;

pub fn list() -> Vec<Value> {
    vec![json!({
        "name": "dingtalk_send_file",
        "description": "Upload and send a file to the current DingTalk chat. For image files (.png/.jpg/.gif/.webp/.bmp), sent as inline image; otherwise as file attachment.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "file_path": { "type": "string", "description": "Absolute path to the file to upload" },
                "message_id": { "type": "string", "description": "The DingTalk message_id to reply to (from im_context)" },
                "file_name": { "type": "string", "description": "Optional display name for the file" }
            },
            "required": ["file_path", "message_id"]
        }
    })]
}

pub async fn call(tool_name: &str, args: &Value, client: &DingtalkClient) -> Result<Value, String> {
    match tool_name {
        "dingtalk_send_file" => send_file(args, client).await,
        _ => Err(format!("unknown tool: {tool_name}")),
    }
}

fn is_image_file(path: &str) -> bool {
    let lower = path.to_lowercase();
    lower.ends_with(".png") || lower.ends_with(".jpg") || lower.ends_with(".jpeg")
        || lower.ends_with(".gif") || lower.ends_with(".webp") || lower.ends_with(".bmp")
}

fn basename(path: &str) -> &str {
    std::path::Path::new(path).file_name().and_then(|n| n.to_str()).unwrap_or("file")
}

async fn send_file(args: &Value, client: &DingtalkClient) -> Result<Value, String> {
    let file_path = args.get("file_path").and_then(|v| v.as_str()).unwrap_or("");
    let message_id = args.get("message_id").and_then(|v| v.as_str()).unwrap_or("");
    let file_name = args.get("file_name").and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| basename(file_path).to_string());

    if file_path.is_empty() || message_id.is_empty() {
        return Err("file_path and message_id are required".into());
    }

    let data = std::fs::read(file_path).map_err(|e| format!("read file failed: {e}"))?;

    if is_image_file(file_path) {
        let media_id = client.upload_image(&file_name, &data).await.map_err(|e| format!("{e:#}"))?;
        client.send_image_reply(message_id, &media_id).await.map_err(|e| format!("{e:#}"))?;
        Ok(json!({ "status": "sent", "type": "image", "media_id": media_id }))
    } else {
        let media_id = client.upload_file(&file_name, &data).await.map_err(|e| format!("{e:#}"))?;
        client.send_file_reply(message_id, &media_id).await.map_err(|e| format!("{e:#}"))?;
        Ok(json!({ "status": "sent", "type": "file", "media_id": media_id, "file_name": file_name }))
    }
}
```

**Step 4: Run tests to verify they pass**

Run: `cargo test --lib im::dingtalk::mcp_tools::tests -- --nocapture`
Expected: PASS

**Step 5: Commit**

```bash
git add src/im/dingtalk/mcp_tools.rs
git commit -m "feat(dingtalk): implement dingtalk_send_file MCP tool"
```

---

### Task 9: Final verification — full build and all tests

**Step 1: Run full test suite**

Run: `cargo test`
Expected: ALL tests pass (existing feishu tests + new dingtalk tests).

**Step 2: Run clippy**

Run: `cargo clippy -- -D warnings`
Expected: no warnings.

**Step 3: Verify config default template mentions dingtalk**

Update `create_default()` in `config.rs` to include commented-out dingtalk example:

```rust
const DEFAULT_CONFIG: &str = r#"log_level = "info"

[im.feishu]
app_id = "YOUR_APP_ID"
app_secret = "YOUR_APP_SECRET"

# [im.dingtalk]
# app_key = "YOUR_APP_KEY"
# app_secret = "YOUR_APP_SECRET"

[backend]
cmd = "kiro-cli"
args = ["acp", "--agent", "lark"]
"#;
```

**Step 4: Final commit**

```bash
git add -A
git commit -m "feat(dingtalk): complete DingTalk integration"
```
