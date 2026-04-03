use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::RwLock;
use tokio_tungstenite::tungstenite::Message as WsMsg;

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
    /// richText 消息中附带的图片 download codes
    pub image_codes: Vec<String>,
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
        "audio" => {
            // 优先使用语音识别文字
            if let Some(text) = v.get("recognition").and_then(|v| v.as_str()) {
                if !text.is_empty() {
                    return DingtalkMessageContent::Text(text.to_string());
                }
            }
            DingtalkMessageContent::Audio {
                download_code: v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                duration_ms: v.get("duration").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
            }
        }
        "video" => DingtalkMessageContent::Video {
            download_code: v.get("downloadCode").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            file_name: v.get("fileName").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            duration_ms: v.get("duration").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
            width: v.get("videoMediaWidth").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
            height: v.get("videoMediaHeight").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
        },
        "richText" => {
            if let Some(arr) = v.get("richText").and_then(|v| v.as_array()) {
                let mut download_code = String::new();
                let mut texts = Vec::new();
                for item in arr {
                    if let Some(dc) = item.get("downloadCode").and_then(|v| v.as_str()) {
                        if !dc.is_empty() && download_code.is_empty() {
                            download_code = dc.to_string();
                        }
                    }
                    if let Some(t) = item.get("text").and_then(|v| v.as_str()) {
                        let t = t.trim();
                        if !t.is_empty() { texts.push(t.to_string()); }
                    }
                }
                // 有文字就当文字消息（可触发 ACP），图片暂时忽略
                if !texts.is_empty() {
                    return DingtalkMessageContent::Text(texts.join(" "));
                }
                if !download_code.is_empty() {
                    return DingtalkMessageContent::Image { download_code };
                }
            }
            DingtalkMessageContent::Unsupported { message_type: msg_type.to_string(), raw_content: raw.to_string() }
        }
        _ => DingtalkMessageContent::Unsupported {
            message_type: msg_type.to_string(),
            raw_content: raw.to_string(),
        },
    }
}

fn extract_image_codes(msg_type: &str, raw: &str) -> Vec<String> {
    if msg_type == "richText" {
        let v: serde_json::Value = serde_json::from_str(raw).unwrap_or_default();
        if let Some(arr) = v.get("richText").and_then(|v| v.as_array()) {
            return arr.iter()
                .filter_map(|item| item.get("downloadCode").and_then(|v| v.as_str()))
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .collect();
        }
    }
    vec![]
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
        let http = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap_or_default();
        Self {
            app_key: app_key.to_string(),
            app_secret: app_secret.to_string(),
            http,
            token: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn get_access_token(&self) -> anyhow::Result<String> {
        // Check cache
        {
            let guard = self.token.read().await;
            if let Some(ref cached) = *guard
                && Instant::now() < cached.expires_at
            {
                return Ok(cached.token.clone());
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

    async fn get_stream_endpoint(&self) -> anyhow::Result<(String, String)> {
        let token = self.get_access_token().await?;
        #[derive(Deserialize)]
        struct Resp { endpoint: Option<String>, ticket: Option<String> }

        let resp: Resp = self
            .http
            .post(format!("{DINGTALK_API_BASE}/v1.0/gateway/connections/open"))
            .header("x-acs-dingtalk-access-token", &token)
            .json(&serde_json::json!({
                "clientId": self.app_key,
                "clientSecret": self.app_secret,
                "subscriptions": [
                    { "type": "CALLBACK", "topic": "/v1.0/im/bot/messages/get" }
                ]
            }))
            .send().await?
            .json().await?;

        Ok((resp.endpoint.context("missing endpoint")?, resp.ticket.context("missing ticket")?))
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
                Err(e) => { tracing::warn!("dingtalk ws error: {e}"); break; }
            };
            match msg {
                WsMsg::Text(text) => {
                    if let Err(e) = self.handle_stream_event(&text, &mut write, &tx).await {
                        tracing::warn!("dingtalk handle event error: {e}");
                    }
                }
                WsMsg::Ping(data) => { let _ = write.send(WsMsg::Pong(data)).await; }
                WsMsg::Close(_) => break,
                _ => {}
            }
        }

        tracing::info!("dingtalk stream disconnected");
        Ok(())
    }

    async fn handle_stream_event(
        &self,
        text: &str,
        write: &mut futures_util::stream::SplitSink<
            tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
            WsMsg,
        >,
        tx: &tokio::sync::mpsc::Sender<DingtalkMessage>,
    ) -> anyhow::Result<()> {
        #[derive(Deserialize)]
        struct StreamEvent {
            headers: Option<StreamEventHeaders>,
            data: Option<String>,
        }
        #[derive(Deserialize)]
        struct StreamEventHeaders {
            #[allow(dead_code)]
            #[serde(rename = "contentType")]
            content_type: Option<String>,
            #[serde(rename = "messageId")]
            message_id: Option<String>,
            topic: Option<String>,
        }

        let event: StreamEvent = serde_json::from_str(text)?;

        // Ack the event
        if let Some(ref headers) = event.headers
            && let Some(ref mid) = headers.message_id
        {
            let ack = serde_json::json!({
                "code": 200,
                "headers": { "contentType": "application/json", "messageId": mid },
                "message": "OK", "data": ""
            });
            let _ = write.send(WsMsg::Text(ack.to_string().into())).await;
        }

        // Only process bot callback events
        let topic = event.headers.as_ref().and_then(|h| h.topic.as_deref()).unwrap_or("");
        if topic != "/v1.0/im/bot/messages/get" {
            return Ok(());
        }

        let data = event.data.context("missing data")?;

        #[derive(Deserialize)]
        struct BotPayload {
            #[serde(rename = "msgId")]
            msg_id: Option<String>,
            #[serde(rename = "conversationId")]
            conversation_id: Option<String>,
            #[serde(rename = "conversationType")]
            conversation_type: Option<String>,
            #[serde(rename = "senderId")]
            sender_id: Option<String>,
            #[serde(rename = "senderStaffId")]
            sender_staff_id: Option<String>,
            #[serde(rename = "msgtype")]
            msg_type: Option<String>,
            text: Option<serde_json::Value>,
            content: Option<serde_json::Value>,
            #[serde(rename = "createAt")]
            create_at: Option<u64>,
        }

        let payload: BotPayload = serde_json::from_str(&data)?;
        let msg_type = payload.msg_type.as_deref().unwrap_or("text");
        let raw_content = payload.text.or(payload.content)
            .map(|v| v.to_string()).unwrap_or_default();

        let dingtalk_msg = DingtalkMessage {
            msg_id: payload.msg_id.unwrap_or_default(),
            conversation_id: payload.conversation_id.unwrap_or_default(),
            conversation_type: payload.conversation_type.unwrap_or_default(),
            sender_id: payload.sender_staff_id.or(payload.sender_id).unwrap_or_default(),
            content: parse_message_content(msg_type, &raw_content),
            timestamp: payload.create_at.unwrap_or(0) / 1000,
            topic_id: None,
            image_codes: extract_image_codes(msg_type, &raw_content),
        };

        let _ = tx.send(dingtalk_msg).await;
        Ok(())
    }

    pub async fn create_and_deliver_card(&self, conversation_id: &str, conversation_type: &str, sender_id: &str, content: &str) -> anyhow::Result<String> {
        let token = self.get_access_token().await?;
        let track_id = uuid::Uuid::new_v4().to_string().replace("-", "");

        let (open_space_id, space_model) = if conversation_type == "2" {
            // 群聊
            (
                format!("dtv1.card//IM_ROBOT.{conversation_id}"),
                serde_json::json!({ "supportForward": true })
            )
        } else {
            // 单聊
            (
                format!("dtv1.card//IM_ROBOT.{sender_id}"),
                serde_json::json!({ "supportForward": true })
            )
        };

        let body = serde_json::json!({
            "cardTemplateId": "3f726839-74cc-4879-9c49-379806a4a52d.schema",
            "outTrackId": track_id,
            "callbackType": "STREAM",
            "userId": sender_id,
            "cardData": { "cardParamMap": { "content": content } },
            "imRobotOpenSpaceModel": space_model,
            "openSpaceId": open_space_id,
            "imRobotOpenDeliverModel": {
                "spaceType": "IM_ROBOT",
                "robotCode": self.app_key,
            },
            "userIdType": 1
        });

        let resp = self.http
            .post(format!("{DINGTALK_API_BASE}/v1.0/card/instances/createAndDeliver"))
            .header("x-acs-dingtalk-access-token", &token)
            .json(&body)
            .send().await?;
        let status = resp.status();
        let resp_body = resp.text().await?;
        tracing::debug!("dingtalk card create: status={status}");

        if !status.is_success() {
            anyhow::bail!("card create failed: {resp_body}");
        }
        Ok(track_id)
    }

    pub async fn streaming_update_card(&self, track_id: &str, content: &str, is_final: bool) -> anyhow::Result<()> {
        let token = self.get_access_token().await?;
        let guid = uuid::Uuid::new_v4().to_string().replace("-", "");

        let body = serde_json::json!({
            "outTrackId": track_id,
            "key": "content",
            "content": content,
            "isFull": true,
            "isFinalize": is_final,
            "guid": guid
        });

        let resp = self.http
            .put(format!("{DINGTALK_API_BASE}/v1.0/card/streaming"))
            .header("x-acs-dingtalk-access-token", &token)
            .json(&body)
            .send().await?;
        let status = resp.status();
        if !status.is_success() {
            let resp_body = resp.text().await?;
            tracing::warn!("dingtalk card stream update failed: status={status}, body={resp_body}");
        }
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
        let status = resp.status();
        let body = resp.bytes().await?;
        if !status.is_success() {
            let text = String::from_utf8_lossy(&body);
            tracing::warn!("dingtalk download failed: status={status}, body={text}");
            anyhow::bail!("download failed: {status}");
        }
        // API 返回 JSON 包含 downloadUrl，需要二次下载
        let parsed: serde_json::Value = serde_json::from_slice(&body)?;
        if let Some(url) = parsed.get("downloadUrl").and_then(|v| v.as_str()) {
            let img_resp = self.http.get(url).send().await?;
            let img_bytes = img_resp.bytes().await?;
            tracing::debug!("dingtalk image downloaded: {} bytes", img_bytes.len());
            Ok(img_bytes.to_vec())
        } else {
            anyhow::bail!("missing downloadUrl in response");
        }
    }

    pub async fn upload_image(&self, file_name: &str, data: &[u8]) -> anyhow::Result<String> {
        self.upload_media("image", file_name, "image/png", data).await
    }

    pub async fn upload_file(&self, file_name: &str, data: &[u8]) -> anyhow::Result<String> {
        self.upload_media("file", file_name, "application/octet-stream", data).await
    }

    async fn upload_media(&self, media_type: &str, file_name: &str, mime: &str, data: &[u8]) -> anyhow::Result<String> {
        let token = self.get_access_token().await?;
        let part = reqwest::multipart::Part::bytes(data.to_vec())
            .file_name(file_name.to_string())
            .mime_str(mime)?;
        let form = reqwest::multipart::Form::new()
            .text("type", media_type.to_string())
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

    pub async fn send_image_reply(&self, _msg_id: &str, media_id: &str) -> anyhow::Result<()> {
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

    pub async fn send_file_reply(&self, _msg_id: &str, media_id: &str) -> anyhow::Result<()> {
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
                "msgKey": "sampleText",
                "msgParam": serde_json::json!({ "content": markdown }).to_string(),
                "robotCode": self.app_key,
                "openConversationId": chat_id,
            }))
            .send().await?
            .json().await?;

        Ok(resp.key.unwrap_or_default())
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
