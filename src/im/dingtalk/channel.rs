use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{mpsc, RwLock};

use super::client::{DingtalkClient, DingtalkMessage, DingtalkMessageContent};
use crate::im::{IMChannel, ImageItem, ImMessage, ImMessageContent, TopicSubmission};

/// 消息上下文，用于回复时确定会话类型和目标
#[derive(Clone)]
struct MsgContext {
    chat_id: String,
    chat_type: String,
    sender_id: String,
}

#[derive(Clone)]
pub struct DingtalkChannel {
    client: DingtalkClient,
    /// msg_id → 消息上下文
    msg_ctx: Arc<RwLock<HashMap<String, MsgContext>>>,
    /// msg_id → 原始 ImMessage（用于 aggregate_topic）
    msg_cache: Arc<RwLock<HashMap<String, ImMessage>>>,
    /// msg_id → 附带的图片 download codes（richText 混合消息）
    msg_images: Arc<RwLock<HashMap<String, Vec<String>>>>,
    /// track_id → finalize 定时器
    finalize_timers: Arc<RwLock<HashMap<String, tokio::task::JoinHandle<()>>>>,
}

impl DingtalkChannel {
    pub fn new(client_id: &str, client_secret: &str) -> Self {
        Self {
            client: DingtalkClient::new(client_id, client_secret),
            msg_ctx: Arc::new(RwLock::new(HashMap::new())),
            msg_cache: Arc::new(RwLock::new(HashMap::new())),
            msg_images: Arc::new(RwLock::new(HashMap::new())),
            finalize_timers: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// 获取消息上下文，先查 msg_ctx，找不到再查 msg_cache
    async fn get_ctx(&self, message_id: &str) -> Option<MsgContext> {
        let ctx = self.msg_ctx.read().await;
        if let Some(c) = ctx.get(message_id) {
            return Some(c.clone());
        }
        drop(ctx);
        let cache = self.msg_cache.read().await;
        cache.get(message_id).map(|m| MsgContext {
            chat_id: m.chat_id.clone(),
            chat_type: m.chat_type.clone(),
            sender_id: m.sender_id.clone(),
        })
    }
}

#[async_trait]
impl IMChannel for DingtalkChannel {
    fn platform_name(&self) -> &str { "dingtalk" }

    async fn listen(&self, tx: mpsc::Sender<ImMessage>) -> anyhow::Result<()> {
        let (inner_tx, mut inner_rx) = mpsc::channel::<DingtalkMessage>(256);
        let msg_ctx = self.msg_ctx.clone();
        let msg_cache = self.msg_cache.clone();
        let msg_images = self.msg_images.clone();
        let forward_handle = tokio::spawn(async move {
            while let Some(msg) = inner_rx.recv().await {
                let image_codes = msg.image_codes.clone();
                let im_msg = convert_message(msg);
                msg_ctx.write().await.insert(im_msg.message_id.clone(), MsgContext {
                    chat_id: im_msg.chat_id.clone(),
                    chat_type: im_msg.chat_type.clone(),
                    sender_id: im_msg.sender_id.clone(),
                });
                if !image_codes.is_empty() {
                    msg_images.write().await.insert(im_msg.message_id.clone(), image_codes);
                }
                msg_cache.write().await.insert(im_msg.message_id.clone(), im_msg.clone());
                if tx.send(im_msg).await.is_err() { break; }
            }
        });
        let result = self.client.listen(inner_tx).await;
        forward_handle.abort();
        result
    }

    async fn reply_message(&self, message_id: &str, markdown: &str) -> anyhow::Result<(String, String)> {
        let ctx = self.get_ctx(message_id).await.unwrap_or(MsgContext {
            chat_id: String::new(), chat_type: "1".into(), sender_id: String::new(),
        });
        // 创建 AI 卡片并投递
        let track_id = self.client.create_and_deliver_card(
            &ctx.chat_id, &ctx.chat_type, &ctx.sender_id, markdown
        ).await?;
        // 关联 track_id 到同一个上下文
        self.msg_ctx.write().await.insert(track_id.clone(), ctx);
        Ok((track_id.clone(), message_id.to_string()))
    }

    async fn update_message(&self, message_id: &str, markdown: &str) -> anyhow::Result<()> {
        // 流式更新卡片内容
        self.client.streaming_update_card(message_id, markdown, false).await?;

        // 取消之前的 finalize 定时器
        if let Some(h) = self.finalize_timers.write().await.remove(message_id) {
            h.abort();
        }
        // 1秒后自动 finalize（如果没有新 update 进来）
        let client = self.client.clone();
        let track_id = message_id.to_string();
        let content = markdown.to_string();
        let timers = self.finalize_timers.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            let _ = client.streaming_update_card(&track_id, &content, true).await;
            timers.write().await.remove(&track_id);
        });
        self.finalize_timers.write().await.insert(message_id.to_string(), handle);
        Ok(())
    }

    async fn download_resource(&self, message_id: &str, file_key: &str, _resource_type: &str) -> anyhow::Result<Vec<u8>> {
        self.client.download_resource(message_id, file_key).await
    }
    async fn aggregate_topic(&self, topic_id: &str, _chat_id: &str) -> anyhow::Result<TopicSubmission> {
        let cache = self.msg_cache.read().await;
        let mut texts = vec![];
        if let Some(msg) = cache.get(topic_id) {
            if let ImMessageContent::Text(t) = &msg.content {
                texts.push(t.clone());
            }
        }
        let chat_id = cache.get(topic_id).map(|m| m.chat_id.clone()).unwrap_or_default();
        drop(cache);

        let mut images = vec![];
        let img_cache = self.msg_images.read().await;
        if let Some(codes) = img_cache.get(topic_id) {
            for code in codes {
                images.push(ImageItem {
                    message_id: topic_id.to_string(),
                    image_key: code.clone(),
                });
            }
        }

        Ok(TopicSubmission {
            topic_id: topic_id.to_string(),
            chat_id,
            texts,
            images,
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
        message_id: msg.msg_id.clone(),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_convert_text_message() {
        let msg = DingtalkMessage {
            msg_id: "m1".into(), conversation_id: "c1".into(), conversation_type: "2".into(),
            sender_id: "u1".into(), content: DingtalkMessageContent::Text("hello".into()),
            timestamp: 1000, topic_id: Some("t1".into()), image_codes: vec![],
        };
        let im = convert_message(msg);
        assert_eq!(im.message_id, "m1");
        assert_eq!(im.chat_id, "c1");
        assert_eq!(im.sender_id, "u1");
        assert_eq!(im.topic_id, Some("t1".into()));
        match im.content { ImMessageContent::Text(s) => assert_eq!(s, "hello"), _ => panic!("expected Text") }
    }

    #[test]
    fn test_convert_image_content() {
        match convert_content(DingtalkMessageContent::Image { download_code: "dc1".into() }) {
            ImMessageContent::Image { image_key } => assert_eq!(image_key, "dc1"),
            _ => panic!("expected Image"),
        }
    }

    #[test]
    fn test_convert_file_content() {
        match convert_content(DingtalkMessageContent::File { download_code: "dc2".into(), file_name: "test.pdf".into(), file_size: 2048 }) {
            ImMessageContent::File { file_key, file_name, file_size } => {
                assert_eq!(file_key, "dc2"); assert_eq!(file_name, "test.pdf"); assert_eq!(file_size, 2048);
            }
            _ => panic!("expected File"),
        }
    }

    #[test]
    fn test_convert_unsupported_content() {
        match convert_content(DingtalkMessageContent::Unsupported { message_type: "richText".into(), raw_content: "{}".into() }) {
            ImMessageContent::Unsupported { message_type, .. } => assert_eq!(message_type, "richText"),
            _ => panic!("expected Unsupported"),
        }
    }
}
