use async_trait::async_trait;
use tokio::sync::mpsc;

use super::client::{DingtalkClient, DingtalkMessage, DingtalkMessageContent};
use crate::im::{IMChannel, ImMessage, ImMessageContent, TopicSubmission};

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
    async fn aggregate_topic(&self, topic_id: &str, chat_id: &str) -> anyhow::Result<TopicSubmission> {
        Ok(TopicSubmission {
            topic_id: topic_id.to_string(),
            chat_id: chat_id.to_string(),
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

#[cfg(test)]
mod tests {
    use super::*;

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
        let content = convert_content(DingtalkMessageContent::Image { download_code: "dc1".into() });
        match content {
            ImMessageContent::Image { image_key } => assert_eq!(image_key, "dc1"),
            _ => panic!("expected Image"),
        }
    }

    #[test]
    fn test_convert_file_content() {
        let content = convert_content(DingtalkMessageContent::File {
            download_code: "dc2".into(), file_name: "test.pdf".into(), file_size: 2048,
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
            message_type: "richText".into(), raw_content: "{}".into(),
        });
        match content {
            ImMessageContent::Unsupported { message_type, .. } => assert_eq!(message_type, "richText"),
            _ => panic!("expected Unsupported"),
        }
    }
}
