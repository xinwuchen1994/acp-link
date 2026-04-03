use async_trait::async_trait;
use tokio::sync::mpsc;

use super::client::DingtalkClient;
use crate::im::{IMChannel, ImMessage, TopicSubmission};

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
