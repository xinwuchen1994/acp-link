use serde_json::Value;
use super::client::DingtalkClient;

pub fn list() -> Vec<Value> { vec![] }

pub async fn call(tool_name: &str, _args: &Value, _client: &DingtalkClient) -> Result<Value, String> {
    Err(format!("unknown tool: {tool_name}"))
}
