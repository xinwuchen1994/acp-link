# DingTalk Integration Design

## Overview

Add DingTalk (钉钉) as a second IM platform for acp-link, enabling AI Agent connectivity through DingTalk enterprise internal apps using Stream mode.

## Requirements

- DingTalk enterprise internal app, Stream mode (WebSocket long connection)
- Full message type support: text, image, file, audio, video, sticker, link, unsupported fallback
- MCP tool: `dingtalk_send_file` only (no document API)
- Topic (话题) isolation: different topics → different Agent sessions
- Mutually exclusive with Feishu in config (one platform at a time)

## Architecture

Mirror the existing Feishu module structure exactly:

```
src/im/
├── feishu/          (existing)
├── dingtalk/        (new)
│   ├── mod.rs
│   ├── client.rs
│   ├── channel.rs
│   └── mcp_tools.rs
└── mod.rs           (modified)
```

Upper layers (`link.rs`, `acp.rs`, `mcp.rs`, `session.rs`, `resource.rs`, `cron.rs`) require zero changes — they depend only on the `IMChannel` trait.

## Module Design

### config.rs (modified)

New `DingtalkConfig` struct:
- `app_key: String`
- `app_secret: String`

`ImConfig` gains `dingtalk: Option<DingtalkConfig>`. `platform()` and `validate()` updated for mutual exclusion.

Config TOML:
```toml
[im.dingtalk]
app_key = "your_app_key"
app_secret = "your_app_secret"
```

### main.rs (modified)

Add `else if let Some(ref dingtalk) = config.im.dingtalk` branch to create `DingtalkChannel`.

### client.rs (new)

DingTalk API client with:

**Connection:** Stream mode — HTTP register → get WS endpoint → WS connect → receive events. Focus on `chat_at_msg` (group @bot) and `personal_msg` (DM). Disconnect returns `Ok(())` for upper-layer reconnect.

**Token management:** `get_access_token()` with `RwLock<CachedToken>` (2-hour TTL), same pattern as Feishu's `tenant_access_token`.

**REST API methods:**
- `reply_message(msg_id, markdown)` — reply with Markdown
- `update_message(msg_id, markdown)` — update interactive card
- `download_resource(download_code)` — download file/image
- `upload_image(file_name, data)` / `upload_file(file_name, data)` — upload media
- `send_image_reply()` / `send_file_reply()` — reply with image/file
- `send_card(chat_id, markdown)` — proactive card message
- `get_thread_messages(topic_id)` — list messages in topic for aggregation

**Internal types:** `DingtalkMessage`, `DingtalkMessageContent` (platform-specific, not exposed).

### channel.rs (new)

`DingtalkChannel` struct wrapping `DingtalkClient`. Implements `IMChannel` trait.

Type conversion functions:
- `convert_message(DingtalkMessage) → ImMessage` — `conversation_id → chat_id`, `conversation_type → chat_type`, `topic_id → topic_id`
- `convert_content(DingtalkMessageContent) → ImMessageContent`
- `convert_submission(DingtalkThreadSubmission) → TopicSubmission`

No platform-specific hint injection (unlike Feishu's cloud document hints).

### mcp_tools.rs (new)

Single tool: `dingtalk_send_file`
- Input: `file_path` (required), `message_id` (required), `file_name` (optional)
- Logic: read file → detect image → upload → reply (same as Feishu's `feishu_send_file`)

## Error Handling

- All API calls return `anyhow::Result`, errors logged via `tracing::error!`
- Stream disconnect → `listen()` returns `Ok(())` → upper-layer reconnect loop
- Token auto-refresh on expiry

## Testing

- `client.rs`: message JSON parsing, Stream frame parsing, token cache, helper functions
- `channel.rs`: `convert_message` / `convert_content` / `convert_submission`
- `mcp_tools.rs`: `list()` schema, `call()` unknown tool error
- `config.rs`: DingTalk config loading, mutual exclusion validation

## Files Changed

| File | Change |
|---|---|
| `src/im/dingtalk/client.rs` | New |
| `src/im/dingtalk/channel.rs` | New |
| `src/im/dingtalk/mcp_tools.rs` | New |
| `src/im/dingtalk/mod.rs` | New |
| `src/im.rs` | Add `mod dingtalk` + `pub use` |
| `src/config.rs` | Add `DingtalkConfig` + mutual exclusion |
| `src/main.rs` | Add dingtalk branch |
