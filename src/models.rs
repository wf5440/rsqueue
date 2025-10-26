// src/models.rs
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// 作用：消息数据结构
// 比喻：快递站的一封信件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub id: Uuid,
    pub content: String,
    pub content_hash: String, // SHA-256 hash of content for deduplication
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt_handle: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub visible_after: Option<DateTime<Utc>>,
}

// 作用：队列配置规范
// 比喻：邮箱的设置参数
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueSpec {
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub visibility_timeout_seconds: u64,
    pub enable_deduplication: bool,
    pub deduplication_window_seconds: u64, // How long to remember message hashes
}