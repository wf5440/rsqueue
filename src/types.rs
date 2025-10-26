// 复制所有请求/响应类型（CreateQueueRequest 等）
// src/types.rs
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// 作用：创建消息队列的请求参数
// 比喻：在汽车导航系统中设置新路线的参数
#[derive(Debug, Serialize, Deserialize)]
pub struct CreateQueueRequest {
    pub name: String,
    #[serde(default = "default_visibility_timeout")]
    pub visibility_timeout_seconds: u64,
    #[serde(default)]
    pub enable_deduplication: bool,
    #[serde(default = "default_deduplication_window")]
    pub deduplication_window_seconds: u64,
}

// 作用：获取默认的可见性超时时间
// 比喻：汽车导航系统中默认的路线重新计算时间
pub fn default_visibility_timeout() -> u64 {
    120 // 2 minutes default
}

// 作用：获取默认的去重时间窗口
// 比喻：汽车导航系统中默认的重复路线识别时间
pub fn default_deduplication_window() -> u64 {
    300 // 5 minutes default
}

// 作用：入队单条消息的请求参数
// 比喻：在汽车导航系统中添加一个新的导航指令
#[derive(Debug, Serialize, Deserialize)]
pub struct EnqueueRequest {
    pub content: String,
}

// 作用：入队多条消息的请求参数
// 比喻：在汽车导航系统中批量添加多个导航指令
#[derive(Debug, Serialize, Deserialize)]
pub struct BatchEnqueueRequest {
    pub messages: Vec<String>,
}

// 作用：入队消息的响应结果
// 比喻：汽车导航系统中添加导航指令后的反馈结果
#[derive(Debug, Serialize, Deserialize)]
pub struct EnqueueResponse {
    pub id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// 作用：批量入队消息的响应结果
// 比喻：汽车导航系统中批量添加导航指令后的反馈结果
#[derive(Debug, Serialize, Deserialize)]
pub struct BatchEnqueueResponse {
    pub results: Vec<EnqueueResponse>,
    pub successful: usize,
    pub failed: usize,
}

// 作用：获取消息的请求参数
// 比喻：在汽车导航系统中请求获取当前的导航指令列表
#[derive(Debug, Serialize, Deserialize)]
pub struct GetMessagesRequest {
    #[serde(default = "default_count")]
    pub count: usize,
}

// 作用：获取默认的消息获取数量
// 比喻：汽车导航系统中默认获取的导航指令数量
pub fn default_count() -> usize {
    1
}

// 作用：队列信息的响应结果
// 比喻：汽车导航系统中显示路线的详细信息
#[derive(Debug, Serialize, Deserialize)]
pub struct QueueInfo {
    pub name: String,
    pub size: usize,
    pub created_at: DateTime<Utc>,
    pub visibility_timeout_seconds: u64,
    pub enable_deduplication: bool,
    pub deduplication_window_seconds: u64,
    pub dedup_cache_size: usize,
}