// src/lib.rs

// 模块声明
mod metrics;
mod models;
mod types;
mod handlers;
mod queue;
mod state;

// 只重新导出实际需要的类型
pub use metrics::*;
pub use models::{Message, QueueSpec};
pub use types::*;
pub use handlers::*;
pub use queue::Queue;
pub use state::AppState;